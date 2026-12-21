"""Securely download, validate and manifest the GroupLens small dataset."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError

from movielens_ingest.profile_data import DataValidationError, profile_csvs

SOURCE_URL = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
ARCHIVE_PREFIX = "ml-latest-small/"
EXPECTED = {
    "movies.csv": ARCHIVE_PREFIX + "movies.csv",
    "ratings.csv": ARCHIVE_PREFIX + "ratings.csv",
    "README.txt": ARCHIVE_PREFIX + "README.txt",
}
CHUNK_SIZE = 1024 * 1024
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def download_dataset(project_root: Path) -> dict:
    """Download and validate MovieLens into data/raw plus a provenance manifest."""
    raw_dir = project_root / "data" / "raw"
    manifest_dir = project_root / "data" / "manifests"
    raw_dir.mkdir(parents=True, exist_ok=True)
    manifest_dir.mkdir(parents=True, exist_ok=True)
    destinations = {
        "movies.csv": raw_dir / "movies.csv",
        "ratings.csv": raw_dir / "ratings.csv",
        "README.txt": manifest_dir / "upstream-README.txt",
        "source.json": manifest_dir / "source.json",
    }
    existing = [path.name for path in destinations.values() if path.exists()]
    if existing:
        raise FileExistsError(f"Refusing to overwrite existing dataset artifacts: {', '.join(existing)}")

    fd, archive_name = tempfile.mkstemp(prefix="movielens-", suffix=".zip.part", dir=raw_dir)
    os.close(fd)
    archive_tmp = Path(archive_name)
    staged: dict[str, Path] = {}
    published: list[Path] = []
    try:
        request = urllib.request.Request(SOURCE_URL, headers={"User-Agent": "BDA501-MovieLens-Ingestion/1.0"})
        total = 0
        with urllib.request.urlopen(request, timeout=45) as response, archive_tmp.open("wb") as output:
            while block := response.read(CHUNK_SIZE):
                total += len(block)
                if total > MAX_ARCHIVE_BYTES:
                    raise ValueError(f"Download exceeds {MAX_ARCHIVE_BYTES} byte safety limit")
                output.write(block)
        archive_hash = _sha256(archive_tmp.read_bytes())

        with zipfile.ZipFile(archive_tmp) as archive:
            names = archive.namelist()
            missing = [member for member in EXPECTED.values() if names.count(member) != 1]
            if missing:
                raise ValueError(f"ZIP must contain each expected entry exactly once: {', '.join(missing)}")
            infos = {name: archive.getinfo(member) for name, member in EXPECTED.items()}
            too_large = [info.filename for info in infos.values() if info.file_size > MAX_ARCHIVE_BYTES]
            if too_large:
                raise ValueError(f"ZIP entries exceed safety limit: {', '.join(too_large)}")
            contents = {name: archive.read(EXPECTED[name]) for name in EXPECTED}

        for name in ("movies.csv", "ratings.csv", "README.txt"):
            folder = manifest_dir if name == "README.txt" else raw_dir
            fd, temp_name = tempfile.mkstemp(prefix=f".{name}.", suffix=".part", dir=folder)
            temp_path = Path(temp_name)
            staged[name] = temp_path
            with os.fdopen(fd, "wb") as handle:
                handle.write(contents[name])

        profile = profile_csvs(staged["movies.csv"], staged["ratings.csv"])
        readme = contents["README.txt"].decode("utf-8-sig")
        lines = readme.splitlines()
        license_start = next((i for i, line in enumerate(lines) if "license" in line.lower()), None)
        license_excerpt = "\n".join(lines[license_start:license_start + 12]) if license_start is not None else "See upstream-README.txt"
        manifest = {
            "dataset": "MovieLens ml-latest-small",
            "source": "GroupLens",
            "source_url": SOURCE_URL,
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "archive_sha256": archive_hash,
            "files": {
                "movies.csv": {"sha256": _sha256(contents["movies.csv"]), "bytes": len(contents["movies.csv"]), "rows": profile["movies_rows"]},
                "ratings.csv": {"sha256": _sha256(contents["ratings.csv"]), "bytes": len(contents["ratings.csv"]), "rows": profile["ratings_rows"]},
                "README.txt": {"sha256": _sha256(contents["README.txt"]), "bytes": len(contents["README.txt"])},
            },
            "profile": profile,
            "license_excerpt": license_excerpt,
            "readme_file": "upstream-README.txt",
        }
        fd, manifest_name = tempfile.mkstemp(prefix=".source.", suffix=".json.part", dir=manifest_dir)
        staged["source.json"] = Path(manifest_name)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(manifest, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")

        for name, destination in destinations.items():
            staged[name].replace(destination)
            published.append(destination)
        return manifest
    except (OSError, URLError, zipfile.BadZipFile, UnicodeDecodeError, DataValidationError, ValueError) as exc:
        for destination in published:
            destination.unlink(missing_ok=True)
        raise RuntimeError(f"MovieLens download/profile failed: {exc}") from exc
    finally:
        archive_tmp.unlink(missing_ok=True)
        for path in staged.values():
            path.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download and profile MovieLens ml-latest-small")
    parser.add_argument("--project-root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        manifest = download_dataset(args.project_root.resolve())
    except (RuntimeError, FileExistsError) as exc:
        parser.error(str(exc))
    print(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
