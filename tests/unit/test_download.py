"""Tests for the GroupLens download and manifest contract."""
from __future__ import annotations

import hashlib
import io
import json
import zipfile
from pathlib import Path
from urllib import request as urllib_request

import pytest

from movielens_ingest import download_data


def make_archive() -> bytes:
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("ml-latest-small/movies.csv", 'movieId,title\n1,"Amélie, film"\n2,Unrated\n')
        archive.writestr("ml-latest-small/ratings.csv", "userId,movieId,rating\n10,1,4.0\n")
        archive.writestr("ml-latest-small/README.txt", "Usage License\nDataset may be used for research.\n")
        archive.writestr("ml-latest-small/links.csv", "movieId,imdbId,tmdbId\n")
    return payload.getvalue()


class FakeResponse(io.BytesIO):
    pass


def test_download_extracts_expected_files_and_writes_hashed_manifest(tmp_path: Path, monkeypatch):
    archive_bytes = make_archive()
    monkeypatch.setattr(urllib_request, "urlopen", lambda request, timeout: FakeResponse(archive_bytes))
    manifest = download_data.download_dataset(tmp_path)
    raw = tmp_path / "data" / "raw"
    manifest_path = tmp_path / "data" / "manifests" / "source.json"
    assert (raw / "movies.csv").read_text(encoding="utf-8") == 'movieId,title\n1,"Amélie, film"\n2,Unrated\n'
    assert (raw / "ratings.csv").read_text(encoding="utf-8") == "userId,movieId,rating\n10,1,4.0\n"
    assert manifest["profile"]["movies_rows"] == 2
    assert manifest["profile"]["ratings_rows"] == 1
    assert manifest["profile"]["unrated_movies"] == 1
    assert manifest["archive_sha256"] == hashlib.sha256(archive_bytes).hexdigest()
    assert manifest["files"]["movies.csv"]["sha256"] == hashlib.sha256((raw / "movies.csv").read_bytes()).hexdigest()
    assert "Usage License" in (tmp_path / "data" / "manifests" / "upstream-README.txt").read_text(encoding="utf-8")
    persisted = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert persisted["dataset"] == "MovieLens ml-latest-small"
    assert str(tmp_path) not in json.dumps(persisted)
    assert not list(raw.glob("*.zip*"))


def test_download_refuses_to_overwrite_existing_dataset(tmp_path: Path, monkeypatch):
    archive_bytes = make_archive()
    monkeypatch.setattr(urllib_request, "urlopen", lambda request, timeout: FakeResponse(archive_bytes))
    download_data.download_dataset(tmp_path)
    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        download_data.download_dataset(tmp_path)


def test_download_rejects_wrong_archive_without_publishing_artifacts(tmp_path: Path, monkeypatch):
    bad = io.BytesIO()
    with zipfile.ZipFile(bad, "w") as archive:
        archive.writestr("unrelated.txt", "not MovieLens")
    monkeypatch.setattr(urllib_request, "urlopen", lambda request, timeout: FakeResponse(bad.getvalue()))
    with pytest.raises(RuntimeError, match="expected entry exactly once"):
        download_data.download_dataset(tmp_path)
    assert not list((tmp_path / "data" / "raw").glob("*.csv"))
    assert not (tmp_path / "data" / "manifests" / "source.json").exists()
