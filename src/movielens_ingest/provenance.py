"""Build metadata and immutable image identity supplied by the pinned host wrapper."""
from pathlib import Path
import hashlib
import json
import os


def package_fingerprint(folder: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(Path(folder).glob("*.py")):
        digest.update(path.name.encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()


def _hadoop_client_version() -> str:
    import pyspark  # type: ignore[import-not-found]

    module_file = pyspark.__file__
    if module_file is None:
        raise RuntimeError("PySpark has no package file for locating bundled Hadoop jars")
    jars_dir = Path(module_file).parent / "jars"
    versions = {
        jar.stem.rsplit("-", 1)[-1]
        for jar in jars_dir.glob("hadoop-client-*.jar")
    }
    if len(versions) != 1:
        raise RuntimeError(
            f"expected one bundled Hadoop client version, found {sorted(versions)}"
        )
    return next(iter(versions))


def runtime_provenance() -> dict:
    path = Path(os.environ.get("BDA501_BUILD_INFO", "/opt/app/build-info.json"))
    build = json.loads(path.read_text()) if path.exists() else {}
    import pyspark  # type: ignore[import-not-found]

    return {
        "image_id": os.environ.get("BDA501_IMAGE_ID"),
        "code_revision": build.get("code_revision"),
        "package_sha256": build.get("package_sha256"),
        "observed_package_sha256": package_fingerprint(Path(__file__).parent),
        "spark_version": pyspark.__version__,
        "hadoop_client_version": _hadoop_client_version(),
        "hdfs_server_image_ref": os.environ.get("HDFS_IMAGE_REF"),
        "identity_method": "host wrapper pins image by content ID; build records revision and package bytes",
    }
