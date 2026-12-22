from __future__ import annotations

import csv
import shutil
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from pyspark.sql import SparkSession, functions as F  # type: ignore[import-not-found]
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType  # type: ignore[import-not-found]

from movielens_ingest import pipeline, sources
from movielens_ingest.config import RunConfig

REPORT_TEST_SCHEMA = StructType([
    StructField("movie_id", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("rating_count", LongType(), True),
    StructField("avg_rating", DoubleType(), True),
])


class LocalSnapshotStore:
    """Local test double for the HDFS boundary; integration coverage uses Compose HDFS."""

    def __init__(self, root: Path, spark: SparkSession, fail_at: str | None = None):
        self.root = root
        self.spark = spark
        self.fail_at = fail_at
        self.reserved: set[str] = set()
        self.operations: list[tuple[str, str]] = []

    def _path(self, uri: str) -> Path:
        return self.root / urlsplit(uri).path.lstrip("/")

    def reserve_run(self, uri: str) -> None:
        self.operations.append(("reserve", uri))
        if self.fail_at == "namenode":
            raise ConnectionError("NameNode unavailable")
        if uri in self.reserved or self._path(uri).exists():
            raise pipeline.RunAlreadyExistsError("HDFS run path already exists")
        self.reserved.add(uri)
        self._path(uri).mkdir(parents=True)

    def write_parquet(self, frame, uri: str) -> None:
        name = "movies" if uri.endswith("/movies") else "ratings"
        self.operations.append((f"write_{name}", uri))
        if self.fail_at == "permission" and name == "movies":
            raise PermissionError("write denied")
        if self.fail_at == "snapshot_write" and name == "ratings":
            raise OSError("injected Parquet write error")
        frame.write.mode("errorifexists").parquet(str(self._path(uri)))

    def read_parquet(self, uri: str, schema):
        name = "movies" if uri.endswith("/movies") else "ratings"
        self.operations.append((f"read_{name}", uri))
        if self.fail_at == "snapshot_read" and name == "ratings":
            raise OSError("injected Parquet read error")
        if self.fail_at == "read_permission" and name == "ratings":
            raise PermissionError("read denied")
        frame = self.spark.read.schema(schema).parquet(str(self._path(uri)))
        if self.fail_at == "snapshot_schema" and name == "movies":
            return frame.withColumn("movie_id", F.col("movie_id").cast("string"))
        if self.fail_at == "snapshot_count" and name == "ratings":
            return frame.limit(1)
        return frame

    def write_report(self, frame, uri: str) -> None:
        self.operations.append(("write_report", uri))
        if self.fail_at == "report_write":
            raise OSError("injected report write error")
        if self.fail_at == "report_missing":
            return
        if self.fail_at == "report_title":
            frame = frame.withColumn("title", F.lit("WRONG TITLE"))
        if self.fail_at == "report_average":
            frame = frame.withColumn("avg_rating", F.lit(0.0).cast("double"))
        if self.fail_at == "report_unrated":
            frame = frame.filter(F.col("rating_count") > 0)
        from movielens_ingest.transforms import write_report
        path = self._path(uri)
        write_report(frame, path)
        if self.fail_at == "report_incomplete":
            (path / "_SUCCESS").unlink(missing_ok=True)

    def read_report(self, uri: str):
        self.operations.append(("read_report", uri))
        if self.fail_at == "report_read":
            raise OSError("injected report read error")
        path = self._path(uri)
        if not (path / "_SUCCESS").is_file():
            raise OSError("canonical report is incomplete")
        parts = sorted(path.glob("part-*.csv"))
        if len(parts) != 1:
            raise OSError("canonical report must contain exactly one CSV part")
        return (
            self.spark.read.schema(REPORT_TEST_SCHEMA)
            .option("header", True).option("nullValue", "")
            .option("mode", "FAILFAST").csv(str(path))
        )

    def copy_report_to_local(self, uri: str, local_dir: Path) -> Path:
        self.operations.append(("export_report", uri))
        local_dir.mkdir(parents=True, exist_ok=False)
        part = sorted(self._path(uri).glob("part-*.csv"))[0]
        target = local_dir / part.name
        shutil.copy2(part, target)
        if self.fail_at == "report_export_mismatch" and local_dir.name == "movies":
            target.write_bytes(target.read_bytes().replace(b'"1","A"', b'"1","WRONG"'))
        if self.fail_at == "report_export_format" and local_dir.name == "movies":
            target.write_bytes(target.read_bytes().replace(b'"1","A"', b'1,"A"'))
        return target


@pytest.fixture(scope="module")
def spark():
    session = pipeline._new_spark_session()
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


@pytest.fixture
def sources_and_config(tmp_path, monkeypatch, spark):
    config = RunConfig(
        "fixture", "hdfs-lifecycle", tmp_path / "outputs", "unused", 3306,
        "unused", "unused", "mysql-secret", mongo_host="unused",
        mongo_database="unused", mongo_user="unused", mongo_password="mongo-secret",
        hdfs_base_uri="hdfs://namenode:9000/bda501",
    )
    movies = spark.createDataFrame([(1, "A"), (2, "B"), (3, "C")], sources.MOVIE_SCHEMA)
    ratings = spark.createDataFrame([(10, 1, 4.0), (11, 1, 5.0), (10, 2, 2.5)], sources.RATING_SCHEMA)
    metadata = {
        "dataset": "fixture", "source_manifest_id": "a" * 64,
        "movies_rows": 3, "ratings_rows": 3, "status": "ready",
    }
    monkeypatch.setattr(pipeline, "read_ready_metadata", lambda _: dict(metadata))
    monkeypatch.setattr(pipeline, "read_movies", lambda *_: movies)
    monkeypatch.setattr(pipeline, "read_ratings", lambda *_: ratings)
    return config, movies, ratings


@pytest.mark.parametrize(
    ("fail_at", "expected_stage"),
    [
        ("namenode", "reserve_hdfs"),
        ("permission", "write_movies_snapshot"),
        ("snapshot_write", "write_ratings_snapshot"),
        ("snapshot_read", "read_ratings_snapshot"),
        ("read_permission", "read_ratings_snapshot"),
        ("snapshot_schema", "validate_snapshots"),
        ("snapshot_count", "validate_snapshots"),
    ],
)
def test_hdfs_failures_record_stage_and_path_without_success_metrics(
    sources_and_config, spark, tmp_path, fail_at, expected_stage
):
    config, _, _ = sources_and_config
    store = LocalSnapshotStore(tmp_path / "hdfs", spark, fail_at=fail_at)

    with pytest.raises(pipeline.PipelineError):
        pipeline.run_pipeline(config, spark=spark, storage=store)

    failure = __import__("json").loads((config.run_dir / "failure.json").read_text())
    state = __import__("json").loads((config.run_dir / "state.json").read_text())
    assert failure["stage"] == expected_stage
    assert failure["path"].startswith(config.hdfs_run_uri)
    assert state["status"] == "failed"
    assert not (config.run_dir / "metrics.json").exists()


def test_existing_hdfs_run_path_is_rejected_without_success_metrics(
    sources_and_config, spark, tmp_path
):
    config, _, _ = sources_and_config
    store = LocalSnapshotStore(tmp_path / "hdfs", spark)
    store.reserved.add(config.hdfs_run_uri)

    with pytest.raises(pipeline.RunAlreadyExistsError):
        pipeline.run_pipeline(config, spark=spark, storage=store)

    assert not (config.run_dir / "metrics.json").exists()
    failure = __import__("json").loads((config.run_dir / "failure.json").read_text())
    assert failure["stage"] == "reserve_hdfs"
    assert failure["path"] == config.hdfs_run_uri


def test_hdfs_report_is_verified_before_exact_local_export(
    sources_and_config, spark, tmp_path
):
    config, _, _ = sources_and_config
    store = LocalSnapshotStore(tmp_path / "hdfs", spark)

    result = pipeline.run_pipeline(config, spark=spark, storage=store)

    report_uri = f"{config.hdfs_run_uri}/report/movies"
    assert result["report_uri"] == report_uri
    operation_names = [name for name, _ in store.operations]
    assert operation_names.index("write_report") < operation_names.index("read_report")
    assert operation_names.index("read_report") < operation_names.index("export_report")
    hdfs_parts = sorted(store._path(report_uri).glob("part-*.csv"))
    local_parts = sorted((config.run_dir / "report/movies").glob("part-*.csv"))
    assert len(hdfs_parts) == len(local_parts) == 1
    assert hdfs_parts[0].read_bytes() == local_parts[0].read_bytes()
    metrics = __import__("json").loads((config.run_dir / "metrics.json").read_text())
    assert metrics["report_uri"] == report_uri
    assert metrics["report_sha256"] == {local_parts[0].name: __import__("hashlib").sha256(local_parts[0].read_bytes()).hexdigest()}
    assert metrics["canonical_report_sha256"] == metrics["report_sha256"]


@pytest.mark.parametrize(
    ("fail_at", "expected_stage"),
    [
        ("report_write", "write_hdfs_report"),
        ("report_missing", "read_hdfs_report"),
        ("report_incomplete", "read_hdfs_report"),
        ("report_read", "read_hdfs_report"),
        ("report_title", "verify_hdfs_report"),
        ("report_average", "verify_hdfs_report"),
        ("report_unrated", "verify_hdfs_report"),
        ("report_export_mismatch", "verify_local_report_export"),
        ("report_export_format", "verify_local_report_export"),
    ],
)
def test_bad_hdfs_or_exported_report_fails_closed_without_success_metrics(
    sources_and_config, spark, tmp_path, fail_at, expected_stage
):
    config, _, _ = sources_and_config
    store = LocalSnapshotStore(tmp_path / "hdfs", spark, fail_at=fail_at)

    with pytest.raises(pipeline.PipelineError):
        pipeline.run_pipeline(config, spark=spark, storage=store)

    failure = __import__("json").loads((config.run_dir / "failure.json").read_text())
    assert failure["stage"] == expected_stage
    if expected_stage == "verify_local_report_export":
        assert failure["path"] == str(config.run_dir / "report/movies")
    else:
        assert failure["path"].startswith(config.hdfs_run_uri)
    assert not (config.run_dir / "metrics.json").exists()


def test_report_failure_does_not_modify_previous_accepted_run(
    sources_and_config, spark, tmp_path
):
    from dataclasses import replace

    config, _, _ = sources_and_config
    store_root = tmp_path / "hdfs"
    accepted = replace(config, run_id="accepted-report")
    pipeline.run_pipeline(accepted, spark=spark, storage=LocalSnapshotStore(store_root, spark))
    accepted_metrics = (accepted.run_dir / "metrics.json").read_bytes()
    accepted_report = sorted((store_root / "bda501/fixture/runs/accepted-report/report/movies").glob("part-*.csv"))[0].read_bytes()

    rejected = replace(config, run_id="rejected-report")
    failing_store = LocalSnapshotStore(store_root, spark, fail_at="report_read")
    with pytest.raises(pipeline.PipelineError):
        pipeline.run_pipeline(rejected, spark=spark, storage=failing_store)

    assert (accepted.run_dir / "metrics.json").read_bytes() == accepted_metrics
    assert sorted((store_root / "bda501/fixture/runs/accepted-report/report/movies").glob("part-*.csv"))[0].read_bytes() == accepted_report
