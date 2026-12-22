from __future__ import annotations

import csv
import json
import os
from pathlib import Path
from uuid import uuid4

import pytest
from pymongo import MongoClient
from pyspark.sql import SparkSession

from movielens_ingest.config import RunConfig
from movielens_ingest.pipeline import PipelineError, RunAlreadyExistsError, run_pipeline
from movielens_ingest.storage import HdfsStorage
from movielens_ingest.transforms import REPORT_SCHEMA
from movielens_ingest.verifier import verify_run

FIXTURES = Path(__file__).parents[1] / "fixtures"


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("BDA501IngestIntegration")
               .config("spark.ui.enabled", "false")
               .config("spark.driver.extraClassPath", "/opt/jars/*")
               .config("spark.executor.extraClassPath", "/opt/jars/*")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield session
    session.stop()


def test_reads_db_sources_and_reopens_exact_fixture_snapshots(spark, tmp_path):
    assert not Path("/workspace/data/raw").exists(), "Spark job must not mount raw CSVs"
    config = RunConfig.from_env("fixture", f"snapshot-fixture-{uuid4().hex}", output_root=tmp_path)
    result = run_pipeline(config, spark=spark)

    assert result["status"] == "success"
    assert result["movies_rows"] == 3
    assert result["ratings_rows"] == 3
    assert result["snapshots"]["movies"] == f"{config.hdfs_run_uri}/raw/movies"
    assert result["snapshots"]["ratings"] == f"{config.hdfs_run_uri}/raw/ratings"
    report_uri = f"{config.hdfs_run_uri}/report/movies"
    assert result["report_uri"] == report_uri
    assert not (config.run_dir / "raw").exists(), "raw snapshots must remain canonical on HDFS"
    movies_snapshot = spark.read.parquet(result["snapshots"]["movies"])
    ratings_snapshot = spark.read.parquet(result["snapshots"]["ratings"])
    actual_movies = sorted((row.movie_id, row.title) for row in movies_snapshot.collect())
    actual_ratings = sorted((row.user_id, row.movie_id, row.rating) for row in ratings_snapshot.collect())
    with (FIXTURES / "movies.csv").open(encoding="utf-8", newline="") as handle:
        expected_movies = sorted((int(row["movieId"]), row["title"]) for row in csv.DictReader(handle))
    with (FIXTURES / "ratings.csv").open(encoding="utf-8", newline="") as handle:
        expected_ratings = sorted(
            (int(row["userId"]), int(row["movieId"]), float(row["rating"]))
            for row in csv.DictReader(handle)
        )
    assert actual_movies == expected_movies
    assert actual_ratings == expected_ratings
    hadoop_conf = spark._jsc.hadoopConfiguration()
    for snapshot_uri in result["snapshots"].values():
        snapshot_path = spark._jvm.org.apache.hadoop.fs.Path(snapshot_uri)
        filesystem = snapshot_path.getFileSystem(hadoop_conf)
        parquet_files = [
            entry for entry in filesystem.listStatus(snapshot_path)
            if entry.isFile() and entry.getPath().getName().endswith(".parquet")
        ]
        assert parquet_files
        assert {int(entry.getReplication()) for entry in parquet_files} == {1}

    canonical_report = HdfsStorage(spark).read_report(report_uri)
    assert [(field.name, field.dataType) for field in canonical_report.schema] == [
        (field.name, field.dataType) for field in REPORT_SCHEMA
    ]
    canonical_rows = canonical_report.collect()
    assert len(canonical_rows) == 3
    assert sum(row.rating_count for row in canonical_rows) == 3
    assert sum(row.rating_count == 0 and row.avg_rating is None for row in canonical_rows) == 1
    exported_parts = sorted((config.run_dir / "report/movies").glob("part-*.csv"))
    assert len(exported_parts) == 1
    canonical_copy = HdfsStorage(spark).copy_report_to_local(
        report_uri, tmp_path / "canonical-report-copy"
    )
    assert canonical_copy.read_bytes() == exported_parts[0].read_bytes()

    verification = verify_run(config, FIXTURES / "movies.csv", FIXTURES / "ratings.csv")
    assert verification["status"] == "passed"
    assert verification["canonical_report_uri"] == report_uri
    assert verification["checked_movies"] == 3
    assert verification["total_ratings"] == 3
    assert verification["unrated_movies"] == 1
    assert verification["canonical_report_sha256"] == verification["report_sha256"]

    state = json.loads((config.run_dir / "state.json").read_text(encoding="utf-8"))
    assert state["status"] == "success"
    assert state["source_manifest_id"] == result["source_manifest_id"]
    assert json.loads((config.run_dir / "metrics.json").read_text())["status"] == "success"

    with pytest.raises(RunAlreadyExistsError):
        run_pipeline(config, spark=spark)
    after_repeat = json.loads((config.run_dir / "state.json").read_text(encoding="utf-8"))
    assert after_repeat == state

    saved_metrics = (config.run_dir / "metrics.json").read_bytes()
    duplicate_hdfs_config = RunConfig.from_env(
        "fixture", config.run_id, output_root=tmp_path / "hdfs-duplicate-retry"
    )
    with pytest.raises(RunAlreadyExistsError):
        run_pipeline(duplicate_hdfs_config, spark=spark)
    duplicate_failure = json.loads(
        (duplicate_hdfs_config.run_dir / "failure.json").read_text(encoding="utf-8")
    )
    assert duplicate_failure["stage"] == "reserve_hdfs"
    assert duplicate_failure["path"] == config.hdfs_run_uri
    assert not (duplicate_hdfs_config.run_dir / "metrics.json").exists()
    assert (config.run_dir / "metrics.json").read_bytes() == saved_metrics
    assert spark.read.parquet(result["snapshots"]["movies"]).count() == 3


def test_mismatched_source_markers_fail_the_run_and_restore_test_state(spark, tmp_path):
    client = MongoClient(
        host=os.environ["MONGO_HOST"], port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_SEED_USER"], password=os.environ["MONGO_SEED_PASSWORD"],
        authSource=os.environ["MONGO_DATABASE"], serverSelectionTimeoutMS=10000,
    )
    metadata = client[os.environ["MONGO_DATABASE"]]["seed_metadata"]
    original = metadata.find_one({"_id": "active"})
    original_id = original["source_manifest_id"]
    config = RunConfig.from_env("fixture", f"metadata-mismatch-{uuid4().hex}", output_root=tmp_path)
    try:
        metadata.update_one({"_id": "active"}, {"$set": {"source_manifest_id": "f" * 64}})
        with pytest.raises(PipelineError):
            run_pipeline(config, spark=spark)
        state = json.loads((config.run_dir / "state.json").read_text(encoding="utf-8"))
        failure = json.loads((config.run_dir / "failure.json").read_text(encoding="utf-8"))
        assert state["status"] == "failed"
        assert "metadata" in failure["message"].lower()
        assert not (config.run_dir / "raw").exists()
        assert os.environ["MONGO_SEED_PASSWORD"] not in json.dumps(failure)
    finally:
        metadata.update_one({"_id": "active"}, {"$set": {"source_manifest_id": original_id}})
        client.close()
