from __future__ import annotations

import csv
import json
import os
from pathlib import Path

import pytest
from pymongo import MongoClient
from pyspark.sql import SparkSession

from movielens_ingest.config import RunConfig
from movielens_ingest.pipeline import PipelineError, RunAlreadyExistsError, run_pipeline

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
    config = RunConfig.from_env("fixture", "snapshot-fixture", output_root=tmp_path)
    result = run_pipeline(config, spark=spark)

    assert result["status"] == "success"
    assert result["movies_rows"] == 3
    assert result["ratings_rows"] == 3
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
    state = json.loads((config.run_dir / "state.json").read_text(encoding="utf-8"))
    assert state["status"] == "success"
    assert state["source_manifest_id"] == result["source_manifest_id"]
    assert json.loads((config.run_dir / "metrics.json").read_text())["status"] == "success"

    with pytest.raises(RunAlreadyExistsError):
        run_pipeline(config, spark=spark)
    after_repeat = json.loads((config.run_dir / "state.json").read_text(encoding="utf-8"))
    assert after_repeat == state


def test_mismatched_source_markers_fail_the_run_and_restore_test_state(spark, tmp_path):
    client = MongoClient(
        host=os.environ["MONGO_HOST"], port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_SEED_USER"], password=os.environ["MONGO_SEED_PASSWORD"],
        authSource=os.environ["MONGO_DATABASE"], serverSelectionTimeoutMS=10000,
    )
    metadata = client[os.environ["MONGO_DATABASE"]]["seed_metadata"]
    original = metadata.find_one({"_id": "active"})
    original_id = original["source_manifest_id"]
    config = RunConfig.from_env("fixture", "metadata-mismatch", output_root=tmp_path)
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
