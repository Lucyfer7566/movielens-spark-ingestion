"""Integration tests for safe dual-database seeding."""
from __future__ import annotations

import csv
import os
from pathlib import Path

import mysql.connector as mysql_connector
import pytest
from pymongo import MongoClient

from movielens_ingest.seed import SeedError, load_ready_metadata, seed_dataset, source_id_for_files

FIXTURES = Path(__file__).parents[1] / "fixtures"
SOURCE_ID = source_id_for_files(FIXTURES / "movies.csv", FIXTURES / "ratings.csv")


def connect_seed_databases():
    mysql = mysql_connector.connect(
        host=os.environ["MYSQL_HOST"], port=int(os.environ["MYSQL_PORT"]),
        database=os.environ["MYSQL_DATABASE"], user=os.environ["MYSQL_SEED_USER"],
        password=os.environ["MYSQL_SEED_PASSWORD"], connection_timeout=10,
    )
    mongo_client = MongoClient(
        host=os.environ["MONGO_HOST"], port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_SEED_USER"], password=os.environ["MONGO_SEED_PASSWORD"],
        authSource=os.environ["MONGO_DATABASE"], serverSelectionTimeoutMS=10000,
    )
    database = mongo_client[os.environ["MONGO_DATABASE"]]
    database.command("ping")
    return mysql, mongo_client, database


def database_state(mysql, database):
    cursor = mysql.cursor()
    state = {}
    for table in ("movies", "seed_metadata"):
        cursor.execute("SHOW TABLES LIKE %s", (table,))
        exists = cursor.fetchone() is not None
        state[f"mysql_{table}"] = 0
        if exists:
            cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
            state[f"mysql_{table}"] = cursor.fetchone()[0]
    for collection in ("ratings", "seed_metadata"):
        state[f"mongo_{collection}"] = database[collection].count_documents({})
    cursor.close()
    return state


def test_invalid_file_is_rejected_before_either_database_changes(tmp_path: Path):
    mysql, client, database = connect_seed_databases()
    try:
        before = database_state(mysql, database)
        bad_movies = tmp_path / "movies-invalid.csv"
        with bad_movies.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["movieId", "title"])
            writer.writerow(["1.5", "Invalid ID"])
        with pytest.raises(SeedError, match="positive integer"):
            seed_dataset(bad_movies, FIXTURES / "ratings.csv", SOURCE_ID, "fixture")
        assert database_state(mysql, database) == before
    finally:
        mysql.close()
        client.close()


def test_seed_fixture_writes_all_values_and_matching_ready_markers():
    mysql, client, database = connect_seed_databases()
    try:
        try:
            result = seed_dataset(FIXTURES / "movies.csv", FIXTURES / "ratings.csv", SOURCE_ID, "fixture")
            assert result["movies_rows"] == 3
            assert result["ratings_rows"] == 3
        except SeedError:
            # A rerun may find this fixture already seeded; only accept the exact ready source.
            metadata = load_ready_metadata(mysql, database)
            assert metadata["source_manifest_id"] == SOURCE_ID
            assert metadata["dataset"] == "fixture"

        metadata = load_ready_metadata(mysql, database)
        assert metadata == {
            "dataset": "fixture",
            "source_manifest_id": SOURCE_ID,
            "movies_rows": 3,
            "ratings_rows": 3,
            "status": "ready",
        }
        cursor = mysql.cursor()
        cursor.execute("SELECT movie_id,title FROM movies ORDER BY movie_id")
        with (FIXTURES / "movies.csv").open(encoding="utf-8", newline="") as handle:
            expected_movies = sorted((int(row["movieId"]), row["title"]) for row in csv.DictReader(handle))
        assert cursor.fetchall() == expected_movies
        cursor.close()

        with (FIXTURES / "ratings.csv").open(encoding="utf-8", newline="") as handle:
            expected_ratings = sorted(
                (int(row["userId"]), int(row["movieId"]), float(row["rating"]))
                for row in csv.DictReader(handle)
            )
        actual_ratings = list(database["ratings"].find({}, {"_id": 0, "user_id": 1, "movie_id": 1, "rating": 1}).sort([("user_id", 1), ("movie_id", 1)]))
        assert [(row["user_id"], row["movie_id"], row["rating"]) for row in actual_ratings] == expected_ratings
    finally:
        mysql.close()
        client.close()


def test_second_seed_is_refused_without_changing_existing_rows():
    mysql, client, database = connect_seed_databases()
    try:
        before = database_state(mysql, database)
        assert before["mysql_movies"] == 3
        assert before["mongo_ratings"] == 3
        with pytest.raises(SeedError, match="non-empty"):
            seed_dataset(FIXTURES / "movies.csv", FIXTURES / "ratings.csv", SOURCE_ID, "fixture")
        assert database_state(mysql, database) == before
    finally:
        mysql.close()
        client.close()
