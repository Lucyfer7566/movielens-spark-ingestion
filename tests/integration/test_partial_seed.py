"""Fault-injection test; run only against a disposable Compose namespace."""
from __future__ import annotations

import os
from pathlib import Path

import mysql.connector as mysql_connector
import pytest
from pymongo import MongoClient

from movielens_ingest.seed import SeedError, load_ready_metadata, seed_dataset

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_PARTIAL_SEED_TEST") != "1",
    reason="requires a fresh disposable DB namespace and deliberate MongoDB constraint failure",
)
FIXTURES = Path(__file__).parents[1] / "fixtures"
SOURCE_ID = "b" * 64


def test_partial_mongo_batch_leaves_no_shared_ready_marker():
    mysql = mysql_connector.connect(
        host=os.environ["MYSQL_HOST"], port=int(os.environ["MYSQL_PORT"]),
        database=os.environ["MYSQL_DATABASE"], user=os.environ["MYSQL_SEED_USER"],
        password=os.environ["MYSQL_SEED_PASSWORD"], connection_timeout=10,
    )
    client = MongoClient(
        host=os.environ["MONGO_HOST"], port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_SEED_USER"], password=os.environ["MONGO_SEED_PASSWORD"],
        authSource=os.environ["MONGO_DATABASE"], serverSelectionTimeoutMS=10000,
    )
    database = client[os.environ["MONGO_DATABASE"]]
    try:
        assert database["ratings"].count_documents({}) == 0
        database["ratings"].create_index([("user_id", 1)], unique=True, name="inject_duplicate_user_failure")

        with pytest.raises(SeedError, match="seed operation failed"):
            seed_dataset(FIXTURES / "movies.csv", FIXTURES / "ratings.csv", SOURCE_ID, "fixture")

        # Ordered insert_many inserted earlier rows before the deliberate duplicate failed.
        assert database["ratings"].count_documents({}) == 2
        pending = database["seed_metadata"].find_one({"_id": "active"})
        assert pending["status"] == "pending"
        cursor = mysql.cursor()
        cursor.execute("SELECT COUNT(*) FROM movies")
        assert cursor.fetchone()[0] == 0
        cursor.execute("SELECT COUNT(*) FROM seed_metadata")
        assert cursor.fetchone()[0] == 0
        cursor.close()
        with pytest.raises(SeedError):
            load_ready_metadata(mysql, database)
    finally:
        mysql.close()
        client.close()
