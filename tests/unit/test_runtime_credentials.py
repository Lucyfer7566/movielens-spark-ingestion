"""The production Spark service must not receive seed-write credentials."""
import os


def test_spark_runtime_exposes_only_read_database_credentials():
    assert os.environ.get("MYSQL_READ_USER")
    assert os.environ.get("MYSQL_READ_PASSWORD")
    assert os.environ.get("MONGO_READ_USER")
    assert os.environ.get("MONGO_READ_PASSWORD")
    assert "MYSQL_SEED_USER" not in os.environ
    assert "MYSQL_SEED_PASSWORD" not in os.environ
    assert "MONGO_SEED_USER" not in os.environ
    assert "MONGO_SEED_PASSWORD" not in os.environ
