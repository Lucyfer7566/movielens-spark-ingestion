from __future__ import annotations

import pytest

from movielens_ingest.config import ConfigurationError, RunConfig, validate_run_id


@pytest.mark.parametrize("run_id", ["a", "0", "Run_01-2", "A" * 64])
def test_accepts_documented_run_id_grammar(run_id: str):
    assert validate_run_id(run_id) == run_id


@pytest.mark.parametrize(
    "run_id",
    ["", ".", "..", "../escape", "a/b", "a\\b", "a.b", "-start", "_start", "A" * 65],
)
def test_rejects_invalid_or_path_traversal_run_ids(run_id: str):
    with pytest.raises(ConfigurationError, match="run ID"):
        validate_run_id(run_id)


def test_loads_read_credentials_without_exposing_them_in_repr(monkeypatch, tmp_path):
    values = {
        "MYSQL_HOST": "mysql", "MYSQL_PORT": "3306", "MYSQL_DATABASE": "bda501",
        "MYSQL_READ_USER": "reader", "MYSQL_READ_PASSWORD": "mysql-secret",
        "MONGO_HOST": "mongo", "MONGO_PORT": "27017", "MONGO_DATABASE": "bda501",
        "MONGO_READ_USER": "reader", "MONGO_READ_PASSWORD": "mongo-secret",
        "HDFS_BASE_URI": "hdfs://namenode:9000/bda501",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)

    config = RunConfig.from_env("fixture", "run-01", output_root=tmp_path)
    assert config.run_dir == tmp_path / "run-01"
    assert config.mysql_user == "reader"
    assert config.mongo_user == "reader"
    assert "mysql-secret" not in repr(config)
    assert "mongo-secret" not in repr(config)


def test_builds_dataset_scoped_hdfs_run_uri(tmp_path):
    values = {
        "MYSQL_HOST": "mysql", "MYSQL_PORT": "3306", "MYSQL_DATABASE": "bda501",
        "MYSQL_READ_USER": "reader", "MYSQL_READ_PASSWORD": "mysql-secret",
        "MONGO_HOST": "mongo", "MONGO_PORT": "27017", "MONGO_DATABASE": "bda501",
        "MONGO_READ_USER": "reader", "MONGO_READ_PASSWORD": "mongo-secret",
        "HDFS_BASE_URI": "hdfs://namenode:9000/bda501",
    }
    fixture = RunConfig.from_env("fixture", "run-01", tmp_path, values)
    movielens = RunConfig.from_env("movielens", "run-01", tmp_path, values)
    assert fixture.hdfs_run_uri == "hdfs://namenode:9000/bda501/fixture/runs/run-01"
    assert movielens.hdfs_run_uri == "hdfs://namenode:9000/bda501/movielens/runs/run-01"


def test_requires_hdfs_base_uri(tmp_path):
    values = {
        "MYSQL_HOST": "mysql", "MYSQL_DATABASE": "bda501", "MYSQL_READ_USER": "reader",
        "MYSQL_READ_PASSWORD": "secret", "MONGO_HOST": "mongo", "MONGO_DATABASE": "bda501",
        "MONGO_READ_USER": "reader", "MONGO_READ_PASSWORD": "secret",
    }
    with pytest.raises(ConfigurationError, match="HDFS_BASE_URI") as exc_info:
        RunConfig.from_env("fixture", "run-01", tmp_path, values)
    assert "secret" not in str(exc_info.value)
    assert "token=x" not in str(exc_info.value)


@pytest.mark.parametrize("uri", [
    "file:///tmp/bda501", "hdfs:///bda501", "hdfs://user:secret@namenode:9000/bda501",
    "hdfs://namenode:9000/bda501/../outside", "hdfs://namenode:9000/bda501?token=x",
])
def test_rejects_unsafe_or_non_hdfs_base_uri(uri, tmp_path):
    values = {
        "MYSQL_HOST": "mysql", "MYSQL_DATABASE": "bda501", "MYSQL_READ_USER": "reader",
        "MYSQL_READ_PASSWORD": "secret", "MONGO_HOST": "mongo", "MONGO_DATABASE": "bda501",
        "MONGO_READ_USER": "reader", "MONGO_READ_PASSWORD": "secret", "HDFS_BASE_URI": uri,
    }
    with pytest.raises(ConfigurationError, match="HDFS_BASE_URI") as exc_info:
        RunConfig.from_env("fixture", "run-01", tmp_path, values)
    assert "secret" not in str(exc_info.value)
    assert "token=x" not in str(exc_info.value)
