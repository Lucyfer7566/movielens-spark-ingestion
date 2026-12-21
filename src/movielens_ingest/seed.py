"""Validated, one-time seed operations for the project databases."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Iterable

import mysql.connector
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from movielens_ingest.profile_data import DataValidationError, profile_csvs, _rows, MOVIE_HEADERS, RATING_HEADERS


class SeedError(RuntimeError):
    """A source is invalid, unsafe to seed, or failed verification."""


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SeedError(f"required environment variable {name} is not set")
    return value


def _connect_mysql():
    return mysql.connector.connect(
        host=_env("MYSQL_HOST"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        database=_env("MYSQL_DATABASE"),
        user=_env("MYSQL_SEED_USER"),
        password=_env("MYSQL_SEED_PASSWORD"),
        connection_timeout=15,
    )


def _connect_mongo():
    client = MongoClient(
        host=_env("MONGO_HOST"),
        port=int(os.environ.get("MONGO_PORT", "27017")),
        username=_env("MONGO_SEED_USER"),
        password=_env("MONGO_SEED_PASSWORD"),
        authSource=_env("MONGO_DATABASE"),
        serverSelectionTimeoutMS=15000,
    )
    database = client[_env("MONGO_DATABASE")]
    database.command("ping")
    return client, database


def _table_count_if_present(connection, table: str) -> int:
    cursor = connection.cursor()
    cursor.execute("SHOW TABLES LIKE %s", (table,))
    exists = cursor.fetchone() is not None
    if exists:
        cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
        count = int(cursor.fetchone()[0])
    else:
        count = 0
    cursor.close()
    return count


def _assert_targets_empty(mysql_connection, mongo_database) -> None:
    counts = {
        "MySQL movies": _table_count_if_present(mysql_connection, "movies"),
        "MySQL seed metadata": _table_count_if_present(mysql_connection, "seed_metadata"),
        "MongoDB ratings": mongo_database["ratings"].count_documents({}),
        "MongoDB seed metadata": mongo_database["seed_metadata"].count_documents({}),
    }
    occupied = [f"{name}={count}" for name, count in counts.items() if count]
    if occupied:
        raise SeedError("refusing to seed non-empty source(s): " + ", ".join(occupied))


def _iter_movies(path: Path) -> Iterable[tuple[int, str]]:
    for _, row in _rows(path, MOVIE_HEADERS):
        yield int(row["movieId"]), row["title"]


def _iter_ratings(path: Path) -> Iterable[tuple[int, int, float]]:
    for _, row in _rows(path, RATING_HEADERS):
        yield int(row["userId"]), int(row["movieId"]), float(row["rating"])


def _batches(rows: Iterable, size: int):
    iterator = iter(rows)
    while batch := list(islice(iterator, size)):
        yield batch


def _create_targets(mysql_connection, mongo_database) -> None:
    cursor = mysql_connection.cursor()
    cursor.execute(
        "CREATE TABLE IF NOT EXISTS movies ("
        "movie_id INT NOT NULL PRIMARY KEY, title VARCHAR(512) NOT NULL"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
    )
    cursor.execute(
        "CREATE TABLE IF NOT EXISTS seed_metadata ("
        "record_key VARCHAR(16) NOT NULL PRIMARY KEY, dataset VARCHAR(32) NOT NULL, "
        "source_manifest_id CHAR(64) NOT NULL, movies_rows BIGINT NOT NULL, "
        "ratings_rows BIGINT NOT NULL, status VARCHAR(16) NOT NULL, "
        "updated_at VARCHAR(40) NOT NULL"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
    )
    cursor.close()
    mongo_database["ratings"].create_index(
        [("user_id", 1), ("movie_id", 1)], unique=True, name="uq_user_movie"
    )


def _load_rows(mysql_connection, mongo_database, movies_path: Path, ratings_path: Path) -> None:
    cursor = mysql_connection.cursor()
    for batch in _batches(_iter_movies(movies_path), 1000):
        cursor.executemany("INSERT INTO movies (movie_id,title) VALUES (%s,%s)", batch)
    cursor.close()

    ratings = mongo_database["ratings"]
    for batch in _batches(_iter_ratings(ratings_path), 5000):
        ratings.insert_many(
            [{"user_id": user_id, "movie_id": movie_id, "rating": rating}
             for user_id, movie_id, rating in batch],
            ordered=True,
        )


def _verify_all_rows(mysql_connection, mongo_database, movies_path: Path, ratings_path: Path) -> None:
    expected_movies = sorted(_iter_movies(movies_path))
    cursor = mysql_connection.cursor()
    cursor.execute("SELECT movie_id,title FROM movies ORDER BY movie_id")
    actual_movies = cursor.fetchall()
    cursor.close()
    if actual_movies != expected_movies:
        raise SeedError("MySQL movie rows differ from the validated CSV")

    expected_ratings = sorted(_iter_ratings(ratings_path))
    actual_cursor = mongo_database["ratings"].find(
        {}, {"_id": 0, "user_id": 1, "movie_id": 1, "rating": 1}
    ).sort([("user_id", 1), ("movie_id", 1)])
    actual_ratings = [
        (row["user_id"], row["movie_id"], row["rating"]) for row in actual_cursor
    ]
    if actual_ratings != expected_ratings:
        raise SeedError("MongoDB rating rows differ from the validated CSV")


def load_ready_metadata(mysql_connection, mongo_database) -> dict:
    """Return shared ready metadata, rejecting absent, pending, or mismatched markers."""
    cursor = mysql_connection.cursor()
    if _table_count_if_present(mysql_connection, "seed_metadata") != 1:
        cursor.close()
        raise SeedError("MySQL seed metadata must contain exactly one record")
    cursor.execute(
        "SELECT dataset,source_manifest_id,movies_rows,ratings_rows,status "
        "FROM seed_metadata WHERE record_key='active'"
    )
    mysql_row = cursor.fetchone()
    cursor.close()
    if mongo_database["seed_metadata"].count_documents({}) != 1:
        raise SeedError("MongoDB seed metadata must contain exactly one record")
    mongo_row = mongo_database["seed_metadata"].find_one({"_id": "active"})
    if not mysql_row or not mongo_row:
        raise SeedError("seed metadata is absent from one or both databases")
    mysql_data = {
        "dataset": mysql_row[0],
        "source_manifest_id": mysql_row[1],
        "movies_rows": mysql_row[2],
        "ratings_rows": mysql_row[3],
        "status": mysql_row[4],
    }
    mongo_data = {key: mongo_row.get(key) for key in mysql_data}
    # Validate each database independently: Python equality aliases bool/float/int.
    for data in (mysql_data, mongo_data):
        if data["dataset"] not in ("fixture", "movielens"):
            raise SeedError("seed metadata has an unsupported dataset")
        source_id = data["source_manifest_id"]
        if not isinstance(source_id, str) or not re.fullmatch(r"[0-9a-f]{64}", source_id):
            raise SeedError("seed metadata has an invalid source manifest ID")
        for field, minimum in (("movies_rows", 1), ("ratings_rows", 0)):
            if type(data[field]) is not int or data[field] < minimum:
                raise SeedError("seed metadata has invalid row counts")
        if data["status"] != "ready":
            raise SeedError("seed metadata is not ready in both databases")
    if mysql_data != mongo_data:
        raise SeedError("MySQL and MongoDB seed metadata do not match")
    if mysql_data["status"] != "ready":
        raise SeedError("seed metadata is not ready in both databases")
    return mysql_data


def seed_dataset(movies_path: Path, ratings_path: Path, source_manifest_id: str, dataset: str) -> dict:
    """Validate, seed once, compare every row, then publish matching readiness markers."""
    movies_path, ratings_path = Path(movies_path), Path(ratings_path)
    if dataset not in {"fixture", "movielens"}:
        raise SeedError("dataset must be 'fixture' or 'movielens'")
    if not re.fullmatch(r"[0-9a-f]{64}", source_manifest_id):
        raise SeedError("source manifest ID must be a lowercase SHA-256 hex digest")
    try:
        profile = profile_csvs(movies_path, ratings_path)
    except (DataValidationError, OSError, csv.Error) as exc:
        raise SeedError(str(exc)) from exc

    mysql_connection = None
    mongo_client = None
    try:
        mysql_connection = _connect_mysql()
        mongo_client, mongo_database = _connect_mongo()
        _assert_targets_empty(mysql_connection, mongo_database)
        _create_targets(mysql_connection, mongo_database)

        updated_at = datetime.now(timezone.utc).isoformat()
        metadata = {
            "dataset": dataset,
            "source_manifest_id": source_manifest_id,
            "movies_rows": int(profile["movies_rows"]),
            "ratings_rows": int(profile["ratings_rows"]),
            "status": "pending",
        }
        mongo_database["seed_metadata"].insert_one({"_id": "active", **metadata, "updated_at": updated_at})
        cursor = mysql_connection.cursor()
        cursor.execute(
            "INSERT INTO seed_metadata "
            "(record_key,dataset,source_manifest_id,movies_rows,ratings_rows,status,updated_at) "
            "VALUES ('active',%s,%s,%s,%s,'pending',%s)",
            (dataset, source_manifest_id, metadata["movies_rows"], metadata["ratings_rows"], updated_at),
        )
        cursor.close()

        _load_rows(mysql_connection, mongo_database, movies_path, ratings_path)
        cursor = mysql_connection.cursor()
        cursor.execute("SELECT COUNT(*) FROM movies")
        movies_count = int(cursor.fetchone()[0])
        cursor.close()
        ratings_count = mongo_database["ratings"].count_documents({})
        if (movies_count, ratings_count) != (metadata["movies_rows"], metadata["ratings_rows"]):
            raise SeedError("seeded row counts do not match the validated source profile")
        _verify_all_rows(mysql_connection, mongo_database, movies_path, ratings_path)

        mongo_result = mongo_database["seed_metadata"].update_one(
            {"_id": "active", "status": "pending"}, {"$set": {"status": "ready", "updated_at": updated_at}}
        )
        if mongo_result.modified_count != 1:
            raise SeedError("could not mark MongoDB source ready")
        cursor = mysql_connection.cursor()
        cursor.execute(
            "UPDATE seed_metadata SET status='ready',updated_at=%s "
            "WHERE record_key='active' AND status='pending'", (updated_at,)
        )
        if cursor.rowcount != 1:
            raise SeedError("could not mark MySQL source ready")
        cursor.close()
        mysql_connection.commit()

        ready = load_ready_metadata(mysql_connection, mongo_database)
        if ready != {**metadata, "status": "ready"}:
            raise SeedError("ready metadata differs from the source profile")
        return ready
    except SeedError:
        if mysql_connection is not None:
            mysql_connection.rollback()
        raise
    except Exception as exc:
        if mysql_connection is not None:
            mysql_connection.rollback()
        # Avoid including connector details that can contain deployment-specific values.
        raise SeedError(f"seed operation failed ({type(exc).__name__})") from exc
    finally:
        if mysql_connection is not None:
            mysql_connection.close()
        if mongo_client is not None:
            mongo_client.close()


def source_id_for_files(movies_path: Path, ratings_path: Path) -> str:
    digest = hashlib.sha256()
    for name, path in (("movies.csv", movies_path), ("ratings.csv", ratings_path)):
        digest.update(name.encode("ascii") + b"\0")
        with Path(path).open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    return digest.hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _paths_for_dataset(root: Path, dataset: str) -> tuple[Path, Path, str]:
    if dataset == "fixture":
        movies, ratings = root / "tests/fixtures/movies.csv", root / "tests/fixtures/ratings.csv"
        return movies, ratings, source_id_for_files(movies, ratings)
    manifest_path = root / "data/manifests/source.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    movies, ratings = root / "data/raw/movies.csv", root / "data/raw/ratings.csv"
    expected_files = manifest.get("files", {})
    for name, path in (("movies.csv", movies), ("ratings.csv", ratings)):
        expected = expected_files.get(name, {}).get("sha256")
        if not expected or _sha256_file(path) != expected:
            raise SeedError(f"{name} checksum does not match the source manifest")
    source_id = manifest.get("archive_sha256")
    if not isinstance(source_id, str) or not re.fullmatch(r"[0-9a-f]{64}", source_id):
        raise SeedError("source manifest does not contain a valid archive SHA-256")
    return movies, ratings, source_id


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed MySQL movies and MongoDB ratings safely")
    parser.add_argument("--dataset", choices=("fixture", "movielens"), required=True)
    parser.add_argument("--project-root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        movies, ratings, source_id = _paths_for_dataset(args.project_root, args.dataset)
        print(json.dumps(seed_dataset(movies, ratings, source_id, args.dataset), indent=2, sort_keys=True))
        return 0
    except (SeedError, OSError, json.JSONDecodeError) as exc:
        print(f"seed failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
