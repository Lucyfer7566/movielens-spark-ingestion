"""Read-only adapters for the MySQL and MongoDB source databases."""
from __future__ import annotations

from urllib.parse import quote_plus

import mysql.connector
from pymongo import MongoClient
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from movielens_ingest.config import RunConfig
from movielens_ingest.seed import SeedError, load_ready_metadata

MOVIE_SCHEMA = StructType([
    StructField("movie_id", IntegerType(), True),
    StructField("title", StringType(), True),
])
RATING_SCHEMA = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("movie_id", IntegerType(), True),
    StructField("rating", DoubleType(), True),
])


class SourceReadError(RuntimeError):
    """A read-only database source is unavailable or not ready."""


def read_ready_metadata(config: RunConfig) -> dict:
    """Read both readiness markers using the read-only DB accounts."""
    mysql_connection = None
    mongo_client = None
    try:
        mysql_connection = mysql.connector.connect(
            host=config.mysql_host,
            port=config.mysql_port,
            database=config.mysql_database,
            user=config.mysql_user,
            password=config.mysql_password,
            connection_timeout=15,
        )
        mongo_client = MongoClient(
            host=config.mongo_host,
            port=config.mongo_port,
            username=config.mongo_user,
            password=config.mongo_password,
            authSource=config.mongo_database,
            serverSelectionTimeoutMS=15000,
        )
        mongo_database = mongo_client[config.mongo_database]
        mongo_database.command("ping")
        metadata = load_ready_metadata(mysql_connection, mongo_database)
        if metadata["dataset"] != config.dataset:
            raise SourceReadError(
                f"ready dataset is {metadata['dataset']!r}, requested {config.dataset!r}"
            )
        return metadata
    except SourceReadError:
        raise
    except SeedError as exc:
        raise SourceReadError(str(exc)) from exc
    except Exception as exc:
        # Never propagate connector exception text; it can include connection details.
        raise SourceReadError(f"source metadata read failed ({type(exc).__name__})") from exc
    finally:
        if mysql_connection is not None:
            mysql_connection.close()
        if mongo_client is not None:
            mongo_client.close()


def read_movies(spark: SparkSession, config: RunConfig) -> DataFrame:
    jdbc_url = f"jdbc:mysql://{config.mysql_host}:{config.mysql_port}/{config.mysql_database}?useSSL=false&allowPublicKeyRetrieval=true"
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "movies")
        .option("user", config.mysql_user)
        .option("password", config.mysql_password)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("customSchema", "movie_id INT, title STRING")
        .load()
    )


def read_ratings(spark: SparkSession, config: RunConfig) -> DataFrame:
    username, password = quote_plus(config.mongo_user), quote_plus(config.mongo_password)
    database = quote_plus(config.mongo_database)
    uri = (
        f"mongodb://{username}:{password}@{config.mongo_host}:{config.mongo_port}/"
        f"{database}?authSource={database}"
    )
    return (
        spark.read.format("mongodb")
        .option("connection.uri", uri)
        .option("database", config.mongo_database)
        .option("collection", "ratings")
        .option("mode", "PERMISSIVE")
        .schema(RATING_SCHEMA)
        .load()
    )
