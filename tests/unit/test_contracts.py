from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from movielens_ingest.contracts import SourceContractError, validate_sources

MOVIE_SCHEMA = StructType([
    StructField("movie_id", IntegerType(), True),
    StructField("title", StringType(), True),
])
RATING_SCHEMA = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("movie_id", IntegerType(), True),
    StructField("rating", DoubleType(), True),
])


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("BDA501ContractsTest")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield session
    session.stop()


def movies(spark, rows):
    return spark.createDataFrame(rows, MOVIE_SCHEMA)


def ratings(spark, rows):
    return spark.createDataFrame(rows, RATING_SCHEMA)


def test_accepts_valid_sources_and_reports_contract_counts(spark):
    result = validate_sources(
        movies(spark, [(1, "Amélie, le Fabuleux Destin"), (2, "B")]),
        ratings(spark, [(10, 1, 4.5), (11, 1, 5.0)]),
    )
    assert result == {
        "movies_rows": 2,
        "ratings_rows": 2,
        "distinct_users": 2,
        "unrated_movies": 1,
    }


def test_rejects_empty_movie_catalog_but_allows_empty_ratings(spark):
    with pytest.raises(SourceContractError, match="movie catalog is empty"):
        validate_sources(movies(spark, []), ratings(spark, []))
    result = validate_sources(movies(spark, [(1, "A")]), ratings(spark, []))
    assert result["movies_rows"] == 1
    assert result["ratings_rows"] == 0


def test_rejects_duplicate_movie_ids(spark):
    with pytest.raises(SourceContractError, match="duplicate movie"):
        validate_sources(movies(spark, [(1, "A"), (1, "B")]), ratings(spark, []))


def test_rejects_duplicate_user_movie_pairs(spark):
    with pytest.raises(SourceContractError, match="duplicate rating"):
        validate_sources(movies(spark, [(1, "A")]), ratings(spark, [(10, 1, 4.0), (10, 1, 5.0)]))


def test_rejects_null_values_created_by_source_cast(spark):
    with pytest.raises(SourceContractError, match="null field"):
        validate_sources(movies(spark, [(None, "A")]), ratings(spark, []))


def test_rejects_orphan_ratings_and_invalid_rating_values(spark):
    with pytest.raises(SourceContractError, match="orphan"):
        validate_sources(movies(spark, [(1, "A")]), ratings(spark, [(10, 2, 4.0)]))
    with pytest.raises(SourceContractError, match="rating values"):
        validate_sources(movies(spark, [(1, "A")]), ratings(spark, [(10, 1, 5.5)]))


def test_rejects_source_counts_that_disagree_with_ready_metadata(spark):
    with pytest.raises(SourceContractError, match="metadata row count"):
        validate_sources(
            movies(spark, [(1, "A")]), ratings(spark, []),
            expected_movies=2, expected_ratings=0,
        )
