"""Spark DataFrame source-contract checks shared by live and persisted data."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType


class SourceContractError(ValueError):
    """A source snapshot violates the expected schema or relational contract."""


_EXPECTED_TYPES = {
    "movie_id": IntegerType,
    "title": StringType,
    "user_id": IntegerType,
    "rating": DoubleType,
}


def _require_columns(frame: DataFrame, expected: tuple[str, ...], label: str) -> None:
    if tuple(frame.columns) != expected:
        raise SourceContractError(f"{label} schema columns must be {expected}")
    for field in frame.schema.fields:
        expected_type = _EXPECTED_TYPES[field.name]
        if not isinstance(field.dataType, expected_type):
            raise SourceContractError(
                f"{label}.{field.name} must use {expected_type.__name__}, got {field.dataType.simpleString()}"
            )


def _duplicate_groups(frame: DataFrame, keys: list[str]) -> int:
    return frame.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()


def validate_sources(
    movies: DataFrame,
    ratings: DataFrame,
    *,
    expected_movies: int | None = None,
    expected_ratings: int | None = None,
) -> dict[str, int]:
    """Fail on null/cast loss, duplicates, orphan keys, or invalid values."""
    _require_columns(movies, ("movie_id", "title"), "movies")
    _require_columns(ratings, ("user_id", "movie_id", "rating"), "ratings")

    movie_nulls = movies.filter(F.col("movie_id").isNull() | F.col("title").isNull()).count()
    if movie_nulls:
        raise SourceContractError(f"movies contains {movie_nulls} null field row(s)")
    rating_nulls = ratings.filter(
        F.col("user_id").isNull() | F.col("movie_id").isNull() | F.col("rating").isNull()
    ).count()
    if rating_nulls:
        raise SourceContractError(f"ratings contains {rating_nulls} null field row(s)")
    empty_titles = movies.filter(F.length(F.trim(F.col("title"))) == 0).limit(1).count()
    if empty_titles:
        raise SourceContractError("movies contains an empty title")
    invalid_ids = movies.filter(F.col("movie_id") <= 0).limit(1).count() + ratings.filter(
        (F.col("user_id") <= 0) | (F.col("movie_id") <= 0)
    ).limit(1).count()
    if invalid_ids:
        raise SourceContractError("source IDs must be positive integers")

    movies_rows = movies.count()
    if movies_rows == 0:
        raise SourceContractError("movie catalog is empty")
    ratings_rows = ratings.count()
    if _duplicate_groups(movies, ["movie_id"]):
        raise SourceContractError("source contains a duplicate movie ID")
    if _duplicate_groups(ratings, ["user_id", "movie_id"]):
        raise SourceContractError("source contains a duplicate rating key")

    orphan_count = ratings.select("movie_id").distinct().join(
        movies.select("movie_id").distinct(), on="movie_id", how="left_anti"
    ).count()
    if orphan_count:
        raise SourceContractError(f"source contains {orphan_count} orphan rating movie ID(s)")

    invalid_ratings = ratings.filter(
        (F.col("rating") < F.lit(0.5))
        | (F.col("rating") > F.lit(5.0))
        | (F.abs(F.col("rating") * 2 - F.round(F.col("rating") * 2)) > F.lit(1e-9))
    ).limit(1).count()
    if invalid_ratings:
        raise SourceContractError("source contains invalid rating values")

    if expected_movies is not None and movies_rows != expected_movies:
        raise SourceContractError(
            f"movies metadata row count {expected_movies} differs from observed {movies_rows}"
        )
    if expected_ratings is not None and ratings_rows != expected_ratings:
        raise SourceContractError(
            f"ratings metadata row count {expected_ratings} differs from observed {ratings_rows}"
        )
    unrated_movies = movies.select("movie_id").distinct().join(
        ratings.select("movie_id").distinct(), on="movie_id", how="left_anti"
    ).count()
    return {
        "movies_rows": movies_rows,
        "ratings_rows": ratings_rows,
        "distinct_users": ratings.select("user_id").distinct().count(),
        "unrated_movies": unrated_movies,
    }
