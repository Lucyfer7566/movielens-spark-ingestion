"""Strict, streaming validation for MovieLens source CSVs."""
from __future__ import annotations

import csv
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

MOVIE_HEADERS = {"movieId", "title"}
RATING_HEADERS = {"userId", "movieId", "rating"}
INTEGER_RE = re.compile(r"^[0-9]+$")
MAX_MYSQL_INT = 2_147_483_647


class DataValidationError(ValueError):
    """A source file violates the documented data contract."""


def _rows(path: Path, required: set[str]):
    try:
        handle = path.open("r", encoding="utf-8-sig", newline="")
    except OSError as exc:
        raise DataValidationError(f"Cannot open {path.name}: {exc}") from exc
    try:
        reader = csv.DictReader(handle, strict=True)
        headers = reader.fieldnames or []
        if len(headers) != len(set(headers)):
            raise DataValidationError(f"{path.name}: duplicate CSV column headers")
        missing = required - set(reader.fieldnames or ())
        if missing:
            raise DataValidationError(f"{path.name}: missing required columns: {', '.join(sorted(missing))}")
        for line_no, row in enumerate(reader, start=2):
            if None in row:
                raise DataValidationError(f"{path.name}:{line_no}: row has more fields than the header")
            if all(value is None or value == "" for value in row.values()):
                raise DataValidationError(f"{path.name}:{line_no}: empty record is not allowed")
            yield line_no, row
    except csv.Error as exc:
        raise DataValidationError(f"{path.name}: malformed CSV: {exc}") from exc
    finally:
        handle.close()


def _positive_int(raw: str | None, path: Path, line_no: int, field: str) -> int:
    if raw is None or not INTEGER_RE.fullmatch(raw.strip()):
        raise DataValidationError(f"{path.name}:{line_no}: {field} must be a positive integer")
    value = int(raw)
    if value < 1 or value > MAX_MYSQL_INT:
        raise DataValidationError(f"{path.name}:{line_no}: {field} is outside the supported INT range")
    return value


def profile_csvs(movies_path: str | Path, ratings_path: str | Path) -> dict[str, Any]:
    """Validate CSVs without loading row objects; return JSON-safe summary counts."""
    movies_path, ratings_path = Path(movies_path), Path(ratings_path)
    movie_ids: set[int] = set()
    movie_count = 0
    for line_no, row in _rows(movies_path, MOVIE_HEADERS):
        movie_id = _positive_int(row.get("movieId"), movies_path, line_no, "movieId")
        title = row.get("title")
        if title is None or not title.strip():
            raise DataValidationError(f"{movies_path.name}:{line_no}: title must not be empty")
        if len(title) > 512:
            raise DataValidationError(f"{movies_path.name}:{line_no}: title exceeds 512 characters")
        if movie_id in movie_ids:
            raise DataValidationError(f"{movies_path.name}:{line_no}: duplicate movieId {movie_id}")
        movie_ids.add(movie_id)
        movie_count += 1
    if movie_count == 0:
        raise DataValidationError(f"{movies_path.name}: no movie rows found")

    pairs: set[tuple[int, int]] = set()
    rated_movie_ids: set[int] = set()
    user_ids: set[int] = set()
    rating_count = 0
    rating_min: Decimal | None = None
    rating_max: Decimal | None = None
    orphan_count = 0
    for line_no, row in _rows(ratings_path, RATING_HEADERS):
        user_id = _positive_int(row.get("userId"), ratings_path, line_no, "userId")
        movie_id = _positive_int(row.get("movieId"), ratings_path, line_no, "movieId")
        raw_rating = row.get("rating")
        try:
            rating = Decimal(raw_rating.strip() if raw_rating is not None else "")
        except (InvalidOperation, ValueError) as exc:
            raise DataValidationError(f"{ratings_path.name}:{line_no}: rating must be numeric") from exc
        if (not rating.is_finite() or rating < Decimal("0.5") or rating > Decimal("5.0")
                or (rating * 2) != (rating * 2).to_integral_value()):
            raise DataValidationError(f"{ratings_path.name}:{line_no}: rating must be 0.5–5.0 in 0.5 increments")
        key = (user_id, movie_id)
        if key in pairs:
            raise DataValidationError(f"{ratings_path.name}:{line_no}: duplicate userId/movieId pair {key}")
        pairs.add(key)
        user_ids.add(user_id)
        if movie_id not in movie_ids:
            orphan_count += 1
        else:
            rated_movie_ids.add(movie_id)
        rating_min = rating if rating_min is None else min(rating_min, rating)
        rating_max = rating if rating_max is None else max(rating_max, rating)
        rating_count += 1

    if orphan_count:
        raise DataValidationError(f"{ratings_path.name}: found {orphan_count} orphan rating row(s)")
    return {
        "movies_rows": movie_count,
        "unique_movie_ids": len(movie_ids),
        "ratings_rows": rating_count,
        "unique_user_movie_pairs": len(pairs),
        "distinct_users": len(user_ids),
        "orphan_rating_rows": orphan_count,
        "unrated_movies": movie_count - len(rated_movie_ids),
        "rating_min": float(rating_min) if rating_min is not None else None,
        "rating_max": float(rating_max) if rating_max is not None else None,
    }


def main(argv: list[str] | None = None) -> int:
    import argparse
    import json
    import sys

    parser = argparse.ArgumentParser(description="Validate and summarize the MovieLens CSV files")
    parser.add_argument("--movies", type=Path, required=True)
    parser.add_argument("--ratings", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        profile = profile_csvs(args.movies, args.ratings)
    except DataValidationError as exc:
        print(f"Dataset validation failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(profile, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
