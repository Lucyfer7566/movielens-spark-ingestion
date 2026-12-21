from __future__ import annotations

import csv
import json
import subprocess
import sys
from pathlib import Path

import pytest

from movielens_ingest.profile_data import DataValidationError, profile_csvs

FIXTURES = Path(__file__).parents[1] / "fixtures"


def write_csv(path: Path, header: list[str], rows: list[list[str]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)
    return path


def test_profile_counts_movies_ratings_and_unrated_movie():
    result = profile_csvs(FIXTURES / "movies.csv", FIXTURES / "ratings.csv")
    assert result["movies_rows"] == result["unique_movie_ids"] == 3
    assert result["ratings_rows"] == result["unique_user_movie_pairs"] == 3
    assert result["orphan_rating_rows"] == 0
    assert result["unrated_movies"] == 1
    assert result["rating_min"] == 2.5
    assert result["rating_max"] == 5.0


def test_profile_module_cli_emits_json_for_valid_sources():
    result = subprocess.run(
        [sys.executable, "-m", "movielens_ingest.profile_data",
         "--movies", str(FIXTURES / "movies.csv"),
         "--ratings", str(FIXTURES / "ratings.csv")],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["movies_rows"] == 3


def test_profile_uses_csv_quoting_and_preserves_unicode():
    movies = FIXTURES / "movies.csv"
    with movies.open(encoding="utf-8", newline="") as handle:
        row = next(csv.DictReader(handle))
    assert row["title"] == "Amélie, le Fabuleux Destin"
    result = profile_csvs(movies, FIXTURES / "ratings.csv")
    assert result["movies_rows"] == 3


@pytest.mark.parametrize("bad_id", ["1.5", "", "null", "0", "-2", "2147483648"])
def test_profile_rejects_invalid_movie_id(tmp_path: Path, bad_id: str):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [[bad_id, "Bad"]])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [])
    with pytest.raises(DataValidationError):
        profile_csvs(movies, ratings)


@pytest.mark.parametrize("bad_rating", ["NaN", "Infinity", "0", "5.5", "1.25", ""])
def test_profile_rejects_invalid_rating(tmp_path: Path, bad_rating: str):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", "Film"]])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [["10", "1", bad_rating]])
    with pytest.raises(DataValidationError):
        profile_csvs(movies, ratings)


def test_profile_rejects_duplicate_movie_id(tmp_path: Path):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", "A"], ["1", "B"]])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [])
    with pytest.raises(DataValidationError, match="duplicate"):
        profile_csvs(movies, ratings)


def test_profile_rejects_duplicate_user_movie_pair(tmp_path: Path):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", "A"]])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [["10", "1", "4"], ["10", "1", "4"]])
    with pytest.raises(DataValidationError, match="duplicate"):
        profile_csvs(movies, ratings)


def test_profile_rejects_orphan_rating(tmp_path: Path):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", "A"]])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [["10", "9", "4"]])
    with pytest.raises(DataValidationError, match="orphan"):
        profile_csvs(movies, ratings)


def test_profile_rejects_empty_movies_but_allows_zero_ratings(tmp_path: Path):
    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [])
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [])
    with pytest.raises(DataValidationError, match="no movie"):
        profile_csvs(movies, ratings)

    movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", "A"]])
    result = profile_csvs(movies, ratings)
    assert result["movies_rows"] == 1
    assert result["ratings_rows"] == 0
    assert result["unrated_movies"] == 1


def test_profile_rejects_missing_title_and_long_title(tmp_path: Path):
    ratings = write_csv(tmp_path / "ratings.csv", ["userId", "movieId", "rating"], [])
    for title in ["  ", "X" * 513]:
        movies = write_csv(tmp_path / "movies.csv", ["movieId", "title"], [["1", title]])
        with pytest.raises(DataValidationError):
            profile_csvs(movies, ratings)
