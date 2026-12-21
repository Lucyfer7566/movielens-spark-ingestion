from __future__ import annotations

import pytest

from movielens_ingest.pipeline import PipelineError, assert_source_unchanged

READY = {
    "dataset": "fixture",
    "source_manifest_id": "a" * 64,
    "movies_rows": 3,
    "ratings_rows": 3,
    "status": "ready",
}


def test_accepts_unchanged_ready_source_metadata():
    assert_source_unchanged(READY, dict(READY))


@pytest.mark.parametrize(
    "field,value",
    [("source_manifest_id", "b" * 64), ("movies_rows", 4), ("ratings_rows", 4), ("dataset", "movielens")],
)
def test_rejects_source_identity_or_counts_changed_during_measurement(field, value):
    changed = dict(READY, **{field: value})
    with pytest.raises(PipelineError, match="changed during snapshot measurement"):
        assert_source_unchanged(READY, changed)


def test_rejects_source_that_is_no_longer_ready():
    changed = dict(READY, status="pending")
    with pytest.raises(PipelineError, match="not ready"):
        assert_source_unchanged(READY, changed)
