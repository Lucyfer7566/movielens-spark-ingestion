import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import verify_release


@pytest.fixture
def current_fixture_evidence():
    return {
        "test_results": [
            {"passed": 165, "skipped": 0},
            {"passed": 8, "skipped": 1},
            {"passed": 4, "skipped": 0},
        ],
        "negative_tests": [
            {
                "case": case,
                "exit_code": 2,
                "failure_stage": stage,
                "failure_type": error_type,
                "status": "passed",
                **({"failure_evidence": "could only be written to 0 of the 1 minReplication nodes"} if case == "datanode stopped/not-ready" else {}),
            }
            for case, stage, error_type in (
                ("mysql stopped/not-ready", "read_source_metadata", "SourceReadError"),
                ("mongo stopped/not-ready", "read_source_metadata", "SourceReadError"),
                ("namenode stopped/not-ready", "reserve_hdfs", "IllegalArgumentException"),
                ("datanode stopped/not-ready", "reserve_hdfs", "Py4JJavaError"),
                ("HDFS permission denied", "reserve_hdfs", "Py4JJavaError"),
                ("stale HDFS run path", "reserve_hdfs", "HdfsPathExistsError"),
            )
        ],
        "hdfs_persistence": "sentinel survived Compose down/up; volumes retained",
        "secret_scan": {"status": "passed"},
    }


def test_release_gate_accepts_current_fixture_evidence_schema(current_fixture_evidence):
    totals = verify_release.validate_fixture_evidence(
        current_fixture_evidence, "1 passed in 0.51s"
    )

    assert totals == {"passed": 177, "skipped": 1}


def test_release_gate_rejects_missing_or_failed_negative_cases(current_fixture_evidence):
    current_fixture_evidence["negative_tests"].pop()

    with pytest.raises(AssertionError):
        verify_release.validate_fixture_evidence(
            current_fixture_evidence, "1 passed"
        )


def test_release_gate_rejects_data_node_failure_at_wrong_stage(current_fixture_evidence):
    datanode = next(
        case for case in current_fixture_evidence["negative_tests"]
        if case["case"] == "datanode stopped/not-ready"
    )
    datanode["failure_stage"] = "write_movies_snapshot"

    with pytest.raises(AssertionError):
        verify_release.validate_fixture_evidence(
            current_fixture_evidence, "1 passed"
        )


def test_release_gate_requires_observed_data_node_failure_reason(current_fixture_evidence):
    datanode = next(
        case for case in current_fixture_evidence["negative_tests"]
        if case["case"] == "datanode stopped/not-ready"
    )
    datanode["failure_evidence"] = "UnknownHostException only"

    with pytest.raises(AssertionError):
        verify_release.validate_fixture_evidence(
            current_fixture_evidence, "1 passed"
        )


def test_release_gate_rejects_pending_independent_review():
    with pytest.raises(AssertionError):
        verify_release.validate_review_evidence(
            {"status": "pending"}, current_head="current-head", current_snapshot="a" * 64
        )


def test_release_gate_rejects_release_checklist_with_stale_review_pass():
    checklist = """Local release candidate trên branch `feat/movielens-ingestion`; fresh fixture acceptance, hygiene và publication scans đã đạt; independent post-fix review và release verifier còn pending; local commit còn pending. Chưa merge, push hoặc publish.
| Hygiene / release gate | Pending — final verification required | evidence |
| Independent whole-branch review | PASS — prior review only; no post-fix review | review evidence |"""

    with pytest.raises(AssertionError):
        verify_release.validate_release_checklist(checklist, expected_status="pending")

    pending = verify_release.update_release_checklist(checklist, "pending")
    verify_release.validate_release_checklist(pending, expected_status="pending")
    assert "| Independent whole-branch review | Pending — fresh post-fix review required |" in pending


def test_release_gate_accepts_review_with_all_important_findings_fixed():
    review = {
        "status": "complete",
        "critical_open": 0,
        "important_findings": [
            {"id": finding, "status": "fixed", "verification": "regression test passed"}
            for finding in (
                "datanode-negative-evidence",
                "release-status-gating",
                "release-review-snapshot-binding",
                "release-summary-checklist-consistency",
            )
        ],
        "minor_findings": [
            {"id": "compose-profile-explicit-target", "status": "verified"},
            {"id": "local-env-mode-check", "status": "deferred"},
        ],
        "re_reviewed_after_fixes": True,
        "reviewed_range": {
            "base": "base-commit",
            "head": "current-head",
            "snapshot": "review-snapshot-commit",
            "reviewable_tree_sha256": "a" * 64,
        },
    }

    assert verify_release.validate_review_evidence(
        review, current_head="current-head", current_snapshot="a" * 64
    ) == review
    resolution = verify_release.review_resolution(review)
    assert resolution == {
        "reviewed_snapshot": "review-snapshot-commit",
        "reviewed_head": "current-head",
        "reviewable_tree_sha256": "a" * 64,
        "important_findings": review["important_findings"],
        "minor_findings": review["minor_findings"],
        "re_reviewed_after_fixes": True,
    }

    review["reviewed_range"]["head"] = "stale-head"
    with pytest.raises(AssertionError):
        verify_release.validate_review_evidence(
            review, current_head="current-head", current_snapshot="a" * 64
        )

    review["reviewed_range"]["head"] = "current-head"
    review["reviewed_range"]["reviewable_tree_sha256"] = "b" * 64
    with pytest.raises(AssertionError):
        verify_release.validate_review_evidence(
            review, current_head="current-head", current_snapshot="a" * 64
        )

    review["reviewed_range"]["reviewable_tree_sha256"] = "a" * 64
    review["re_reviewed_after_fixes"] = False
    with pytest.raises(AssertionError):
        verify_release.validate_review_evidence(
            review, current_head="current-head", current_snapshot="a" * 64
        )

    review["re_reviewed_after_fixes"] = True
    review["important_findings"] = [
        item for item in review["important_findings"]
        if item["id"] != "release-review-snapshot-binding"
    ]
    with pytest.raises(AssertionError):
        verify_release.validate_review_evidence(
            review, current_head="current-head", current_snapshot="a" * 64
        )

    fingerprint = verify_release.reviewable_tree_fingerprint(
        "base", "head", b"tracked diff", {"new.py": b"contents"}
    )
    assert fingerprint != verify_release.reviewable_tree_fingerprint(
        "base", "head", b"changed tracked diff", {"new.py": b"contents"}
    )
    assert fingerprint != verify_release.reviewable_tree_fingerprint(
        "base", "head", b"tracked diff", {"new.py": b"changed contents"}
    )


def test_release_gate_accepts_checklist_when_required_rows_pass():
    checklist = (
        "Local release candidate trên branch `feat/movielens-ingestion`; fresh fixture acceptance, hygiene và publication scans đã đạt; independent post-fix review và release verifier còn pending; local commit còn pending. Chưa merge, push hoặc publish.\n"
        "| Hygiene / release gate | Pending — final verification required | evidence |\n"
        "| Independent whole-branch review | Pending — fresh post-fix review required | review evidence |"
    )

    verify_release.validate_release_checklist(checklist, expected_status="pending")
    passed = verify_release.update_release_checklist(
        checklist, "passed", "a" * 64
    )
    verify_release.validate_release_checklist(passed, expected_status="passed")
    assert "| Hygiene / release gate | PASS — reviewable tree SHA-256 `" + "a" * 64 in passed
    assert "| Independent whole-branch review | PASS — post-fix review bound to tree SHA-256 `" + "a" * 64 in passed
    assert "independent post-fix review và release verifier PASS for tree SHA-256 `" + "a" * 64 + "`; local commit còn pending." in passed

    pending = verify_release.update_release_checklist(passed, "pending")
    verify_release.validate_release_checklist(pending, expected_status="pending")
    assert "| Hygiene / release gate | Pending — final verification required |" in pending
    assert "| Independent whole-branch review | Pending — fresh post-fix review required |" in pending
    assert "independent post-fix review và release verifier còn pending; local commit còn pending." in pending
