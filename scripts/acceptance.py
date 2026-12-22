"""Run on the Docker host; every run creates a new disposable namespace."""
import json
import os
from pathlib import Path
import re
import subprocess
import time
from evidence_text import normalize_cli_output

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
project = f"bda501-test-{time.time_ns()}"
evidence = ROOT / "docs/evidence/fixture"
evidence.mkdir(parents=True, exist_ok=True)
log = []
secrets = [line.split("=", 1)[1] for line in (ROOT / ".env").read_text().splitlines() if "PASSWORD=" in line]


def run(args, expected=0, env=None):
    result = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    text = result.stdout
    if any(secret and secret in text for secret in secrets):
        raise RuntimeError("secret detected in command output (values suppressed)")
    log.append("$ " + " ".join(args) + "\n" + text)
    print(text[-2500:], flush=True)
    if result.returncode != expected:
        raise RuntimeError(f"command exit {result.returncode}, expected {expected}")
    return text


base = ["./project.sh", "--project", project]
compose = ["docker", "compose", "--project-name", project]
try:
    run(base + ["build"])
    # Unit tests do not need Compose services; keep Spark tests from competing
    # with an idle NameNode/DataNode during their long JVM-heavy suite.
    unit_tests = run(base + ["test", "--suite", "unit"])
    run(base + ["up"])
    run(base + ["hdfs-smoke"])
    hdfs_status = run(base + ["hdfs-status"])
    compose_images = json.loads(run(compose + ["images", "--format", "json"]))
    run(base + ["seed", "--dataset", "fixture"])
    integration_tests = run(base + ["test", "--suite", "integration"])
    e2e_tests = run(base + ["test", "--suite", "e2e"])
    tests = unit_tests + "\n" + integration_tests + "\n" + e2e_tests
    hygiene_result = json.loads(run(["python3", "scripts/check_hygiene.py"]))
    assert hygiene_result["status"] == "passed", "repository hygiene/secret scan failed"
    run(base + ["run", "--dataset", "fixture", "--run-id", project + "-good"])

    good = ROOT / "outputs" / (project + "-good")
    saved_metrics = (good / "metrics.json").read_bytes()
    run(base + ["verify", "--run-id", project + "-good"])

    negatives = []
    expected_service_failures = {
        "mysql": ("read_source_metadata", "SourceReadError", "source metadata read failed (DatabaseError)"),
        "mongo": ("read_source_metadata", "SourceReadError", "source metadata read failed (ServerSelectionTimeoutError)"),
        "namenode": ("reserve_hdfs", "IllegalArgumentException", "UnknownHostException: namenode"),
        "datanode": ("reserve_hdfs", "Py4JJavaError", "could only be written to 0 of the 1 minReplication nodes"),
    }
    for service in ["mysql", "mongo", "namenode", "datanode"]:
        try:
            run(compose + ["stop", service])
            run_id = project + "-down-" + service
            failure_output = run(base + ["run", "--no-up", "--dataset", "fixture", "--run-id", run_id], expected=2)
            failed_run = ROOT / "outputs" / run_id
            state = json.loads((failed_run / "state.json").read_text())
            failure = json.loads((failed_run / "failure.json").read_text())
            expected_stage, expected_type, expected_marker = expected_service_failures[service]
            assert state["status"] == "failed"
            assert state["failed_stage"] == failure["stage"] == expected_stage
            assert failure["error_type"] == expected_type
            assert expected_marker in failure_output
            assert not (failed_run / "metrics.json").exists()
            assert (good / "metrics.json").read_bytes() == saved_metrics
            negatives.append({
                "case": service + " stopped/not-ready",
                "exit_code": 2,
                "failure_stage": failure["stage"],
                "failure_type": failure["error_type"],
                "failure_evidence": expected_marker,
                "status": "passed",
            })
        finally:
            run(base + ["up"])

    permission_id = project + "-permission-denied"
    run(compose + ["run", "--rm", "--no-deps", "hdfs-tools", "hdfs", "dfs", "-chmod", "700", "/bda501"])
    try:
        restricted_env = os.environ.copy()
        restricted_env["HADOOP_USER_NAME"] = "restricted"
        run(base + ["run", "--no-up", "--dataset", "fixture", "--run-id", permission_id], expected=2, env=restricted_env)
        failed_run = ROOT / "outputs" / permission_id
        state = json.loads((failed_run / "state.json").read_text())
        failure = json.loads((failed_run / "failure.json").read_text())
        assert state["status"] == "failed" and failure["stage"] == "reserve_hdfs"
        assert not (failed_run / "metrics.json").exists()
        assert (good / "metrics.json").read_bytes() == saved_metrics
        negatives.append({
            "case": "HDFS permission denied",
            "exit_code": 2,
            "failure_stage": failure["stage"],
            "failure_type": failure["error_type"],
            "status": "passed",
        })
    finally:
        run(compose + ["run", "--rm", "--no-deps", "hdfs-tools", "hdfs", "dfs", "-chmod", "755", "/bda501"])

    stale_root = ROOT / "outputs" / "stale-path-retry"
    run_id = project + "-good"
    stale_output = run(
        compose + [
            "run", "--rm", "--no-deps", "spark-job", "python", "-m",
            "movielens_ingest.pipeline", "--dataset", "fixture", "--run-id", run_id,
            "--output-root", "/workspace/outputs/stale-path-retry",
        ],
        expected=2,
    )
    assert "already has an HDFS output path" in stale_output
    stale_run = stale_root / run_id
    stale_failure = json.loads((stale_run / "failure.json").read_text())
    assert stale_failure["stage"] == "reserve_hdfs"
    assert not (stale_run / "metrics.json").exists()
    assert (good / "metrics.json").read_bytes() == saved_metrics
    negatives.append({
        "case": "stale HDFS run path",
        "exit_code": 2,
        "failure_stage": stale_failure["stage"],
        "failure_type": stale_failure["error_type"],
        "failure_evidence": "already has an HDFS output path",
        "status": "passed",
    })

    run(base + ["verify", "--run-id", project + "-good"])
    assert (good / "metrics.json").read_bytes() == saved_metrics
    sentinel = f"/bda501/_smoke/{project}/persist-sentinel"
    run(compose + ["run", "--rm", "--no-deps", "hdfs-tools", "hdfs", "dfs", "-mkdir", "-p", f"/bda501/_smoke/{project}"])
    run(compose + ["run", "--rm", "--no-deps", "hdfs-tools", "hdfs", "dfs", "-touchz", sentinel])
    run(base + ["down"])
    run(base + ["up"])
    run(compose + ["run", "--rm", "--no-deps", "hdfs-tools", "hdfs", "dfs", "-test", "-e", sentinel])
    summary = {
        "project": project,
        "fixture_run_id": project + "-good",
        "test_results": [
            {"passed": int(passed), "skipped": int(skipped or 0)}
            for passed, skipped in re.findall(r"(\d+) passed(?:, (\d+) skipped)?", tests)
        ],
        "negative_tests": negatives,
        "hdfs_persistence": "sentinel survived Compose down/up; volumes retained",
        "secret_scan": {
            "status": "passed",
            "repository_hygiene_status": hygiene_result["status"],
            "command_output_value_check": "passed",
            "repository_scope": hygiene_result["scope"],
        },
        "namespace_volumes": "retained; containers stopped, no other volumes touched",
        "hdfs_image": "ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57",
    }
    (evidence / "test-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    (evidence / "compose-images.json").write_text(json.dumps(compose_images, indent=2) + "\n")
    normalized_hdfs_status = normalize_cli_output(hdfs_status)
    assert all(line == line.rstrip() for line in normalized_hdfs_status.splitlines())
    assert normalized_hdfs_status.endswith("\n") and not normalized_hdfs_status.endswith("\n\n")
    (evidence / "hdfs-status.txt").write_text(normalized_hdfs_status, encoding="utf-8")
    for name in ["metrics.json", "state.json", "verification.json", "audit.json"]:
        (evidence / name).write_bytes((good / name).read_bytes())
finally:
    try:
        run(base + ["down"])
    finally:
        (evidence / "acceptance.log").write_text(
            normalize_cli_output("\n".join(log)), encoding="utf-8"
        )
