from __future__ import annotations

import os
from pathlib import Path
import subprocess

import pytest

PROJECT = Path(__file__).resolve().parents[2]
IMAGE_ID = "sha256:" + "a" * 64


@pytest.mark.parametrize(
    "job_args",
    [
        ["run", "--dataset", "fixture", "--run-id", "orchestration-test"],
        ["verify", "--run-id", "orchestration-test"],
    ],
)
def test_job_commands_wait_for_all_services_before_running(tmp_path, job_args):
    mock_bin = tmp_path / "bin"
    mock_bin.mkdir()
    docker_log = tmp_path / "docker.log"
    docker = mock_bin / "docker"
    docker.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$*\" >> \"$DOCKER_LOG\"\n"
        "if [ \"$1\" = image ] && [ \"$2\" = inspect ]; then printf '%s\\n' \"$IMAGE_ID\"; fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    env = os.environ.copy()
    env.update(
        PATH=f"{mock_bin}:{env.get('PATH', '')}",
        DOCKER_LOG=str(docker_log),
        IMAGE_ID=IMAGE_ID,
    )

    completed = subprocess.run(
        ["bash", str(PROJECT / "project.sh"), "--project", "t6-unit", *job_args],
        cwd=PROJECT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout
    calls = docker_log.read_text(encoding="utf-8").splitlines()
    wait_call = "compose --project-name t6-unit up -d --wait mysql mongo namenode datanode"
    run_index = next(i for i, call in enumerate(calls) if " compose " in f" {call} " and " run " in f" {call} ")
    assert calls.index(wait_call) < run_index


def test_run_can_skip_dependency_start_for_negative_health_tests(tmp_path):
    mock_bin = tmp_path / "bin"
    mock_bin.mkdir()
    docker_log = tmp_path / "docker.log"
    docker = mock_bin / "docker"
    docker.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$*\" >> \"$DOCKER_LOG\"\n"
        "if [ \"$1\" = image ] && [ \"$2\" = inspect ]; then printf '%s\\n' \"$IMAGE_ID\"; fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    env = os.environ.copy()
    env.update(PATH=f"{mock_bin}:{env.get('PATH', '')}", DOCKER_LOG=str(docker_log), IMAGE_ID=IMAGE_ID)

    completed = subprocess.run(
        ["bash", str(PROJECT / "project.sh"), "--project", "t6-unit", "run", "--no-up",
         "--dataset", "fixture", "--run-id", "health-fault-test"],
        cwd=PROJECT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout
    calls = docker_log.read_text(encoding="utf-8").splitlines()
    assert not any(" up -d --wait " in f" {call} " for call in calls)
    assert any(" run " in f" {call} " for call in calls)
