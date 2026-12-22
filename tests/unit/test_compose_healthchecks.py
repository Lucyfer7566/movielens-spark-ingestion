from __future__ import annotations

from pathlib import Path
import re

PROJECT = Path(__file__).resolve().parents[2]


def _healthcheck_block(service: str) -> str:
    compose = (PROJECT / "compose.yaml").read_text(encoding="utf-8")
    service_match = re.search(
        rf"(?ms)^  {re.escape(service)}:\n(.*?)(?=^  [A-Za-z0-9_-]+:|\Z)",
        compose,
    )
    assert service_match, f"missing Compose service {service}"
    health_match = re.search(
        r"(?ms)^    healthcheck:\n(.*?)(?=^    [A-Za-z0-9_-]+:|\Z)",
        service_match.group(1),
    )
    assert health_match, f"missing healthcheck for {service}"
    return health_match.group(1)


def test_namenode_healthcheck_uses_lightweight_http_probe():
    healthcheck = _healthcheck_block("namenode")

    assert "curl --fail --silent" in healthcheck
    assert "127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" in healthcheck
    assert r'\"Safemode\"[[:space:]]*:[[:space:]]*\"\"' in healthcheck
    assert "hdfs dfs" not in healthcheck


def test_datanode_healthcheck_waits_for_live_registration_without_hadoop_cli():
    healthcheck = _healthcheck_block("datanode")

    assert "http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" in healthcheck
    assert "datanode:9866" in healthcheck
    assert "hdfs dfsadmin" not in healthcheck


def test_datanode_starts_before_namenode_readiness_to_allow_registration():
    compose = (PROJECT / "compose.yaml").read_text(encoding="utf-8")
    service_match = re.search(
        r"(?ms)^  datanode:\n(.*?)(?=^  [A-Za-z0-9_-]+:|\Z)",
        compose,
    )
    assert service_match
    assert "namenode: {condition: service_started}" in service_match.group(1)
