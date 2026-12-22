"""Validated run configuration built only from read-only DB credentials."""
from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


class ConfigurationError(ValueError):
    """Configuration or run identifier violates the project contract."""


def validate_run_id(run_id: str) -> str:
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise ConfigurationError("run ID must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}")
    return run_id


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name)
    if not value:
        raise ConfigurationError(f"required environment variable {name} is not set")
    return value


def _port(environ: Mapping[str, str], name: str, default: str) -> int:
    raw = environ.get(name, default)
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(f"{name} must be an integer port") from exc
    if not 1 <= value <= 65535:
        raise ConfigurationError(f"{name} must be between 1 and 65535")
    return value


def _hdfs_base_uri(environ: Mapping[str, str]) -> str:
    raw = _required(environ, "HDFS_BASE_URI")
    try:
        parsed = urlsplit(raw)
        port = parsed.port
    except ValueError as exc:
        raise ConfigurationError("HDFS_BASE_URI must be a valid HDFS URI") from exc
    if (
        raw != raw.strip()
        or any(character.isspace() for character in raw)
        or parsed.scheme != "hdfs"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or port == 0
        or parsed.path.rstrip("/") != "/bda501"
    ):
        raise ConfigurationError(
            "HDFS_BASE_URI must be hdfs://host[:port]/bda501 without credentials or query"
        )
    return urlunsplit(("hdfs", parsed.netloc, "/bda501", "", ""))


@dataclass(frozen=True)
class RunConfig:
    dataset: str
    run_id: str
    output_root: Path
    mysql_host: str
    mysql_port: int
    mysql_database: str
    mysql_user: str
    mysql_password: str = field(repr=False)
    mongo_host: str = ""
    mongo_port: int = 27017
    mongo_database: str = ""
    mongo_user: str = ""
    mongo_password: str = field(default="", repr=False)
    hdfs_base_uri: str = ""

    @property
    def run_dir(self) -> Path:
        return self.output_root / self.run_id

    @property
    def hdfs_run_uri(self) -> str:
        if not self.hdfs_base_uri:
            raise ConfigurationError("HDFS_BASE_URI is not configured")
        if self.dataset not in {"fixture", "movielens"}:
            raise ConfigurationError("dataset must be 'fixture' or 'movielens'")
        return f"{self.hdfs_base_uri}/{self.dataset}/runs/{validate_run_id(self.run_id)}"

    @classmethod
    def from_env(
        cls,
        dataset: str,
        run_id: str,
        output_root: str | Path = "/workspace/outputs",
        environ: Mapping[str, str] | None = None,
    ) -> "RunConfig":
        if dataset not in {"fixture", "movielens"}:
            raise ConfigurationError("dataset must be 'fixture' or 'movielens'")
        validate_run_id(run_id)
        env = os.environ if environ is None else environ
        return cls(
            dataset=dataset,
            run_id=run_id,
            output_root=Path(output_root),
            mysql_host=_required(env, "MYSQL_HOST"),
            mysql_port=_port(env, "MYSQL_PORT", "3306"),
            mysql_database=_required(env, "MYSQL_DATABASE"),
            mysql_user=_required(env, "MYSQL_READ_USER"),
            mysql_password=_required(env, "MYSQL_READ_PASSWORD"),
            mongo_host=_required(env, "MONGO_HOST"),
            mongo_port=_port(env, "MONGO_PORT", "27017"),
            mongo_database=_required(env, "MONGO_DATABASE"),
            mongo_user=_required(env, "MONGO_READ_USER"),
            mongo_password=_required(env, "MONGO_READ_PASSWORD"),
            hdfs_base_uri=_hdfs_base_uri(env),
        )
