"""Run lifecycle and source-to-Parquet ingestion snapshots."""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from movielens_ingest.config import ConfigurationError, RunConfig, validate_run_id
from movielens_ingest.contracts import SourceContractError, validate_sources
from movielens_ingest.sources import (
    MOVIE_SCHEMA,
    RATING_SCHEMA,
    SourceReadError,
    read_movies,
    read_ratings,
    read_ready_metadata,
)
from movielens_ingest.storage import HdfsPathExistsError, HdfsStorage


class PipelineError(RuntimeError):
    """A run failed after reserving its unique output directory."""


class RunAlreadyExistsError(PipelineError):
    """An output directory already belongs to a previous run."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def assert_source_unchanged(before: dict, after: dict) -> None:
    if before.get("status") != "ready" or after.get("status") != "ready":
        raise PipelineError("source was not ready for the entire snapshot measurement")
    keys = ("dataset", "source_manifest_id", "movies_rows", "ratings_rows")
    if any(before.get(key) != after.get(key) for key in keys):
        raise PipelineError("source readiness metadata changed during snapshot measurement")


def _new_spark_session():
    from pyspark.sql import SparkSession

    redaction = r"(?i)secret|password|token|authorization|connection\.uri"
    return (
        SparkSession.builder.master("local[2]")
        .appName("BDA501MovieLensIngestion")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraClassPath", "/opt/jars/*")
        .config("spark.executor.extraClassPath", "/opt/jars/*")
        .config("spark.redaction.regex", redaction)
        .config("spark.sql.redaction.regex", redaction)
        .getOrCreate()
    )


def _failure_message(exc: Exception) -> str:
    if isinstance(exc, (PipelineError, SourceReadError, SourceContractError)):
        return str(exc)
    return f"ingestion failed ({type(exc).__name__})"


def run_pipeline(config: RunConfig, spark=None, storage=None) -> dict[str, Any]:
    """Reserve a run, validate shared source readiness, and persist verified snapshots."""
    validate_run_id(config.run_id)
    hdfs_run_uri = config.hdfs_run_uri
    config.output_root.mkdir(parents=True, exist_ok=True)
    try:
        config.run_dir.mkdir(mode=0o750, exist_ok=False)
    except FileExistsError as exc:
        raise RunAlreadyExistsError(f"run ID {config.run_id!r} already has an output directory") from exc

    started_at = _now()
    state: dict[str, Any] = {
        "run_id": config.run_id,
        "dataset": config.dataset,
        "hdfs_run_uri": hdfs_run_uri,
        "status": "running",
        "started_at_utc": started_at,
    }
    spark_session = spark
    owns_spark = spark is None
    cached_frames = []
    spark_shutdown_attempted = False
    active_stage = "initialize"
    active_path = str(config.run_dir)
    try:
        _write_json(config.run_dir / "state.json", state)
        if spark_session is None:
            active_stage, active_path = "start_spark", "Spark local[2]"
            state.update(stage=active_stage, path=active_path)
            _write_json(config.run_dir / "state.json", state)
            spark_session = _new_spark_session()
        if storage is None:
            storage = HdfsStorage(spark_session)

        active_stage, active_path = "reserve_hdfs", hdfs_run_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        storage.reserve_run(hdfs_run_uri)

        active_stage, active_path = "read_source_metadata", "mysql.movies + mongodb.ratings"
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        metadata_before = read_ready_metadata(config)
        if metadata_before["dataset"] != config.dataset:
            raise PipelineError("ready dataset does not match the requested dataset")
        state.update(
            source_manifest_id=metadata_before["source_manifest_id"],
            expected_movies_rows=metadata_before["movies_rows"],
            expected_ratings_rows=metadata_before["ratings_rows"],
        )
        _write_json(config.run_dir / "state.json", state)

        active_stage, active_path = "read_db_sources", "mysql.movies + mongodb.ratings"
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        movies_source = read_movies(spark_session, config)
        ratings_source = read_ratings(spark_session, config)
        movies_source.persist()
        ratings_source.persist()
        cached_frames.extend((movies_source, ratings_source))
        active_stage, active_path = "validate_db_sources", "mysql.movies + mongodb.ratings"
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        source_counts = validate_sources(
            movies_source,
            ratings_source,
            expected_movies=metadata_before["movies_rows"],
            expected_ratings=metadata_before["ratings_rows"],
        )

        movies_path = f"{hdfs_run_uri}/raw/movies"
        ratings_path = f"{hdfs_run_uri}/raw/ratings"
        active_stage, active_path = "write_movies_snapshot", movies_path
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        storage.write_parquet(movies_source, movies_path)
        active_stage, active_path = "write_ratings_snapshot", ratings_path
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        storage.write_parquet(ratings_source, ratings_path)

        active_stage, active_path = "read_movies_snapshot", movies_path
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        movies_snapshot = storage.read_parquet(movies_path, MOVIE_SCHEMA).persist()
        cached_frames.append(movies_snapshot)
        active_stage, active_path = "read_ratings_snapshot", ratings_path
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        ratings_snapshot = storage.read_parquet(ratings_path, RATING_SCHEMA).persist()
        cached_frames.append(ratings_snapshot)

        active_stage, active_path = "validate_snapshots", hdfs_run_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        snapshot_counts = validate_sources(
            movies_snapshot,
            ratings_snapshot,
            expected_movies=metadata_before["movies_rows"],
            expected_ratings=metadata_before["ratings_rows"],
        )
        if source_counts != snapshot_counts:
            raise PipelineError("Parquet snapshot counts differ from the source database reads")

        metadata_after = read_ready_metadata(config)
        assert_source_unchanged(metadata_before, metadata_after)

        from movielens_ingest.transforms import build_report, audit_report
        from movielens_ingest.verifier import read_report, verify_rows
        import hashlib
        import tempfile
        import platform
        import pyspark
        from movielens_ingest.provenance import runtime_provenance
        active_stage, active_path = "transform_hdfs_snapshots", hdfs_run_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        report = build_report(movies_snapshot, ratings_snapshot)
        report_uri = f"{hdfs_run_uri}/report/movies"
        active_stage, active_path = "write_hdfs_report", report_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        storage.write_report(report, report_uri)

        active_stage, active_path = "read_hdfs_report", report_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        report_readback = storage.read_report(report_uri).persist()
        cached_frames.append(report_readback)

        active_stage, active_path = "verify_hdfs_report", report_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        report_audit = audit_report(report_readback, movies_snapshot, ratings_snapshot)
        source_movie_rows = [tuple(row) for row in movies_snapshot.collect()]
        source_rating_rows = [tuple(row) for row in ratings_snapshot.collect()]
        canonical_report_rows = [row.asDict(recursive=True) for row in report_readback.collect()]
        independent = verify_rows(source_movie_rows, source_rating_rows, canonical_report_rows)

        report_path = config.run_dir / "report/movies"
        active_stage, active_path = "export_hdfs_report", report_uri
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        exported_report = storage.copy_report_to_local(report_uri, report_path)

        active_stage, active_path = "verify_local_report_export", str(report_path)
        state.update(stage=active_stage, path=active_path)
        _write_json(config.run_dir / "state.json", state)
        local_report_rows = read_report([exported_report])
        local_independent = verify_rows(source_movie_rows, source_rating_rows, local_report_rows)
        if local_independent != independent:
            raise PipelineError("local report export values differ from canonical HDFS report")
        report_hashes = {
            exported_report.name: hashlib.sha256(exported_report.read_bytes()).hexdigest()
        }
        with tempfile.TemporaryDirectory(prefix=".canonical-report-", dir=config.run_dir) as temp_dir:
            canonical_copy = storage.copy_report_to_local(
                report_uri, Path(temp_dir) / "canonical"
            )
            canonical_report_hashes = {
                canonical_copy.name: hashlib.sha256(canonical_copy.read_bytes()).hexdigest()
            }
        if canonical_report_hashes != report_hashes:
            raise PipelineError("local report export bytes differ from canonical HDFS report")
        assert_source_unchanged(metadata_before, read_ready_metadata(config))
        completed_at = _now()
        metrics = {
            "status": "success", "run_id": config.run_id, "dataset": config.dataset,
            "source_manifest_id": metadata_before["source_manifest_id"],
            "hdfs_run_uri": hdfs_run_uri,
            "snapshots": {"movies": movies_path, "ratings": ratings_path},
            "report_uri": report_uri,
            "report_sha256": report_hashes,
            "canonical_report_sha256": canonical_report_hashes,
            "started_at_utc": started_at, "completed_at_utc": completed_at,
            "runtime": {"python": platform.python_version(), "spark": pyspark.__version__,
                        "java": spark_session.sparkContext._jvm.java.lang.System.getProperty("java.version"), "provenance": runtime_provenance()},
            **snapshot_counts, **report_audit,
            "checks": {"source_contract": "passed", "metadata_stable": "passed", "hdfs_run_reserved": "passed", "hdfs_snapshots_read_back": "passed", "report_written_to_hdfs": "passed", "hdfs_report_read_back": "passed", "report_invariants": "passed", "independent_hdfs_report_values": "passed", "local_report_export_values": "passed", "report_export_sha256": "passed"},
        }
        _write_json(config.run_dir / "report/schema.json", {
            "columns": ["movie_id", "title", "rating_count", "avg_rating"],
            "types": ["integer", "string", "long", "nullable double"],
            "format": "UTF-8 CSV with header; empty avg means NULL; RFC-style quoting",
        })
        _write_json(config.run_dir / "audit.json", independent)
        snapshots = {"movies": movies_path, "ratings": ratings_path}
        state.pop("stage", None)
        state.pop("path", None)
        state.update(
            status="success",
            completed_at_utc=completed_at,
            movies_rows=snapshot_counts["movies_rows"],
            ratings_rows=snapshot_counts["ratings_rows"],
            distinct_users=snapshot_counts["distinct_users"],
            unrated_movies=snapshot_counts["unrated_movies"],
            snapshots={"movies": "raw/movies", "ratings": "raw/ratings"},
            report_uri=report_uri,
            report_export="report/movies",
        )
        # Shutdown is part of the owned run and must finish before success publication.
        if owns_spark:
            spark_shutdown_attempted = True
            for frame in cached_frames:
                frame.unpersist()
            cached_frames.clear()
            spark_session.stop()
        metrics["completed_at_utc"] = _now()
        state["completed_at_utc"] = metrics["completed_at_utc"]
        _write_json(config.run_dir / "state.json", state)
        # Authoritative success marker is published last, with no fallible work after it.
        _write_json(config.run_dir / "metrics.json", metrics)
        return {
            "run_id": config.run_id,
            "dataset": config.dataset,
            "source_manifest_id": metadata_before["source_manifest_id"],
            "status": "success",
            "movies_rows": snapshot_counts["movies_rows"],
            "ratings_rows": snapshot_counts["ratings_rows"],
            "distinct_users": snapshot_counts["distinct_users"],
            "unrated_movies": snapshot_counts["unrated_movies"],
            "snapshots": snapshots,
            "report_uri": report_uri,
            "report_export": "report/movies",
        }
    except Exception as exc:
        # Also covers a fault after an atomic metrics replace, before its caller returns.
        (config.run_dir / "metrics.json").unlink(missing_ok=True)
        (config.run_dir / "metrics.json.tmp").unlink(missing_ok=True)
        failed_at = _now()
        message = _failure_message(exc)
        state.update(
            status="failed", failed_at_utc=failed_at,
            failed_stage=active_stage, failed_path=active_path,
        )
        failure = {
            "run_id": config.run_id,
            "failed_at_utc": failed_at,
            "stage": active_stage,
            "path": active_path,
            "error_type": type(exc).__name__,
            "message": message,
        }
        try:
            _write_json(config.run_dir / "failure.json", failure)
            _write_json(config.run_dir / "state.json", state)
        except OSError:
            pass
        if isinstance(exc, HdfsPathExistsError):
            raise RunAlreadyExistsError(
                f"run ID {config.run_id!r} already has an HDFS output path"
            ) from exc
        if isinstance(exc, (PipelineError, ConfigurationError)):
            raise
        raise PipelineError(message) from None
    finally:
        for frame in cached_frames:
            try:
                frame.unpersist()
            except Exception:
                pass
        if owns_spark and spark_session is not None and not spark_shutdown_attempted:
            try:
                spark_session.stop()
            except Exception:
                # A failure is already recorded; cleanup cannot replace it or publish success.
                pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read MySQL and MongoDB into verified Parquet snapshots")
    parser.add_argument("--dataset", choices=("fixture", "movielens"), required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-root", type=Path, default=Path("/workspace/outputs"))
    args = parser.parse_args(argv)
    try:
        config = RunConfig.from_env(args.dataset, args.run_id, output_root=args.output_root)
        print(json.dumps(run_pipeline(config), ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    except (ConfigurationError, PipelineError) as exc:
        print(f"run failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
