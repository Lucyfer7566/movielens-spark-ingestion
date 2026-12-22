"""Independent standard-library arithmetic; Spark is used only to read Parquet."""
from __future__ import annotations
import argparse
import csv
import hashlib
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

class VerificationError(ValueError): pass

def read_report(paths):
    rows=[]
    for path in paths:
        with Path(path).open(encoding="utf-8",newline="") as f:
            reader=csv.DictReader(f, strict=True)
            if reader.fieldnames != ["movie_id","title","rating_count","avg_rating"]:
                raise VerificationError("invalid report CSV schema")
            try:
                for row in reader:
                    if None in row or any(value is None for value in row.values()):
                        raise VerificationError("invalid report CSV record width")
                    rows.append(row)
            except csv.Error as exc:
                raise VerificationError("malformed report CSV") from exc
    return rows

def _report_integer(value):
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        return int(value)
    raise VerificationError("report ID/count must be an integer")

def verify_rows(movies, ratings, report):
    titles={}
    sums=defaultdict(float); counts=defaultdict(int)
    for movie_id,title in movies:
        if movie_id in titles: raise VerificationError("duplicate expected movie")
        titles[movie_id]=title
    for user_id,movie_id,rating in ratings:
        if movie_id not in titles: raise VerificationError("orphan expected rating")
        sums[movie_id]+=rating; counts[movie_id]+=1
    seen=set(); samples=[]
    for row in report:
        try:
            if set(row) != {"movie_id", "title", "rating_count", "avg_rating"}:
                raise VerificationError("invalid report row schema")
            mid=_report_integer(row["movie_id"]); count=_report_integer(row["rating_count"])
            value=row["avg_rating"]
            if isinstance(value, bool): raise VerificationError("boolean report average")
            avg=None if value in (None,"") else float(value)
        except (KeyError,ValueError,TypeError) as e: raise VerificationError("malformed report row") from e
        if mid in seen or mid not in titles: raise VerificationError("duplicate or unexpected report ID")
        seen.add(mid)
        expected=sums[mid]/counts[mid] if counts[mid] else None
        if row["title"] != titles[mid] or count != counts[mid]: raise VerificationError(f"title/count mismatch for movie {mid}")
        if (avg is None) != (expected is None) or (expected is not None and not math.isclose(avg,expected,rel_tol=0,abs_tol=1e-9)):
            raise VerificationError(f"average mismatch for movie {mid}")
        samples.append({"movie_id":mid,"title":titles[mid],"rating_count":count,"avg_rating":avg})
    if seen != set(titles): raise VerificationError("missing report movies")
    samples.sort(key=lambda r:r["movie_id"])
    selected=samples[:9]
    unrated=next((r for r in samples if r["rating_count"]==0),None)
    if unrated and unrated not in selected: selected.append(unrated)
    return {"status":"passed","checked_movies":len(seen),"total_ratings":sum(counts.values()),"unrated_movies":sum(counts[m]==0 for m in titles),"sample_movies":selected}

def verify_report(movies_path,ratings_path,report_paths):
    with Path(movies_path).open(encoding="utf-8-sig",newline="") as f:
        movies=[(int(r["movieId"]),r["title"]) for r in csv.DictReader(f)]
    with Path(ratings_path).open(encoding="utf-8-sig",newline="") as f:
        ratings=[(int(r["userId"]),int(r["movieId"]),float(r["rating"])) for r in csv.DictReader(f)]
    return verify_rows(movies,ratings,read_report(report_paths))

def verify_run(config, movies_path, ratings_path, storage=None):
    """Invalidate the previous attempt before checking anything; publish pass last."""
    from movielens_ingest.pipeline import _write_json
    path = config.run_dir / "verification.json"
    lifecycle = {"run_id": config.run_id, "verification_attempt_id": uuid4().hex,
                 "started_at": datetime.now(timezone.utc).isoformat()}
    try:
        path.unlink(missing_ok=True)
        _write_json(path, {**lifecycle, "status": "running"})
        result = _verify_run(config, movies_path, ratings_path, storage=storage)
        result.update(lifecycle, completed_at=datetime.now(timezone.utc).isoformat())
        _write_json(path, result)
        return result
    except BaseException as exc:
        try:
            # Only the exception class is safe to persist; connector text may expose credentials.
            _write_json(path, {**lifecycle, "status": "failed", "error_type": type(exc).__name__,
                               "completed_at": datetime.now(timezone.utc).isoformat()})
        except BaseException:
            path.unlink(missing_ok=True)
        raise

def _validate_raw_rows(rows, kind):
    # PyMongo decodes BSON long as Int64 (an int subclass), which the contract permits.
    def integer(value):return isinstance(value,int) and not isinstance(value,bool)
    for row in rows:
        if kind == "movies":
            valid = len(row) == 2 and integer(row[0]) and isinstance(row[1], str)
        else:
            valid = (len(row) == 3 and integer(row[0]) and integer(row[1])
                     and type(row[2]) in (int, float) and math.isfinite(row[2]))
        if not valid: raise VerificationError("invalid raw row types")

def _open_verifier_spark():
    from pyspark import SparkContext
    from movielens_ingest.pipeline import _new_spark_session

    has_active_context = SparkContext._active_spark_context is not None
    try:
        session = _new_spark_session()
    except BaseException:
        active_context = SparkContext._active_spark_context
        if not has_active_context and active_context is not None:
            active_context.stop()
        raise
    return session, not has_active_context


def _open_verifier_runtime(storage=None, storage_factory=None):
    """Open Spark and storage together, releasing owned Spark on constructor failure."""
    from movielens_ingest.storage import HdfsStorage

    factory = storage_factory or HdfsStorage
    session, owns_session = _open_verifier_spark()
    try:
        return session, storage or factory(session), owns_session
    except BaseException:
        if owns_session:
            session.stop()
        raise


def _verify_run(config, movies_path, ratings_path, storage=None):
    from movielens_ingest.provenance import runtime_provenance
    from movielens_ingest.sources import read_ready_metadata, MOVIE_SCHEMA, RATING_SCHEMA
    from movielens_ingest.storage import HdfsStorage
    from movielens_ingest.transforms import REPORT_SCHEMA
    import mysql.connector
    from pymongo import MongoClient
    import tempfile

    run = config.run_dir
    metrics = json.loads((run / "metrics.json").read_text())
    if metrics.get("status") != "success":
        raise VerificationError("run is not successful")
    if metrics.get("hdfs_run_uri") != config.hdfs_run_uri:
        raise VerificationError("HDFS run URI differs from run metadata")
    expected_snapshots = {
        "movies": f"{config.hdfs_run_uri}/raw/movies",
        "ratings": f"{config.hdfs_run_uri}/raw/ratings",
    }
    if metrics.get("snapshots") != expected_snapshots:
        raise VerificationError("HDFS snapshot paths differ from the run contract")
    report_uri = f"{config.hdfs_run_uri}/report/movies"
    if metrics.get("report_uri") != report_uri:
        raise VerificationError("canonical HDFS report path differs from the run contract")

    before = read_ready_metadata(config)
    if metrics.get("source_manifest_id") != before["source_manifest_id"]:
        raise VerificationError("source ID differs from run")

    export_paths = sorted((run / "report/movies").glob("part-*.csv"))
    if len(export_paths) != 1:
        raise VerificationError("local report export must contain exactly one CSV part")
    export_hashes = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in export_paths}
    if metrics.get("report_sha256") != export_hashes:
        raise VerificationError("local report export hash differs from run metadata")
    export_rows = read_report(export_paths)

    with Path(movies_path).open(encoding="utf-8-sig", newline="") as f:
        expected_movies = sorted((int(r["movieId"]), r["title"]) for r in csv.DictReader(f))
    with Path(ratings_path).open(encoding="utf-8-sig", newline="") as f:
        expected_ratings = sorted(
            (int(r["userId"]), int(r["movieId"]), float(r["rating"]))
            for r in csv.DictReader(f)
        )

    spark = None
    owns_spark = False
    canonical_hashes: dict[str, str] = {}
    try:
        spark, hdfs_storage, owns_spark = _open_verifier_runtime(storage)
        movies_frame = hdfs_storage.read_parquet(expected_snapshots["movies"])
        ratings_frame = hdfs_storage.read_parquet(expected_snapshots["ratings"])
        for frame, schema in ((movies_frame, MOVIE_SCHEMA), (ratings_frame, RATING_SCHEMA)):
            if [(f.name, f.dataType) for f in frame.schema] != [(f.name, f.dataType) for f in schema]:
                raise VerificationError("invalid raw Parquet schema")
        actual_movies = [tuple(r) for r in movies_frame.collect()]
        actual_ratings = [tuple(r) for r in ratings_frame.collect()]
        _validate_raw_rows(actual_movies, "movies")
        _validate_raw_rows(actual_ratings, "ratings")
        actual_movies.sort()
        actual_ratings.sort()
        if actual_movies != expected_movies or actual_ratings != expected_ratings:
            raise VerificationError("CSV/HDFS Parquet full-value comparison failed")

        try:
            canonical_frame = hdfs_storage.read_report(report_uri)
        except Exception as exc:
            raise VerificationError("canonical HDFS report is missing, partial, or unreadable") from exc
        if [(f.name, f.dataType) for f in canonical_frame.schema] != [
            (f.name, f.dataType) for f in REPORT_SCHEMA
        ]:
            raise VerificationError("invalid canonical HDFS report schema")
        canonical_rows = [row.asDict(recursive=True) for row in canonical_frame.collect()]
        canonical_result = verify_rows(expected_movies, expected_ratings, canonical_rows)
        export_result = verify_rows(expected_movies, expected_ratings, export_rows)
        if canonical_result != export_result:
            raise VerificationError("local report export values differ from canonical HDFS report")

        # Copy the HDFS part independently and compare its bytes with the convenience export.
        with tempfile.TemporaryDirectory(prefix=".verify-report-", dir=run) as temp_dir:
            try:
                canonical_copy = hdfs_storage.copy_report_to_local(
                    report_uri, Path(temp_dir) / "canonical"
                )
            except Exception as exc:
                raise VerificationError("canonical HDFS report could not be hashed") from exc
            canonical_hashes = {
                canonical_copy.name: hashlib.sha256(canonical_copy.read_bytes()).hexdigest()
            }
        if canonical_hashes != export_hashes:
            raise VerificationError("local report export bytes differ from canonical HDFS report")
        if metrics.get("canonical_report_sha256") != canonical_hashes:
            raise VerificationError("canonical HDFS report hash differs from run metadata")

        result = canonical_result
    finally:
        if owns_spark and spark is not None:
            spark.stop()

    connection = mysql.connector.connect(
        host=config.mysql_host, port=config.mysql_port, database=config.mysql_database,
        user=config.mysql_user, password=config.mysql_password, connection_timeout=15,
    )
    client = None
    versions = {}
    try:
        client = MongoClient(
            host=config.mongo_host, port=config.mongo_port, username=config.mongo_user,
            password=config.mongo_password, authSource=config.mongo_database,
            serverSelectionTimeoutMS=15000,
        )
        mysql_version = getattr(connection, "server_info", None)
        if not isinstance(mysql_version, str):
            get_version = getattr(connection, "get_server_info", None)
            mysql_version = get_version() if callable(get_version) else None
        if isinstance(mysql_version, str) and mysql_version:
            versions["mysql"] = mysql_version
        get_info = getattr(client, "server_info", None)
        if callable(get_info):
            mongo_info = get_info()
            if isinstance(mongo_info, dict) and isinstance(mongo_info.get("version"), str):
                versions["mongodb"] = mongo_info["version"]
        cursor = connection.cursor()
        cursor.execute("SELECT movie_id,title FROM movies ORDER BY movie_id")
        actual_movies = cursor.fetchall()
        _validate_raw_rows(actual_movies, "movies")
        if actual_movies != expected_movies:
            raise VerificationError("CSV/MySQL full-value comparison failed")
        actual_ratings = [
            (r["user_id"], r["movie_id"], r["rating"])
            for r in client[config.mongo_database].ratings.find({}, {"_id": 0})
        ]
        _validate_raw_rows(actual_ratings, "ratings")
        actual_ratings.sort()
        if actual_ratings != expected_ratings:
            raise VerificationError("CSV/Mongo full-value comparison failed")
    finally:
        try:
            connection.close()
        finally:
            if client is not None:
                client.close()

    if read_ready_metadata(config) != before:
        raise VerificationError("source changed during verification")
    current_export_hashes = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted((run / "report/movies").glob("part-*.csv"))
    }
    if current_export_hashes != export_hashes:
        raise VerificationError("report changed during verification")

    # Re-read the HDFS part after the DB check to ensure it stayed immutable.
    spark = None
    final_owns_spark = False
    try:
        spark, hdfs_storage, final_owns_spark = _open_verifier_runtime(storage)
        with tempfile.TemporaryDirectory(prefix=".verify-report-final-", dir=run) as temp_dir:
            try:
                final_copy = hdfs_storage.copy_report_to_local(
                    report_uri, Path(temp_dir) / "canonical"
                )
            except Exception as exc:
                raise VerificationError("canonical HDFS report changed or became unreadable") from exc
            final_hashes = {
                final_copy.name: hashlib.sha256(final_copy.read_bytes()).hexdigest()
            }
        if final_hashes != canonical_hashes:
            raise VerificationError("canonical HDFS report changed during verification")
    finally:
        if final_owns_spark and spark is not None:
            spark.stop()

    result.update(
        run_id=config.run_id,
        source_manifest_id=before["source_manifest_id"],
        raw_comparison="all CSV–MySQL–MongoDB–HDFS Parquet values",
        canonical_report_uri=report_uri,
        rating_key_samples=[list(r) for r in expected_ratings[:10]],
    )
    result["database_versions"] = versions
    result["runtime_provenance"] = runtime_provenance()
    result["report_sha256"] = export_hashes
    result["canonical_report_sha256"] = canonical_hashes
    return result

def main(argv=None):
    from movielens_ingest.config import RunConfig, validate_run_id
    from movielens_ingest.seed import _paths_for_dataset
    from movielens_ingest.pipeline import _write_json
    import sys
    p=argparse.ArgumentParser(); p.add_argument("--run-id",required=True); p.add_argument("--project-root",type=Path,default=Path("/workspace"))
    a=p.parse_args(argv)
    run=None
    try:
        validate_run_id(a.run_id)
        run=a.project_root/"outputs"/a.run_id
        # Preflight checks belong to the verification attempt, not outside its lifecycle.
        if not run.is_dir():raise VerificationError("run directory is absent")
        (run/"verification.json").unlink(missing_ok=True)
        _write_json(run/"verification.json",{"run_id":a.run_id,"status":"running","phase":"preflight"})
        state=json.loads((run/"state.json").read_text())
        config=RunConfig.from_env(state["dataset"],a.run_id,a.project_root/"outputs")
        movies,ratings,source_id=_paths_for_dataset(a.project_root,config.dataset)
        if source_id!=state["source_manifest_id"]:raise VerificationError("CSV manifest identity differs from run")
        print(json.dumps(verify_run(config,movies,ratings),ensure_ascii=False,indent=2));return 0
    except Exception as exc:
        if run is not None and run.is_dir():
            try:_write_json(run/"verification.json",{"run_id":a.run_id,"status":"failed","error_type":type(exc).__name__})
            except OSError:(run/"verification.json").unlink(missing_ok=True)
        print(f"verification failed ({type(exc).__name__}); inspect verification.json",file=sys.stderr)
        return 2

if __name__=="__main__": raise SystemExit(main())
