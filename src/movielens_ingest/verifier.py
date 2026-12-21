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

def verify_run(config, movies_path, ratings_path):
    """Invalidate the previous attempt before checking anything; publish pass last."""
    from movielens_ingest.pipeline import _write_json
    path = config.run_dir / "verification.json"
    lifecycle = {"run_id": config.run_id, "verification_attempt_id": uuid4().hex,
                 "started_at": datetime.now(timezone.utc).isoformat()}
    try:
        path.unlink(missing_ok=True)
        _write_json(path, {**lifecycle, "status": "running"})
        result = _verify_run(config, movies_path, ratings_path)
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

def _verify_run(config, movies_path, ratings_path):
    from movielens_ingest.pipeline import _new_spark_session
    from movielens_ingest.provenance import runtime_provenance
    from movielens_ingest.sources import read_ready_metadata, MOVIE_SCHEMA, RATING_SCHEMA
    import mysql.connector
    from pymongo import MongoClient
    run=config.run_dir
    metrics=json.loads((run/"metrics.json").read_text())
    if metrics["status"]!="success": raise VerificationError("run is not successful")
    before=read_ready_metadata(config)
    if metrics["source_manifest_id"]!=before["source_manifest_id"]: raise VerificationError("source ID differs from run")
    report_paths=sorted((run/"report/movies").glob("part-*.csv"))
    report_hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in report_paths}
    result=verify_report(movies_path,ratings_path,report_paths)
    with Path(movies_path).open(encoding="utf-8-sig",newline="") as f:
        expected_movies=sorted((int(r["movieId"]),r["title"]) for r in csv.DictReader(f))
    with Path(ratings_path).open(encoding="utf-8-sig",newline="") as f:
        expected_ratings=sorted((int(r["userId"]),int(r["movieId"]),float(r["rating"])) for r in csv.DictReader(f))
    s=_new_spark_session()
    try:
        movies_frame=s.read.parquet(str(run/"raw/movies"))
        ratings_frame=s.read.parquet(str(run/"raw/ratings"))
        for frame, schema in ((movies_frame, MOVIE_SCHEMA), (ratings_frame, RATING_SCHEMA)):
            if [(f.name, f.dataType) for f in frame.schema] != [(f.name, f.dataType) for f in schema]:
                raise VerificationError("invalid raw Parquet schema")
        actual_movies=[tuple(r) for r in movies_frame.collect()]
        actual_ratings=[tuple(r) for r in ratings_frame.collect()]
        _validate_raw_rows(actual_movies, "movies"); _validate_raw_rows(actual_ratings, "ratings")
        actual_movies.sort(); actual_ratings.sort()
        if actual_movies!=expected_movies or actual_ratings!=expected_ratings: raise VerificationError("CSV/Parquet full-value comparison failed")
    finally: s.stop()
    c=mysql.connector.connect(host=config.mysql_host,port=config.mysql_port,database=config.mysql_database,user=config.mysql_user,password=config.mysql_password,connection_timeout=15)
    client=None
    versions={}
    try:
        client=MongoClient(host=config.mongo_host,port=config.mongo_port,username=config.mongo_user,password=config.mongo_password,authSource=config.mongo_database,serverSelectionTimeoutMS=15000)
        mysql_version=getattr(c, "server_info", None)
        if not isinstance(mysql_version, str):
            get_version=getattr(c, "get_server_info", None)
            mysql_version=get_version() if callable(get_version) else None
        if isinstance(mysql_version, str) and mysql_version: versions["mysql"]=mysql_version
        get_info=getattr(client, "server_info", None)
        if callable(get_info):
            mongo_info=get_info()
            if isinstance(mongo_info, dict) and isinstance(mongo_info.get("version"), str):
                versions["mongodb"]=mongo_info["version"]
        q=c.cursor(); q.execute("SELECT movie_id,title FROM movies ORDER BY movie_id")
        actual_movies=q.fetchall()
        _validate_raw_rows(actual_movies, "movies")
        if actual_movies!=expected_movies: raise VerificationError("CSV/MySQL full-value comparison failed")
        actual=[(r["user_id"],r["movie_id"],r["rating"]) for r in client[config.mongo_database].ratings.find({}, {"_id":0})]
        _validate_raw_rows(actual, "ratings")
        actual.sort()
        if actual!=expected_ratings: raise VerificationError("CSV/Mongo full-value comparison failed")
    finally:
        try: c.close()
        finally:
            if client is not None: client.close()
    if read_ready_metadata(config)!=before: raise VerificationError("source changed during verification")
    current_hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in sorted((run/"report/movies").glob("part-*.csv"))}
    if current_hashes != report_hashes: raise VerificationError("report changed during verification")
    result.update(run_id=config.run_id,source_manifest_id=before["source_manifest_id"],raw_comparison="all CSV–DB–Parquet values",rating_key_samples=[list(r) for r in expected_ratings[:10]])
    result["database_versions"]=versions
    result["runtime_provenance"]=runtime_provenance()
    result["report_sha256"]=report_hashes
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
