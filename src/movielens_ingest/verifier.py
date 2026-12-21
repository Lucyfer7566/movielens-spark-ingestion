"""Independent standard-library arithmetic; Spark is used only to read Parquet."""
from __future__ import annotations
import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path

class VerificationError(ValueError): pass

def read_report(paths):
    rows=[]
    for path in paths:
        with Path(path).open(encoding="utf-8",newline="") as f:
            reader=csv.DictReader(f)
            if reader.fieldnames != ["movie_id","title","rating_count","avg_rating"]:
                raise VerificationError("invalid report CSV schema")
            rows.extend(reader)
    return rows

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
            mid=int(row["movie_id"]); count=int(row["rating_count"])
            value=row["avg_rating"]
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
    from movielens_ingest.pipeline import _new_spark_session, _write_json
    from movielens_ingest.sources import read_ready_metadata
    import mysql.connector
    from pymongo import MongoClient
    run=config.run_dir
    metrics=json.loads((run/"metrics.json").read_text())
    if metrics["status"]!="success": raise VerificationError("run is not successful")
    before=read_ready_metadata(config)
    if metrics["source_manifest_id"]!=before["source_manifest_id"]: raise VerificationError("source ID differs from run")
    result=verify_report(movies_path,ratings_path,sorted((run/"report/movies").glob("part-*.csv")))
    with Path(movies_path).open(encoding="utf-8-sig",newline="") as f:
        expected_movies=sorted((int(r["movieId"]),r["title"]) for r in csv.DictReader(f))
    with Path(ratings_path).open(encoding="utf-8-sig",newline="") as f:
        expected_ratings=sorted((int(r["userId"]),int(r["movieId"]),float(r["rating"])) for r in csv.DictReader(f))
    s=_new_spark_session()
    try:
        actual_movies=sorted(tuple(r) for r in s.read.parquet(str(run/"raw/movies")).collect())
        actual_ratings=sorted(tuple(r) for r in s.read.parquet(str(run/"raw/ratings")).collect())
        if actual_movies!=expected_movies or actual_ratings!=expected_ratings: raise VerificationError("CSV/Parquet full-value comparison failed")
    finally: s.stop()
    c=mysql.connector.connect(host=config.mysql_host,port=config.mysql_port,database=config.mysql_database,user=config.mysql_user,password=config.mysql_password,connection_timeout=15)
    client=MongoClient(host=config.mongo_host,port=config.mongo_port,username=config.mongo_user,password=config.mongo_password,authSource=config.mongo_database,serverSelectionTimeoutMS=15000)
    try:
        q=c.cursor(); q.execute("SELECT movie_id,title FROM movies ORDER BY movie_id")
        if q.fetchall()!=expected_movies: raise VerificationError("CSV/MySQL full-value comparison failed")
        actual=sorted((r["user_id"],r["movie_id"],float(r["rating"])) for r in client[config.mongo_database].ratings.find({}, {"_id":0}))
        if actual!=expected_ratings: raise VerificationError("CSV/Mongo full-value comparison failed")
    finally: c.close(); client.close()
    if read_ready_metadata(config)!=before: raise VerificationError("source changed during verification")
    result.update(run_id=config.run_id,source_manifest_id=before["source_manifest_id"],raw_comparison="all CSV–DB–Parquet values",rating_key_samples=[list(r) for r in expected_ratings[:10]])
    _write_json(run/"verification.json",result)
    return result

def main(argv=None):
    from movielens_ingest.config import RunConfig
    from movielens_ingest.seed import _paths_for_dataset
    p=argparse.ArgumentParser(); p.add_argument("--run-id",required=True); p.add_argument("--project-root",type=Path,default=Path("/workspace"))
    a=p.parse_args(argv)
    # Validate ID before using it in a path.
    from movielens_ingest.config import validate_run_id
    validate_run_id(a.run_id)
    state=json.loads((a.project_root/"outputs"/a.run_id/"state.json").read_text())
    config=RunConfig.from_env(state["dataset"],a.run_id,a.project_root/"outputs")
    movies,ratings,source_id=_paths_for_dataset(a.project_root,config.dataset)
    if source_id!=state["source_manifest_id"]: raise VerificationError("CSV manifest identity differs from run")
    print(json.dumps(verify_run(config,movies,ratings),ensure_ascii=False,indent=2)); return 0

if __name__=="__main__": raise SystemExit(main())
