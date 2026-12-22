"""Audit gates: real CSV/Spark data, isolated read-only database adapters."""
import hashlib
import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from movielens_ingest import pipeline, seed, sources, verifier
from movielens_ingest.config import RunConfig
from movielens_ingest.profile_data import DataValidationError, profile_csvs


class LocalVerifierStorage:
    """Local filesystem test double for HDFS APIs; Spark still reads real Parquet."""
    def __init__(self, spark, root):
        self.spark = spark
        self.root = Path(root)

    def path(self, uri):
        return self.root / urlsplit(uri).path.lstrip("/")

    def read_parquet(self, uri, schema=None):
        reader = self.spark.read
        if schema is not None:
            reader = reader.schema(schema)
        return reader.parquet(str(self.path(uri)))

    def read_report(self, uri):
        path = self.path(uri)
        if not (path / "_SUCCESS").is_file():
            raise OSError("canonical report is incomplete")
        parts = sorted(path.glob("part-*.csv"))
        if len(parts) != 1:
            raise OSError("canonical report must contain one CSV part")
        from movielens_ingest.transforms import REPORT_SCHEMA
        return (self.spark.read.schema(REPORT_SCHEMA).option("header", True)
                .option("nullValue", "").option("mode", "FAILFAST").csv(str(path)))

    def copy_report_to_local(self, uri, local_dir):
        source = sorted(self.path(uri).glob("part-*.csv"))[0]
        local_dir = Path(local_dir)
        local_dir.mkdir(parents=True, exist_ok=False)
        target = local_dir / source.name
        shutil.copy2(source, target)
        return target


@pytest.fixture
def csvs(tmp_path):
    movies = tmp_path / "movies.csv"
    ratings = tmp_path / "ratings.csv"
    movies.write_text("movieId,title\n1,A\n")
    ratings.write_text("userId,movieId,rating\n")
    return movies, ratings


@pytest.mark.parametrize("record", ["1,A,0", "1,A,0,,EXTRA"])
def test_report_rejects_wrong_record_width(csvs, tmp_path, record):
    report = tmp_path / "report.csv"
    report.write_text("movie_id,title,rating_count,avg_rating\n" + record + "\n")
    with pytest.raises(verifier.VerificationError):
        verifier.verify_report(*csvs, [report])


@pytest.mark.parametrize("field,value", [("movie_id", 1.9), ("rating_count", 1.9),
    ("movie_id", True), ("rating_count", True), ("avg_rating", True), ("movie_id", "1.5")])
def test_report_rejects_lossy_or_boolean_numbers(field, value):
    row = {"movie_id": 1, "title": "A", "rating_count": 1, "avg_rating": 1.0}
    row[field] = value
    with pytest.raises(verifier.VerificationError):
        verifier.verify_rows([(1, "A")], [(10, 1, 1.0)], [row])


@pytest.mark.parametrize("target,header,record", [
    (0, "movieId,title,movieId", "999,A,1"),
    (1, "userId,movieId,rating,rating", "10,1,0.5,4.0"),
    (0, "movieId,title,genres,genres", "1,A,x,y"),
])
def test_duplicate_headers_rejected_before_database(csvs, monkeypatch, target, header, record):
    csvs[target].write_text(header + "\n" + record + "\n")
    connections = []
    monkeypatch.setattr(seed, "_connect_mysql", lambda: connections.append("mysql"))
    monkeypatch.setattr(seed, "_connect_mongo", lambda: connections.append("mongo"))
    with pytest.raises(DataValidationError, match="duplicate.*column|duplicate.*header"):
        profile_csvs(*csvs)
    with pytest.raises(seed.SeedError, match="duplicate.*column|duplicate.*header"):
        seed.seed_dataset(*csvs, "a" * 64, "fixture")
    assert connections == []


def test_legitimate_extra_headers_and_zero_ratings_allowed(csvs):
    csvs[0].write_text("movieId,title,genres\n1,A,Drama\n")
    csvs[1].write_text("userId,movieId,rating,timestamp\n")
    assert profile_csvs(*csvs)["ratings_rows"] == 0
    result = verifier.verify_rows([(1, "A")], [], [{"movie_id":"1", "title":"A", "rating_count":"0", "avg_rating":""}])
    assert result["sample_movies"][0]["avg_rating"] is None


def metadata_adapters(data, mysql_count=1, mongo_count=1):
    class Cursor:
        def execute(self, sql, *args): self.sql = sql
        def fetchone(self):
            if self.sql.startswith("SHOW"): return ("seed_metadata",)
            if "COUNT(*)" in self.sql: return (mysql_count,)
            return tuple(data[k] for k in ("dataset", "source_manifest_id", "movies_rows", "ratings_rows", "status"))
        def close(self): pass
    mongo = SimpleNamespace(find_one=lambda *a: dict(data), count_documents=lambda *a: mongo_count)
    return SimpleNamespace(cursor=Cursor), {"seed_metadata": mongo}


READY = {"dataset":"fixture", "source_manifest_id":"a" * 64, "movies_rows":1, "ratings_rows":0, "status":"ready"}


@pytest.mark.parametrize("field,value", [
    ("dataset", "other"), ("source_manifest_id", "A" * 64),
    ("source_manifest_id", "a" * 63), ("source_manifest_id", " " + "a" * 64),
    ("source_manifest_id", None), ("movies_rows", True), ("movies_rows", 1.0),
    ("movies_rows", "1"), ("movies_rows", 0), ("movies_rows", -1),
    ("ratings_rows", False), ("ratings_rows", 0.0), ("ratings_rows", "0"),
    ("ratings_rows", -1), ("status", "pending"),
])
def test_readiness_rejects_invalid_shared_metadata(field, value):
    data = {**READY, field:value}
    with pytest.raises(seed.SeedError):
        seed.load_ready_metadata(*metadata_adapters(data))


@pytest.mark.parametrize("mysql_count,mongo_count", [(2, 1), (1, 2), (0, 1), (1, 0)])
def test_readiness_requires_exactly_one_record_per_database(mysql_count, mongo_count):
    with pytest.raises(seed.SeedError):
        seed.load_ready_metadata(*metadata_adapters(READY, mysql_count, mongo_count))


def test_readiness_allows_zero_ratings():
    assert seed.load_ready_metadata(*metadata_adapters(READY)) == READY


@pytest.fixture(scope="module")
def spark():
    session = pipeline._new_spark_session()
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


@pytest.fixture

def run_setup(csvs, tmp_path, monkeypatch, spark):
    config = RunConfig("fixture", "audit", tmp_path / "outputs", "unused", 3306, "unused", "unused", "unused",
        mongo_host="unused", mongo_database="unused", mongo_user="unused", mongo_password="unused",
        hdfs_base_uri="hdfs://namenode:9000/bda501")
    run = config.run_dir
    csvs[1].write_text("userId,movieId,rating\n1,1,1.0\n")
    storage = LocalVerifierStorage(spark, tmp_path / "hdfs")
    snapshots = {"movies": f"{config.hdfs_run_uri}/raw/movies", "ratings": f"{config.hdfs_run_uri}/raw/ratings"}
    for table, records, schema in (
        ("movies", [(1, "A")], "movie_id int,title string"),
        ("ratings", [(1, 1, 1.0)], "user_id int,movie_id int,rating double"),
    ):
        target = storage.path(snapshots[table])
        target.parent.mkdir(parents=True, exist_ok=True)
        spark.createDataFrame(records, schema).write.parquet(str(target))
    report_uri = f"{config.hdfs_run_uri}/report/movies"
    canonical_dir = storage.path(report_uri)
    canonical_dir.mkdir(parents=True, exist_ok=True)
    canonical_part = canonical_dir / "part-00000.csv"
    report_bytes = b'"movie_id","title","rating_count","avg_rating"\n"1","A","1","1.0"\n'
    canonical_part.write_bytes(report_bytes)
    (canonical_dir / "_SUCCESS").touch()
    report_dir = run / "report/movies"
    report_dir.mkdir(parents=True)
    report_part = report_dir / canonical_part.name
    shutil.copy2(canonical_part, report_part)
    report_digest = hashlib.sha256(report_part.read_bytes()).hexdigest()
    metrics = {
        "status": "success", "source_manifest_id": "a" * 64,
        "hdfs_run_uri": config.hdfs_run_uri, "snapshots": snapshots,
        "report_uri": report_uri,
        "report_sha256": {report_part.name: report_digest},
        "canonical_report_sha256": {canonical_part.name: report_digest},
    }
    (run / "metrics.json").write_text(json.dumps(metrics))
    class BorrowedSpark:
        read = spark.read
        def stop(self): pass
    monkeypatch.setattr(pipeline, "_new_spark_session", BorrowedSpark)
    monkeypatch.setattr(sources, "read_ready_metadata", lambda c: dict(READY))
    state = {"movies":[(1,"A")], "ratings":[{"user_id":1,"movie_id":1,"rating":1.0}]}
    class Cursor:
        def execute(self, *a): pass
        def fetchall(self): return state["movies"]
    connection = SimpleNamespace(cursor=Cursor, close=lambda:None, get_server_info=lambda:"8.4.audit")
    class Client:
        def __init__(self, **kwargs): pass
        def __getitem__(self, name): return SimpleNamespace(ratings=SimpleNamespace(find=lambda *a:state["ratings"]))
        def close(self): pass
        def server_info(self): return {"version":"7.0.audit"}
    import mysql.connector
    import pymongo
    monkeypatch.setattr(mysql.connector, "connect", lambda **kw:connection)
    monkeypatch.setattr(pymongo, "MongoClient", Client)
    return config, csvs, state, storage

@pytest.mark.parametrize("location,field", [("mysql", "movie_id"), ("mongo", "user_id"), ("mongo", "movie_id"), ("mongo", "rating")])
def test_raw_database_boolean_is_not_numeric_one(run_setup, location, field):
    config, csvs, state, storage = run_setup
    if location == "mysql": state["movies"] = [(True,"A")]
    else: state["ratings"][0][field] = True
    with pytest.raises(verifier.VerificationError):
        verifier.verify_run(config, *csvs, storage=storage)


@pytest.mark.parametrize("table,schema,record", [
    ("movies", "movie_id boolean,title string", (True,"A")),
    ("movies", "movie_id double,title string", (1.0,"A")),
    ("ratings", "user_id int,movie_id boolean,rating double", (1,True,1.0)),
    ("ratings", "user_id int,movie_id int,rating boolean", (1,1,True)),
])
def test_real_parquet_rejects_numeric_type_confusion(run_setup, spark, table, schema, record):
    config, csvs, _, storage = run_setup
    metrics = json.loads((config.run_dir / "metrics.json").read_text())
    target = storage.path(metrics["snapshots"][table])
    spark.createDataFrame([record], schema).write.mode("overwrite").parquet(str(target))
    with pytest.raises(verifier.VerificationError):
        verifier.verify_run(config, *csvs, storage=storage)


def test_reverification_failure_invalidates_previous_pass_and_preserves_metrics(run_setup):
    config, csvs, _, storage = run_setup
    assert verifier.verify_run(config, *csvs, storage=storage)["status"] == "passed"
    metrics = (config.run_dir / "metrics.json").read_bytes()
    csvs[0].write_text("movieId,title\n1,changed\n")
    with pytest.raises(verifier.VerificationError):
        verifier.verify_run(config, *csvs, storage=storage)
    assert json.loads((config.run_dir / "verification.json").read_text())["status"] == "failed"
    assert (config.run_dir / "metrics.json").read_bytes() == metrics


def test_successful_verification_records_observed_database_versions(run_setup):
    config, csvs, _, storage = run_setup
    result = verifier.verify_run(config, *csvs, storage=storage)
    assert result["database_versions"] == {"mysql":"8.4.audit", "mongodb":"7.0.audit"}
    assert json.loads((config.run_dir / "verification.json").read_text())["database_versions"] == result["database_versions"]


def test_verification_binds_current_runtime_and_report_bytes(run_setup):
    import hashlib
    from movielens_ingest.provenance import runtime_provenance
    config, csvs, _, storage = run_setup
    report = config.run_dir / "report/movies/part-00000.csv"
    result = verifier.verify_run(config, *csvs, storage=storage)
    assert result["runtime_provenance"] == runtime_provenance()
    assert result["report_sha256"] == {report.name: hashlib.sha256(report.read_bytes()).hexdigest()}
    saved = json.loads((config.run_dir / "verification.json").read_text())
    assert saved == result


def test_report_changed_during_verification_cannot_get_pass(run_setup, monkeypatch):
    config, csvs, _, storage = run_setup
    calls = []
    def metadata(c):
        calls.append(None)
        if len(calls) == 2:
            (config.run_dir / "report/movies/part-00000.csv").write_text("tampered\n")
        return dict(READY)
    monkeypatch.setattr(sources, "read_ready_metadata", metadata)
    with pytest.raises(verifier.VerificationError, match="report changed"):
        verifier.verify_run(config, *csvs, storage=storage)
    assert json.loads((config.run_dir / "verification.json").read_text())["status"] == "failed"


@pytest.mark.parametrize("tamper", ["title", "average", "incomplete"])
def test_independent_verifier_reads_and_rejects_bad_hdfs_canonical_report(run_setup, tamper):
    config, csvs, _, storage = run_setup
    metrics = json.loads((config.run_dir / "metrics.json").read_text())
    canonical_dir = storage.path(metrics["report_uri"])
    part = sorted(canonical_dir.glob("part-*.csv"))[0]
    if tamper == "title":
        part.write_bytes(part.read_bytes().replace(b'"1","A"', b'"1","WRONG"'))
    elif tamper == "average":
        part.write_bytes(part.read_bytes().replace(b'"1.0"', b'"2.0"'))
    else:
        (canonical_dir / "_SUCCESS").unlink()

    with pytest.raises(verifier.VerificationError):
        verifier.verify_run(config, *csvs, storage=storage)
    assert json.loads((config.run_dir / "verification.json").read_text())["status"] == "failed"


def test_independent_verifier_rejects_local_export_not_matching_hdfs_bytes(run_setup):
    config, csvs, _, storage = run_setup
    local_part = sorted((config.run_dir / "report/movies").glob("part-*.csv"))[0]
    local_part.write_bytes(local_part.read_bytes().replace(b'"1","A"', b'"1","WRONG"'))

    with pytest.raises(verifier.VerificationError):
        verifier.verify_run(config, *csvs, storage=storage)
