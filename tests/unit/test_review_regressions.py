"""Real Spark/JAR probes; database adapters replaced only for isolated fault injection."""
import json
from dataclasses import replace
from types import SimpleNamespace
import pytest
from pyspark.sql.types import StringType, IntegerType, DoubleType
from movielens_ingest import pipeline, sources, seed
from movielens_ingest.config import RunConfig
from movielens_ingest.profile_data import DataValidationError, profile_csvs


class LocalHdfsStorage:
    def __init__(self, root, spark):
        self.root = root
        self.spark = spark

    def _path(self, uri):
        return self.root / uri.split("/bda501/", 1)[1]

    def reserve_run(self, uri):
        path = self._path(uri)
        if path.exists():
            raise pipeline.HdfsPathExistsError(uri)
        path.mkdir(parents=True)

    def write_parquet(self, frame, uri):
        frame.write.mode("errorifexists").parquet(str(self._path(uri)))

    def read_parquet(self, uri, schema):
        return self.spark.read.schema(schema).parquet(str(self._path(uri)))


@pytest.fixture(scope="module")
def spark():
    s=pipeline._new_spark_session();s.conf.set("spark.sql.shuffle.partitions","1")
    yield s
    s.stop()

@pytest.fixture
def config(tmp_path):
    return RunConfig("fixture","review",tmp_path,"unused",3306,"unused","unused","not-a-real-secret",mongo_host="unused",mongo_database="unused",mongo_user="unused",mongo_password="unused",hdfs_base_uri="hdfs://namenode:9000/bda501")

@pytest.mark.parametrize("field",["user_id","movie_id"])
def test_real_mongo_converter_fractional_id_cannot_pass_ingestion(spark, config, field):
    document={"user_id":10,"movie_id":1,"rating":4.0,"_user_id_type":"int","_movie_id_type":"int"}
    document[field]=10.75 if field=="user_id" else 1.5
    document["_"+field+"_type"]="double"
    class RealConverterReader:
        def format(self,*a):return self
        def option(self,*a):return self
        def schema(self,schema):self.output_schema=schema;return self
        def load(self):
            j=spark._jvm
            options=j.java.util.HashMap();options.put("mode","PERMISSIVE");options.put("database","unused");options.put("collection","unused")
            rc=j.com.mongodb.spark.sql.connector.config.MongoConfig.readConfig(options)
            js=spark._jsparkSession.parseDataType(self.output_schema.json())
            converter=j.com.mongodb.spark.sql.connector.schema.BsonDocumentToRowConverter(js,rc)
            row=converter.toInternalRow(j.org.bson.BsonDocument.parse(json.dumps(document))).get()
            values=[]
            for i,f in enumerate(self.output_schema):
                if row.isNullAt(i):values.append(None)
                elif isinstance(f.dataType,StringType):values.append(row.getUTF8String(i).toString())
                elif isinstance(f.dataType,IntegerType):values.append(row.getInt(i))
                elif isinstance(f.dataType,DoubleType):values.append(row.getDouble(i))
                else:raise AssertionError(f.dataType)
            return spark.createDataFrame([tuple(values)],self.output_schema)
    with pytest.raises(sources.SourceReadError,match="integer"):
        sources.read_ratings(SimpleNamespace(read=RealConverterReader()),config)

@pytest.mark.parametrize("failure_point",["state","metrics","shutdown"])
def test_terminal_failure_never_leaves_success_metrics(spark,config,monkeypatch,failure_point):
    m=spark.createDataFrame([(1,"A")],sources.MOVIE_SCHEMA)
    r=spark.createDataFrame([(10,1,4.0)],sources.RATING_SCHEMA)
    metadata={"dataset":"fixture","source_manifest_id":"a"*64,"movies_rows":1,"ratings_rows":1,"status":"ready"}
    monkeypatch.setattr(pipeline,"read_ready_metadata",lambda c:dict(metadata))
    monkeypatch.setattr(pipeline,"read_movies",lambda *a:m)
    monkeypatch.setattr(pipeline,"read_ratings",lambda *a:r)
    original=pipeline._write_json
    def failing_write(path,payload):
        if path.name=="state.json" and payload.get("status")=="success" and failure_point=="state":raise OSError("injected state write failure")
        original(path,payload)
        if path.name=="metrics.json" and failure_point=="metrics":raise OSError("injected failure after metrics replace")
    monkeypatch.setattr(pipeline,"_write_json",failing_write)
    class OwnedSpark:
        def __getattr__(self,name):return getattr(spark,name)
        def stop(self):raise RuntimeError("injected shutdown failure")
    monkeypatch.setattr(pipeline,"_new_spark_session",lambda:OwnedSpark())
    with pytest.raises(pipeline.PipelineError):
        pipeline.run_pipeline(config,spark=None if failure_point=="shutdown" else spark)
    assert not (config.run_dir/"metrics.json").exists()
    assert json.loads((config.run_dir/"state.json").read_text())["status"]=="failed"
    assert (config.run_dir/"failure.json").exists()

@pytest.mark.parametrize("file_name,record",[("movies.csv",","),("ratings.csv",",,")])
def test_empty_csv_record_rejected_before_any_database_connection(tmp_path,monkeypatch,file_name,record):
    m=tmp_path/"movies.csv";r=tmp_path/"ratings.csv"
    m.write_text("movieId,title\n1,A\n");r.write_text("userId,movieId,rating\n10,1,4.0\n")
    target=tmp_path/file_name
    target.write_text(target.read_text()+record+"\n")
    connections=[]
    monkeypatch.setattr(seed,"_connect_mysql",lambda:connections.append("mysql"))
    monkeypatch.setattr(seed,"_connect_mongo",lambda:connections.append("mongo"))
    with pytest.raises(DataValidationError,match="empty record"):
        profile_csvs(m,r)
    with pytest.raises(seed.SeedError,match="empty record"):
        seed.seed_dataset(m,r,"a"*64,"fixture")
    assert connections==[]
