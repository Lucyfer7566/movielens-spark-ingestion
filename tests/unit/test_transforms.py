import pytest
from pyspark.sql import SparkSession
from movielens_ingest.sources import MOVIE_SCHEMA, RATING_SCHEMA
from movielens_ingest.transforms import build_report, audit_report

@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("report-test").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","1").getOrCreate()
    yield s
    s.stop()

@pytest.mark.parametrize("empty", [False, True])
def test_report_preserves_titles_and_null_average(spark, empty):
    m = spark.createDataFrame([(1,"Amélie, film"),(2,"B"),(3,"C")], MOVIE_SCHEMA)
    r = spark.createDataFrame([] if empty else [(10,1,4.0),(11,1,5.0),(10,2,2.5)], RATING_SCHEMA)
    report = build_report(m,r)
    actual = [(x.movie_id,x.title,x.rating_count,x.avg_rating) for x in report.orderBy("movie_id").collect()]
    assert actual == ([(1,"Amélie, film",0,None),(2,"B",0,None),(3,"C",0,None)] if empty else [(1,"Amélie, film",2,4.5),(2,"B",1,2.5),(3,"C",0,None)])
    result = audit_report(report,m,r)
    assert result["report_rows"] == 3
    assert result["total_rating_count"] == (0 if empty else 3)
def test_csv_roundtrip_preserves_quotes_commas_and_unicode(spark, tmp_path):
    import csv
    from movielens_ingest.transforms import write_report
    title=' 11\'09"01, Amélie '
    m=spark.createDataFrame([(7789,title)],MOVIE_SCHEMA)
    r=spark.createDataFrame([(10,7789,4.0)],RATING_SCHEMA)
    write_report(build_report(m,r),tmp_path/"report")
    rows=[x for p in (tmp_path/"report").glob("part-*.csv") for x in csv.DictReader(p.open())]
    assert rows[0]["title"]==title
