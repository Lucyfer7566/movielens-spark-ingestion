from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from pyspark.sql import SparkSession  # type: ignore[import-not-found]

from movielens_ingest.storage import HdfsPathExistsError, HdfsStorage


def test_spark_writes_and_reads_parquet_on_hdfs():
    """Exercise the bundled Spark/Hadoop client against the Compose NameNode."""
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("BDA501HdfsParquetSmoke")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    uri = f"{os.environ['HDFS_BASE_URI']}/_smoke/spark-integration-{uuid4().hex}"
    j_path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = None
    try:
        fs = j_path.getFileSystem(spark._jsc.hadoopConfiguration())
        assert fs.getUri().getScheme() == "hdfs"
        assert not fs.exists(j_path), f"unique smoke destination unexpectedly exists: {uri}"
        expected = [(7, "Seven"), (9, "Nine")]
        spark.createDataFrame(expected, ["id", "label"]).write.mode("errorifexists").parquet(uri)
        actual = sorted(
            (row.id, row.label) for row in spark.read.parquet(uri).collect()
        )
        assert actual == expected
    finally:
        try:
            if fs is not None:
                fs.delete(j_path, True)
        finally:
            spark.stop()


def test_hdfs_report_readback_preserves_embedded_quotes_commas_and_unicode():
    """The canonical Spark CSV reader must decode writer-escaped titles losslessly."""
    from uuid import uuid4

    from movielens_ingest.transforms import REPORT_SCHEMA

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("BDA501HdfsCsvRoundTrip")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    uri = f"{os.environ['HDFS_BASE_URI']}/_smoke/report-{uuid4().hex}"
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = None
    title = '11\'09"01, Amélie'
    try:
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        report = spark.createDataFrame([(7789, title, 2, 4.5)], REPORT_SCHEMA)
        storage = HdfsStorage(spark)
        storage.write_report(report, uri)
        actual = storage.read_report(uri).first()
        assert actual.title == title
        assert actual.rating_count == 2
        assert actual.avg_rating == 4.5
    finally:
        try:
            if fs is not None:
                fs.delete(path, True)
        finally:
            spark.stop()


def test_concurrent_hdfs_reservation_allows_exactly_one_owner():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("BDA501HdfsReservationRace")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    uri = f"{os.environ['HDFS_BASE_URI']}/_smoke/reservation-{uuid4().hex}"
    storage = HdfsStorage(spark)

    def reserve():
        try:
            storage.reserve_run(uri)
            return "reserved"
        except HdfsPathExistsError:
            return "occupied"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _: reserve(), range(2)))
        assert sorted(outcomes) == ["occupied", "reserved"]
    finally:
        spark.stop()
