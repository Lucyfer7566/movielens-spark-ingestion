"""HDFS filesystem operations used by the run lifecycle."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession  # type: ignore[import-not-found]
from pyspark.sql.types import StructType  # type: ignore[import-not-found]


class HdfsPathExistsError(FileExistsError):
    """An HDFS run path is already owned by a previous or concurrent run."""


class HdfsStorage:
    """Thin Hadoop FileSystem adapter; all data paths must be explicit HDFS URIs."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.jvm = spark._jvm
        self.configuration = spark._jsc.hadoopConfiguration()

    def _path_and_fs(self, uri: str):
        path = self.jvm.org.apache.hadoop.fs.Path(uri)
        if path.toUri().getScheme() != "hdfs":
            raise ValueError("HDFS storage requires an explicit hdfs:// URI")
        return path, path.getFileSystem(self.configuration)

    def reserve_run(self, run_uri: str) -> None:
        """Create a durable, exclusive reservation marker without deleting stale paths."""
        run_path, filesystem = self._path_and_fs(run_uri)
        if filesystem.exists(run_path):
            raise HdfsPathExistsError(f"HDFS run path already exists: {run_uri}")
        if not filesystem.mkdirs(run_path) and not filesystem.exists(run_path):
            raise OSError(f"could not create HDFS run path: {run_uri}")

        marker = self.jvm.org.apache.hadoop.fs.Path(run_path, "_RESERVED")
        try:
            stream = filesystem.create(marker, False)
        except Exception as exc:
            if filesystem.exists(marker):
                raise HdfsPathExistsError(f"HDFS run path already reserved: {run_uri}") from exc
            raise
        try:
            stream.writeUTF(run_uri)
        finally:
            stream.close()

    def write_parquet(self, frame: DataFrame, uri: str) -> None:
        self._path_and_fs(uri)
        frame.write.mode("errorifexists").parquet(uri)

    def read_parquet(self, uri: str, schema: StructType | None = None) -> DataFrame:
        self._path_and_fs(uri)
        if schema is None:
            return self.spark.read.parquet(uri)
        return self.spark.read.schema(schema).parquet(uri)

    def write_report(self, frame: DataFrame, uri: str) -> None:
        """Write the canonical single-part CSV report to its reserved HDFS path."""
        self._path_and_fs(uri)
        from movielens_ingest.transforms import write_report

        write_report(frame, uri)

    def _report_part(self, uri: str):
        """Require a completed report directory with exactly one CSV part."""
        directory, filesystem = self._path_and_fs(uri)
        if not filesystem.exists(directory):
            raise FileNotFoundError(f"HDFS report does not exist: {uri}")
        marker = self.jvm.org.apache.hadoop.fs.Path(directory, "_SUCCESS")
        if not filesystem.isFile(marker):
            raise OSError(f"HDFS report is incomplete (missing _SUCCESS): {uri}")
        statuses = filesystem.listStatus(directory)
        parts = [
            item for item in statuses
            if item.isFile()
            and item.getPath().getName().startswith("part-")
            and item.getPath().getName().endswith(".csv")
        ]
        if len(parts) != 1:
            raise OSError(f"HDFS report must contain exactly one CSV part: {uri}")
        return filesystem, parts[0].getPath()

    def read_report(self, uri: str) -> DataFrame:
        """Read back and schema-check the canonical HDFS CSV report."""
        self._report_part(uri)
        from movielens_ingest.transforms import REPORT_SCHEMA

        return (
            self.spark.read.schema(REPORT_SCHEMA)
            .option("header", True)
            .option("nullValue", "")
            .option("escape", '"')
            .option("mode", "FAILFAST")
            .csv(uri)
        )

    def copy_report_to_local(self, uri: str, local_dir: Path) -> Path:
        """Copy the exact canonical HDFS CSV part to a new local export directory."""
        source_fs, source_path = self._report_part(uri)
        local_dir = Path(local_dir)
        local_dir.mkdir(parents=True, exist_ok=False)
        local_file = local_dir / source_path.getName()
        target_path = self.jvm.org.apache.hadoop.fs.Path(str(local_file.resolve()))
        target_fs = target_path.getFileSystem(self.configuration)
        copied = self.jvm.org.apache.hadoop.fs.FileUtil.copy(
            source_fs, source_path, target_fs, target_path, False, self.configuration
        )
        if not copied or not local_file.is_file():
            raise OSError(f"could not export canonical HDFS report: {uri}")
        return local_file
