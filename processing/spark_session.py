"""
GameSight Analytics – Spark Session Factory
=============================================
Creates a configured SparkSession with Delta Lake support
that can be shared across all processing modules.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession
from config.settings import SparkConfig, DeltaLakeConfig


def _configure_windows_hadoop_home() -> None:
    """Set HADOOP_HOME for local Windows runs when winutils.exe exists in project."""
    if os.name != "nt":
        return

    if os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir"):
        return

    project_root = Path(__file__).resolve().parents[1]
    candidates = [project_root / ".hadoop", Path.home() / "hadoop"]

    for candidate in candidates:
        winutils = candidate / "bin" / "winutils.exe"
        if winutils.exists():
            os.environ["HADOOP_HOME"] = str(candidate)
            os.environ["hadoop.home.dir"] = str(candidate)
            os.environ["PATH"] = f"{candidate / 'bin'};{os.environ.get('PATH', '')}"
            return


def get_spark_session(app_name: str | None = None) -> SparkSession:
    """Create or retrieve the singleton SparkSession."""
    _configure_windows_hadoop_home()

    builder = (
        SparkSession.builder
        .appName(app_name or SparkConfig.APP_NAME)
        .master(SparkConfig.MASTER)
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Performance
        .config("spark.sql.shuffle.partitions", SparkConfig.SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # Streaming
        .config("spark.sql.streaming.schemaInference", "true")
        # Windows local development: avoid native Hadoop dependency issues.
        .config("spark.hadoop.io.native.lib.available", "false")
        # Kafka
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "io.delta:delta-spark_2.12:3.0.0",
        )
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(SparkConfig.LOG_LEVEL)
    return spark
