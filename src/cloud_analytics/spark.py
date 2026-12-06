"""SparkSession factory shared by every job."""
from __future__ import annotations

from pyspark.sql import SparkSession

from .config import Settings


def build_spark(settings: Settings, app_suffix: str = "") -> SparkSession:
    cfg = settings.section("spark")
    name = cfg["app_name"] + (f"-{app_suffix}" if app_suffix else "")
    spark = (
        SparkSession.builder.appName(name)
        .master(cfg["master"])
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
        .config("spark.sql.session.timeZone", cfg["timezone"])
        # Only the partitions present in the DataFrame are replaced: re-runs are idempotent
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Invalid casts must return NULL (controlled fallback), not raise
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
