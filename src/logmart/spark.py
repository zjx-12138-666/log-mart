from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from .config import Settings


def create_spark(settings: Settings, app_name: str = "logmart-daily-batch") -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.sql.shuffle.partitions", str(settings.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.getenv("LOGMART_DRIVER_MEMORY", "1500m"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
