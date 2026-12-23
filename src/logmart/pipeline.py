from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import Settings
from .schemas import ARTICLE_DIM_SCHEMA, CORRUPT_RECORD_COLUMN, RAW_LOG_WITH_CORRUPT_SCHEMA


def _write_parquet(df: DataFrame, path: str, *partition_cols: str, write_tasks: int) -> None:
    if write_tasks < 1:
        raise ValueError("write_tasks must be positive")
    # Bound output task count; partition columns spread values across those tasks.
    output = df.repartition(write_tasks, *partition_cols) if partition_cols else df.repartition(write_tasks)
    writer = output.write.mode("overwrite").option("compression", "zstd")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(path)


def _write_json_document(spark: SparkSession, path: str, payload: dict[str, Any]) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    if not path.startswith(("hdfs://", "s3a://")):
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        return
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)  # type: ignore[attr-defined]
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.create(hadoop_path, True)
    try:
        stream.write(text.encode("utf-8"))
    finally:
        stream.close()


def build_dwd(raw: DataFrame, articles: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame, dict[str, int]]:
    """Validate, quarantine and deduplicate before the broadcast dimension join."""
    parsed = raw.withColumn(
        "parsed",
        F.from_json(
            F.col("raw_line"),
            RAW_LOG_WITH_CORRUPT_SCHEMA,
            {"columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN},
        ),
    )
    events = parsed.select(
        F.col("parsed.*"),
        F.col("raw_line"),
        (F.col(CORRUPT_RECORD_COLUMN).isNotNull() | F.col("parsed").isNull()).alias("is_malformed"),
    ).withColumn("event_ts", F.to_timestamp("event_time")).withColumn("ingest_ts", F.to_timestamp("ingest_time"))

    # concat_ws skips null array elements, so no null-removal higher-order function is needed.
    reasons = F.array(
        F.when(F.col("is_malformed"), F.lit("malformed_json")),
        F.when(F.col("request_id").isNull() | (F.col("request_id") == ""), F.lit("missing_request_id")),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_event_time")),
        F.when(F.col("event_ts") > F.current_timestamp(), F.lit("future_event_time")),
        F.when(F.col("article_id").isNull() | (F.col("article_id") == ""), F.lit("missing_article_id")),
        F.when(~F.col("action").isin("view", "like", "share", "comment") | F.col("action").isNull(), F.lit("invalid_action")),
        F.when(F.col("status").isNull() | ~F.col("status").between(100, 599), F.lit("invalid_status")),
        F.when(F.col("latency_ms").isNull() | (F.col("latency_ms") < 0), F.lit("invalid_latency")),
    )
    events = events.withColumn("reject_reason", F.concat_ws(",", reasons)).persist(StorageLevel.DISK_ONLY)

    stats_row = events.agg(
        F.count("*").alias("raw_rows"),
        F.sum(F.when(F.col("reject_reason") == "", 1).otherwise(0)).alias("candidate_rows"),
        F.sum(F.when(F.col("is_malformed"), 1).otherwise(0)).alias("malformed_json"),
        F.sum(F.when(F.col("article_id").isNull() & ~F.col("is_malformed"), 1).otherwise(0)).alias("missing_article_id"),
        F.sum(F.when(F.col("status").isNotNull() & ~F.col("status").between(100, 599), 1).otherwise(0)).alias("invalid_status"),
        F.sum(F.when(F.col("latency_ms").isNotNull() & (F.col("latency_ms") < 0), 1).otherwise(0)).alias("invalid_latency"),
        F.sum(F.when(F.col("event_ts") > F.current_timestamp(), 1).otherwise(0)).alias("future_event_time"),
    ).first()
    assert stats_row is not None
    stats = {k: int(stats_row[k] or 0) for k in stats_row.asDict()}

    valid = events.filter(F.col("reject_reason") == "")
    latest = Window.partitionBy("request_id").orderBy(F.col("ingest_ts").desc_nulls_last(), F.col("event_ts").desc())
    deduplicated = valid.withColumn("_rn", F.row_number().over(latest)).filter(F.col("_rn") == 1).drop("_rn")
    deduplicated = deduplicated.persist(StorageLevel.DISK_ONLY)
    dwd_rows = deduplicated.count()
    stats["duplicate_request_id"] = stats["candidate_rows"] - dwd_rows

    quarantine = events.filter(F.col("reject_reason") != "").select(
        F.coalesce(F.date_format("event_ts", "yyyy-MM-dd"), F.current_date().cast("string")).alias("dt"),
        F.col("reject_reason"),
        F.col("raw_line"),
    )

    dwd = (
        deduplicated.drop(
            "raw_line", "is_malformed", "reject_reason", "event_time", "ingest_time", CORRUPT_RECORD_COLUMN
        )
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("hour", F.date_format("event_ts", "HH"))
        .withColumn("is_error", (F.col("status") >= 500).cast("int"))
        .join(F.broadcast(articles), on="article_id", how="left")
        .select(
            "request_id", "ingest_ts", "user_id", "session_id", "article_id", "action",
            "channel", "device", "province", "status", "latency_ms", "bytes", "referrer",
            "user_agent", "event_ts", "is_error", "title", "category", "author_id",
            "publish_time", "content_length", "dt", "hour",
        )
    )
    return dwd, quarantine, deduplicated, stats


def aggregate_layers(dwd: DataFrame) -> dict[str, DataFrame]:
    hourly = (
        dwd.groupBy("dt", "hour")
        .agg(
            F.count("*").alias("pv"),
            F.countDistinct("user_id").alias("uv"),
            F.countDistinct("session_id").alias("sessions"),
            F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
            F.round(F.percentile_approx("latency_ms", 0.95, 1000), 2).alias("p95_latency_ms"),
            F.round(F.sum("is_error") * 100.0 / F.count("*"), 4).alias("error_rate"),
            F.round(F.sum("bytes") / 1048576.0, 3).alias("traffic_mb"),
        )
    )
    article = (
        dwd.groupBy("dt", "article_id", "title", "category")
        .agg(
            F.count("*").alias("pv"),
            F.countDistinct("user_id").alias("uv"),
            F.sum(F.when(F.col("action") == "like", 1).otherwise(0)).alias("likes"),
            F.sum(F.when(F.col("action") == "share", 1).otherwise(0)).alias("shares"),
            F.sum(F.when(F.col("action") == "comment", 1).otherwise(0)).alias("comments"),
            F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
        )
    )
    channel = (
        dwd.groupBy("dt", "channel")
        .agg(
            F.count("*").alias("pv"),
            F.countDistinct("user_id").alias("uv"),
            F.countDistinct("session_id").alias("sessions"),
            F.sum(F.when(F.col("action") != "view", 1).otherwise(0)).alias("engagements"),
        )
        .withColumn("engagement_rate", F.round(F.col("engagements") * 100.0 / F.col("pv"), 4))
    )
    province = dwd.groupBy("dt", "province").agg(F.count("*").alias("pv"), F.countDistinct("user_id").alias("uv"))

    hot = (
        article.withColumn(
            "hot_score",
            F.round(F.col("pv") + F.col("likes") * 3 + F.col("shares") * 5 + F.col("comments") * 8, 2),
        )
        .withColumn("rank", F.row_number().over(Window.partitionBy("dt").orderBy(F.desc("hot_score"), F.asc("article_id"))))
        .filter(F.col("rank") <= 50)
    )

    daily = dwd.groupBy("dt").agg(
        F.count("*").alias("pv"),
        F.countDistinct("user_id").alias("uv"),
        F.countDistinct("session_id").alias("sessions"),
        F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
        F.round(F.percentile_approx("latency_ms", 0.95, 1000), 2).alias("p95_latency_ms"),
        F.round(F.sum("is_error") * 100.0 / F.count("*"), 4).alias("error_rate"),
    )
    peak = hourly.withColumn("rank", F.row_number().over(Window.partitionBy("dt").orderBy(F.desc("pv"), F.asc("hour")))).filter(
        F.col("rank") == 1
    ).select("dt", F.col("hour").alias("peak_hour"))
    overview = daily.join(peak, "dt", "left")
    alerts = hourly.filter((F.col("p95_latency_ms") > 800) | (F.col("error_rate") > 2)).withColumn(
        "alert_reason",
        F.concat_ws(
            ",",
            F.array_remove(
                F.array(
                    F.when(F.col("p95_latency_ms") > 800, F.lit("P95 latency > 800ms")),
                    F.when(F.col("error_rate") > 2, F.lit("5xx rate > 2%")),
                ),
                None,
            ),
        ),
    )
    return {
        "dws_traffic_hourly": hourly,
        "dws_article_daily": article,
        "dws_channel_daily": channel,
        "dws_province_daily": province,
        "ads_hot_article": hot,
        "ads_traffic_overview": overview,
        "ads_latency_alert": alerts,
    }


def run_pipeline(spark: SparkSession, settings: Settings, run_date: str | None = None, sink: str = "sqlite") -> dict[str, Any]:
    started = datetime.now(timezone.utc)
    raw_path = settings.path("ods", "access_log", f"dt={run_date}") if run_date else settings.path("ods", "access_log")
    raw = spark.read.text(raw_path).select(F.col("value").alias("raw_line"))
    articles = spark.read.schema(ARTICLE_DIM_SCHEMA).option("header", True).csv(settings.path("dim", "articles.csv"))

    dwd, quarantine, deduplicated, stats = build_dwd(raw, articles)
    _write_parquet(quarantine, settings.path("quarantine", "access_log"), "dt", write_tasks=settings.write_tasks)
    dwd = dwd.persist(StorageLevel.DISK_ONLY)
    _write_parquet(
        dwd, settings.path("dwd", "access_log_enriched"), "dt", "hour", write_tasks=settings.write_tasks
    )
    events = aggregate_layers(dwd)
    for name, frame in events.items():
        partition_cols = ("dt", "hour") if name == "dws_traffic_hourly" else ("dt",)
        _write_parquet(
            frame, settings.path(name.split("_", 1)[0], name), *partition_cols, write_tasks=settings.write_tasks
        )

    quality = {
        "run_id": f"logmart-{started.strftime('%Y%m%dT%H%M%SZ')}",
        "started_at": started.isoformat(),
        "run_date": run_date or "ALL",
        "spark_version": spark.version,
        "raw_rows": stats["raw_rows"],
        "valid_rows": stats["candidate_rows"],
        "dwd_rows": stats["candidate_rows"] - stats["duplicate_request_id"],
        "quarantined_rows": stats["raw_rows"] - stats["candidate_rows"],
        "clean_rate": round((stats["candidate_rows"] - stats["duplicate_request_id"]) * 100.0 / max(stats["raw_rows"], 1), 4),
        "rules": {k: v for k, v in stats.items() if k not in {"raw_rows", "candidate_rows"}},
        "date_partitions": dwd.select("dt").distinct().count(),
        "layer_tables": ["dwd_access_log_enriched", *events.keys()],
        "quality_order": "validate -> quarantine -> deduplicate -> broadcast dimension join",
    }
    quality["finished_at"] = datetime.now(timezone.utc).isoformat()
    quality["elapsed_seconds"] = round(
        (datetime.fromisoformat(quality["finished_at"]) - started).total_seconds(), 3
    )
    _write_json_document(spark, settings.path("audit", "quality.json"), quality)

    hot_rows = [row.asDict() for row in events["ads_hot_article"].collect()]
    overview_rows = [row.asDict() for row in events["ads_traffic_overview"].collect()]
    if sink == "sqlite":
        from .storage.sqlite_sink import SQLiteSink

        local_sink = SQLiteSink(settings.local_data_dir / "serving" / "logmart.db")
        try:
            local_sink.publish_hot_articles(hot_rows)
            for row in overview_rows:
                local_sink.publish_overview(row)
        finally:
            local_sink.close()
    elif sink == "hbase":
        from .storage.hbase_sink import HBaseSink

        hbase = HBaseSink(settings.hbase_host, settings.hbase_port, settings.hbase_table)
        try:
            hbase.publish_hot_articles(hot_rows)
        finally:
            hbase.close()
    elif sink != "none":
        raise ValueError("sink must be sqlite, hbase or none")

    deduplicated.unpersist()
    dwd.unpersist()
    return {"quality": quality, "hot_articles": hot_rows, "overview": overview_rows}
