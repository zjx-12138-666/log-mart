from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import statistics
import subprocess
import time
from dataclasses import replace
from pathlib import Path

from logmart.config import PROJECT_ROOT, settings
from logmart.pipeline import run_pipeline
from logmart.schemas import RAW_LOG_SCHEMA
from logmart.spark import create_spark
from pyspark.sql import functions as F


def directory_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and not p.name.startswith("."))


def timed(query, repeats: int) -> list[float]:
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        query()
        samples.append(round((time.perf_counter() - start) * 1000, 3))
    return samples


def stats(samples: list[float]) -> dict:
    ordered = sorted(samples)
    return {
        "runs": samples,
        "p50_ms": round(statistics.median(samples), 3),
        "p95_ms": round(ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))], 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure the real local Spark/Parquet/SQLite baseline")
    parser.add_argument("--data-dir", type=Path, default=PROJECT_ROOT / "data")
    parser.add_argument("--skip-etl", action="store_true")
    parser.add_argument("--scan-repeats", type=int, default=3)
    parser.add_argument("--shuffle-repeats", type=int, default=2)
    args = parser.parse_args()
    runtime = replace(settings, data_dir=str(args.data_dir))
    manifest = json.loads((args.data_dir / "manifest.json").read_text(encoding="utf-8"))
    spark = create_spark(runtime, "logmart-benchmark")
    try:
        if args.skip_etl:
            quality = json.loads((args.data_dir / "audit" / "quality.json").read_text(encoding="utf-8"))
        else:
            quality = run_pipeline(spark, runtime)["quality"]
        run_date = manifest["end_date"]
        raw_day = str(args.data_dir / "ods" / "access_log" / f"dt={run_date}")
        dwd_day = str(args.data_dir / "dwd" / "access_log_enriched" / f"dt={run_date}")

        def json_scan():
            frame = spark.read.text(raw_day).select(F.from_json("value", RAW_LOG_SCHEMA).alias("r")).select("r.*")
            return frame.agg(F.count("*"), F.avg("latency_ms")).first()

        def parquet_scan():
            return spark.read.parquet(dwd_day).agg(F.count("*"), F.avg("latency_ms")).first()

        json_scan()
        parquet_scan()
        json_samples = timed(json_scan, args.scan_repeats)
        parquet_samples = timed(parquet_scan, args.scan_repeats)

        dwd = spark.read.parquet(dwd_day)

        def hot_aggregate():
            return dwd.groupBy("article_id").count().orderBy(F.desc("count")).limit(50).collect()

        # Isolate static partition-count overhead instead of letting AQE rewrite both plans.
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        hot_aggregate()
        naive_samples = timed(hot_aggregate, args.shuffle_repeats)
        spark.conf.set("spark.sql.shuffle.partitions", "16")
        hot_aggregate()
        tuned_samples = timed(hot_aggregate, args.shuffle_repeats)
        spark.conf.set("spark.sql.adaptive.enabled", "true")

        db_path = args.data_dir / "serving" / "logmart.db"
        conn = sqlite3.connect(db_path)
        keys = conn.execute("SELECT dt, article_id FROM hot_articles LIMIT 100").fetchall()
        point_samples = []
        if keys:
            for i in range(200):
                key = keys[i % len(keys)]
                start = time.perf_counter()
                conn.execute("SELECT title, pv, hot_score FROM hot_articles WHERE dt=? AND article_id=?", key).fetchone()
                point_samples.append((time.perf_counter() - start) * 1000)
        conn.close()

        raw_bytes = directory_bytes(args.data_dir / "ods" / "access_log")
        dwd_bytes = directory_bytes(args.data_dir / "dwd" / "access_log_enriched")
        parquet_files = len(list((args.data_dir / "dwd" / "access_log_enriched").rglob("*.parquet")))
        java = subprocess.run(["java", "-version"], text=True, capture_output=True).stderr.splitlines()[0]
        result = {
            "measured_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
            "scope": "Single-machine Spark local[2]; not a distributed-cluster benchmark",
            "machine": {"os": platform.platform(), "python": platform.python_version(), "java": java, "logical_cores": os.cpu_count()},
            "dataset": {
                "raw_rows": quality["raw_rows"], "candidate_rows": quality["valid_rows"],
                "dwd_rows": quality["dwd_rows"], "quarantined_rows": quality["quarantined_rows"],
                "quality_rules": quality["rules"],
                "clean_rate": quality["clean_rate"], "days": manifest["days"], "articles": manifest["article_count"],
                "raw_json_bytes": raw_bytes, "dwd_parquet_bytes": dwd_bytes,
                "parquet_size_ratio": round(dwd_bytes / raw_bytes, 4), "dwd_parquet_files": parquet_files,
            },
            "etl": {
                "elapsed_seconds": quality["elapsed_seconds"],
                "rows_per_second": round(quality["raw_rows"] / quality["elapsed_seconds"], 1),
                "spark_version": spark.version,
            },
            "scan": {
                "date": run_date, "path_scope": "Both readers directly scan the same dt partition path",
                "raw_json": stats(json_samples), "dwd_parquet": stats(parquet_samples),
                "speedup": round(statistics.median(json_samples) / max(statistics.median(parquet_samples), 0.001), 2),
            },
            "shuffle": {
                "adaptive_enabled": False,
                "naive_200_partitions": stats(naive_samples), "tuned_16_partitions": stats(tuned_samples),
                "speedup": round(statistics.median(naive_samples) / max(statistics.median(tuned_samples), 0.001), 2),
            },
            "serving": {"sqlite_point_queries": stats(point_samples) if point_samples else None, "query_count": len(point_samples)},
        }
        output = PROJECT_ROOT / "docs" / "benchmark.json"
        output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
