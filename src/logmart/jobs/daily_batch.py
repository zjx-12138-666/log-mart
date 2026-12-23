from __future__ import annotations

import argparse
import json
from dataclasses import replace

from logmart.config import settings
from logmart.pipeline import run_pipeline
from logmart.spark import create_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Run LogMart ODS -> DWD -> DWS -> ADS Spark batch")
    parser.add_argument("--date", help="Business date YYYY-MM-DD; default processes all partitions")
    parser.add_argument("--data-dir", default=settings.data_dir, help="Local path, hdfs:// or s3a:// URI")
    parser.add_argument("--master", default=settings.spark_master)
    parser.add_argument("--shuffle-partitions", type=int, default=settings.shuffle_partitions)
    parser.add_argument("--write-tasks", type=int, default=settings.write_tasks)
    parser.add_argument("--sink", choices=("sqlite", "hbase", "none"), default="sqlite")
    args = parser.parse_args()
    runtime = replace(
        settings,
        data_dir=args.data_dir,
        spark_master=args.master,
        shuffle_partitions=args.shuffle_partitions,
        write_tasks=args.write_tasks,
    )
    spark = create_spark(runtime)
    try:
        result = run_pipeline(spark, runtime, args.date, args.sink)
        print(json.dumps(result["quality"], ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
