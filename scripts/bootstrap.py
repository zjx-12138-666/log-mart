from __future__ import annotations

import argparse
import json
from dataclasses import replace
from datetime import date
from pathlib import Path

from logmart.config import PROJECT_ROOT, settings
from logmart.generator import generate_dataset
from logmart.pipeline import run_pipeline
from logmart.spark import create_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate logs and run the complete local Spark warehouse")
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--end-date", default=date.today().isoformat())
    parser.add_argument("--master", default=settings.spark_master)
    parser.add_argument("--data-dir", type=Path, default=PROJECT_ROOT / "data")
    args = parser.parse_args()
    runtime = replace(settings, data_dir=str(args.data_dir), spark_master=args.master)
    manifest = generate_dataset(args.data_dir, args.events, args.days, args.seed, date.fromisoformat(args.end_date))
    spark = create_spark(runtime, "logmart-local-bootstrap")
    try:
        result = run_pipeline(spark, runtime)
    finally:
        spark.stop()
    print(json.dumps({"generator": manifest, "quality": result["quality"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
