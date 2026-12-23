from __future__ import annotations

import argparse
import json

from .config import settings
from .storage.sqlite_sink import SQLiteSink


def main() -> None:
    parser = argparse.ArgumentParser(description="Query the local ADS serving table")
    parser.add_argument("--date", required=True)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--database", default=str(settings.local_data_dir / "serving" / "logmart.db"))
    args = parser.parse_args()
    sink = SQLiteSink(args.database)
    try:
        print(json.dumps(sink.hot_articles(args.date, args.limit), ensure_ascii=False, indent=2))
    finally:
        sink.close()


if __name__ == "__main__":
    main()
