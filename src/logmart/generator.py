from __future__ import annotations

import argparse
import csv
import json
import random
from collections import Counter
from datetime import date, datetime, time, timedelta
from pathlib import Path

from .config import PROJECT_ROOT
from .schemas import ACTIONS, CHANNELS, DEVICES

PROVINCES = ("广东", "北京", "上海", "浙江", "江苏", "四川", "湖北", "山东", "福建", "湖南")
CATEGORIES = ("大数据", "人工智能", "云计算", "数据库", "后端开发", "前端开发", "科技资讯", "职业成长")


def build_articles(count: int = 2000) -> list[dict]:
    articles = []
    for i in range(count):
        category = CATEGORIES[i % len(CATEGORIES)]
        articles.append(
            {
                "article_id": f"a_{i:06d}",
                "title": f"{category}技术观察 {i:04d}",
                "category": category,
                "author_id": f"author_{i % 120:03d}",
                "publish_time": f"2026-{1 + i % 12:02d}-{1 + i % 28:02d}T08:00:00",
                "content_length": 1200 + (i * 137) % 6800,
            }
        )
    return articles


def generate_dataset(
    output_root: Path,
    events: int,
    days: int,
    seed: int,
    end_date: date,
    article_count: int = 2000,
) -> dict:
    if events < 1 or days < 1 or article_count < 1:
        raise ValueError("events, days and article_count must be positive")

    rng = random.Random(seed)
    articles = build_articles(article_count)
    raw_root = output_root / "ods" / "access_log"
    dim_root = output_root / "dim"
    raw_root.mkdir(parents=True, exist_ok=True)
    dim_root.mkdir(parents=True, exist_ok=True)

    dim_path = dim_root / "articles.csv"
    with dim_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(articles[0]))
        writer.writeheader()
        writer.writerows(articles)

    handles = {}
    dirty: Counter[str] = Counter()
    previous_valid = None
    start_date = end_date - timedelta(days=days - 1)
    max_event_time = datetime.combine(end_date + timedelta(days=1), time.min)

    try:
        for i in range(events):
            event_day = start_date + timedelta(days=i % days)
            # Zipf-like popularity: a small set of articles receives most traffic.
            article_idx = min(article_count - 1, int((rng.paretovariate(1.45) - 1) * 45))
            hour = min(23, max(0, int(rng.gauss(20 if i % 5 else 12, 3.2))))
            event_dt = datetime.combine(event_day, time(hour=hour)) + timedelta(
                minutes=rng.randrange(60), seconds=rng.randrange(60)
            )
            request_id = f"req_{i:012d}"
            action = rng.choices(ACTIONS, weights=(0.88, 0.055, 0.035, 0.03), k=1)[0]
            status = rng.choices((200, 301, 404, 500), weights=(0.94, 0.025, 0.025, 0.01), k=1)[0]
            latency = max(2, int(rng.lognormvariate(4.35, 0.7)))
            row = {
                "request_id": request_id,
                "event_time": event_dt.isoformat(),
                "ingest_time": (event_dt + timedelta(seconds=rng.randrange(600))).isoformat(),
                "user_id": f"u_{rng.randrange(max(100, events // 8)):07d}",
                "session_id": f"s_{i // rng.randrange(2, 8):010d}",
                "article_id": articles[article_idx]["article_id"],
                "action": action,
                "channel": rng.choices(CHANNELS, weights=(0.31, 0.24, 0.19, 0.15, 0.11), k=1)[0],
                "device": rng.choices(DEVICES, weights=(0.48, 0.22, 0.19, 0.11), k=1)[0],
                "province": rng.choices(PROVINCES, weights=(0.2, 0.1, 0.1, 0.12, 0.11, 0.08, 0.07, 0.09, 0.07, 0.06), k=1)[0],
                "status": status,
                "latency_ms": latency,
                "bytes": 800 + rng.randrange(180000),
                "referrer": "https://search.example.com" if rng.random() < 0.3 else "",
                "user_agent": "LogMartBot/1.0",
            }

            defect = rng.random()
            if defect < 0.001:
                raw_line = '{"request_id":"broken",'
                dirty["malformed_json"] += 1
            else:
                if defect < 0.0025:
                    row["article_id"] = None
                    dirty["missing_article_id"] += 1
                elif defect < 0.0035:
                    row["status"] = 999
                    dirty["invalid_status"] += 1
                elif defect < 0.0045:
                    row["latency_ms"] = -1
                    dirty["negative_latency"] += 1
                elif defect < 0.0055:
                    row["event_time"] = (max_event_time + timedelta(days=1)).isoformat()
                    dirty["future_event_time"] += 1
                elif defect < 0.0075 and previous_valid is not None:
                    row = dict(previous_valid)
                    row["ingest_time"] = (event_dt + timedelta(seconds=900)).isoformat()
                    dirty["duplicate_request_id"] += 1
                raw_line = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
                if defect >= 0.0075:
                    previous_valid = dict(row)

            partition = raw_root / f"dt={event_day.isoformat()}" / f"hour={hour:02d}"
            key = str(partition)
            if key not in handles:
                partition.mkdir(parents=True, exist_ok=True)
                handles[key] = (partition / f"part-{seed}-{i:012d}.jsonl").open("w", encoding="utf-8")
            handles[key].write(raw_line + "\n")
    finally:
        for handle in handles.values():
            handle.close()

    raw_bytes = sum(p.stat().st_size for p in raw_root.rglob("*.jsonl"))
    manifest = {
        "events": events,
        "days": days,
        "seed": seed,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "article_count": article_count,
        "raw_json_bytes": raw_bytes,
        "injected_defects": dict(dirty),
        "raw_root": str(raw_root),
    }
    (output_root / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate reproducible partitioned JSON access logs")
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--end-date", default=date.today().isoformat())
    parser.add_argument("--articles", type=int, default=2000)
    parser.add_argument("--output", type=Path, default=PROJECT_ROOT / "data")
    args = parser.parse_args()
    result = generate_dataset(args.output, args.events, args.days, args.seed, date.fromisoformat(args.end_date), args.articles)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
