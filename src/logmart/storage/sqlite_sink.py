from __future__ import annotations

import sqlite3
from pathlib import Path


class SQLiteSink:
    """Local serving adapter; the HBase adapter exposes the same row contract."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS hot_articles (
                dt TEXT NOT NULL,
                article_id TEXT NOT NULL,
                title TEXT,
                category TEXT,
                pv INTEGER,
                uv INTEGER,
                hot_score REAL,
                rank INTEGER,
                PRIMARY KEY (dt, article_id)
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS traffic_overview (
                dt TEXT PRIMARY KEY,
                pv INTEGER,
                uv INTEGER,
                sessions INTEGER,
                avg_latency_ms REAL,
                p95_latency_ms REAL,
                error_rate REAL,
                peak_hour TEXT
            )
            """
        )

    def publish_hot_articles(self, rows: list[dict]) -> int:
        values = [
            (
                r["dt"], r["article_id"], r.get("title"), r.get("category"),
                int(r["pv"]), int(r["uv"]), float(r["hot_score"]), int(r["rank"]),
            )
            for r in rows
        ]
        self.conn.executemany(
            """
            INSERT INTO hot_articles(dt, article_id, title, category, pv, uv, hot_score, rank)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(dt, article_id) DO UPDATE SET
                title=excluded.title, category=excluded.category, pv=excluded.pv,
                uv=excluded.uv, hot_score=excluded.hot_score, rank=excluded.rank
            """,
            values,
        )
        self.conn.commit()
        return len(values)

    def publish_overview(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO traffic_overview(dt, pv, uv, sessions, avg_latency_ms, p95_latency_ms, error_rate, peak_hour)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(dt) DO UPDATE SET
                pv=excluded.pv, uv=excluded.uv, sessions=excluded.sessions,
                avg_latency_ms=excluded.avg_latency_ms, p95_latency_ms=excluded.p95_latency_ms,
                error_rate=excluded.error_rate, peak_hour=excluded.peak_hour
            """,
            (
                row["dt"], row["pv"], row["uv"], row["sessions"], row["avg_latency_ms"],
                row["p95_latency_ms"], row["error_rate"], row["peak_hour"],
            ),
        )
        self.conn.commit()

    def hot_articles(self, dt: str, limit: int = 20) -> list[dict]:
        cursor = self.conn.execute(
            """
            SELECT dt, article_id, title, category, pv, uv, hot_score, rank
            FROM hot_articles WHERE dt=? ORDER BY rank LIMIT ?
            """,
            (dt, limit),
        )
        return [dict(zip((c[0] for c in cursor.description), row)) for row in cursor.fetchall()]

    def close(self) -> None:
        self.conn.close()
