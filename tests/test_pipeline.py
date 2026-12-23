import json
from dataclasses import replace

from logmart.aggregate_check import assert_close
from logmart.config import settings
from logmart.generator import build_articles, generate_dataset
from logmart.pipeline import aggregate_layers, build_dwd, run_pipeline
from logmart.schemas import ARTICLE_DIM_SCHEMA
from logmart.storage.sqlite_sink import SQLiteSink


def raw_rows(spark, rows):
    return spark.createDataFrame(
        [((line if isinstance(line, str) else json.dumps(line)),) for line in rows],
        "raw_line string",
    )


def base_row(request_id="r1", article_id="a_000000", action="view", ingest="2026-12-22T10:00:00"):
    return {
        "request_id": request_id,
        "event_time": "2026-12-22T10:00:00",
        "ingest_time": ingest,
        "user_id": "u1",
        "session_id": "s1",
        "article_id": article_id,
        "action": action,
        "channel": "direct",
        "device": "android",
        "province": "广东",
        "status": 200,
        "latency_ms": 100,
        "bytes": 1024,
        "referrer": "",
        "user_agent": "test",
    }


def article_frame(spark):
    return spark.createDataFrame(build_articles(3), ARTICLE_DIM_SCHEMA)


def test_validate_deduplicate_then_enrich(spark):
    newer = base_row(action="like", ingest="2026-12-22T10:01:00")
    rows = [
        base_row(),
        newer,
        base_row("r2", "a_000001"),
        base_row("r3", "a_000000"),
        '{"request_id":"broken",',
        base_row("r4", None),
        {**base_row("r5"), "status": 999},
        {**base_row("r6"), "latency_ms": -1},
        {**base_row("r7"), "event_time": "2999-01-01T00:00:00"},
    ]
    dwd, quarantine, _, stats = build_dwd(raw_rows(spark, rows), article_frame(spark))
    assert stats["raw_rows"] == 9
    assert stats["candidate_rows"] == 4
    assert stats["duplicate_request_id"] == 1
    assert stats["malformed_json"] == 1
    assert stats["missing_article_id"] == 1
    assert dwd.count() == 3
    assert quarantine.count() == 5
    broken = next(row for row in quarantine.collect() if row.raw_line.startswith('{"request_id":"broken",'))
    assert "malformed_json" in broken.reject_reason
    kept = dwd.filter("request_id='r1'").first()
    assert kept.action == "like"
    assert kept.category == "大数据"


def test_ads_metrics_have_exact_business_meaning(spark):
    rows = [base_row(action="like"), base_row("r2", "a_000001"), base_row("r3", "a_000000")]
    dwd, _, _, _ = build_dwd(raw_rows(spark, rows), article_frame(spark))
    layers = aggregate_layers(dwd)
    hot = {r.article_id: r for r in layers["ads_hot_article"].collect()}
    assert hot["a_000000"].pv == 2
    assert hot["a_000000"].likes == 1
    assert_close(hot["a_000000"].hot_score, 5.0)
    overview = layers["ads_traffic_overview"].first()
    assert overview.pv == 3
    assert overview.uv == 1
    assert overview.sessions == 1
    assert overview.error_rate == 0


def test_daily_rerun_is_partitioned_and_idempotent(tmp_path, spark):
    generate_dataset(tmp_path, 200, 2, 7, __import__("datetime").date(2026, 12, 22), article_count=20)
    runtime = replace(settings, data_dir=str(tmp_path), shuffle_partitions=4)
    first = run_pipeline(spark, runtime, run_date="2026-12-22", sink="sqlite")
    second = run_pipeline(spark, runtime, run_date="2026-12-22", sink="sqlite")
    assert first["quality"]["raw_rows"] == second["quality"]["raw_rows"] == 100
    assert second["quality"]["date_partitions"] == 1
    sink = SQLiteSink(tmp_path / "serving" / "logmart.db")
    try:
        rows = sink.hot_articles("2026-12-22", 50)
        assert len(rows) == len({row["article_id"] for row in rows})
        assert (tmp_path / "dwd" / "access_log_enriched" / "dt=2026-12-21").exists() is False
        dwd_files = list((tmp_path / "dwd" / "access_log_enriched").rglob("*.parquet"))
        assert 0 < len(dwd_files) <= 24
        assert list((tmp_path / "dws" / "dws_traffic_hourly").glob("dt=2026-12-22/hour=*/*.parquet"))
    finally:
        sink.close()


def test_complete_spark_workflow_and_serving(tmp_path, spark):
    generate_dataset(tmp_path, 500, 2, 42, __import__("datetime").date(2026, 12, 22), article_count=30)
    runtime = replace(settings, data_dir=str(tmp_path), shuffle_partitions=4)
    result = run_pipeline(spark, runtime, sink="sqlite")
    quality = result["quality"]
    assert quality["raw_rows"] == 500
    assert quality["dwd_rows"] > 450
    assert quality["date_partitions"] == 2
    assert (tmp_path / "dwd" / "access_log_enriched").exists()
    assert (tmp_path / "audit" / "quality.json").exists()
    sink = SQLiteSink(tmp_path / "serving" / "logmart.db")
    try:
        assert sink.hot_articles("2026-12-22", 10)
    finally:
        sink.close()
