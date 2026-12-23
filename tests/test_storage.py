from logmart.config import settings
from logmart.storage.hbase_sink import HBaseSink
from logmart.storage.sqlite_sink import SQLiteSink


def test_sqlite_serving_is_idempotent(tmp_path):
    sink = SQLiteSink(tmp_path / "serve.db")
    row = {"dt": "2026-12-22", "article_id": "a1", "title": "Spark", "category": "大数据", "pv": 10, "uv": 8, "hot_score": 15, "rank": 1}
    try:
        sink.publish_hot_articles([row])
        sink.publish_hot_articles([{**row, "pv": 20, "hot_score": 25}])
        result = sink.hot_articles("2026-12-22")
        assert len(result) == 1
        assert result[0]["pv"] == 20
    finally:
        sink.close()


def test_hbase_row_key_contract_without_cluster():
    assert HBaseSink.row_key("2026-12-22", "a1") == b"2026-12-22#a1"


def test_hdfs_path_join():
    assert settings.path("dwd", "events").endswith("/dwd/events")
