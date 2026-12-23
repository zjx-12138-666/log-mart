import json
from datetime import date

from logmart.generator import generate_dataset


def test_generator_is_reproducible_and_partitioned(tmp_path):
    first = generate_dataset(tmp_path / "a", 200, 2, 42, date(2026, 12, 22), article_count=20)
    second = generate_dataset(tmp_path / "b", 200, 2, 42, date(2026, 12, 22), article_count=20)
    assert first["events"] == second["events"] == 200
    assert first["injected_defects"] == second["injected_defects"]
    assert (tmp_path / "a" / "dim" / "articles.csv").read_text(encoding="utf-8") == (
        tmp_path / "b" / "dim" / "articles.csv"
    ).read_text(encoding="utf-8")
    files = list((tmp_path / "a" / "ods" / "access_log").rglob("*.jsonl"))
    assert files
    assert sum(len(p.read_text(encoding="utf-8").splitlines()) for p in files) == 200
    manifest = json.loads((tmp_path / "a" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["raw_json_bytes"] > 1000
