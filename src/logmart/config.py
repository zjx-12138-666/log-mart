from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value else default


@dataclass(frozen=True)
class Settings:
    """Runtime settings. data_dir also accepts an HDFS URI."""

    data_dir: str = os.getenv("LOGMART_DATA_DIR", str(PROJECT_ROOT / "data"))
    spark_master: str = os.getenv("LOGMART_SPARK_MASTER", "local[2]")
    shuffle_partitions: int = _int_env("LOGMART_SHUFFLE_PARTITIONS", 16)
    write_tasks: int = _int_env("LOGMART_WRITE_TASKS", 1)
    hbase_host: str = os.getenv("HBASE_THRIFT_HOST", "localhost")
    hbase_port: int = _int_env("HBASE_THRIFT_PORT", 9090)
    hbase_table: str = os.getenv("HBASE_HOT_TABLE", "logmart:ads_hot_article")

    def path(self, *parts: str) -> str:
        return "/".join([self.data_dir.rstrip("/"), *parts])

    @property
    def local_data_dir(self) -> Path:
        if self.data_dir.startswith(("hdfs://", "s3a://")):
            raise ValueError("This operation requires a local LOGMART_DATA_DIR")
        return Path(self.data_dir)


settings = Settings()
