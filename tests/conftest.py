from __future__ import annotations

import os
from dataclasses import replace

import pytest

os.environ.setdefault("SPARK_LOCAL_IP", "localhost")

from logmart.config import settings
from logmart.spark import create_spark


@pytest.fixture(scope="session")
def spark():
    session = create_spark(replace(settings, spark_master="local[2]", shuffle_partitions=4), "logmart-tests")
    yield session
    session.stop()
