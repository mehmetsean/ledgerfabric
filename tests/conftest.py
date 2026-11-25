from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.shim import get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    session = get_spark(tmp_path_factory.mktemp("warehouse"))
    yield session
    session.stop()


@pytest.fixture(scope="session")
def source_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("synthbiz")
    write_dataset(generate(Params(seed=42, months=3)), out)
    return out
