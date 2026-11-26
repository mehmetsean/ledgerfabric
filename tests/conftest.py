import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from flow_tools import ROOT
from ledgerfabric.batches import Batch, split_batches, write_batch_files
from ledgerfabric.shim import get_spark, run_notebook


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    session = get_spark(tmp_path_factory.mktemp("warehouse"))
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def clear_delta_cache(request: pytest.FixtureRequest) -> Iterator[None]:
    yield
    if "spark" in request.fixturenames:
        jvm = request.getfixturevalue("spark").sparkContext._jvm
        jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


@pytest.fixture(scope="session")
def source_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("synthbiz")
    write_dataset(generate(Params(seed=42, months=3)), out)
    return out


@pytest.fixture(scope="session")
def split(source_dir: Path) -> tuple[list[Batch], dict]:
    return split_batches(source_dir, seed=42)


@pytest.fixture(scope="session")
def lake(
    spark: SparkSession,
    split: tuple[list[Batch], dict],
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    root = tmp_path_factory.mktemp("lake")
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    for batch in split[0]:
        write_batch_files(batch, root / "Files" / "batches")
        params = {"batch_id": batch.batch_id}
        for name in ("nb_bronze_load", "nb_silver_merge", "nb_gold_build"):
            run_notebook(ROOT / "workspace" / f"{name}.Notebook", root, spark, params)
    return root
