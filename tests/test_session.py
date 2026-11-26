import json
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flow_tools import ROOT, SPECS
from ledgerfabric.lakehouse import build_gold, merge_silver
from ledgerfabric.session import SKIP_OPTIONS, SkipFilesError, refuse_skipping
from ledgerfabric.shim import run_notebook
from ledgerfabric.stream import COLUMNS, WHOLE, StreamError, run_stream

BRONZE = ROOT / "workspace" / "nb_bronze_load.Notebook"


@contextmanager
def setting(spark: SparkSession, option: str, value: str) -> Iterator[None]:
    spark.conf.set(option, value)
    try:
        yield
    finally:
        spark.conf.unset(option)


def files(root: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def merge(spark: SparkSession, root: Path) -> None:
    spec = SPECS["journal_lines"]
    bronze = spark.read.format("delta").load(
        str(root / "Tables" / "bronze_journal_lines")
    )
    changed = F.col("debit_cents") + 1
    batch = bronze.select(*spec.columns).withColumn("debit_cents", changed)
    merge_silver(spark, str(root / "Tables"), "journal_lines", spec, batch, 99)


def gold(spark: SparkSession, root: Path) -> None:
    build_gold(spark, str(root / "Tables"))


def bronze_load(spark: SparkSession, root: Path) -> None:
    run_notebook(BRONZE, root, spark, {})


def stream(spark: SparkSession, root: Path) -> None:
    day = "2025-01-01T00:00:00Z"
    event = dict.fromkeys(COLUMNS, "a") | dict.fromkeys(WHOLE, 1)
    (root / "events").mkdir()
    text = json.dumps(event | {"event_time": day}) + "\n"
    (root / "events" / "a.json").write_text(text, encoding="utf-8")
    run_stream(spark, str(root / "events"), str(root / "table"), str(root / "check"))


@pytest.mark.parametrize(
    "step, error",
    [
        (merge, SkipFilesError),
        (gold, SkipFilesError),
        (bronze_load, SkipFilesError),
        (stream, StreamError),
    ],
)
@pytest.mark.parametrize("option", SKIP_OPTIONS)
def test_a_write_step_refuses_a_session_that_skips_files(
    spark: SparkSession,
    lake: Path,
    tmp_path: Path,
    option: str,
    step: Callable[[SparkSession, Path], None],
    error: type[Exception],
) -> None:
    root = tmp_path / "lake"
    shutil.copytree(lake, root)
    before = files(root)
    message = f"the session sets {option} to true, so rows could be skipped"
    with setting(spark, option, "true"):
        with pytest.raises(error, match=f"^{re.escape(message)}$"):
            step(spark, root)
    after = files(root)
    assert {k: v for k, v in after.items() if "/events/" not in k} == before


@pytest.mark.parametrize("value", ["true", "TRUE", " true ", "\tTrue\n"])
@pytest.mark.parametrize("option", SKIP_OPTIONS)
def test_every_spelling_that_spark_reads_as_true_is_refused(
    spark: SparkSession, option: str, value: str
) -> None:
    message = f"the session sets {option} to true, so rows could be skipped"
    with setting(spark, option, value):
        with pytest.raises(SkipFilesError, match=f"^{re.escape(message)}$"):
            refuse_skipping(spark)


@pytest.mark.parametrize("value", ["false", " FALSE "])
@pytest.mark.parametrize("option", SKIP_OPTIONS)
def test_a_session_that_reads_every_file_is_accepted(
    spark: SparkSession, option: str, value: str
) -> None:
    with setting(spark, option, value):
        refuse_skipping(spark)
