import json
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from baseline import full_reload
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flow_tools import ROOT, SPECS
from ledgerfabric.lakehouse import (
    TableSpec,
    build_gold,
    cast_strings,
    merge_silver,
    rows_to_frame,
)
from ledgerfabric.session import (
    ANSI_OPTION,
    SKIP_OPTIONS,
    LaxCastError,
    SkipFilesError,
    refuse_lax_casts,
    refuse_skipping,
)
from ledgerfabric.shim import run_notebook
from ledgerfabric.stream import COLUMNS, WHOLE, StreamError, run_stream

BRONZE = ROOT / "workspace" / "nb_bronze_load.Notebook"
ANSI_MESSAGE = (
    "the session does not set spark.sql.ansi.enabled to true, "
    "so a bad value could be stored as null"
)


@contextmanager
def setting(spark: SparkSession, option: str, value: str) -> Iterator[None]:
    old = spark.conf.get(option)
    assert old is not None
    spark.conf.set(option, value)
    try:
        yield
    finally:
        spark.conf.set(option, old)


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


def reload(spark: SparkSession, root: Path) -> None:
    full_reload(spark, str(root / "Tables"), SPECS, 99)


def bad_merge(spark: SparkSession, root: Path) -> None:
    spec = SPECS["journal_lines"]
    bronze = spark.read.format("delta").load(
        str(root / "Tables" / "bronze_journal_lines")
    )
    batch = bronze.select(*spec.columns)
    batch = batch.withColumn("debit_cents", F.lit("12.5x"))
    batch = batch.withColumn("posting_date", F.lit("bad"))
    merge_silver(spark, str(root / "Tables"), "journal_lines", spec, batch, 99)


@pytest.mark.parametrize("step", [merge, bad_merge, gold, reload])
@pytest.mark.parametrize("value", ["false", " FALSE "])
def test_a_step_that_casts_or_adds_refuses_a_session_without_ansi_mode(
    spark: SparkSession,
    lake: Path,
    tmp_path: Path,
    value: str,
    step: Callable[[SparkSession, Path], None],
) -> None:
    root = tmp_path / "lake"
    shutil.copytree(lake, root)
    before = files(root)
    with setting(spark, ANSI_OPTION, value):
        with pytest.raises(LaxCastError, match=f"^{re.escape(ANSI_MESSAGE)}$"):
            step(spark, root)
    assert files(root) == before


def test_the_reload_refuses_a_bad_amount_before_it_writes_without_ansi_mode(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = tmp_path / "lake"
    shutil.copytree(lake, root)
    path = str(root / "Tables" / "bronze_journal_lines")
    row = spark.read.format("delta").load(path).limit(1)
    row = row.withColumn("debit_cents", F.lit("12.5x"))
    row = row.withColumn("_batch_seq", F.lit(98))
    row.write.format("delta").mode("append").save(path)
    before = files(root)
    with setting(spark, ANSI_OPTION, "false"):
        with pytest.raises(LaxCastError, match=f"^{re.escape(ANSI_MESSAGE)}$"):
            reload(spark, root)
    assert files(root) == before


def test_without_ansi_mode_spark_turns_a_bad_amount_into_null(
    spark: SparkSession,
) -> None:
    with setting(spark, ANSI_OPTION, "false"):
        found = spark.sql("SELECT CAST('12.5x' AS BIGINT) AS n").collect()
    assert [row["n"] for row in found] == [None]


def test_cast_strings_alone_refuses_a_session_without_ansi_mode(
    spark: SparkSession,
) -> None:
    spec = TableSpec("id", {"id": "string", "n": "bigint"})
    frame = rows_to_frame(spark, [{"id": "a", "n": "x"}], ["id", "n"])
    with setting(spark, ANSI_OPTION, "false"):
        with pytest.raises(LaxCastError, match=f"^{re.escape(ANSI_MESSAGE)}$"):
            cast_strings(frame, spec)


@pytest.mark.parametrize("value", ["true", " TRUE "])
def test_a_session_with_ansi_mode_is_accepted(spark: SparkSession, value: str) -> None:
    with setting(spark, ANSI_OPTION, value):
        refuse_lax_casts(spark)


def test_a_session_that_leaves_ansi_mode_unset_is_accepted(
    spark: SparkSession,
) -> None:
    with setting(spark, ANSI_OPTION, "true"):
        spark.conf.unset(ANSI_OPTION)
        refuse_lax_casts(spark)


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
        (reload, SkipFilesError),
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
