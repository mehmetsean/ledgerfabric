import os
import re
import shutil
import time
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from flow_tools import GOLD, ROOT, SPECS, snapshot
from ledgerfabric import maintenance
from ledgerfabric.maintenance import (
    IGNORE_OPTION,
    MAX_RETAIN_HOURS,
    MIN_RETAIN_HOURS,
    Maintained,
    MaintenanceError,
    delta_tables,
    maintain,
)
from ledgerfabric.quality import require_clean, run_checks
from ledgerfabric.session import SKIP_OPTIONS
from ledgerfabric.shim import run_notebook

NOTEBOOK = ROOT / "workspace" / "nb_maintenance.Notebook"
EIGHT_DAYS = 8 * 24 * 3600


RANGE = (
    f"retain_hours must be a whole number from {MIN_RETAIN_HOURS} to {MAX_RETAIN_HOURS}"
)


def refuse(message: str) -> Any:
    return pytest.raises(MaintenanceError, match=f"^{re.escape(message)}$")


def small_files(spark: SparkSession, root: Path, name: str) -> Path:
    path = root / "Tables" / name
    for start in range(0, 12, 3):
        frame = spark.range(start, start + 3).coalesce(1)
        frame.write.format("delta").mode("append").save(str(path))
    return path


def values(spark: SparkSession, path: Path, version: int | None = None) -> list[int]:
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return sorted(row[0] for row in reader.load(str(path)).collect())


def orphan(path: Path, name: str, age: int) -> Path:
    extra = path / name
    extra.write_bytes(b"not referenced")
    then = time.time() - age
    os.utime(extra, (then, then))
    return extra


def test_optimize_compacts_and_vacuum_removes_only_old_unused_files(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = small_files(spark, tmp_path, "t")
    old = orphan(path, "old.parquet", EIGHT_DAYS)
    note = orphan(path, "note.txt", EIGHT_DAYS)
    young = orphan(path, "young.parquet", 3600)
    done = maintain(spark, str(tmp_path / "Tables"))
    assert done == [Maintained("t", 4, 1, 7, 6)]
    assert not old.exists()
    assert not note.exists()
    assert young.exists()
    assert values(spark, path) == list(range(12))
    assert values(spark, path, 0) == [0, 1, 2]


def test_a_second_run_compacts_nothing(spark: SparkSession, tmp_path: Path) -> None:
    path = small_files(spark, tmp_path, "t")
    maintain(spark, str(tmp_path / "Tables"))
    assert maintain(spark, str(tmp_path / "Tables")) == [Maintained("t", 0, 0, 5, 5)]
    assert values(spark, path) == list(range(12))


def test_tables_are_taken_in_name_order_and_dot_names_are_left_alone(
    spark: SparkSession, tmp_path: Path
) -> None:
    for name in ("b", "a"):
        small_files(spark, tmp_path, name)
    (tmp_path / "Tables" / ".DS_Store").write_bytes(b"x")
    assert [d.table for d in maintain(spark, str(tmp_path / "Tables"))] == ["a", "b"]


@pytest.mark.parametrize("hours", [MIN_RETAIN_HOURS - 1, 0, -1, MAX_RETAIN_HOURS + 1])
def test_retention_outside_the_range_is_refused(
    spark: SparkSession, tmp_path: Path, hours: int
) -> None:
    with refuse(RANGE):
        maintain(spark, str(tmp_path), hours)


@pytest.mark.parametrize("hours", [True, 200.0, "200", None])
def test_retention_must_be_an_int(
    spark: SparkSession, tmp_path: Path, hours: Any
) -> None:
    with refuse(RANGE):
        maintain(spark, str(tmp_path), hours)


def set_retention(spark: SparkSession, path: Path, text: str) -> None:
    spark.sql(
        f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES "
        f"('delta.deletedFileRetentionDuration' = '{text}')"
    )


@pytest.mark.parametrize("hours", [240, MAX_RETAIN_HOURS])
def test_a_longer_retention_is_honored(
    spark: SparkSession, tmp_path: Path, hours: int
) -> None:
    path = small_files(spark, tmp_path, "t")
    old = orphan(path, "old.parquet", EIGHT_DAYS)
    maintain(spark, str(tmp_path / "Tables"), hours)
    assert old.exists()


def test_delta_alone_ignores_the_hours_it_is_given(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = small_files(spark, tmp_path, "t")
    old = orphan(path, "old.parquet", EIGHT_DAYS)
    DeltaTable.forPath(spark, str(path)).vacuum(240)
    assert not old.exists()


@pytest.mark.parametrize("before", [None, "true"])
def test_the_session_option_is_put_back(
    spark: SparkSession, tmp_path: Path, before: str | None
) -> None:
    small_files(spark, tmp_path, "t")
    if before is not None:
        spark.conf.set(IGNORE_OPTION, before)
    try:
        maintain(spark, str(tmp_path / "Tables"))
        assert spark.conf.get(IGNORE_OPTION, None) == before
    finally:
        spark.conf.unset(IGNORE_OPTION)


@pytest.mark.parametrize("text", ["interval 1 hours", "interval 30 days"])
def test_a_table_with_its_own_retention_is_refused_before_anything_runs(
    spark: SparkSession, tmp_path: Path, text: str
) -> None:
    first = small_files(spark, tmp_path, "a")
    second = small_files(spark, tmp_path, "b")
    set_retention(spark, second, text)
    old = orphan(first, "old.parquet", EIGHT_DAYS)
    with refuse("b sets delta.deletedFileRetentionDuration"):
        maintain(spark, str(tmp_path / "Tables"))
    assert old.exists()
    assert len(list(first.glob("*.parquet"))) == 5


def test_the_retention_floor_holds_when_delta_would_allow_less(
    spark: SparkSession, tmp_path: Path
) -> None:
    option = "spark.databricks.delta.retentionDurationCheck.enabled"
    path = small_files(spark, tmp_path, "t")
    spark.conf.set(option, "false")
    try:
        with refuse(RANGE):
            maintain(spark, str(tmp_path / "Tables"), 0)
    finally:
        spark.conf.unset(option)
    assert values(spark, path, 0) == [0, 1, 2]


@pytest.mark.parametrize("option", SKIP_OPTIONS)
def test_a_session_that_skips_files_is_refused_before_anything_runs(
    spark: SparkSession, tmp_path: Path, option: str
) -> None:
    path = small_files(spark, tmp_path, "t")
    orphan(path, "old.parquet", EIGHT_DAYS)
    before = sorted(str(p) for p in path.rglob("*"))
    spark.conf.set(option, "true")
    try:
        with refuse(f"the session sets {option} to true, so rows could be skipped"):
            maintain(spark, str(tmp_path / "Tables"))
    finally:
        spark.conf.unset(option)
    assert sorted(str(p) for p in path.rglob("*")) == before


def test_missing_and_empty_folders_are_refused(tmp_path: Path) -> None:
    with refuse("cannot list the tables folder: No such file or directory"):
        delta_tables(tmp_path / "none")
    with refuse("the tables folder holds no table"):
        delta_tables(tmp_path)


def delta_folder(tmp_path: Path, name: str) -> Path:
    folder = tmp_path / name
    (folder / "_delta_log").mkdir(parents=True)
    return folder


def test_a_folder_without_a_log_is_refused(tmp_path: Path) -> None:
    delta_folder(tmp_path, "a")
    (tmp_path / "b").mkdir()
    with refuse("b is not a Delta table folder"):
        delta_tables(tmp_path)


def test_a_file_in_the_tables_folder_is_refused(tmp_path: Path) -> None:
    (tmp_path / "note.txt").write_text("x", encoding="utf-8")
    with refuse("note.txt is not a Delta table folder"):
        delta_tables(tmp_path)


def test_a_linked_table_folder_is_refused(tmp_path: Path) -> None:
    real = delta_folder(tmp_path / "other", "a")
    tables = tmp_path / "Tables"
    tables.mkdir()
    (tables / "a").symlink_to(real)
    with refuse("a is not a Delta table folder"):
        delta_tables(tables)


def test_a_linked_tables_folder_is_refused(tmp_path: Path) -> None:
    delta_folder(tmp_path / "real", "a")
    (tmp_path / "link").symlink_to(tmp_path / "real")
    with refuse("the tables folder is a link"):
        delta_tables(tmp_path / "link")


@pytest.mark.parametrize("where", ["inner", "_delta_log/inner"])
def test_a_link_inside_a_table_is_refused_before_anything_runs(
    spark: SparkSession, tmp_path: Path, where: str
) -> None:
    first = small_files(spark, tmp_path, "a")
    second = small_files(spark, tmp_path, "b")
    outside = tmp_path / "outside"
    outside.mkdir()
    keep = orphan(outside, "keep.parquet", EIGHT_DAYS)
    (second / where).symlink_to(outside)
    with refuse("b holds a link"):
        maintain(spark, str(tmp_path / "Tables"))
    assert keep.exists()
    assert len(list(first.glob("*.parquet"))) == 4


@pytest.mark.parametrize(
    "closed, message",
    [
        ("a", "a is not a Delta table folder"),
        ("a/_delta_log", "cannot read a table folder: Permission denied"),
        ("", "cannot list the tables folder: Permission denied"),
    ],
)
def test_a_closed_folder_is_a_clean_error(
    tmp_path: Path, closed: str, message: str
) -> None:
    delta_folder(tmp_path / "Tables", "a")
    target = tmp_path / "Tables" / closed
    target.chmod(0)
    try:
        with refuse(message):
            delta_tables(tmp_path / "Tables")
    finally:
        target.chmod(0o755)


def test_a_table_inside_a_table_is_refused_before_anything_runs(
    spark: SparkSession, tmp_path: Path
) -> None:
    first = small_files(spark, tmp_path, "a")
    small_files(spark, tmp_path, "b")
    inner = small_files(spark, tmp_path / "Tables" / "b", "inner")
    old = orphan(inner, "old.parquet", EIGHT_DAYS)
    with refuse("b holds another Delta table"):
        maintain(spark, str(tmp_path / "Tables"))
    assert old.exists()
    assert len(list(first.glob("*.parquet"))) == 4


def test_a_path_with_a_null_byte_is_a_clean_error(tmp_path: Path) -> None:
    with refuse("cannot list the tables folder: invalid path"):
        delta_tables(Path(f"{tmp_path}/a\0b"))


def test_a_hostile_name_is_escaped(tmp_path: Path) -> None:
    (tmp_path / "\x1b[31m").mkdir()
    with refuse("\\x1b[31m is not a Delta table folder"):
        delta_tables(tmp_path)


def test_a_broken_table_is_a_clean_error(spark: SparkSession, tmp_path: Path) -> None:
    delta_folder(tmp_path, "a")
    with refuse("maintenance of a failed: AnalysisException"):
        maintain(spark, str(tmp_path))


def test_tables_handled_before_a_failure_stay_changed(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = small_files(spark, tmp_path, "a")
    small_files(spark, tmp_path, "b")
    old = orphan(first, "old.parquet", EIGHT_DAYS)

    def second_fails(folder: Path) -> int:
        if folder.name == "b":
            raise OSError("planted")
        return real(folder)

    real = maintenance.data_files
    monkeypatch.setattr(maintenance, "data_files", second_fails)
    with refuse("maintenance of b failed: OSError"):
        maintain(spark, str(tmp_path / "Tables"))
    assert not old.exists()
    assert values(spark, first) == list(range(12))


def test_the_notebook_maintains_every_table_of_the_lake(
    spark: SparkSession, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = small_files(spark, tmp_path, "t")
    run_notebook(NOTEBOOK, tmp_path, spark, {})
    assert capsys.readouterr().out == f"{Maintained('t', 4, 1, 5, 5)}\n"
    assert values(spark, path) == list(range(12))
    with refuse(RANGE):
        run_notebook(NOTEBOOK, tmp_path, spark, {"retain_hours": 1})


def test_the_whole_flow_lake_keeps_its_rows_and_passes_the_checks(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = tmp_path / "lake"
    shutil.copytree(lake, root)
    tables = str(root / "Tables")
    before = snapshot(spark, tables)
    assert all(before[name] for name in GOLD)
    done = maintain(spark, tables)
    assert len(done) == 2 * len(SPECS) + len(GOLD)
    assert sum(d.compacted for d in done) > 0
    assert snapshot(spark, tables) == before
    require_clean(run_checks(spark, tables, SPECS))
