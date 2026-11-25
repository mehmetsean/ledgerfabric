from pathlib import Path

import pytest
import run
from pyspark.sql import SparkSession

from ledgerfabric.batches import Batch


def small(count: int) -> Batch:
    rows = {"journal_lines": [{"a": "1"}] * count, "ar_invoices": []}
    return Batch(1, "b", {}, rows)


def test_count_rows():
    batches = [small(2), small(3), small(1)]
    assert run.count_rows(batches, "merge") == 6
    assert run.count_rows(batches, "baseline") == 2 + 5 + 6


def test_file_count(tmp_path: Path):
    for folder, files in [("silver_a", 2), ("gold_b", 1), ("bronze_c", 5)]:
        (tmp_path / folder).mkdir()
        for index in range(files):
            (tmp_path / folder / f"part{index}.parquet").write_text("x")
    assert run.file_count(tmp_path) == 3


def patch(monkeypatch: pytest.MonkeyPatch, equal: bool) -> None:
    monkeypatch.setattr(run, "run_method", lambda *a: [0.5, 1.5])
    monkeypatch.setattr(run, "frames_equal", lambda *a: equal)
    monkeypatch.setattr(run, "file_count", lambda *a: 7)


def test_main_exits_nonzero_when_not_equal(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    patch(monkeypatch, False)
    assert run.main(["--months", "1", "--work", str(tmp_path)]) == 1
    assert (
        "silver or gold differs between merge and full reload"
        in capsys.readouterr().out
    )


def test_main_equality_only(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    patch(monkeypatch, True)
    assert run.main(["--months", "1", "--equality-only", "--work", str(tmp_path)]) == 0
    assert "equality ok" in capsys.readouterr().out


def test_main_prints_table(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    patch(monkeypatch, True)
    assert run.main(["--months", "1", "--runs", "2", "--work", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "| merge | 1.50 | 2.00 |" in out
    assert "| baseline | 1.50 | 2.00 |" in out
