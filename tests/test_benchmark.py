from pathlib import Path

import pytest
import run
from pyspark.sql import SparkSession

from ledgerfabric.batches import Batch
from path_tools import KINDS, unusable


def small(count: int) -> Batch:
    rows = {"journal_lines": [{"a": "1"}] * count, "ar_invoices": []}
    return Batch(1, "b", {}, rows)


def test_count_rows():
    batches = [small(2), small(3), small(1)]
    assert run.count_rows(batches) == 6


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
        "silver or gold is empty or differs between merge and full reload"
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


def no_start(*args: object) -> None:
    raise AssertionError("work started")


@pytest.mark.parametrize("kind", KINDS)
def test_an_unusable_work_path_is_one_error_before_spark(
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(run, "get_spark", no_start)
    monkeypatch.setattr(run, "generate", no_start)
    with unusable(tmp_path, kind) as work:
        with pytest.raises(SystemExit) as stop:
            run.main(["--months", "1", "--work", str(work)])
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert err.splitlines()[-1].endswith(f"error: {run.WORK_ERROR}")
    assert "Traceback" not in err


def test_a_work_folder_with_a_file_named_source_is_one_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def no_start(*args: object) -> None:
        raise AssertionError("work started")

    monkeypatch.setattr(run, "get_spark", no_start)
    (tmp_path / "source").write_text("taken", encoding="utf-8")
    with pytest.raises(SystemExit) as stop:
        run.main(["--months", "1", "--work", str(tmp_path)])
    assert stop.value.code == 2
    last = capsys.readouterr().err.splitlines()[-1]
    assert "error: --work cannot take the data: " in last


def test_a_used_work_folder_is_reported_as_not_empty(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def no_start(*args: object) -> None:
        raise AssertionError("work started")

    monkeypatch.setattr(run, "get_spark", no_start)
    (tmp_path / "source").mkdir()
    (tmp_path / "source" / "old.csv").write_text("old", encoding="utf-8")
    with pytest.raises(SystemExit) as stop:
        run.main(["--months", "1", "--work", str(tmp_path)])
    assert stop.value.code == 2
    last = capsys.readouterr().err.splitlines()[-1]
    assert "not empty" in last
    assert "can be written" not in last


def test_the_work_probe_makes_the_folder_and_leaves_it_empty(tmp_path: Path) -> None:
    work = tmp_path / "new" / "work"
    assert run.can_write(work)
    assert list(work.iterdir()) == []
