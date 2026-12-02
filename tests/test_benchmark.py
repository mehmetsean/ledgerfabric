import tempfile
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


def failed_run(work: Path, capsys: pytest.CaptureFixture[str]) -> str:
    with pytest.raises(SystemExit) as stop:
        run.main(["--months", "1", "--work", str(work)])
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert "Traceback" not in err
    assert "--force" not in err
    return err


def long_folder(base: Path) -> Path:
    return base / ("a" * 200) / ("b" * 200)


@pytest.mark.parametrize("long", [False, True])
@pytest.mark.parametrize("taken", ["used folder", "file", "broken link"])
def test_a_taken_source_entry_is_reported_with_the_reason(
    taken: str,
    long: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(run, "get_spark", no_start)
    work = long_folder(tmp_path) if long else tmp_path
    work.mkdir(parents=True, exist_ok=True)
    source = work / "source"
    if taken == "used folder":
        source.mkdir()
        (source / "old.csv").write_text("old", encoding="utf-8")
    elif taken == "file":
        source.write_text("taken", encoding="utf-8")
    else:
        source.symlink_to(work / "gone" / "gone")
    err = failed_run(work, capsys)
    assert err.splitlines()[-1].endswith(
        "error: --work is already used: "
        "its source entry must be missing or an empty folder"
    )
    assert str(work) not in err


@pytest.mark.parametrize(
    ("raised", "reason"),
    [
        (OSError(28, "No space left on device", "p" * 400), "No space left on device"),
        (OSError("bad\x1bdisk"), "bad\\x1bdisk"),
        (OSError("d" * 400), "d" * 100 + "..."),
    ],
)
def test_another_write_failure_gives_a_short_reason(
    raised: OSError,
    reason: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def broken(*args: object) -> None:
        raise raised

    monkeypatch.setattr(run, "get_spark", no_start)
    monkeypatch.setattr(run, "write_dataset", broken)
    work = long_folder(tmp_path)
    err = failed_run(work, capsys)
    last = err.splitlines()[-1]
    assert last.endswith(f"error: --work cannot take the data: {reason}")
    assert "p" * 400 not in err


def test_an_empty_source_folder_is_used(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Reached(Exception):
        pass

    def reached(*args: object) -> None:
        raise Reached

    monkeypatch.setattr(run, "get_spark", reached)
    (tmp_path / "source").mkdir()
    with pytest.raises(Reached):
        run.main(["--months", "1", "--work", str(tmp_path)])
    assert (tmp_path / "source" / "manifest.json").is_file()


def test_the_work_probe_makes_the_folder_and_leaves_it_empty(tmp_path: Path) -> None:
    work = tmp_path / "new" / "work"
    assert run.can_write(work)
    assert list(work.iterdir()) == []


@pytest.mark.parametrize(
    ("option", "value", "message"),
    [
        ("--runs", "0", "must be from 1 to 20"),
        ("--runs", "21", "must be from 1 to 20"),
        ("--runs", "x", "must be a number"),
        ("--months", "0", "must be from 1 to 120"),
        ("--months", "121", "must be from 1 to 120"),
        ("--seed", "-1", "must be from 0 to 1000000"),
    ],
)
def test_options_are_range_checked(
    option: str,
    value: str,
    message: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(run, "generate", no_start)
    with pytest.raises(SystemExit) as stop:
        run.main([option, value])
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert err.splitlines()[-1].endswith(f"{option}: {message}")
    assert "Traceback" not in err


def made_folders(base: Path, monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    made: list[Path] = []

    def mkdtemp() -> str:
        folder = base / f"t{len(made)}"
        folder.mkdir()
        made.append(folder)
        return str(folder)

    monkeypatch.setattr(tempfile, "mkdtemp", mkdtemp)
    return made


def test_the_temp_work_folder_is_removed_after_a_run(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    patch(monkeypatch, True)
    made = made_folders(tmp_path, monkeypatch)
    assert run.main(["--months", "1", "--runs", "1"]) == 0
    assert len(made) == 1
    assert not made[0].exists()


def test_the_temp_work_folder_is_removed_after_an_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def broken(*args: object) -> None:
        raise OSError("bad disk")

    monkeypatch.setattr(run, "get_spark", no_start)
    monkeypatch.setattr(run, "write_dataset", broken)
    made = made_folders(tmp_path, monkeypatch)
    with pytest.raises(SystemExit):
        run.main(["--months", "1"])
    assert len(made) == 1
    assert not made[0].exists()


def test_a_given_work_folder_is_kept(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    patch(monkeypatch, True)
    made = made_folders(tmp_path / "unused", monkeypatch)
    assert run.main(["--months", "1", "--equality-only", "--work", str(tmp_path)]) == 0
    assert made == []
    assert (tmp_path / "source" / "manifest.json").is_file()


@pytest.mark.parametrize(("shared", "stops"), [(None, [True]), (object(), [])])
def test_the_run_stops_only_its_own_session_before_the_folder_goes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    shared: object,
    stops: list[bool],
) -> None:
    made = made_folders(tmp_path, monkeypatch)
    stopped: list[bool] = []

    class Session:
        def stop(self) -> None:
            stopped.append(made[0].exists())

    monkeypatch.setattr("run.SparkSession.getActiveSession", lambda: shared)
    monkeypatch.setattr(run, "get_spark", lambda warehouse: Session())
    monkeypatch.setattr(run, "compare", lambda *args: 0)
    assert run.main(["--months", "1"]) == 0
    assert stopped == stops
    assert not made[0].exists()
