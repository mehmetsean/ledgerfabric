import os
import re
from pathlib import Path

import pytest
from demo import ROOT, check_target, count_arg, main, run_all, write_page

from path_tools import unusable

PAGES = ROOT / "docs" / "demo"


def test_demo_writes_the_committed_page_and_exits_zero(tmp_path: Path) -> None:
    out = tmp_path / "index.html"
    assert main(["--stable", "--out", str(out)]) == 0
    page = out.read_text(encoding="utf-8")
    assert page.count("<caption>Batch ") == 3
    assert "gold_trial_balance: first 10 of" in page
    assert "<h2>Gold tables</h2>" in page
    assert page == (PAGES / "index.html").read_text(encoding="utf-8")


def test_planted_failure_exits_one_and_matches_the_committed_page(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "failure.html"
    assert main(["--stable", "--fail", "--out", str(out)]) == 1
    page = out.read_text(encoding="utf-8")
    assert "batch_999_2099-12: failed, exit code 1" in page
    assert "<h2>Gold tables (after batch_001_2025-01 only)</h2>" in page
    assert "LF_BRONZE Step nb_bronze_load failed for batch batch_999_2099-12" in page
    assert page == (PAGES / "failure.html").read_text(encoding="utf-8")
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == f"wrote {out}"
    assert any(line.startswith("batch_999_2099-12: exit 1: ") for line in lines)


def test_seconds_are_shown_without_the_stable_flag(tmp_path: Path) -> None:
    out = tmp_path / "failure.html"
    assert main(["--fail", "--out", str(out)]) == 1
    assert "Seconds" in out.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "args, message",
    [
        (["--months", "0"], "must be from 1 to 24"),
        (["--months", "25"], "must be from 1 to 24"),
        (["--months", "x"], "x is not a number"),
        (["--seed", "-1"], "must be from 0 to 1000000"),
        (["--seed", "1000001"], "must be from 0 to 1000000"),
    ],
)
def test_arguments_are_range_checked(
    args: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as caught:
        main(args)
    assert caught.value.code == 2
    assert message in capsys.readouterr().err


def test_count_arg_accepts_the_limits() -> None:
    parse = count_arg(1, 3)
    assert [parse("1"), parse("3")] == [1, 3]


@pytest.mark.parametrize(("shared", "stops"), [(None, 1), (object(), 0)])
def test_the_run_stops_only_a_session_that_it_started(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    shared: object,
    stops: int,
) -> None:
    stopped: list[str] = []

    class Session:
        def stop(self) -> None:
            stopped.append("stop")

    def broken(*args: object) -> None:
        raise ValueError("planted")

    monkeypatch.setattr("demo.SparkSession.getActiveSession", lambda: shared)
    monkeypatch.setattr("demo.get_spark", lambda warehouse: Session())
    monkeypatch.setattr("demo.run_batches", broken)
    with pytest.raises(ValueError, match="planted"):
        run_all(1, 42, False, tmp_path)
    assert len(stopped) == stops


@pytest.fixture
def here(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_missing_parent_folder(here: Path) -> None:
    with pytest.raises(ValueError, match=re.escape("folder none does not exist")):
        check_target(Path("none") / "p.html")


def test_link_target_is_refused(here: Path) -> None:
    Path("real.html").write_text("keep", encoding="utf-8")
    Path("link.html").symlink_to("real.html")
    with pytest.raises(ValueError, match=re.escape("link.html is a link")):
        write_page(Path("link.html"), "new")
    assert Path("real.html").read_text(encoding="utf-8") == "keep"


def test_folder_target_is_refused(here: Path) -> None:
    Path("sub").mkdir()
    with pytest.raises(ValueError, match=re.escape("sub is not a file")):
        write_page(Path("sub"), "new")


def test_write_replaces_a_file_and_leaves_no_temp_file(here: Path) -> None:
    out = Path("p.html")
    out.write_text("old", encoding="utf-8")
    write_page(out, "new")
    assert out.read_text(encoding="utf-8") == "new"
    assert sorted(p.name for p in here.iterdir()) == ["p.html"]


def test_failed_write_leaves_the_old_file_and_no_temp_file(
    here: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = Path("p.html")
    out.write_text("old", encoding="utf-8")

    def broken(source: str, target: Path) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "replace", broken)
    message = "cannot write p.html: No space left on device"
    with pytest.raises(ValueError, match=re.escape(message)):
        write_page(out, "new")
    assert out.read_text(encoding="utf-8") == "old"
    assert sorted(p.name for p in here.iterdir()) == ["p.html"]


@pytest.mark.parametrize("kind", ["locked", "long"])
def test_a_path_that_cannot_be_read_is_refused_before_the_run(
    kind: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with unusable(tmp_path, kind) as folder:
        assert main(["--out", str(folder / "p.html")]) == 2
    err = capsys.readouterr().err
    assert err.startswith("error: cannot write ")
    assert len(err.splitlines()) == 1


def test_unwritable_folder(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(**kwargs: object) -> tuple[int, str]:
        raise OSError(13, "Permission denied")

    monkeypatch.setattr("demo.tempfile.mkstemp", broken)
    message = "cannot write p.html: Permission denied"
    with pytest.raises(ValueError, match=re.escape(message)):
        write_page(Path("p.html"), "new")


def test_main_reports_a_bad_target_before_running(
    here: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--out", "none/p.html"]) == 2
    assert capsys.readouterr().err == "error: folder none does not exist\n"


def test_hostile_path_is_escaped(
    here: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--out", "\x1b[31m/p.html"]) == 2
    assert capsys.readouterr().err == "error: folder \\x1b[31m does not exist\n"


@pytest.mark.parametrize(
    "out, records",
    [
        ("new.json", "new.json"),
        ("new.json", "./sub/../new.json"),
        ("new.json", "NEW.json"),
        ("caf\u00e9.json", "cafe\u0301.json"),
    ],
)
def test_one_name_for_both_files_is_refused_before_the_run(
    here: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    out: str,
    records: str,
) -> None:
    def no_run(*args: object) -> None:
        raise AssertionError("the run started")

    monkeypatch.setattr("demo.run_all", no_run)
    Path("sub").mkdir()
    assert main(["--out", out, "--records", str(here / records)]) == 2
    expected = "error: --out and --records must name two different files\n"
    assert capsys.readouterr().err == expected
    assert [p.name for p in here.iterdir()] == ["sub"]
