import os
import re
from pathlib import Path

import pytest
from demo import ROOT, check_target, count_arg, main, write_page

PAGES = ROOT / "docs" / "demo"


def test_demo_writes_the_committed_page_and_exits_zero(tmp_path: Path) -> None:
    out = tmp_path / "index.html"
    assert main(["--stable", "--out", str(out)]) == 0
    page = out.read_text(encoding="utf-8")
    assert page.count("<caption>Batch ") == 3
    assert "gold_trial_balance: first 10 of" in page
    assert page == (PAGES / "index.html").read_text(encoding="utf-8")


def test_planted_failure_exits_one_and_matches_the_committed_page(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "failure.html"
    assert main(["--stable", "--fail", "--out", str(out)]) == 1
    page = out.read_text(encoding="utf-8")
    assert "batch_999_2099-12: failed, exit code 1" in page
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


def test_missing_parent_folder(tmp_path: Path) -> None:
    with pytest.raises(
        ValueError, match=re.escape(f"folder {tmp_path / 'none'} does not exist")
    ):
        check_target(tmp_path / "none" / "p.html")


def test_link_target_is_refused(tmp_path: Path) -> None:
    real = tmp_path / "real.html"
    real.write_text("keep", encoding="utf-8")
    link = tmp_path / "link.html"
    link.symlink_to(real)
    with pytest.raises(ValueError, match=re.escape(f"{link} is a link")):
        write_page(link, "new")
    assert real.read_text(encoding="utf-8") == "keep"


def test_folder_target_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=re.escape(f"{tmp_path} is not a file")):
        write_page(tmp_path, "new")


def test_write_replaces_a_file_and_leaves_no_temp_file(tmp_path: Path) -> None:
    out = tmp_path / "p.html"
    out.write_text("old", encoding="utf-8")
    write_page(out, "new")
    assert out.read_text(encoding="utf-8") == "new"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["p.html"]


def test_failed_write_leaves_the_old_file_and_no_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "p.html"
    out.write_text("old", encoding="utf-8")

    def broken(source: str, target: Path) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "replace", broken)
    with pytest.raises(
        ValueError, match=re.escape(f"cannot write {out}: No space left on device")
    ):
        write_page(out, "new")
    assert out.read_text(encoding="utf-8") == "old"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["p.html"]


def test_unwritable_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(**kwargs: object) -> tuple[int, str]:
        raise OSError(13, "Permission denied")

    monkeypatch.setattr("demo.tempfile.mkstemp", broken)
    target = tmp_path / "p.html"
    with pytest.raises(
        ValueError, match=re.escape(f"cannot write {target}: Permission denied")
    ):
        write_page(target, "new")


def test_main_reports_a_bad_target_before_running(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--out", str(tmp_path / "none" / "p.html")]) == 2
    err = capsys.readouterr().err
    assert err.startswith("error: folder ")
    assert err.endswith("does not exist\n")


def test_hostile_path_is_escaped(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--out", str(tmp_path / "\x1b[31m" / "p.html")]) == 2
    err = capsys.readouterr().err
    assert "\x1b" not in err
    assert "\\x1b[31m" in err
