import io
import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import demo
import pytest
import run as benchmark
from hypothesis import given, settings
from hypothesis import strategies as st
from monitor import main

from flow_tools import ROOT
from ledgerfabric.monitor import (
    FORMAT,
    MAX_LINE,
    ActivitySummary,
    MonitorError,
    check_new_file,
    load_runs,
    report_lines,
    show,
    summarize,
    write_runs,
)
from ledgerfabric.pipeline import MAX_BYTES, PipelineRun, Record, clean
from ledgerfabric.report import DISCLAIMER


def refuse(message: str) -> Any:
    return pytest.raises(MonitorError, match=f"^{re.escape(message)}$")


def sample() -> list[tuple[str, PipelineRun]]:
    good = [
        Record("load", "Succeeded", 1.5, 10),
        Record("fail_load", "Skipped", 0.0, None),
    ]
    bad = [
        Record("load", "Failed", 4.0, None, "boom"),
        Record("fail_load", "Failed", 0.0, None, "Step load failed", "LF_LOAD"),
    ]
    again = [
        Record("load", "Succeeded", 2.0, 30),
        Record("fail_load", "Skipped", 0.0, None),
    ]
    return [
        ("b1", PipelineRun({}, good)),
        ("b2", PipelineRun({}, bad)),
        ("b3", PipelineRun({}, again)),
    ]


def written(tmp_path: Path) -> Path:
    path = tmp_path / "runs.json"
    write_runs(path, sample())
    return path


def body(**changes: Any) -> dict[str, Any]:
    record = {
        "activity": "load",
        "status": "Succeeded",
        "seconds": 1,
        "rows": 5,
        "message": "",
        "error_code": "",
    }
    record.update(changes)
    return {"format": FORMAT, "runs": [{"batch_id": "b1", "records": [record]}]}


def saved(tmp_path: Path, data: Any) -> Path:
    path = tmp_path / "in.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def test_written_runs_load_back(tmp_path: Path) -> None:
    found = load_runs(written(tmp_path))
    assert found == [(batch, run.records) for batch, run in sample()]


def test_summary_has_hand_derived_numbers(tmp_path: Path) -> None:
    assert summarize(load_runs(written(tmp_path))) == [
        ActivitySummary("load", 2, 1, 0, 4.0, 30),
        ActivitySummary("fail_load", 0, 1, 2, 0.0, None),
    ]


def test_report_lines(tmp_path: Path) -> None:
    assert report_lines(load_runs(written(tmp_path))) == [
        "runs: 3, failed runs: 1",
        "load: succeeded 2, failed 1, skipped 0, longest 4.00 s, last rows 30",
        "fail_load: succeeded 0, failed 1, skipped 2, longest 0.00 s, last rows n/a",
        "failed: b2 load: boom",
        "failed: b2 fail_load: LF_LOAD Step load failed",
    ]


def test_last_rows_stay_when_a_later_run_records_none(tmp_path: Path) -> None:
    path = tmp_path / "two.json"
    write_runs(path, sample()[:2])
    assert summarize(load_runs(path))[0] == ActivitySummary("load", 1, 1, 0, 4.0, 10)


def test_a_cut_failure_line_is_marked() -> None:
    wide = "\u202e" * 100
    runs = [(wide, [Record(wide, "Failed", 0.0, None, wide)])]
    line = report_lines(runs)[-1]
    assert len(line) == MAX_LINE + 3
    assert line.endswith("...")


@pytest.mark.parametrize("name", ["", "a\0b"])
def test_the_writer_gives_a_clean_error_for_a_bad_name(
    tmp_path: Path, name: str
) -> None:
    path = tmp_path / name if name else tmp_path
    message = f"{clean(path, 300)} already exists"
    if name:
        message = f"cannot write {clean(path, 300)}: invalid path"
    with refuse(message):
        write_runs(path, sample())


def test_the_scripts_escape_unknown_arguments(
    capsys: pytest.CaptureFixture[str],
) -> None:
    for run in (main, demo.main, benchmark.main):
        with pytest.raises(SystemExit) as caught:
            run(["x", "\x1b[31m"])
        assert caught.value.code == 2
        err = capsys.readouterr().err
        assert "\\x1b[31m" in err
        assert "\x1b" not in err


def test_the_script_prints_to_an_ascii_stdout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = saved(tmp_path, body(activity="caf\u00e9"))
    raw = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(raw, encoding="ascii"))
    assert main([str(path)]) == 0
    assert b"caf\\xe9: succeeded 1" in raw.getvalue()


@pytest.mark.parametrize("name, code", [("ok", 0), ("failed", 1)])
def test_a_closed_pipe_keeps_the_exit_code(
    tmp_path: Path, name: str, code: int
) -> None:
    path = tmp_path / "runs.json"
    write_runs(path, sample()[:1] if name == "ok" else sample())
    read, write = os.pipe()
    os.close(read)
    try:
        done = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "monitor.py"), str(path)],
            stdout=write,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    finally:
        os.close(write)
    assert done.returncode == code
    assert done.stderr == b""


def test_show_survives_a_closed_pipe(monkeypatch: pytest.MonkeyPatch) -> None:
    read, write = os.pipe()
    os.close(read)
    with open(write, "w", encoding="utf-8") as stream:
        monkeypatch.setattr(sys, "stdout", stream)
        show(["x"])
        show(["y"])


def test_show_writes_to_a_stream_that_is_not_a_text_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stdout", stream)
    show(["x", "y"])
    assert stream.getvalue() == "x\ny\n"


def test_script_exits_one_on_a_failed_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main([str(written(tmp_path))]) == 1
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "runs: 3, failed runs: 1"
    assert lines[-1] == DISCLAIMER
    assert len(lines) == 6


def test_script_exits_zero_on_clean_runs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "ok.json"
    write_runs(path, sample()[:1])
    assert main([str(path)]) == 0
    out = capsys.readouterr().out
    assert out.startswith("runs: 1, failed runs: 0\n")
    assert "failed: b" not in out


def test_script_exits_two_on_a_bad_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main([str(tmp_path / "none.json")]) == 2
    err = capsys.readouterr().err
    assert err == "error: cannot read run records: No such file or directory\n"


def test_script_escapes_outside_text(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = body(status="Failed", message="\x1b[31m\u202e" + "x" * 500)
    data["runs"][0]["batch_id"] = "b\n1"
    assert main([str(saved(tmp_path, data))]) == 1
    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "\u202e" not in out
    assert "failed: b\\x0a1 load: \\x1b[31m\\u202e" in out
    assert max(len(line) for line in out.splitlines()) < 450


TOP = "run records must be an object with exactly the keys format, runs"
RUNS = "runs must be a non-empty list"
RUN = "run 1 must be an object with exactly the keys batch_id, records"
RECORD = (
    "run 1 record 1 must be an object with exactly the keys activity, "
    "error_code, message, rows, seconds, status"
)
STATUS = "run 1 record 1 status must be one of Succeeded, Failed, Skipped"
FORM = f"run records must have the format {FORMAT}"


@pytest.mark.parametrize(
    "data, message",
    [
        ([], TOP),
        ({"runs": []}, TOP),
        ({"format": "x", "runs": []}, FORM),
        ({"format": FORMAT, "runs": []}, RUNS),
        ({"format": FORMAT, "runs": {}}, RUNS),
        ({"format": FORMAT, "runs": [5]}, RUN),
        ({"format": FORMAT, "runs": [{"batch_id": "b"}]}, RUN),
        (
            {"format": FORMAT, "runs": [{"batch_id": 1, "records": []}]},
            "run 1 batch_id must be a text",
        ),
        (
            {"format": FORMAT, "runs": [{"batch_id": "b", "records": []}]},
            "run 1 records must be a non-empty list",
        ),
        (
            {"format": FORMAT, "runs": [{"batch_id": "b", "records": {}}]},
            "run 1 records must be a non-empty list",
        ),
        ({"format": FORMAT, "runs": [{"batch_id": "b", "records": [1]}]}, RECORD),
    ],
)
def test_bad_shape(tmp_path: Path, data: Any, message: str) -> None:
    with refuse(message):
        load_runs(saved(tmp_path, data))


SECONDS = "run 1 record 1 seconds must be a number from 0 to 1000000000"
ROWS = "run 1 record 1 rows must be null or a whole number from 0"


@pytest.mark.parametrize(
    "field, value, message",
    [
        ("activity", 1, "run 1 record 1 activity must be a text"),
        ("message", None, "run 1 record 1 message must be a text"),
        ("error_code", [], "run 1 record 1 error_code must be a text"),
        ("status", "Running", STATUS),
        ("status", [], STATUS),
        ("seconds", -0.1, SECONDS),
        ("seconds", True, SECONDS),
        ("seconds", "1", SECONDS),
        ("seconds", math.nan, SECONDS),
        ("seconds", math.inf, SECONDS),
        ("seconds", 10**400, SECONDS),
        ("seconds", 1_000_000_001, SECONDS),
        ("rows", -1, ROWS),
        ("rows", True, ROWS),
        ("rows", 1.0, ROWS),
        ("rows", "5", ROWS),
    ],
)
def test_bad_record_value(tmp_path: Path, field: str, value: Any, message: str) -> None:
    with refuse(message):
        load_runs(saved(tmp_path, body(**{field: value})))


@pytest.mark.parametrize(
    "field, value", [("seconds", 0), ("seconds", 1_000_000_000), ("rows", 0)]
)
def test_record_limits_are_accepted(tmp_path: Path, field: str, value: int) -> None:
    [(_, [record])] = load_runs(saved(tmp_path, body(**{field: value})))
    assert getattr(record, field) == value


SYNTAX = "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"


@pytest.mark.parametrize(
    "raw, message",
    [
        (b"\xff", "run records is not valid UTF-8"),
        (b"{", f"run records is not valid JSON: {SYNTAX}"),
        (b'{"a": 1, "a": 2}', "run records is not valid JSON: duplicate key 'a'"),
        (b"[" * 100_000, "run records is not valid JSON: nested too deep"),
        (b" " * (MAX_BYTES + 1), f"run records is larger than {MAX_BYTES} bytes"),
    ],
    ids=["utf8", "syntax", "duplicate", "deep", "large"],
)
def test_bad_file_content(tmp_path: Path, raw: bytes, message: str) -> None:
    path = tmp_path / "in.json"
    path.write_bytes(raw)
    with refuse(message):
        load_runs(path)


def test_links_and_folders_are_not_read(tmp_path: Path) -> None:
    real = written(tmp_path)
    (tmp_path / "link.json").symlink_to(real)
    for path in (tmp_path / "link.json", tmp_path):
        with refuse("run records is not a regular file"):
            load_runs(path)


def test_the_writer_keeps_an_existing_file(tmp_path: Path) -> None:
    path = tmp_path / "keep.json"
    path.write_text("keep", encoding="utf-8")
    with refuse(f"{path} already exists"):
        write_runs(path, sample())
    assert path.read_text(encoding="utf-8") == "keep"


def test_the_writer_refuses_a_link(tmp_path: Path) -> None:
    link = tmp_path / "link.json"
    link.symlink_to(tmp_path / "target.json")
    with refuse(f"{link} already exists"):
        write_runs(link, sample())
    assert not (tmp_path / "target.json").exists()


def test_the_writer_needs_a_folder(tmp_path: Path) -> None:
    path = tmp_path / "none" / "r.json"
    with refuse(f"folder {path.parent} does not exist"):
        check_new_file(path)


def test_a_closed_folder_is_a_clean_error(tmp_path: Path) -> None:
    folder = tmp_path / "closed"
    folder.mkdir()
    folder.chmod(0)
    try:
        path = folder / "r.json"
        with refuse(f"cannot write {path}: Permission denied"):
            write_runs(path, sample())
    finally:
        folder.chmod(0o755)


def test_a_file_that_appears_after_the_check_is_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "r.json"
    path.write_text("keep", encoding="utf-8")
    monkeypatch.setattr("ledgerfabric.monitor.check_new_file", lambda target: None)
    with refuse(f"cannot write {path}: File exists"):
        write_runs(path, sample())
    assert path.read_text(encoding="utf-8") == "keep"


def test_a_failed_write_leaves_no_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(fd: int, data: bytes) -> int:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("ledgerfabric.monitor.os.write", broken)
    path = tmp_path / "r.json"
    with refuse(f"cannot write {path}: No space left on device"):
        write_runs(path, sample())
    assert list(tmp_path.iterdir()) == []


def test_an_interrupted_write_leaves_no_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(fd: int, data: bytes) -> int:
        raise KeyboardInterrupt("stop")

    monkeypatch.setattr("ledgerfabric.monitor.os.write", broken)
    with pytest.raises(KeyboardInterrupt, match=re.escape("stop")):
        write_runs(tmp_path / "r.json", sample())
    assert list(tmp_path.iterdir()) == []


def test_a_short_write_is_finished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = __import__("os").write

    def short(fd: int, data: bytes) -> int:
        return int(real(fd, data[:7]))

    monkeypatch.setattr("ledgerfabric.monitor.os.write", short)
    assert len(load_runs(written(tmp_path))) == 3


def test_the_writer_refuses_more_than_the_reader_takes(tmp_path: Path) -> None:
    record = Record("a", "Failed", 0.0, None, "x" * MAX_BYTES)
    with refuse(f"run records would be larger than {MAX_BYTES} bytes"):
        write_runs(tmp_path / "r.json", [("b", PipelineRun({}, [record]))])
    assert list(tmp_path.iterdir()) == []


def test_the_demo_writes_the_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(demo, "run_all", lambda *args: (sample(), []))
    records = tmp_path / "runs.json"
    out = tmp_path / "page.html"
    assert demo.main(["--out", str(out), "--records", str(records)]) == 1
    assert [batch for batch, _ in load_runs(records)] == ["b1", "b2", "b3"]


def test_the_demo_checks_the_records_path_before_running(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def never(*args: object) -> None:
        raise AssertionError("ran")

    monkeypatch.setattr(demo, "run_all", never)
    records = tmp_path / "runs.json"
    records.write_text("keep", encoding="utf-8")
    out = tmp_path / "page.html"
    assert demo.main(["--out", str(out), "--records", str(records)]) == 2
    assert capsys.readouterr().err == f"error: {records} already exists\n"
    assert not out.exists()


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | st.text(max_size=8),
    lambda inner: (
        st.lists(inner, max_size=3)
        | st.dictionaries(st.text(max_size=8), inner, max_size=3)
    ),
    max_leaves=8,
)


@settings(max_examples=150, deadline=None)
@given(st.sampled_from(sorted(body()["runs"][0]["records"][0])), json_values)
def test_property_a_random_field_gives_runs_or_a_clean_error(
    tmp_path_factory: pytest.TempPathFactory, field: str, value: Any
) -> None:
    path = saved(tmp_path_factory.mktemp("random"), body(**{field: value}))
    try:
        runs = load_runs(path)
    except MonitorError:
        return
    assert report_lines(runs)[0].startswith("runs: 1, ")


@settings(max_examples=150, deadline=None)
@given(st.binary(max_size=60) | json_values.map(lambda v: json.dumps(v).encode()))
def test_property_random_content_is_refused_cleanly(
    tmp_path_factory: pytest.TempPathFactory, raw: bytes
) -> None:
    path = tmp_path_factory.mktemp("random") / "in.json"
    path.write_bytes(raw)
    with pytest.raises(MonitorError, match=re.escape("run records")):
        load_runs(path)
