import csv
import json
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession
from pyspark.sql.streaming.query import StreamingQuery

from flow_tools import ROOT
from ledgerfabric import stream
from ledgerfabric.shim import run_notebook
from ledgerfabric.stream import (
    Event,
    Plan,
    StreamError,
    load_events,
    plan_arrivals,
    run_stream,
    write_event_files,
)
from ledgerfabric.tsql import TsqlError
from ledgerfabric.twin import run_kql_twin

NOTEBOOK = ROOT / "workspace" / "nb_stream_events.Notebook"


def stamp(second: int) -> str:
    return f"2025-01-01T00:{second // 60:02d}:{second % 60:02d}Z"


def event(line: str, second: int, debit: int = 0, credit: int = 0) -> Event:
    return {
        "line_id": line,
        "je_id": "J1",
        "line_no": 1,
        "period": "2025-01",
        "account_id": "1000",
        "debit_cents": debit,
        "credit_cents": credit,
        "source_type": "manual",
        "event_time": stamp(second),
    }


def stored(spark: SparkSession, table: Path) -> list[tuple[str, int, int]]:
    frame = spark.read.format("delta").load(str(table))
    rows = frame.select("line_id", "debit_cents", "credit_cents").collect()
    return sorted((r[0], r[1], r[2]) for r in rows)


def run(spark: SparkSession, base: Path, check: str = "check") -> int:
    return run_stream(
        spark, str(base / "events"), str(base / "table"), str(base / check), 10
    )


A = event("a", 100, debit=500)
B = event("b", 95, credit=500)
C = event("c", 120, debit=700)
E = event("e", 130, credit=700)
HAND = [
    [A, B],
    [A, C, event("d", 5, debit=1)],
    [E, event("f", 90, debit=9), event("g", 91, debit=2)],
]
HAND_ROWS = [
    ("a", 500, 0),
    ("b", 0, 500),
    ("c", 700, 0),
    ("d", 1, 0),
    ("e", 0, 700),
    ("g", 2, 0),
]


def test_hand_files_give_hand_rows(spark: SparkSession, tmp_path: Path) -> None:
    write_event_files(HAND, tmp_path / "events")
    assert run(spark, tmp_path) == 6
    assert stored(spark, tmp_path / "table") == HAND_ROWS


def test_a_second_run_and_a_replay_of_one_run_change_nothing(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files(HAND, tmp_path / "events")
    run(spark, tmp_path)
    assert run(spark, tmp_path) == 6
    assert run(spark, tmp_path, "check2") == 6
    assert stored(spark, tmp_path / "table") == HAND_ROWS


def test_a_batch_rerun_after_a_crash_adds_no_row_twice(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files(HAND, tmp_path / "events")
    real = stream.merge_events
    calls: list[int] = []

    def crash_after_second(*args: Any) -> None:
        real(*args)
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("planted crash")

    monkeypatch.setattr(stream, "merge_events", crash_after_second)
    with pytest.raises(StreamingQueryException, match=re.escape("planted crash")):
        run(spark, tmp_path)
    assert [r[0] for r in stored(spark, tmp_path / "table")] == ["a", "b", "c", "d"]
    monkeypatch.setattr(stream, "merge_events", real)
    assert run(spark, tmp_path) == 6
    assert stored(spark, tmp_path / "table") == HAND_ROWS


def test_a_stored_row_is_never_changed_by_a_later_copy(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    run(spark, tmp_path)
    write_event_files([[event("a", 101, debit=999), B]], tmp_path / "later")
    table, later = str(tmp_path / "table"), str(tmp_path / "later")
    assert run_stream(spark, later, table, str(tmp_path / "check2"), 10) == 2
    assert stored(spark, tmp_path / "table") == [("a", 500, 0), ("b", 0, 500)]


def test_merge_keeps_one_row_for_copies_inside_one_batch(
    spark: SparkSession, tmp_path: Path
) -> None:
    frame = spark.createDataFrame(
        [{**A, "event_time": datetime(2025, 1, 1)} for _ in range(3)]
    )
    stream.merge_events(spark, str(tmp_path / "table"), frame)
    assert stored(spark, tmp_path / "table") == [("a", 500, 0)]


@pytest.mark.parametrize("column", stream.COLUMNS)
def test_a_missing_field_stops_the_stream_before_the_write(
    spark: SparkSession, tmp_path: Path, column: str
) -> None:
    broken = {k: v for k, v in event("z", 101).items() if k != column}
    write_event_files([[A], [broken]], tmp_path / "events")
    message = "an event has a missing field"
    with pytest.raises(StreamingQueryException, match=re.escape(message)):
        run(spark, tmp_path)
    assert stored(spark, tmp_path / "table") == [("a", 500, 0)]


def without(item: Event, column: str) -> Event:
    return {k: v for k, v in item.items() if k != column}


@pytest.mark.parametrize(
    "bad",
    [without(event("old", 5), "debit_cents"), without(A, "debit_cents")],
    ids=["late", "copy"],
)
def test_a_bad_event_that_would_be_dropped_still_stops_the_stream(
    spark: SparkSession, tmp_path: Path, bad: Event
) -> None:
    write_event_files([[A], [B], [bad]], tmp_path / "events")
    message = "an event has a missing field"
    with pytest.raises(StreamingQueryException, match=re.escape(message)):
        run(spark, tmp_path)
    assert [r[0] for r in stored(spark, tmp_path / "table")] == ["a", "b"]


def test_copies_are_removed_within_the_watermark_only(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files(HAND, tmp_path / "events")
    real = StreamingQuery.awaitTermination
    operators: set[str] = set()

    def keep(query: StreamingQuery, limit: int) -> bool | None:
        done = real(query, limit)
        for progress in query.recentProgress:
            operators.update(o["operatorName"] for o in progress["stateOperators"])
        return done

    monkeypatch.setattr(StreamingQuery, "awaitTermination", keep)
    run(spark, tmp_path)
    assert operators == {"dedupeWithinWatermark"}


def test_a_row_behind_the_watermark_in_the_next_file_is_still_kept(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A], [event("old", 5)]], tmp_path / "events")
    assert run(spark, tmp_path) == 2


def line(**changes: object) -> str:
    return json.dumps({**B, **changes})


NOT_JSON = "a line is not one JSON object"
BAD_TIME = "event_time must look like 2025-01-01T00:00:00Z"
BAD_ID = "line_id is blank or holds a NUL"
TOO_OLD = "event_time must be after 1970-01-01T00:00:00Z"
BAD_LINES = {
    "broken": ("{oops", NOT_JSON),
    "text-after": (line() + " garbage{", NOT_JSON),
    "extra-brace": (line() + "}", NOT_JSON),
    "two-objects": (line() + line(line_id="c"), NOT_JSON),
    "array": (f"[{line()},{line(line_id='c')}]", NOT_JSON),
    "bare-return": (line() + "\r" + line(line_id="c"), NOT_JSON),
    "late-mark": ("\ufeff" + line(), NOT_JSON),
    "constant": (line(extra=float("nan")), NOT_JSON),
    "repeated-key": (line()[:-1] + ', "debit_cents": 9}', NOT_JSON),
    "number-account": (line(account_id=1000), "account_id has the wrong type"),
    "text-cents": (line(debit_cents="5"), "debit_cents has the wrong type"),
    "lone-surrogate": (line(je_id="\ud800"), "je_id has the wrong type"),
    "word-time": (line(event_time="abc"), BAD_TIME),
    "year-time": (line(event_time="2025"), BAD_TIME),
    "no-zone": (line(event_time="2025-01-01T00:00:00"), BAD_TIME),
    "no-such-day": (line(event_time="2025-02-30T00:00:00Z"), BAD_TIME),
    "end-break": (line(event_time="2025-01-01T00:00:00Z\n"), BAD_TIME),
    "epoch": (line(event_time="1970-01-01T00:00:00Z"), TOO_OLD),
    "before-epoch": (line(event_time="1969-12-31T23:59:59Z"), TOO_OLD),
    "empty-id": (line(line_id=""), BAD_ID),
    "blank-id": (line(line_id="  "), BAD_ID),
    "nul-id": (line(line_id="a\0"), BAD_ID),
}


@pytest.mark.parametrize(("text", "message"), BAD_LINES.values(), ids=BAD_LINES)
def test_the_twin_and_the_line_reader_refuse_the_same_lines(
    tmp_path: Path, text: str, message: str
) -> None:
    with pytest.raises(StreamError, match=re.escape(message)):
        stream.stream_row(text.encode())
    (tmp_path / "a.json").write_bytes(f"{line()}\n{text}\n".encode())
    with pytest.raises(TsqlError, match=re.escape(f"a.json: {message}")):
        run_kql_twin(tmp_path, ROOT / "kql_twin")


@pytest.mark.parametrize(("text", "message"), BAD_LINES.values(), ids=BAD_LINES)
def test_a_bad_line_stops_the_stream_before_the_write(
    spark: SparkSession, tmp_path: Path, text: str, message: str
) -> None:
    write_event_files([[A], []], tmp_path / "events")
    path = tmp_path / "events" / "events_0001.json"
    path.write_bytes(f"\n{text}\n".encode())
    with pytest.raises(StreamingQueryException, match=re.escape(message)):
        run(spark, tmp_path)
    assert stored(spark, tmp_path / "table") == [("a", 500, 0)]


def test_bytes_that_are_not_utf_8_stop_the_stream(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A], []], tmp_path / "events")
    path = tmp_path / "events" / "events_0001.json"
    path.write_bytes(line().encode().replace(b"manual", b"\xff"))
    message = "a line is not valid UTF-8"
    with pytest.raises(StreamingQueryException, match=re.escape(message)):
        run(spark, tmp_path)
    with pytest.raises(StreamError, match=re.escape(message)):
        stream.stream_row(b"\xff")
    assert stored(spark, tmp_path / "table") == [("a", 500, 0)]


def test_a_mark_blank_lines_and_windows_line_ends_are_read(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[]], tmp_path / "events")
    text = f"\ufeff{json.dumps(A)}\r\n\r\n   \r\n{line(extra=[1])}\r\n"
    (tmp_path / "events" / "events_0000.json").write_bytes(text.encode())
    assert run(spark, tmp_path) == 2
    assert stored(spark, tmp_path / "table") == HAND_ROWS[:2]
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers["events_received"] == [(2,)]
    assert stream.stream_row(b" \r") is None


def test_the_first_second_after_1970_is_kept(
    spark: SparkSession, tmp_path: Path
) -> None:
    first = {**A, "event_time": "1970-01-01T00:00:01Z"}
    write_event_files([[first]], tmp_path / "events")
    assert run(spark, tmp_path) == 1


def test_a_line_is_read_into_the_schema_values() -> None:
    assert stream.stream_row(line().encode()) == (
        "b",
        "J1",
        1,
        "2025-01",
        "1000",
        0,
        500,
        "manual",
        datetime(2025, 1, 1, 0, 1, 35, tzinfo=UTC),
    )


@settings(max_examples=300, deadline=None)
@given(
    text=st.one_of(
        st.text(),
        st.text('{}[]",: 0a\\', max_size=60),
        st.sampled_from(stream.COLUMNS).flatmap(
            lambda name: st.one_of(st.text(), st.integers(), st.floats()).map(
                lambda value: line(**{name: value})
            )
        ),
        st.just("[" * 20000),
        st.just("1" * 5000),
    )
)
def test_any_line_is_read_or_gives_a_clean_error(text: str) -> None:
    try:
        stream.parse_event(text)
    except StreamError:
        pass


@pytest.mark.parametrize("mark", list("*?[]{}\\"))
def test_an_events_path_with_a_pattern_character_is_refused(
    spark: SparkSession, tmp_path: Path, mark: str
) -> None:
    message = "the events path must not hold * ? [ ] { } or a backslash"
    with pytest.raises(StreamError, match=re.escape(message)):
        table, check = str(tmp_path / "table"), str(tmp_path / "check")
        run_stream(spark, str(tmp_path / f"run{mark}"), table, check)


SUBFOLDER = "the events folder holds a subfolder "
OTHER_ENTRIES = {
    "text": ("notes.txt", False, "unexpected event file notes.txt"),
    "upper": ("a.JSON", False, "unexpected event file a.JSON"),
    "gzip": ("a.json.gz", False, "unexpected event file a.json.gz"),
    "copying": ("a.json._COPYING_", False, "unexpected event file a.json._COPYING_"),
    "underscore": ("_x.json", False, "unexpected event file _x.json"),
    "underscore-key": ("_k=v.json", False, "unexpected event file _k=v.json"),
    "success": ("_SUCCESS", False, "unexpected event file _SUCCESS"),
    "folder": ("sub", True, SUBFOLDER + "sub"),
    "key-folder": ("k=v", True, SUBFOLDER + "k=v"),
    "json-folder": ("x.json", True, SUBFOLDER + "x.json"),
    "meta-folder": ("_spark_metadata", True, SUBFOLDER + "_spark_metadata"),
    "colon": ("a:b.json", False, "unexpected event file a:b.json"),
}


def add_entry(folder: Path, name: str, sub: bool) -> None:
    if sub:
        (folder / name).mkdir()
        folder = folder / name
        name = "x.json"
    (folder / name).write_text(line() + "\n", encoding="utf-8")


@pytest.mark.parametrize(
    ("name", "sub", "message"), OTHER_ENTRIES.values(), ids=OTHER_ENTRIES
)
def test_the_stream_and_the_twin_refuse_the_same_entries(
    spark: SparkSession, tmp_path: Path, name: str, sub: bool, message: str
) -> None:
    write_event_files([[A]], tmp_path / "events")
    add_entry(tmp_path / "events", name, sub)
    with pytest.raises(StreamError, match=re.escape(message)):
        run(spark, tmp_path)
    assert not (tmp_path / "check").exists()
    with pytest.raises(TsqlError, match=re.escape(message)):
        run_kql_twin(tmp_path / "events", ROOT / "kql_twin")


def test_names_that_start_with_a_dot_are_skipped_by_both(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    add_entry(tmp_path / "events", ".hidden.json", False)
    add_entry(tmp_path / "events", ".cache", True)
    assert run(spark, tmp_path) == 1
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers["events_received"] == [(1,)]


@pytest.mark.parametrize("target", ["missing.json", "events_0000.json"])
def test_the_stream_and_the_twin_refuse_links(
    spark: SparkSession, tmp_path: Path, target: str
) -> None:
    write_event_files([[A]], tmp_path / "events")
    (tmp_path / "events" / "z.json").symlink_to(tmp_path / "events" / target)
    message = "the events folder holds a link z.json"
    with pytest.raises(StreamError, match=re.escape(message)):
        run(spark, tmp_path)
    with pytest.raises(TsqlError, match=re.escape(message)):
        run_kql_twin(tmp_path / "events", ROOT / "kql_twin")


def add_event(path: Path, event: dict[str, Any]) -> None:
    path.write_text(json.dumps(event) + "\n", encoding="utf-8")


def test_the_stream_follows_a_linked_events_folder(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "real")
    (tmp_path / "events").symlink_to(tmp_path / "real")
    assert run(spark, tmp_path) == 1


class RemoteUri:
    def getScheme(self) -> str:
        return "abfss"


class RemotePath:
    def toUri(self) -> RemoteUri:
        return RemoteUri()


def test_links_are_not_looked_for_on_a_remote_file_system() -> None:
    assert stream.local_links(RemotePath()) == []


@pytest.mark.parametrize("folder", ["_spark_metadata/events", "p/_spark_metadata"])
def test_a_spark_metadata_folder_in_the_events_path_is_refused(
    spark: SparkSession, tmp_path: Path, folder: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files([[A]], tmp_path / folder)
    message = "the events path must not hold a folder _spark_metadata"
    table, check = str(tmp_path / "table"), str(tmp_path / "check")
    with pytest.raises(StreamError, match=re.escape(message)):
        run_stream(spark, str(tmp_path / folder), table, check)
    with pytest.raises(TsqlError, match=re.escape(message)):
        run_kql_twin(tmp_path / folder, ROOT / "kql_twin")
    monkeypatch.setattr(stream, "METADATA", "off")
    assert run_stream(spark, str(tmp_path / folder), table, check) == 0


@pytest.mark.parametrize("folder", ["_x/events", ".x/events", "k=v/events", "a:b/e"])
def test_other_special_parent_folders_are_read(
    spark: SparkSession, tmp_path: Path, folder: str
) -> None:
    write_event_files([[A]], tmp_path / folder)
    table, check = str(tmp_path / "table"), str(tmp_path / "check")
    assert run_stream(spark, str(tmp_path / folder), table, check) == 1
    numbers = run_kql_twin(tmp_path / folder, ROOT / "kql_twin")
    assert numbers["events_received"] == [(1,)]


@pytest.mark.parametrize("path", ["", "a:b"])
def test_an_events_path_hadoop_cannot_read_is_refused(
    spark: SparkSession, tmp_path: Path, path: str
) -> None:
    message = "cannot list the events folder"
    with pytest.raises(StreamError, match=re.escape(message)):
        run_stream(spark, path, str(tmp_path / "table"), str(tmp_path / "check"))


def test_an_empty_checkpoint_path_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    message = "cannot read the checkpoint folder"
    with pytest.raises(StreamError, match=re.escape(message)):
        run_stream(spark, str(tmp_path / "events"), str(tmp_path / "table"), "")


def test_a_missing_table_with_a_used_checkpoint_is_refused(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    (tmp_path / "table").rename(tmp_path / "kept")
    add_entry(tmp_path / "events", "b.json", False)
    message = "the table is missing but the checkpoint has finished batches"
    with pytest.raises(StreamError, match=re.escape(message)):
        run(spark, tmp_path)
    assert not (tmp_path / "table").exists()
    assert run(spark, tmp_path, "check2") == 2
    (tmp_path / "table").rename(tmp_path / "second")
    add_event(tmp_path / "events" / "c.json", C)
    monkeypatch.setattr(stream, "has_batches", lambda *_: False)
    assert run(spark, tmp_path, "check2") == 1
    assert stored(spark, tmp_path / "table") == [("c", 700, 0)]


def test_a_checkpoint_used_with_another_folder_or_table_is_not_checked(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    write_event_files([[C]], tmp_path / "other")
    table, check = str(tmp_path / "table"), str(tmp_path / "check")
    assert run_stream(spark, str(tmp_path / "other"), table, check, 10) == 2
    write_event_files([[E]], tmp_path / "third")
    third, table2 = str(tmp_path / "third"), str(tmp_path / "t2")
    assert run_stream(spark, third, table2, str(tmp_path / "c2"), 10) == 1
    assert run_stream(spark, third, table2, check, 10) == 1
    assert stored(spark, tmp_path / "t2") == [("e", 0, 700)]


def test_a_failed_file_fixed_in_place_is_read_on_the_next_run(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A], [B]], tmp_path / "events")
    path = tmp_path / "events" / "events_0001.json"
    path.write_text(json.dumps(B) + "\n{oops\n", encoding="utf-8")
    with pytest.raises(StreamingQueryException, match=re.escape(NOT_JSON)):
        run(spark, tmp_path)
    path.write_text(json.dumps(B) + "\n", encoding="utf-8")
    assert run(spark, tmp_path) == 2


def test_a_failed_file_moved_away_is_skipped_by_the_next_run(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A], [B]], tmp_path / "events")
    path = tmp_path / "events" / "events_0001.json"
    path.write_text(json.dumps(B) + "\n{oops\n", encoding="utf-8")
    with pytest.raises(StreamingQueryException, match=re.escape(NOT_JSON)):
        run(spark, tmp_path)
    path.rename(tmp_path / "held.json")
    assert run(spark, tmp_path) == 1
    path.write_text(json.dumps(B) + "\n", encoding="utf-8")
    assert run(spark, tmp_path) == 1
    assert run(spark, tmp_path, "check2") == 2


def test_a_subfolder_added_before_a_later_run_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    add_entry(tmp_path / "events", "sub", True)
    with pytest.raises(StreamError, match=re.escape(SUBFOLDER + "sub")):
        run(spark, tmp_path)
    assert stored(spark, tmp_path / "table") == [("a", 500, 0)]


def test_a_missing_folder_or_a_file_path_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    message = "cannot list the events folder"
    with pytest.raises(StreamError, match=re.escape(message)):
        run(spark, tmp_path)
    (tmp_path / "events").write_text(line() + "\n", encoding="utf-8")
    message = "the events path is not a folder"
    with pytest.raises(StreamError, match=re.escape(message)):
        run(spark, tmp_path)


def old_file(folder: Path, text: str, mtime: int) -> None:
    path = folder / "old.json"
    path.write_text(text + "\n", encoding="utf-8")
    os.utime(path, (mtime, mtime))


DAY = 86_400
OLD_TIMES = [stream.FIRST_MTIME - 8 * DAY, stream.FIRST_MTIME - 30 * DAY, 1]


@pytest.mark.parametrize("mtime", OLD_TIMES, ids=["8-days", "30-days", "1970"])
def test_an_old_file_on_a_later_run_is_read(
    spark: SparkSession, tmp_path: Path, mtime: int
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    old_file(tmp_path / "events", line(event_time="2030-01-01T00:00:00Z"), mtime)
    assert run(spark, tmp_path) == 2
    assert stored(spark, tmp_path / "table") == [("a", 500, 0), ("b", 0, 500)]


def test_an_old_broken_file_on_a_later_run_stops_the_stream(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    old_file(tmp_path / "events", "{oops", stream.FIRST_MTIME - 30 * DAY)
    with pytest.raises(StreamingQueryException, match=re.escape(NOT_JSON)):
        run(spark, tmp_path)


def test_a_file_changed_after_a_run_is_not_read_again(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    path = tmp_path / "events" / "events_0000.json"
    with path.open("a", encoding="utf-8") as handle:
        handle.write(line() + "\n")
    os.utime(path, (stream.FIRST_MTIME + 5, stream.FIRST_MTIME + 5))
    assert run(spark, tmp_path) == 1
    assert run(spark, tmp_path, "check2") == 2


def test_a_replay_after_separate_runs_can_add_a_dropped_row(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_event_files([[A]], tmp_path / "events")
    assert run(spark, tmp_path) == 1
    old = tmp_path / "events" / "events_0001.json"
    old.write_text(json.dumps(event("old", 5)) + "\n", encoding="utf-8")
    os.utime(old, (1_700_000_001, 1_700_000_001))
    assert run(spark, tmp_path) == 1
    assert run(spark, tmp_path, "check2") == 2


def test_an_empty_folder_gives_no_table(spark: SparkSession, tmp_path: Path) -> None:
    write_event_files([], tmp_path / "events")
    assert run(spark, tmp_path) == 0
    assert not DeltaTable.isDeltaTable(spark, str(tmp_path / "table"))


def test_a_stream_over_the_time_limit_is_stopped(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files(HAND, tmp_path / "events")
    limits: list[int] = []

    def late(query: StreamingQuery, limit: int) -> bool:
        limits.append(limit)
        return False

    monkeypatch.setattr(StreamingQuery, "awaitTermination", late)
    with pytest.raises(StreamError, match=re.escape("stream did not finish in time")):
        run(spark, tmp_path)
    assert limits == [stream.TIMEOUT_SECONDS]
    assert spark.streams.active == []


@pytest.mark.parametrize("delay", [0, -1, True, 1.5, "10", 31_536_001, 10**30])
def test_the_delay_must_be_a_positive_whole_number(
    spark: SparkSession, delay: Any
) -> None:
    message = "delay_seconds must be a whole number from 1 to 31536000"
    with pytest.raises(StreamError, match=re.escape(message)):
        run_stream(spark, "e", "t", "c", delay)
    with pytest.raises(StreamError, match=re.escape(message)):
        plan_arrivals([A], 1, delay)


def test_the_largest_delay_is_accepted() -> None:
    assert plan_arrivals([A], 1, 31_536_000).files


@st.composite
def disordered(draw: st.DrawFn) -> tuple[list[Event], list[list[Event]]]:
    times = draw(st.lists(st.integers(0, 60), min_size=1, max_size=8))
    events = [event(f"L{i}", t, debit=i + 1) for i, t in enumerate(times)]
    arrivals = []
    for item, second in zip(events, times, strict=True):
        for _ in range(draw(st.integers(1, 3))):
            arrivals.append(
                (second + draw(st.integers(0, 9)), draw(st.integers()), item)
            )
    ordered = [item for _, _, item in sorted(arrivals, key=lambda a: a[:2])]
    cuts = sorted(draw(st.lists(st.integers(0, len(ordered)), max_size=4)))
    edges = [0, *cuts, len(ordered)]
    return events, [ordered[a:b] for a, b in zip(edges, edges[1:], strict=False)]


@settings(
    max_examples=6,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(case=disordered())
@example(
    case=(
        [event("L0", 30, debit=1), event("L1", 21, debit=2)],
        [
            [event("L0", 30, debit=1)],
            [event("L0", 30, debit=1)],
            [event("L1", 21, debit=2), event("L1", 21, debit=2)],
        ],
    )
)
def test_duplicates_and_disorder_inside_the_watermark_give_the_unique_events(
    spark: SparkSession, case: tuple[list[Event], list[list[Event]]]
) -> None:
    events, files = case
    with tempfile.TemporaryDirectory() as folder:
        base = Path(folder)
        write_event_files(files, base / "events")
        assert run(spark, base) == len(events)
        expected = sorted((e["line_id"], e["debit_cents"], 0) for e in events)
        assert stored(spark, base / "table") == expected


def seconds(item: Event) -> float:
    return datetime.fromisoformat(item["event_time"]).timestamp()


def check_late(plan: Plan, delay: int) -> list[str]:
    seen = []
    for index, group in enumerate(plan.files):
        before = [seconds(e) for g in plan.files[: max(index - 1, 0)] for e in g]
        for item in group:
            behind = bool(before) and seconds(item) <= max(before) - delay
            assert behind == (item["line_id"] in plan.late)
            seen.append(item["line_id"])
    return seen


def check_disorder(plan: Plan, delay: int) -> list[float]:
    behind, top = [], float("-inf")
    for item in (e for group in plan.files for e in group):
        if item["line_id"] not in plan.late:
            behind.append(top - seconds(item))
            assert behind[-1] <= delay // 2
            top = max(top, seconds(item))
    return behind


def test_arrivals_are_out_of_order_by_up_to_half_the_delay() -> None:
    events = [event(f"L{i}", i) for i in range(600)]
    behind = check_disorder(plan_arrivals(events, 1, 100, 6, 0, 5), 100)
    assert 35 < max(behind) <= 50


def test_event_files_get_rising_file_times(tmp_path: Path) -> None:
    write_event_files([[A], [B], [C]], tmp_path / "events")
    paths = sorted((tmp_path / "events").iterdir())
    assert [p.stat().st_mtime for p in paths] == [
        1_700_000_000,
        1_700_000_001,
        1_700_000_002,
    ]


class Compared(dict[str, Any]):
    count = 0

    def __eq__(self, other: object) -> bool:
        Compared.count += 1
        return dict.__eq__(self, other)


def test_moving_late_events_does_not_search_the_files() -> None:
    events: list[Event] = [Compared(event(f"L{i}", i)) for i in range(600)]
    Compared.count = 0
    plan = plan_arrivals(events, 1, 10, 6, 0, 100)
    assert len(plan.late) == 100
    assert Compared.count == 0


def test_moving_the_newest_event_of_a_file_is_not_allowed() -> None:
    events = [event(f"L{i}", t) for i, t in enumerate([3, 57, 61, 155, 189])]
    check_late(plan_arrivals(events, 22, 1, 8, 0, 7), 1)


@settings(max_examples=150, deadline=None)
@given(
    times=st.lists(st.integers(0, 3599), max_size=40),
    seed=st.integers(0, 1000),
    delay=st.integers(1, 600),
    files=st.integers(1, 8),
    duplicates=st.integers(0, 10),
    late=st.integers(0, 10),
)
def test_the_plan_is_late_exactly_where_it_says(
    times: list[int], seed: int, delay: int, files: int, duplicates: int, late: int
) -> None:
    events = [event(f"L{i}", t) for i, t in enumerate(times)]
    plan = plan_arrivals(events, seed, delay, files, duplicates, late)
    seen = check_late(plan, delay)
    check_disorder(plan, delay)
    assert sorted(seen) == sorted([e["line_id"] for e in events] + plan.duplicates)
    assert len(plan.duplicates) == len(set(plan.duplicates))
    assert len(plan.duplicates) == min(duplicates, len(events))
    assert not set(plan.late) & set(plan.duplicates)
    assert len(plan.late) <= late
    assert len(plan.files) <= files


def test_the_plan_depends_only_on_the_seed_and_input_order_does_not_matter() -> None:
    events = [event(f"L{i}", i * 7) for i in range(50)]
    first = plan_arrivals(events, 1, 20)
    assert plan_arrivals(events[::-1], 1, 20) == first
    assert plan_arrivals(events, 2, 20) != first


@pytest.mark.parametrize("name", ["files", "duplicates", "late"])
def test_plan_counts_are_range_checked(name: str) -> None:
    bad = {name: 0 if name == "files" else -1}
    with pytest.raises(StreamError, match=re.escape("plan counts are out of range")):
        plan_arrivals([A], 1, **bad)


def test_a_line_id_used_twice_is_refused() -> None:
    with pytest.raises(StreamError, match=re.escape("a line_id is used twice")):
        plan_arrivals([A, A], 1)


def test_writing_into_an_existing_folder_is_refused(tmp_path: Path) -> None:
    (tmp_path / "events").mkdir()
    message = "cannot create the event folder: File exists"
    with pytest.raises(StreamError, match=re.escape(message)):
        write_event_files(HAND, tmp_path / "events")
    assert list((tmp_path / "events").iterdir()) == []


def csv_lines(source: Path) -> list[dict[str, str]]:
    with (source / "journal_lines.csv").open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_events_carry_the_csv_values(source_dir: Path) -> None:
    rows = {r["line_id"]: r for r in csv_lines(source_dir)}
    events = load_events(source_dir / "journal_lines.csv", seed=42)
    assert len(events) == len(rows) > 0
    for item in events:
        row = rows[item["line_id"]]
        assert item["event_time"][:10] == row["posting_date"]
        assert item["period"] == row["period"]
        assert item["account_id"] == row["account_id"]
        assert str(item["debit_cents"]) == row["debit_cents"]
        assert str(item["credit_cents"]) == row["credit_cents"]
        assert str(item["line_no"]) == row["line_no"]
    assert events == load_events(source_dir / "journal_lines.csv", seed=42)
    assert events != load_events(source_dir / "journal_lines.csv", seed=43)


HEADER = (
    "line_id,je_id,line_no,posting_date,period,account_id,debit_cents,"
    "credit_cents,memo,source_type"
)
GOOD = "L1,J1,1,2025-01-05,2025-01,1000,5,0,m,manual"


@pytest.mark.parametrize(
    ("header", "row", "message"),
    [
        (HEADER.replace("period", "other"), GOOD, "journal lines lack column period"),
        (HEADER, GOOD.replace(",5,", ",5.5,"), "L1: debit_cents is not a whole number"),
        (HEADER, GOOD.replace(",0,", ",,"), "L1: credit_cents is not a whole number"),
        (HEADER, GOOD.replace(",1,", ",1_0,"), "L1: line_no is not a whole number"),
        (
            HEADER,
            GOOD.replace(",5,", f",{'9' * 19},"),
            "L1: debit_cents is not a whole number",
        ),
        (
            HEADER,
            GOOD.replace("2025-01-05", "2025-02-30"),
            "journal_lines.csv line 2 has an invalid date",
        ),
        (
            HEADER,
            GOOD.replace("2025-01-05", "1970-01-01"),
            "L1: posting_date must be after 1970-01-01",
        ),
        (
            HEADER,
            GOOD.replace("2025-01-05", "1969-12-31"),
            "L1: posting_date must be after 1970-01-01",
        ),
    ],
)
def test_bad_journal_lines_are_refused(
    tmp_path: Path, header: str, row: str, message: str
) -> None:
    path = tmp_path / "journal_lines.csv"
    path.write_text(f"{header}\n{row}\n", encoding="utf-8")
    with pytest.raises(StreamError, match=re.escape(message)):
        load_events(path, 1)


def test_a_loader_error_is_a_stream_error(tmp_path: Path) -> None:
    message = "cannot read journal_lines.csv: No such file or directory"
    with pytest.raises(StreamError, match=re.escape(message)):
        load_events(tmp_path / "journal_lines.csv", 1)


def test_the_first_posting_day_after_1970_and_the_last_day_load(
    tmp_path: Path,
) -> None:
    path = tmp_path / "journal_lines.csv"
    rows = [GOOD.replace("2025-01-05", day) for day in ("1970-01-02", "9999-12-31")]
    rows[1] = rows[1].replace("L1,", "L2,")
    path.write_text("\n".join([HEADER, *rows]) + "\n", encoding="utf-8")
    times = [stream.parse_time(e["event_time"]) for e in load_events(path, 1)]
    assert [moment.date().isoformat() for moment in times] == [
        "1970-01-02",
        "9999-12-31",
    ]


def test_the_line_number_must_fit_an_int(tmp_path: Path) -> None:
    path = tmp_path / "journal_lines.csv"
    row = GOOD.replace(",1,", ",2147483647,")
    path.write_text(f"{HEADER}\n{row}\n", encoding="utf-8")
    assert load_events(path, 1)[0]["line_no"] == 2147483647
    path.write_text(f"{HEADER}\n{row.replace('647,', '648,')}\n", encoding="utf-8")
    with pytest.raises(StreamError, match=re.escape("L1: line_no is too large")):
        load_events(path, 1)


@pytest.mark.parametrize("call", ["write_text", "utime"])
def test_a_failed_event_write_is_a_stream_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    def full(*args: object, **kwargs: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path if call == "write_text" else os, call, full)
    message = "cannot write events_0000.json: No space left on device"
    with pytest.raises(StreamError, match=re.escape(message)):
        write_event_files(HAND, tmp_path / "events")


def test_the_notebook_keeps_all_lines_except_the_late_ones(
    spark: SparkSession, source_dir: Path, tmp_path: Path
) -> None:
    events = load_events(source_dir / "journal_lines.csv", seed=42)
    plan = plan_arrivals(events, 42)
    assert (len(plan.duplicates), len(plan.late)) == (20, 5)
    write_event_files(plan.files, tmp_path / "Files" / "events")
    arrivals = [
        json.loads(line)
        for path in (tmp_path / "Files" / "events").glob("*.json")
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    rows = csv_lines(source_dir)
    assert len(arrivals) == len(rows) + 20
    scope = run_notebook(NOTEBOOK, tmp_path, spark, {})
    expected = sorted(
        (r["line_id"], int(r["debit_cents"]), int(r["credit_cents"]))
        for r in rows
        if r["line_id"] not in plan.late
    )
    assert scope["count"] == len(rows) - 5
    assert stored(spark, tmp_path / "Tables" / "stream_journal_lines") == expected


def test_a_csv_with_a_mark_and_windows_line_ends_loads(tmp_path: Path) -> None:
    path = tmp_path / "journal_lines.csv"
    path.write_bytes(f"\ufeff{HEADER}\r\n{GOOD}\r\n".encode())
    assert [e["line_id"] for e in load_events(path, 1)] == ["L1"]


def test_a_csv_with_only_a_header_gives_an_empty_plan(tmp_path: Path) -> None:
    path = tmp_path / "journal_lines.csv"
    path.write_text(HEADER + "\n", encoding="utf-8")
    assert plan_arrivals(load_events(path, 1), 1) == Plan([], [], [])


@settings(
    max_examples=150,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(body=st.one_of(st.text(), st.text('L19,-:\n"', max_size=60)))
def test_any_csv_body_loads_or_gives_a_clean_error(tmp_path: Path, body: str) -> None:
    path = tmp_path / "journal_lines.csv"
    path.write_text(f"{HEADER}\n{body}", encoding="utf-8", errors="replace")
    try:
        load_events(path, 1)
    except StreamError:
        pass
