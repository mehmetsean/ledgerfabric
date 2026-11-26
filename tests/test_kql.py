import csv
import json
import re
import shutil
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from flow_tools import ROOT
from ledgerfabric import twin
from ledgerfabric.kql import MAX_CHARS, RULES, check_realtime, check_script, scan
from ledgerfabric.stream import (
    COLUMNS,
    SCHEMA,
    Event,
    load_events,
    plan_arrivals,
    write_event_files,
)
from ledgerfabric.tsql import TsqlError
from ledgerfabric.twin import KQL_TWIN_NAMES, run_kql_twin

WORKSPACE = ROOT / "workspace"
SCRIPT = WORKSPACE / "kdb_events.KQLDatabase" / "DatabaseSchema.kql"
TABLE = ".create-merge table t (a:string, b:long)\n"
OTHER = TABLE + ".create-merge table u (a:string, b:long)\n"
FUNC = OTHER + ".create-or-alter function f() { t | project a, b }\n"
POLICY = '[{"Source": "t", "Query": "f()", "IsEnabled": true}]'


def rules(text: str) -> list[str]:
    return [p.rule for p in check_script(text)]


def mapping(body: str, kind: str = "json", table: str = "t") -> str:
    head = f".create-or-alter table {table} ingestion {kind} mapping 'm' "
    return f"{TABLE}{head}```{body}```"


def policy(body: str, table: str = "u") -> str:
    return f"{FUNC}.alter table {table} policy update ```{body}```"


def view(body: str, source: str = "t") -> str:
    return f"{TABLE}.create-or-alter materialized-view v on table {source} {body}"


ENTRY = '[{"column": "a", "Properties": {"Path": "$.a"}}]'
ACCEPTED = [
    TABLE,
    TABLE.rstrip() + " with (docstring = 'x (y)')",
    FUNC,
    ".create-or-alter function with (folder = 'x') g(n:long) { print n }",
    mapping(ENTRY),
    mapping('[{"Column": "a", "Properties": {"Ordinal": "0"}}]', "csv"),
    policy(POLICY),
    TABLE + ".alter column t.a policy encoding type='Identifier'",
    view("{ t | summarize take_any(*) by a }"),
    "// .drop table t\n" + TABLE + "// .ingest\n",
    view("{ t | where a != '| x {' | summarize count() by a }"),
]


@pytest.mark.parametrize("text", ACCEPTED)
def test_each_supported_command_is_accepted(text: str) -> None:
    assert check_script(text) == []


BROKEN = [
    ("command", ".drop table t"),
    ("command", ".create table t (a:string)"),
    ("command", ".ingest into table t ('x')"),
    ("command", ".set-or-append t <| u"),
    ("command", ".create materialized-view v on table t { t | count }"),
    ("command", ".create-or-alter external table t (a:string)"),
    ("command", ".alter-merge table t policy retention softdelete = 1d"),
    ("outside", "print 1\n" + TABLE),
    ("string", ".create-or-alter function f() { print 'x }"),
    ("string", ".create-or-alter function f() { print ```x }"),
    ("string", ".create-or-alter function f() { print @'x' }"),
    ("bracket", ".create-or-alter function f() { print (1] }"),
    ("bracket", ".create-merge table t (a:string"),
    ("syntax", ".create-merge table t"),
    ("syntax", TABLE + "t | count"),
    ("syntax", ".create-or-alter function f() { print 1 } { print 2 }"),
    ("syntax", FUNC + ".alter table u policy update 1"),
    ("duplicate", TABLE + TABLE),
    ("duplicate", TABLE + ".create-or-alter function t() { print 1 }"),
    ("duplicate", mapping(ENTRY) + "\n" + mapping(ENTRY).split("\n", 1)[1]),
    ("column", ".create-merge table t (a:text)"),
    ("column", ".create-merge table t (a:string, a:long)"),
    ("column", ".create-merge table t (a string)"),
    ("reference", mapping(ENTRY, table="x")),
    ("reference", policy(POLICY, table="x")),
    ("reference", policy(POLICY.replace('"t"', '"x"'))),
    ("reference", policy(POLICY.replace("f()", "x()"))),
    ("reference", TABLE + ".alter column t.x policy encoding type='Identifier'"),
    ("reference", TABLE + ".alter column x.a policy encoding type='Identifier'"),
    ("reference", view("{ x | count }", "x")),
    ("mapping", mapping(ENTRY.replace('"Path": "$.a"', '"Ordinal": "0"'), "parquet")),
    ("mapping", mapping("not json")),
    ("mapping", mapping("[]")),
    ("mapping", mapping("{}")),
    ("mapping", mapping("[1]")),
    ("mapping", mapping('[{"column": "x", "Properties": {"Path": "$.x"}}]')),
    ("mapping", mapping(ENTRY[:-1] + "," + ENTRY[1:])),
    ("mapping", mapping('[{"column": "a"}]')),
    ("mapping", mapping('[{"column": "a", "Properties": {"Path": "a"}}]')),
    ("mapping", mapping(ENTRY, "csv")),
    ("mapping", mapping('[{"column": "a", "column": "b"}]')),
    ("mapping", mapping("[" * 20000)),
    ("policy", policy("not json")),
    ("policy", policy("[]")),
    ("policy", policy("[1]")),
    ("policy", policy(POLICY.replace('"t"', "1"))),
    ("policy", policy(POLICY.replace('"f()"', '"t | take 1"'))),
    ("policy", policy(POLICY.replace("true", '"yes"'))),
    ("policy", policy(POLICY, table="t")),
    ("policy", policy(POLICY).replace("project a, b", "project b, a")),
    ("policy", policy(POLICY).replace("| project a, b", "")),
    ("policy", policy(POLICY).replace("| project a, b", "| project")),
    ("syntax", view("{ t | count }").replace("on table", "on materialized-view")),
    ("view", view("{ u | count }")),
    ("view", view("{ t | where b > 0 }")),
    ("view", view("{ t | summarize count() by a | where a == '' }")),
    ("view", view("{ t | summarize n = count() by a | summarize sum(n) }")),
    ("file", "/" * (MAX_CHARS + 1)),
]


@pytest.mark.parametrize(("rule", "text"), BROKEN)
def test_each_broken_script_names_its_rule(rule: str, text: str) -> None:
    assert rules(text) == [rule]


def test_a_finding_gives_the_line_and_escapes_the_command() -> None:
    found = check_script(TABLE + "\n.drop\x1b[31m table t")
    assert found[0].path == "DatabaseSchema.kql"
    assert found[0].message == "line 3: .drop\\x1b[31m table t is not supported"


def test_a_long_name_is_cut_in_the_message() -> None:
    name = "n" * 5000
    found = check_script(f".create-merge table {name} (a:text)")
    assert found[0].message == f"line 1: table {name[:194]}..."


def test_the_shipped_items_are_clean_and_define_the_planned_objects() -> None:
    assert check_realtime(WORKSPACE) == []
    problems, schema = scan(SCRIPT.read_text(encoding="utf-8"))
    assert problems == []
    assert list(schema.tables) == ["ledger_events", "ledger_lines"]
    assert list(schema.functions) == ["to_ledger_lines"]
    assert schema.views == {"ledger_lines_latest"}
    assert schema.mappings == {("ledger_events", "ledger_events_json")}


def test_the_raw_table_and_mapping_match_the_event_files() -> None:
    kinds = {"string": "string", "int": "int", "bigint": "long"}
    kinds["timestamp"] = "datetime"
    pairs = [part.split() for part in SCHEMA.split(", ")]
    text = SCRIPT.read_text(encoding="utf-8")
    columns = ", ".join(f"{name}:{kinds[kind]}" for name, kind in pairs)
    assert f".create-merge table ledger_events ({columns})" in text
    entries = json.loads(text.split("'ledger_events_json' ```")[1].split("```")[0])
    assert entries == [
        {"column": name, "Properties": {"Path": f"$.{name}"}} for name, _ in pairs
    ]


def edit_json(path: Path, change: Callable[[Any], object]) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    change(data)
    path.write_text(json.dumps(data), encoding="utf-8")


QUERYSET = "qs_events.KQLQueryset/RealTimeQueryset.json"
PROPERTIES = "kdb_events.KQLDatabase/DatabaseProperties.json"


def tab(key: str, value: object) -> Callable[[Any], object]:
    return lambda d: d["queryset"]["tabs"][0].update({key: value})


def source(key: str, value: object) -> Callable[[Any], object]:
    return lambda d: d["queryset"]["dataSources"][0].update({key: value})


def section(key: str, value: object) -> Callable[[Any], object]:
    return lambda d: d["queryset"].update({key: value})


QUERYSET_BREAKS = [
    lambda d: d.update({"queryset": []}),
    section("version", 1),
    section("tabs", []),
    section("tabs", [1]),
    section("dataSources", {}),
    section("dataSources", [1]),
    source("id", ""),
    source("type", "Other"),
    source("databaseItemId", "x"),
    lambda d: d["queryset"]["dataSources"].append(d["queryset"]["dataSources"][0]),
    tab("title", 1),
    tab("dataSourceId", "x"),
    tab("content", "nothing\n| count"),
    tab("content", ".drop table ledger_events"),
    tab("content", "ledger_events\n.drop table ledger_events"),
    tab("content", "ledger_events | where (1"),
    tab("content", "ledger_events | where a == 'x"),
    tab("content", ""),
    tab("content", "let x = 1;\nledger_events"),
    lambda d: d["queryset"]["tabs"].append(d["queryset"]["tabs"][0]),
]
PROPERTY_BREAKS = [
    ("databaseType", "ReadOnly"),
    ("parentEventhouseItemId", "x"),
    ("oneLakeCachingPeriod", "30 days"),
    ("oneLakeStandardStoragePeriod", 30),
]


def broken_copy(tmp_path: Path) -> Path:
    shutil.copytree(WORKSPACE, tmp_path / "workspace")
    return tmp_path / "workspace"


@pytest.mark.parametrize("change", QUERYSET_BREAKS)
def test_each_broken_queryset_is_reported(
    tmp_path: Path, change: Callable[[Any], object]
) -> None:
    root = broken_copy(tmp_path)
    edit_json(root / QUERYSET, change)
    assert {p.rule for p in check_realtime(root)} == {"queryset"}


@pytest.mark.parametrize(("key", "value"), PROPERTY_BREAKS)
def test_each_broken_database_property_is_reported(
    tmp_path: Path, key: str, value: object
) -> None:
    root = broken_copy(tmp_path)
    edit_json(root / PROPERTIES, lambda d: d.update({key: value}))
    assert [p.rule for p in check_realtime(root)] == ["properties"]


@pytest.mark.parametrize(
    ("name", "content"),
    [
        (QUERYSET, b"{"),
        (QUERYSET, b'{"queryset": 1, "queryset": 2}'),
        (PROPERTIES, b"[]"),
        (PROPERTIES, b"\xff"),
        ("eh_ledger.Eventhouse/EventhouseProperties.json", b"[" * 20000),
        ("eh_ledger.Eventhouse/.platform", b"{}"),
        ("kdb_events.KQLDatabase/DatabaseSchema.kql", b"\xff"),
        (QUERYSET, None),
    ],
)
def test_unreadable_item_files_are_reported(
    tmp_path: Path, name: str, content: bytes | None
) -> None:
    root = broken_copy(tmp_path)
    if content is None:
        (root / name).unlink()
    else:
        (root / name).write_bytes(content)
    found = check_realtime(root)
    assert [(p.rule, p.path) for p in found] == [("file", name)]


def test_a_missing_or_doubled_item_is_reported(tmp_path: Path) -> None:
    root = broken_copy(tmp_path)
    shutil.copytree(root / "eh_ledger.Eventhouse", root / "two.Eventhouse")
    shutil.rmtree(root / "qs_events.KQLQueryset")
    assert [(p.path, p.message) for p in check_realtime(root)] == [
        ("*.Eventhouse", "needs exactly one folder, found 2"),
        ("*.KQLQueryset", "needs exactly one folder, found 0"),
    ]


@pytest.mark.parametrize(
    "name", ["notes.txt", "DatabaseSchema.KQL.bak", ".DS_Store", "more"]
)
def test_an_unexpected_file_in_an_item_is_reported(tmp_path: Path, name: str) -> None:
    root = broken_copy(tmp_path)
    (root / "kdb_events.KQLDatabase" / name).write_text("x", encoding="utf-8")
    found = check_realtime(root)
    assert [(p.path, p.message) for p in found] == [
        (f"kdb_events.KQLDatabase/{name}", "unexpected file")
    ]


def test_a_linked_item_folder_and_a_linked_file_are_reported(tmp_path: Path) -> None:
    root = broken_copy(tmp_path)
    house = root / "eh_ledger.Eventhouse"
    house.rename(tmp_path / "away")
    house.symlink_to(tmp_path / "away")
    assert [p.message for p in check_realtime(root)] == ["the folder is a link"]
    house.unlink()
    (tmp_path / "away").rename(house)
    script = root / "kdb_events.KQLDatabase" / "DatabaseSchema.kql"
    script.rename(tmp_path / "script")
    script.symlink_to(tmp_path / "script")
    assert [p.rule for p in check_realtime(root)] == ["file"]


def test_an_item_that_is_not_a_folder_is_reported(tmp_path: Path) -> None:
    root = broken_copy(tmp_path)
    shutil.rmtree(root / "eh_ledger.Eventhouse")
    (root / "eh_ledger.Eventhouse").write_text("x", encoding="utf-8")
    found = check_realtime(root)
    assert [p.message for p in found] == ["cannot list the folder"]


def test_a_hostile_folder_name_is_escaped(tmp_path: Path) -> None:
    root = broken_copy(tmp_path)
    (root / "eh_ledger.Eventhouse").rename(root / "a\x1b[2J.Eventhouse")
    (root / "a\x1b[2J.Eventhouse" / "EventhouseProperties.json").write_text("[")
    found = check_realtime(root)
    assert found[0].path == "a\\x1b[2J.Eventhouse/EventhouseProperties.json"


@st.composite
def command_runs(draw: st.DrawFn) -> tuple[str, list[str]]:
    tables: dict[str, set[str]] = {}
    lines, expected = [], []
    names = st.sampled_from("tu")
    columns = st.sampled_from("ab")
    for make in draw(st.lists(st.booleans(), max_size=8)):
        name = draw(names)
        if make:
            made = draw(st.sets(columns, min_size=1))
            body = ", ".join(f"{c}:long" for c in sorted(made))
            lines.append(f".create-merge table {name} ({body})")
            if name in tables:
                expected.append("duplicate")
            else:
                tables[name] = made
        else:
            column = draw(columns)
            lines.append(f".alter column {name}.{column} policy encoding type='x'")
            if column not in tables.get(name, set()):
                expected.append("reference")
    return "\n".join(lines), expected


@settings(max_examples=200, deadline=None)
@given(case=command_runs())
def test_the_checker_agrees_with_a_simple_model(case: tuple[str, list[str]]) -> None:
    text, expected = case
    assert rules(text) == expected


def test_every_rule_has_a_broken_case() -> None:
    covered = {rule for rule, _ in BROKEN} | {"queryset", "properties"}
    assert covered == set(RULES)


PIECES = [".create-merge table ", ".alter table t policy update ", "t", "u", " "]
PIECES += ["(", ")", "{", "}", "[", "]", "'", '"', "```", "//", "\n", "|", "@", ":"]
PIECES += [".create-or-alter ", "function ", "materialized-view ", "on table "]
PIECES += ["ingestion json mapping ", ENTRY, POLICY, "long", ".alter column t.a "]


@settings(max_examples=400, deadline=None)
@given(text=st.one_of(st.text(), st.lists(st.sampled_from(PIECES)).map("".join)))
def test_the_checker_never_raises(text: str) -> None:
    assert all(p.rule in RULES for p in check_script(text))


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=5),
    lambda inner: (
        st.lists(inner, max_size=3)
        | st.dictionaries(
            st.sampled_from(["column", "Properties", "Path", "Source", "Query"]),
            inner,
            max_size=4,
        )
    ),
    max_leaves=8,
)


@settings(max_examples=200, deadline=None)
@given(value=json_values)
def test_odd_mapping_and_policy_shapes_are_findings(value: object) -> None:
    body = json.dumps(value)
    assert rules(mapping(body)) in ([], ["mapping"])
    assert rules(policy(body)) in (["policy"], ["reference"])


@pytest.mark.parametrize(
    "piece",
    [" ", "'", "{", "}", "(", ".", "\n.", "x ", "with ", "\\", "```", "//", "} "],
)
def test_the_checker_stays_fast_at_the_size_cap(piece: str) -> None:
    for head in ("", ".create-merge table t ", ".create-or-alter function "):
        text = (head + piece * MAX_CHARS)[:MAX_CHARS]
        start = time.perf_counter()
        check_script(text)
        assert time.perf_counter() - start < 5


def csv_totals(source_dir: Path, column: str) -> list[tuple[str, int, int, int]]:
    path = source_dir / "journal_lines.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    found: dict[str, list[int]] = {}
    for row in rows:
        total = found.setdefault(row[column], [0, 0, 0])
        total[0] += 1
        total[1] += int(row["debit_cents"])
        total[2] += int(row["credit_cents"])
    return [(key, a, b, c) for key, (a, b, c) in sorted(found.items())]


def test_the_twin_numbers_equal_sums_from_the_csv(
    source_dir: Path, tmp_path: Path
) -> None:
    events = load_events(source_dir / "journal_lines.csv", seed=42)
    plan = plan_arrivals(events, 42)
    assert (len(plan.duplicates), len(plan.late)) == (20, 5)
    write_event_files(plan.files, tmp_path / "events")
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers["events_received"] == [(len(events) + 20,)]
    by_period = csv_totals(source_dir, "period")
    assert len(by_period) == 3
    assert numbers["lines_by_period"] == by_period
    assert numbers["lines_by_account"] == csv_totals(source_dir, "account_id")


def hand_event(line: str, period: str, account: str, debit: int, credit: int) -> Event:
    return {
        "line_id": line,
        "je_id": "J1",
        "line_no": 1,
        "period": period,
        "account_id": account,
        "debit_cents": debit,
        "credit_cents": credit,
        "source_type": "manual",
        "event_time": "2025-01-01T00:00:00Z",
    }


FIRST_EVENT = hand_event("a", "2025-01", "1000", 5, 0)
OTHER_EVENT = hand_event("b", "2025-02", "2000", 0, 5)


def test_the_twin_counts_copies_once_after_the_first_query(tmp_path: Path) -> None:
    files = [[FIRST_EVENT, OTHER_EVENT], [FIRST_EVENT]]
    write_event_files(files, tmp_path / "events")
    (tmp_path / "events" / ".hidden").write_text("x", encoding="utf-8")
    (tmp_path / "events" / "_SUCCESS").write_text("x", encoding="utf-8")
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers == {
        "events_received": [(3,)],
        "lines_by_period": [("2025-01", 1, 5, 0), ("2025-02", 1, 0, 5)],
        "lines_by_account": [("1000", 1, 5, 0), ("2000", 1, 0, 5)],
    }


def test_the_twin_reads_only_the_named_folder(tmp_path: Path) -> None:
    write_event_files([[FIRST_EVENT]], tmp_path / "run[1]")
    write_event_files([[FIRST_EVENT, OTHER_EVENT]], tmp_path / "run1")
    numbers = run_kql_twin(tmp_path / "run[1]", ROOT / "kql_twin")
    assert numbers["events_received"] == [(1,)]


def test_the_twin_takes_a_byte_order_mark_and_an_empty_file(tmp_path: Path) -> None:
    write_event_files([[]], tmp_path / "events")
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers["events_received"] == [(0,)]
    line = "\ufeff" + json.dumps(FIRST_EVENT) + "\r\n\r\n"
    (tmp_path / "events" / "more.json").write_bytes(line.encode())
    numbers = run_kql_twin(tmp_path / "events", ROOT / "kql_twin")
    assert numbers["events_received"] == [(1,)]


def twin_refuses(folder: Path, message: str) -> None:
    with pytest.raises(TsqlError, match=re.escape(message)):
        run_kql_twin(folder, ROOT / "kql_twin")


@pytest.mark.parametrize("column", COLUMNS)
def test_the_twin_refuses_a_missing_field(tmp_path: Path, column: str) -> None:
    broken = {k: v for k, v in FIRST_EVENT.items() if k != column}
    write_event_files([[broken]], tmp_path / "events")
    twin_refuses(tmp_path / "events", "events_0000.json: an event has a missing field")


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("line_id", 1),
        ("event_time", 1),
        ("line_no", "1"),
        ("line_no", 2**31),
        ("debit_cents", True),
        ("debit_cents", 1.5),
        ("credit_cents", 2**63),
    ],
)
def test_the_twin_refuses_a_wrong_type(
    tmp_path: Path, column: str, value: object
) -> None:
    write_event_files([[{**FIRST_EVENT, column: value}]], tmp_path / "events")
    twin_refuses(tmp_path / "events", f"{column} has the wrong type")


@pytest.mark.parametrize(
    ("name", "content", "message"),
    [
        ("a.json", b"{", "a.json has a line that is not valid JSON"),
        ("a.json", b"[1]", "a.json: an event has a missing field"),
        ("a.json", b"\xff", "a.json is not valid UTF-8"),
        ("a.JSON", b"", "unexpected event file a.JSON"),
        ("notes.txt", b"", "unexpected event file notes.txt"),
    ],
)
def test_the_twin_refuses_other_files(
    tmp_path: Path, name: str, content: bytes, message: str
) -> None:
    (tmp_path / name).write_bytes(content)
    twin_refuses(tmp_path, message)


def test_the_twin_refuses_links_and_folders(tmp_path: Path) -> None:
    write_event_files([[FIRST_EVENT]], tmp_path / "events")
    (tmp_path / "link").symlink_to(tmp_path / "events")
    twin_refuses(tmp_path / "link", "the event folder is a link")
    (tmp_path / "events" / "b.json").symlink_to(tmp_path / "events")
    twin_refuses(tmp_path / "events", "b.json is not a regular file")
    twin_refuses(tmp_path / "none", "cannot list the event folder")


def test_the_twin_caps_entries_and_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_event_files([[FIRST_EVENT], [FIRST_EVENT]], tmp_path / "events")
    size = (tmp_path / "events" / "events_0000.json").stat().st_size
    monkeypatch.setattr(twin, "MAX_EVENT_BYTES", 2 * size - 1)
    twin_refuses(tmp_path / "events", "events_0001.json is larger than")
    monkeypatch.setattr(twin, "MAX_EVENT_FILES", 1)
    twin_refuses(tmp_path / "events", "the event folder has over 1 entries")


def test_the_twin_has_one_file_per_queryset_tab() -> None:
    data = json.loads((WORKSPACE / QUERYSET).read_text(encoding="utf-8"))
    titles = [t["title"] for t in data["queryset"]["tabs"]]
    assert titles == KQL_TWIN_NAMES
    files = sorted(p.stem for p in (ROOT / "kql_twin").glob("*.sql"))
    assert files == sorted(KQL_TWIN_NAMES)


def test_a_twin_without_event_files_is_a_clean_error(tmp_path: Path) -> None:
    twin_refuses(tmp_path, "the event folder has no event files")
