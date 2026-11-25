import json
import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from flow_tools import ROOT
from ledgerfabric.kql import MAX_CHARS, RULES, check_script, scan
from ledgerfabric.stream import SCHEMA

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


def test_the_shipped_items_are_clean_and_define_the_planned_objects() -> None:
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
