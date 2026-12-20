import re
import time
from pathlib import Path

import duckdb
import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st
from sqlglot import exp

from ledgerfabric.tsql import (
    MAX_CHARS,
    RULE_NAMES,
    Finding,
    TsqlError,
    lint,
    parse,
    strip_comments_and_strings,
    to_duckdb,
)

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "tsql"
SNIPPETS = {p.stem: p.read_text(encoding="utf-8") for p in FIXTURES.glob("*.sql")}
RULES = sorted(name for name in SNIPPETS if name != "clean")
TEMPLATES = sorted(
    [
        *(ROOT / "workspace" / "wh_ledger.Warehouse").rglob("*.sql"),
        *(ROOT / "warehouse_twin").glob("*.sql"),
    ]
)
SEPARATORS = [" ", "  ", "\t", "\n", " /* c */ ", " -- c\n", "\xa0"]
TOO_LONG = f"text is over {MAX_CHARS} characters"


def rules_of(text: str) -> list[str]:
    return sorted({f.rule for f in lint(text)})


def refuse(message: str) -> pytest.RaisesExc[TsqlError]:
    return pytest.raises(TsqlError, match=re.escape(message))


def test_every_rule_has_a_fixture_and_the_rules_are_the_spec_list() -> None:
    assert RULES == RULE_NAMES
    assert RULE_NAMES == [
        "create_user",
        "enforced_constraint",
        "for_xml",
        "isolation_level",
        "materialized_view",
        "recursive_query",
        "set_rowcount",
        "synonym",
        "trigger",
        "vector_type",
    ]


@pytest.mark.parametrize("rule", RULES)
def test_each_fixture_is_flagged_with_its_own_rule(rule: str) -> None:
    assert rules_of(SNIPPETS[rule]) == [rule]


def test_clean_file_has_no_findings() -> None:
    assert lint(SNIPPETS["clean"]) == []
    assert lint("") == []


def test_findings_carry_the_line_number() -> None:
    text = "SELECT 1;\n\n-- note\nSET ROWCOUNT 5;\n"
    assert lint(text) == [
        Finding(4, "set_rowcount", "SET ROWCOUNT is not supported"),
    ]
    assert [f.line for f in lint("CREATE USER u\n")] == [1]
    assert [f.line for f in lint("\nCREATE USER u")] == [2]


def test_line_numbers_survive_comments_strings_and_quoted_names() -> None:
    text = "/* a\nb */ SELECT 'x\ny', [p\nq];\nCREATE USER u;"
    assert [f.line for f in lint(text)] == [5]


def test_one_line_with_the_same_rule_twice_is_one_finding() -> None:
    assert len(lint("SET ROWCOUNT 1; SET ROWCOUNT 2;")) == 1
    assert [f.line for f in lint("SET ROWCOUNT 1;\nSET ROWCOUNT 2;")] == [1, 2]


CASES: list[tuple[str, list[str]]] = [
    ("create   or  alter\n trigger x on y after insert as select 1", ["trigger"]),
    ("ALTER TRIGGER x ON y AFTER INSERT AS SELECT 1", ["trigger"]),
    ("SeT\tRoWcOuNt 1", ["set_rowcount"]),
    ("SET\xa0ROWCOUNT 1", ["set_rowcount"]),
    ("CREATE USER[u]", ["create_user"]),
    ('CREATE USER"u"', ["create_user"]),
    ("CREATE/**/USER u", ["create_user"]),
    ("CREATE--x\nUSER u", ["create_user"]),
    ("SELECT 'it''s'; SET ROWCOUNT 1", ["set_rowcount"]),
    ("SELECT 'open; SET ROWCOUNT 1", ["set_rowcount"]),
    ("SELECT N'CREATE USER u'", []),
    ("SELECT 1; /* CREATE USER u;", []),
    ("/* a /* b */ CREATE USER u */ SELECT 1", []),
    ("-- CREATE USER u\nSELECT 1", []),
    ('SELECT [for xml], "create user" FROM [set rowcount];', []),
    ("SELECT [for] [xml] FROM [create] [user]", []),
    ("SELECT [a]]b] FROM t", []),
    ("SELECT [vector], vector FROM t", []),
    ("CREATE TABLE t (e [vector](3))", ["vector_type"]),
    ('CREATE TABLE t (e "VECTOR" (3))', ["vector_type"]),
    ("CREATE TABLE t (e vector\n(3))", ["vector_type"]),
    ("SELECT VECTOR_DISTANCE('cosine', a, b) FROM t", []),
    ("CREATE TABLE t (a INT PRIMARY KEY);", ["enforced_constraint"]),
    ("CREATE TABLE t (a INT primary  key, b INT)", ["enforced_constraint"]),
    ("CREATE TABLE t (a INT UNIQUE)", ["enforced_constraint"]),
    ("CREATE TABLE t (a INT, UNIQUE NONCLUSTERED (a));", ["enforced_constraint"]),
    ("CREATE TABLE t (a INT REFERENCES u (b))", ["enforced_constraint"]),
    ("CREATE TABLE t (a INT REFERENCES u)", ["enforced_constraint"]),
    (
        "CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES u (b));",
        ["enforced_constraint"],
    ),
    (
        "CREATE TABLE t (a INT, PRIMARY KEY (a), b INT, UNIQUE (b) NOT ENFORCED);",
        ["enforced_constraint"],
    ),
    (
        "CREATE TABLE t (a INT, b INT, PRIMARY KEY (a) NOT ENFORCED, UNIQUE (b));",
        ["enforced_constraint"],
    ),
    (
        "ALTER TABLE t ADD CONSTRAINT p PRIMARY KEY NONCLUSTERED (a); "
        "SELECT 1 AS x -- NOT ENFORCED",
        ["enforced_constraint"],
    ),
    ("CREATE TABLE t (a INT PRIMARY KEY -- NOT ENFORCED\n)", ["enforced_constraint"]),
    (
        "CREATE TABLE t (a INT PRIMARY KEY, b VARCHAR(9) NOT ENFORCED)",
        ["enforced_constraint"],
    ),
    ("ALTER TABLE t ADD CONSTRAINT u UNIQUE NONCLUSTERED (a) not  enforced;", []),
    ("CREATE TABLE t (a INT PRIMARY KEY NONCLUSTERED NOT ENFORCED, b INT)", []),
    (
        "CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES u (b) NOT ENFORCED, c INT)",
        [],
    ),
    ("CREATE TABLE t (a INT REFERENCES u (b) NOT ENFORCED)", []),
    ("GRANT REFERENCES ON dw.t TO reader", []),
    ("GRANT REFERENCES TO reader", []),
    ("CREATE UNIQUE INDEX i ON t (a)", []),
    ("CREATE UNIQUE NONCLUSTERED INDEX i ON t (a)", []),
    (
        "WITH w (n) AS (SELECT 1 UNION ALL SELECT w.n FROM t JOIN w ON 1 = 1) SELECT 1",
        ["recursive_query"],
    ),
    (
        "WITH [walk] AS (SELECT 1 AS n UNION ALL SELECT n FROM walk) SELECT 1",
        ["recursive_query"],
    ),
    (
        'with walk as (select 1 as n union all select n from "WALK") select 1',
        ["recursive_query"],
    ),
    (
        "WITH walk AS (SELECT 1 AS n UNION ALL SELECT n FROM t, walk) SELECT 1",
        ["recursive_query"],
    ),
    (
        "WITH walk AS (SELECT 1 AS n UNION ALL SELECT n FROM t CROSS APPLY walk)"
        " SELECT 1",
        ["recursive_query"],
    ),
    (
        "WITH w (n) AS (SELECT 1 UNION ALL SELECT n FROM (SELECT n FROM w) x) SELECT 1",
        ["recursive_query"],
    ),
    ("WITH a AS (SELECT 1 AS n), b AS (SELECT n FROM a) SELECT n FROM b;", []),
    ("WITH a AS (SELECT 1 AS n) SELECT n FROM a; SELECT n FROM a", []),
    ("WITH walk AS (SELECT walk, n FROM dw.walk) SELECT 1", []),
    ("WITH dw AS (SELECT n FROM dw.walk) SELECT 1", []),
    (
        "WITH total AS (SELECT SUM(x) AS total, y FROM t GROUP BY y, total) SELECT 1",
        [],
    ),
    (
        "WITH c AS (SELECT a FROM t INTERSECT SELECT b, c FROM t) SELECT 1",
        [],
    ),
    ("SELECT a FROM t AS (b)", []),
    (") ) AS ( SELECT 1 FROM x", []),
]


@pytest.mark.parametrize("text, expected", CASES)
def test_edge_cases(text: str, expected: list[str]) -> None:
    assert rules_of(text) == expected


def test_known_miss_text_inside_a_string_is_not_read() -> None:
    assert lint("EXEC('CREATE USER u');") == []
    assert lint("EXEC sp_executesql N'SET ROWCOUNT 5';") == []


def test_strip_keeps_newlines_and_separates_quoted_names() -> None:
    text = "a -- c\n/* x\ny */ 'q''r' [n m]z\n"
    out = strip_comments_and_strings(text)
    assert out.count("\n") == text.count("\n")
    assert out.split() == ["a", "qid_n_m", "z"]


def test_text_at_the_cap_is_read_and_one_more_character_is_refused() -> None:
    assert lint(" " * MAX_CHARS) == []
    assert parse(" " * MAX_CHARS) == []
    with refuse(TOO_LONG):
        lint(" " * (MAX_CHARS + 1))
    with refuse(TOO_LONG):
        parse(" " * (MAX_CHARS + 1))


def test_templates_are_the_warehouse_and_twin_files() -> None:
    assert len(TEMPLATES) == 16


def vary(snippet: str, case: str, separator: str) -> str:
    text = {"upper": snippet.upper(), "lower": snippet.lower()}.get(case, snippet)
    return text.strip().replace(" ", separator)


@given(
    rule=st.sampled_from(RULES),
    template=st.sampled_from(TEMPLATES),
    position=st.integers(min_value=0, max_value=200),
    case=st.sampled_from(["upper", "lower", "same"]),
    separator=st.sampled_from(SEPARATORS),
)
@settings(max_examples=300, deadline=None)
def test_property_a_forbidden_feature_in_a_template_is_always_flagged(
    rule: str, template: Path, position: int, case: str, separator: str
) -> None:
    lines = template.read_text(encoding="utf-8").splitlines()
    snippet = vary(SNIPPETS[rule], case, separator)
    at = position % (len(lines) + 1)
    lines.insert(at, snippet)
    found = [f.line for f in lint("\n".join(lines)) if f.rule == rule]
    event(f"{rule} in {template.name}")
    assert found
    assert all(at < line <= at + snippet.count("\n") + 1 for line in found)


@given(
    template=st.sampled_from(TEMPLATES),
    position=st.integers(min_value=0, max_value=200),
)
@settings(max_examples=60, deadline=None)
def test_property_the_template_without_a_feature_stays_clean(
    template: Path, position: int
) -> None:
    lines = template.read_text(encoding="utf-8").splitlines()
    lines.insert(position % (len(lines) + 1), SNIPPETS["clean"])
    assert lint("\n".join(lines)) == []


SQL_BITS = st.sampled_from(
    ["(", ")", ",", ";", "'", '"', "[", "]", "/*", "*/", "--", "\n", " ", "."]
    + ["AS", "FROM", "WITH", "UNIQUE", "NOT ENFORCED", "PRIMARY KEY", "a", "SELECT"]
)


@given(text=st.one_of(st.text(max_size=200), st.lists(SQL_BITS, max_size=60)))
@settings(max_examples=300, deadline=None)
def test_property_lint_and_parse_raise_nothing_but_their_own_error(
    text: str | list[str],
) -> None:
    joined = text if isinstance(text, str) else " ".join(text)
    for found in lint(joined):
        assert found.rule in RULE_NAMES
        assert 1 <= found.line <= joined.count("\n") + 1
    try:
        parse(joined)
        event("parsed")
    except TsqlError as error:
        event("refused")
        assert str(error).startswith("cannot parse: ")


LONG = {
    "brackets": "[" * MAX_CHARS,
    "quotes": "'" * (MAX_CHARS - 1),
    "double quotes": '"a' * (MAX_CHARS // 2),
    "comments": "/*" * (MAX_CHARS // 2),
    "parens": "(" * MAX_CHARS,
    "spaces": "a" + " " * (MAX_CHARS - 1),
    "create": "CREATE " * (MAX_CHARS // 7),
    "not": "NOT " * (MAX_CHARS // 4),
    "unique": "UNIQUE\n" * (MAX_CHARS // 7),
    "cte": "a AS ( " * (MAX_CHARS // 7),
    "from": "FROM a, " * (MAX_CHARS // 8),
}


@pytest.mark.parametrize("name", sorted(LONG))
def test_lint_stays_fast_on_long_hostile_text(name: str) -> None:
    start = time.perf_counter()
    found = lint(LONG[name])
    assert time.perf_counter() - start < 10
    assert len(found) == (MAX_CHARS // 7 if name == "unique" else 0)


def test_parse_returns_statements() -> None:
    trees = parse("SELECT 1; SELECT 2;")
    assert len(trees) == 2
    assert all(isinstance(t, exp.Select) for t in trees)
    assert parse("") == []


def test_parse_refuses_broken_text_and_shows_no_control_characters() -> None:
    with refuse("cannot parse: Expected table name but got"):
        parse("SELECT a FROM ;")
    with refuse("cannot parse: Error tokenizing 'SELECT \\x1b[31m '"):
        parse("SELECT \x1b[31m (")
    with refuse("cannot parse: Required keyword: 'expression' missing for") as caught:
        parse("SELECT (1 + ;\nSELECT 2")
    assert "\n" not in str(caught.value)
    assert len(str(caught.value)) <= len("cannot parse: ") + 203


def test_parse_refuses_deep_nesting() -> None:
    with refuse("cannot parse: nested too deep"):
        parse("SELECT " + "(" * 3000 + "1" + ")" * 3000)


def test_parse_handles_unwrapped_recursion(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(text: str, read: str) -> None:
        raise RecursionError

    monkeypatch.setattr("sqlglot.parse", fail)
    with refuse("cannot parse: nested too deep"):
        parse("SELECT 1")


@pytest.mark.parametrize(
    "text, expected",
    [
        ("SELECT a FROM ledger.dbo.gold_x AS g", "SELECT a FROM gold_x AS g"),
        ("SELECT a FROM [ledger].[dbo].[gold_x]", 'SELECT a FROM "gold_x"'),
        ("SELECT a FROM dbo.x", "SELECT a FROM x"),
        (
            "SELECT a FROM l.dbo.x UNION SELECT a FROM l.dbo.y",
            "SELECT a FROM x UNION SELECT a FROM y",
        ),
        (
            "WITH c AS (SELECT a FROM l.dbo.x) SELECT a FROM c",
            "WITH c AS (SELECT a FROM x) SELECT a FROM c",
        ),
        ("SELECT LEFT(CAST(d AS VARCHAR(10)), 7) FROM x", None),
    ],
)
def test_to_duckdb_drops_catalog_and_schema(text: str, expected: str | None) -> None:
    out = to_duckdb(text)
    assert "dbo" not in out
    assert expected is None or out == expected


@pytest.mark.parametrize("text", ["SELECT 1; SELECT 2;", "DELETE FROM t", "", ";"])
def test_to_duckdb_wants_one_select(text: str) -> None:
    with refuse("the twin must be one SELECT statement"):
        to_duckdb(text)


def test_to_duckdb_refuses_select_into() -> None:
    with refuse("the twin must not use SELECT INTO"):
        to_duckdb("SELECT a INTO t FROM x")


def test_to_duckdb_refuses_one_name_in_two_schemas() -> None:
    with refuse("table x is used with two schemas"):
        to_duckdb("SELECT a FROM dw.x JOIN dbo.x ON 1 = 1")


def test_to_duckdb_keeps_one_schema_names_working() -> None:
    assert to_duckdb("SELECT a FROM dw.x JOIN dw.y ON 1 = 1").count("dw") == 0


@pytest.mark.parametrize(
    "text",
    ["SELECT a FROM x FOR JSON PATH", "SELECT a FROM x OPTION (MAXDOP 1)"],
)
def test_to_duckdb_refuses_what_it_cannot_translate(text: str) -> None:
    with refuse("cannot translate: Unsupported query option."):
        to_duckdb(text)


def test_to_duckdb_reads_schema_and_table_names_in_any_letter_case() -> None:
    assert to_duckdb("SELECT 1 FROM x.T JOIN X.t ON 1 = 1").count("x.") == 0
    assert to_duckdb("SELECT 1 FROM dw.x JOIN DW.X ON 1 = 1").count("dw") == 0
    with refuse("table X is used with two schemas"):
        to_duckdb("SELECT 1 FROM dw.x JOIN DBO.X ON 1 = 1")


def test_to_duckdb_divides_integers_like_duckdb_not_like_t_sql() -> None:
    con = duckdb.connect(":memory:")
    assert con.execute(to_duckdb("SELECT 7 / 2")).fetchall() == [(3.5,)]
    assert con.execute("SELECT LENGTH('ab  ')").fetchall() == [(4,)]
    assert con.execute(to_duckdb("SELECT LEN('ab  ')")).fetchall() == [(4,)]
    con.close()


def test_the_shipped_twin_selects_use_no_slash() -> None:
    twins = sorted((ROOT / "warehouse_twin").glob("*.sql"))
    assert twins
    for path in twins:
        assert "/" not in strip_comments_and_strings(path.read_text(encoding="utf-8"))
