import re
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlglot import exp

from ledgerfabric.tsql import (
    MAX_CHARS,
    Finding,
    TsqlError,
    lint,
    parse,
    strip_comments_and_strings,
    to_duckdb,
)

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "tsql"
RULES = sorted(p.stem for p in FIXTURES.glob("*.sql") if p.stem != "clean")
SNIPPETS = {p.stem: p.read_text(encoding="utf-8") for p in FIXTURES.glob("*.sql")}
TEMPLATE = (ROOT / "workspace/wh_ledger.Warehouse/dw/StoredProcedures").glob("*.sql")
PROCEDURE = next(TEMPLATE).read_text(encoding="utf-8")


def rules_of(text: str) -> set[str]:
    return {f.rule for f in lint(text)}


def test_every_rule_in_the_spec_has_a_fixture() -> None:
    assert RULES == [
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
    assert rules_of(SNIPPETS[rule]) == {rule}


def test_clean_file_has_no_findings() -> None:
    assert lint(SNIPPETS["clean"]) == []


def test_findings_carry_the_line_number() -> None:
    text = "SELECT 1;\n\n-- note\nSET ROWCOUNT 5;\n"
    assert lint(text) == [
        Finding(4, "set_rowcount", "SET ROWCOUNT is not supported"),
    ]


def test_line_numbers_survive_comments_and_strings() -> None:
    text = "/* a\nb */ SELECT 'x\ny';\nCREATE USER u;"
    assert [f.line for f in lint(text)] == [4]


@pytest.mark.parametrize(
    "text",
    [
        "CREATE TABLE t (a INT PRIMARY KEY);",
        "CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES u (b));",
        "CREATE TABLE t (a INT, UNIQUE NONCLUSTERED (a));",
        "CREATE TABLE t (a INT, PRIMARY KEY (a), b INT, UNIQUE (b) NOT ENFORCED);",
    ],
)
def test_constraint_without_not_enforced_is_flagged(text: str) -> None:
    assert rules_of(text) == {"enforced_constraint"}


def test_not_enforced_applies_only_to_its_own_constraint() -> None:
    text = "CREATE TABLE t (a INT, b INT, PRIMARY KEY (a) NOT ENFORCED, UNIQUE (b));"
    found = lint(text)
    assert len(found) == 1
    assert found[0].rule == "enforced_constraint"


def test_cte_that_reads_another_cte_is_not_recursive() -> None:
    text = "WITH a AS (SELECT 1 AS n), b AS (SELECT n FROM a) SELECT n FROM b;"
    assert lint(text) == []


def test_recursive_cte_with_a_join_is_flagged() -> None:
    text = (
        "WITH w (n) AS (SELECT 1 UNION ALL SELECT w.n FROM t JOIN w ON 1 = 1) SELECT 1;"
    )
    assert rules_of(text) == {"recursive_query"}


def test_keywords_are_found_in_any_case_and_spacing() -> None:
    assert rules_of("create   or  alter\n trigger x on y after insert as select 1") == {
        "trigger"
    }
    assert rules_of("SeT\tRoWcOuNt 1") == {"set_rowcount"}


def test_bracketed_names_do_not_trigger_rules() -> None:
    assert lint('SELECT [for xml], "create user" FROM [set rowcount];') == []


def test_strip_keeps_length_and_newlines() -> None:
    text = "a -- c\n/* x\ny */ 'q''r' [n m]\n"
    out = strip_comments_and_strings(text)
    assert len(out) == len(text)
    assert out.count("\n") == text.count("\n")
    assert "q_n_m" in out
    assert "c" not in out.replace("q_n_m", "")


def test_unterminated_block_comment_hides_the_rest() -> None:
    assert lint("SELECT 1; /* CREATE USER u;") == []


def test_too_long_text_is_refused() -> None:
    with pytest.raises(TsqlError, match="over"):
        lint("x" * (MAX_CHARS + 1))
    with pytest.raises(TsqlError, match="over"):
        parse("x" * (MAX_CHARS + 1))


@given(
    rule=st.sampled_from(RULES),
    position=st.integers(min_value=0, max_value=200),
    upper=st.booleans(),
)
@settings(max_examples=60, deadline=None)
def test_property_a_forbidden_feature_in_a_template_is_always_flagged(
    rule: str, position: int, upper: bool
) -> None:
    lines = PROCEDURE.splitlines()
    snippet = SNIPPETS[rule].strip()
    snippet = snippet.upper() if upper else snippet.lower()
    lines.insert(position % (len(lines) + 1), snippet)
    assert rule in rules_of("\n".join(lines))


@given(position=st.integers(min_value=0, max_value=200))
@settings(max_examples=30, deadline=None)
def test_property_the_template_without_a_feature_stays_clean(position: int) -> None:
    lines = PROCEDURE.splitlines()
    lines.insert(position % (len(lines) + 1), SNIPPETS["clean"])
    assert lint("\n".join(lines)) == []


def test_parse_returns_statements() -> None:
    trees = parse("SELECT 1; SELECT 2;")
    assert len(trees) == 2
    assert all(isinstance(t, exp.Select) for t in trees)


def test_parse_refuses_broken_text() -> None:
    with pytest.raises(TsqlError, match="cannot parse"):
        parse("SELECT (1 + ;")


def test_to_duckdb_drops_catalog_and_database() -> None:
    out = to_duckdb("SELECT a FROM ledger.dbo.gold_x AS g")
    assert out == "SELECT a FROM gold_x AS g"


def test_to_duckdb_keeps_the_union() -> None:
    out = to_duckdb("SELECT a FROM l.dbo.x UNION SELECT a FROM l.dbo.y")
    assert re.fullmatch(r"SELECT a FROM x UNION SELECT a FROM y", out)


@pytest.mark.parametrize("text", ["SELECT 1; SELECT 2;", "DELETE FROM t", ""])
def test_to_duckdb_wants_one_select(text: str) -> None:
    with pytest.raises(TsqlError, match="one SELECT"):
        to_duckdb(text)
