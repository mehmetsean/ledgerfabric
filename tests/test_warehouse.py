import datetime
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
from pyspark.sql import SparkSession
from sqlglot import exp

from ledgerfabric.items import check_workspace
from ledgerfabric.tsql import lint, parse, to_duckdb
from ledgerfabric.twin import TWIN_NAMES, load_gold, run_twin, twin_from_lake

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
WAREHOUSE = WORKSPACE / "wh_ledger.Warehouse"
TWIN = ROOT / "warehouse_twin"
PROCEDURE = WAREHOUSE / "dw" / "StoredProcedures" / "usp_load_ledger.sql"
SQL_FILES = sorted([*WAREHOUSE.rglob("*.sql"), *TWIN.glob("*.sql")])


def gold(spark: SparkSession, lake: Path, name: str) -> list[tuple[object, ...]]:
    frame = spark.read.format("delta").load(str(lake / "Tables" / name))
    return [tuple(row) for row in frame.collect()]


def ordered(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    return sorted(rows, key=repr)


def table_columns(path: Path) -> list[tuple[str, str]]:
    create = parse(path.read_text(encoding="utf-8"))[0]
    assert isinstance(create, exp.Create)
    return [
        (col.name, col.args["kind"].sql("tsql").split("(")[0])
        for col in create.find_all(exp.ColumnDef)
    ]


def select_names(name: str) -> list[str]:
    tree = parse((TWIN / f"{name}.sql").read_text(encoding="utf-8"))[0]
    assert isinstance(tree, exp.Select)
    return list(tree.named_selects)


def test_workspace_passes_the_item_checker_with_the_warehouse() -> None:
    assert check_workspace(WORKSPACE) == []
    assert WAREHOUSE.is_dir()


def test_the_twin_has_one_file_per_target_and_nothing_else() -> None:
    assert sorted(p.stem for p in TWIN.glob("*")) == sorted(TWIN_NAMES)


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda p: p.name)
def test_every_sql_file_parses_and_lints_clean(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    trees = parse(text)
    assert trees
    assert not any(isinstance(t, exp.Command) for t in trees)
    assert not list(trees[0].find_all(exp.Command))
    assert lint(text) == []


def test_no_identity_columns() -> None:
    for path in SQL_FILES:
        assert "IDENTITY" not in path.read_text(encoding="utf-8").upper()


def test_tables_have_the_expected_names_and_money_is_bigint() -> None:
    tables = sorted(p.stem for p in (WAREHOUSE / "dw" / "Tables").glob("*.sql"))
    assert tables == sorted(TWIN_NAMES)
    for name in tables:
        for column, kind in table_columns(WAREHOUSE / "dw" / "Tables" / f"{name}.sql"):
            if column.endswith("_cents"):
                assert kind == "BIGINT", f"{name}.{column}"


@pytest.mark.parametrize("name", TWIN_NAMES)
def test_table_columns_match_the_twin_select_in_order(name: str) -> None:
    ddl = table_columns(WAREHOUSE / "dw" / "Tables" / f"{name}.sql")
    assert [c for c, _ in ddl] == select_names(name)


@pytest.mark.parametrize("name", TWIN_NAMES)
def test_the_procedure_holds_each_twin_select_unchanged(name: str) -> None:
    twin = parse((TWIN / f"{name}.sql").read_text(encoding="utf-8"))[0]
    procedure = parse(PROCEDURE.read_text(encoding="utf-8"))[0]
    inside = [s.sql("tsql") for s in procedure.find_all(exp.Select)]
    assert twin.sql("tsql") in inside


def test_the_procedure_loads_every_table_once() -> None:
    tree = parse(PROCEDURE.read_text(encoding="utf-8"))[0]
    merged = [m.this.name for m in tree.find_all(exp.Merge)]
    inserted = [
        i.this.this.name for i in tree.find_all(exp.Insert) if i.find(exp.Select)
    ]
    assert merged == ["dim_account", "dim_vendor", "dim_customer", "dim_date"]
    assert inserted == ["fct_gl_line", "fct_ap_open", "fct_ar_open"]
    assert len(merged) + len(inserted) == len(TWIN_NAMES)


def test_the_procedure_deletes_each_fact_before_it_inserts() -> None:
    text = PROCEDURE.read_text(encoding="utf-8")
    for name in ("fct_gl_line", "fct_ap_open", "fct_ar_open"):
        assert text.index(f"DELETE FROM dw.{name}") < text.index(
            f"INSERT INTO dw.{name}"
        )


def test_to_duckdb_runs_every_twin_file_on_empty_gold(tmp_path: Path) -> None:
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE gold_trial_balance (period VARCHAR, account_id VARCHAR,"
        " debit_cents BIGINT, credit_cents BIGINT, balance_cents BIGINT)"
    )
    for name, party in (("ar", "customer_id"), ("ap", "vendor_id")):
        con.execute(
            f"CREATE TABLE gold_{name}_open_items (invoice_id VARCHAR, {party} VARCHAR,"
            " invoice_date DATE, due_date DATE, amount_cents BIGINT,"
            " paid_cents BIGINT, open_cents BIGINT)"
        )
    assert all(rows == [] for rows in run_twin(con, TWIN).values())
    con.close()


@pytest.fixture(scope="module")
def twin(spark: SparkSession, lake: Path) -> dict[str, list[tuple[object, ...]]]:
    return twin_from_lake(spark, lake, TWIN)


def test_twin_facts_equal_the_lakehouse_gold(
    spark: SparkSession, lake: Path, twin: dict[str, list[tuple[object, ...]]]
) -> None:
    for fact, source in (
        ("fct_gl_line", "gold_trial_balance"),
        ("fct_ap_open", "gold_ap_open_items"),
        ("fct_ar_open", "gold_ar_open_items"),
    ):
        expected = ordered(gold(spark, lake, source))
        assert expected
        assert twin[fact] == expected


def test_twin_dimensions_equal_values_derived_in_python(
    spark: SparkSession, lake: Path, twin: dict[str, list[tuple[object, ...]]]
) -> None:
    trial = gold(spark, lake, "gold_trial_balance")
    accounts: dict[object, list[object]] = {}
    for period, account, *_ in trial:
        accounts.setdefault(account, []).append(period)
    assert twin["dim_account"] == ordered(
        [(a, min(p), max(p)) for a, p in accounts.items()]  # type: ignore[type-var]
    )
    dates: set[datetime.date] = set()
    for source, party, dim in (
        ("gold_ap_open_items", "vendor", "dim_vendor"),
        ("gold_ar_open_items", "customer", "dim_customer"),
    ):
        rows = gold(spark, lake, source)
        parties: dict[object, list[datetime.date]] = {}
        for _, who, invoice, due, *_ in rows:
            parties.setdefault(who, []).append(invoice)  # type: ignore[arg-type]
            dates.update([invoice, due])  # type: ignore[list-item]
        assert twin[dim] == ordered([(w, min(d), max(d)) for w, d in parties.items()])
        assert party in dim
    assert twin["dim_date"] == ordered(
        [(d, d.year, d.month, f"{d.year:04d}-{d.month:02d}") for d in dates]
    )


@pytest.fixture(scope="module")
def built(spark: SparkSession, lake: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    con = duckdb.connect(":memory:")
    load_gold(con, spark, lake)
    for name in TWIN_NAMES:
        text = (TWIN / f"{name}.sql").read_text(encoding="utf-8")
        con.execute(f"CREATE TABLE {name} AS {to_duckdb(text)}")
    yield con
    con.close()


def count(con: duckdb.DuckDBPyConnection, query: str) -> int:
    row = con.execute(query).fetchone()
    assert row is not None
    return int(row[0])


@pytest.mark.parametrize(
    "query",
    [
        "SELECT COUNT(*) FROM fct_gl_line f LEFT JOIN dim_account d"
        " ON f.account_id = d.account_id WHERE d.account_id IS NULL",
        "SELECT COUNT(*) FROM fct_ap_open f LEFT JOIN dim_vendor d"
        " ON f.vendor_id = d.vendor_id WHERE d.vendor_id IS NULL",
        "SELECT COUNT(*) FROM fct_ar_open f LEFT JOIN dim_customer d"
        " ON f.customer_id = d.customer_id WHERE d.customer_id IS NULL",
        "SELECT COUNT(*) FROM fct_ap_open f LEFT JOIN dim_date d"
        " ON f.invoice_date = d.date_key WHERE d.date_key IS NULL",
        "SELECT COUNT(*) FROM fct_ar_open f LEFT JOIN dim_date d"
        " ON f.due_date = d.date_key WHERE d.date_key IS NULL",
    ],
    ids=["gl_account", "ap_vendor", "ar_customer", "ap_date", "ar_date"],
)
def test_no_fact_row_points_at_a_missing_dimension_row(
    built: duckdb.DuckDBPyConnection, query: str
) -> None:
    assert count(built, query) == 0


@pytest.mark.parametrize(
    "query",
    [
        "SELECT COUNT(*) - COUNT(DISTINCT account_id) FROM dim_account",
        "SELECT COUNT(*) - COUNT(DISTINCT vendor_id) FROM dim_vendor",
        "SELECT COUNT(*) - COUNT(DISTINCT customer_id) FROM dim_customer",
        "SELECT COUNT(*) - COUNT(DISTINCT date_key) FROM dim_date",
        "SELECT COUNT(*) - COUNT(DISTINCT (period, account_id)) FROM fct_gl_line",
        "SELECT COUNT(*) - COUNT(DISTINCT invoice_id) FROM fct_ap_open",
        "SELECT COUNT(*) - COUNT(DISTINCT invoice_id) FROM fct_ar_open",
    ],
    ids=["account", "vendor", "customer", "date", "gl", "ap", "ar"],
)
def test_business_keys_are_unique(built: duckdb.DuckDBPyConnection, query: str) -> None:
    assert count(built, query) == 0


def test_debits_equal_credits_and_open_items_add_up(
    built: duckdb.DuckDBPyConnection,
) -> None:
    unbalanced = "SELECT COUNT(*) FROM (SELECT period FROM fct_gl_line GROUP BY period"
    unbalanced += " HAVING SUM(debit_cents) <> SUM(credit_cents))"
    assert count(built, unbalanced) == 0
    for fact in ("fct_ap_open", "fct_ar_open"):
        wrong = (
            f"SELECT COUNT(*) FROM {fact} WHERE open_cents <> amount_cents - paid_cents"
        )
        assert count(built, wrong) == 0
        assert count(built, f"SELECT COUNT(*) FROM {fact}") > 0
