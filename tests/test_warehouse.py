import datetime
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from pyspark.sql import SparkSession
from sqlglot import exp

from ledgerfabric.items import check_workspace
from ledgerfabric.tsql import TsqlError, lint, parse, to_duckdb
from ledgerfabric.twin import (
    GOLD,
    MAX_SQL_BYTES,
    TWIN_NAMES,
    load_gold,
    quoted,
    read_sql,
    run_twin,
    twin_from_lake,
)

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
WAREHOUSE = WORKSPACE / "wh_ledger.Warehouse"
TABLES = WAREHOUSE / "dw" / "Tables"
TWIN = ROOT / "warehouse_twin"
PROCEDURE = WAREHOUSE / "dw" / "StoredProcedures" / "usp_load_ledger.sql"
SQL_FILES = sorted([*WAREHOUSE.rglob("*.sql"), *TWIN.glob("*.sql")])
DIMENSIONS = ["dim_account", "dim_vendor", "dim_customer", "dim_date"]
FACTS = ["fct_gl_line", "fct_ap_open", "fct_ar_open"]
SOURCES = ["trial_balance", "ap_open_items", "ar_open_items"]
TRIAL_DDL = (
    "period string, account_id string, debit_cents bigint, credit_cents bigint,"
    " balance_cents bigint"
)
OPEN_DDL = (
    "invoice_id string, {party} string, invoice_date date, due_date date,"
    " amount_cents bigint, paid_cents bigint, open_cents bigint"
)
Rows = list[tuple[Any, ...]]


def day(text: str) -> datetime.date:
    return datetime.date.fromisoformat(text)


TRIAL: Rows = [
    ("2025-01", "1000", 100, 0, 100),
    ("2025-02", "1000", 50, 0, 50),
    ("2025-01", "2000", 0, 100, -100),
]
AP: Rows = [
    ("AP1", "V1", day("2025-01-05"), day("2025-02-04"), 1000, 400, 600),
    ("AP2", "V1", day("2025-01-20"), day("2025-02-04"), 500, 0, 500),
    ("AP3", "V2", day("2024-12-31"), None, 70, 0, 70),
]
AR: Rows = [
    ("AR1", "C1", day("2025-01-05"), day("2025-03-01"), 900, 0, 900),
    ("AR1", "C1", day("2025-01-05"), day("2025-03-01"), 900, 0, 900),
]
EXPECTED: dict[str, Rows] = {
    "dim_account": [("1000", "2025-01", "2025-02"), ("2000", "2025-01", "2025-01")],
    "dim_vendor": [
        ("V1", day("2025-01-05"), day("2025-01-20")),
        ("V2", day("2024-12-31"), day("2024-12-31")),
    ],
    "dim_customer": [("C1", day("2025-01-05"), day("2025-01-05"))],
    "dim_date": [
        (day("2024-12-31"), 2024, 12, "2024-12"),
        (day("2025-01-05"), 2025, 1, "2025-01"),
        (day("2025-01-20"), 2025, 1, "2025-01"),
        (day("2025-02-04"), 2025, 2, "2025-02"),
        (day("2025-03-01"), 2025, 3, "2025-03"),
        (None, None, None, None),
    ],
    "fct_gl_line": TRIAL,
    "fct_ap_open": AP,
    "fct_ar_open": AR,
}


def refuse(message: str) -> Any:
    return pytest.raises(TsqlError, match=re.escape(message))


def ordered(rows: Rows) -> Rows:
    return sorted(rows, key=repr)


def gold(spark: SparkSession, lake: Path, name: str) -> Rows:
    frame = spark.read.format("delta").load(str(lake / "Tables" / name))
    return [tuple(row) for row in frame.collect()]


def text_of(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def create_of(path: Path) -> exp.Create:
    tree = parse(text_of(path))[0]
    assert isinstance(tree, exp.Create)
    return tree


def table_columns(path: Path) -> list[tuple[str, str]]:
    return [
        (col.name, col.args["kind"].sql("tsql").split("(")[0])
        for col in create_of(path).find_all(exp.ColumnDef)
    ]


def select_names(name: str) -> list[str]:
    tree = parse(text_of(TWIN / f"{name}.sql"))[0]
    assert isinstance(tree, exp.Select)
    return list(tree.named_selects)


def write_gold(
    spark: SparkSession, root: Path, trial: Rows, ap: Rows, ar: Rows
) -> Path:
    for name, rows, ddl in (
        ("gold_trial_balance", trial, TRIAL_DDL),
        ("gold_ap_open_items", ap, OPEN_DDL.format(party="vendor_id")),
        ("gold_ar_open_items", ar, OPEN_DDL.format(party="customer_id")),
    ):
        frame = spark.createDataFrame(rows, ddl)
        frame.write.format("delta").save(str(root / "Tables" / name))
    return root


def test_workspace_passes_the_item_checker_with_the_warehouse() -> None:
    assert check_workspace(WORKSPACE) == []
    assert WAREHOUSE.is_dir()


def test_the_file_sets_are_the_expected_ones() -> None:
    assert sorted(p.name for p in TWIN.iterdir()) == sorted(
        f"{name}.sql" for name in TWIN_NAMES
    )
    assert sorted(p.stem for p in TABLES.iterdir()) == sorted(TWIN_NAMES)
    assert TWIN_NAMES == DIMENSIONS + FACTS
    assert len(SQL_FILES) == 2 * len(TWIN_NAMES) + 2


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda p: p.name)
def test_every_sql_file_parses_and_lints_clean(path: Path) -> None:
    text = text_of(path)
    trees = parse(text)
    assert len(trees) == 1
    assert not list(trees[0].find_all(exp.Command))
    assert lint(text) == []
    assert "IDENTITY" not in text.upper()


def test_each_object_file_creates_the_object_it_is_named_after() -> None:
    for name in TWIN_NAMES:
        create = create_of(TABLES / f"{name}.sql")
        table = create.this.this
        assert (create.kind, table.db, table.name) == ("TABLE", "dw", name)
    procedure = create_of(PROCEDURE)
    called = procedure.this.this
    assert (procedure.kind, called.db, called.name) == (
        "PROCEDURE",
        "dw",
        "usp_load_ledger",
    )
    schema = create_of(WAREHOUSE / "Security" / "dw.sql")
    assert (schema.kind, schema.this.db) == ("SCHEMA", "dw")


def test_table_columns_are_not_null_and_money_is_bigint() -> None:
    money = 0
    for name in TWIN_NAMES:
        create = create_of(TABLES / f"{name}.sql")
        for column in create.find_all(exp.ColumnDef):
            kinds = [type(c.args["kind"]) for c in column.args["constraints"]]
            assert kinds == [exp.NotNullColumnConstraint], f"{name}.{column.name}"
        for column_name, kind in table_columns(TABLES / f"{name}.sql"):
            if column_name.endswith("_cents"):
                money += 1
                assert kind == "BIGINT", f"{name}.{column_name}"
    assert money == 9


@pytest.mark.parametrize("name", TWIN_NAMES)
def test_table_columns_match_the_twin_select_in_order(name: str) -> None:
    ddl = [column for column, _ in table_columns(TABLES / f"{name}.sql")]
    assert ddl
    assert ddl == select_names(name)


@pytest.mark.parametrize("name", TWIN_NAMES)
def test_the_procedure_holds_each_twin_select_unchanged(name: str) -> None:
    twin = parse(text_of(TWIN / f"{name}.sql"))[0]
    inside = [s.sql("tsql") for s in create_of(PROCEDURE).find_all(exp.Select)]
    assert twin.sql("tsql") in inside


def test_the_procedure_merges_dimensions_and_reloads_facts() -> None:
    tree = create_of(PROCEDURE)
    merges = list(tree.find_all(exp.Merge))
    assert [m.this.name for m in merges] == DIMENSIONS
    for merge in merges:
        thens = [type(w.args["then"]) for w in merge.args["whens"].expressions]
        assert thens == [exp.Update, exp.Insert]
    inserted = [
        i.this.this.name
        for i in tree.find_all(exp.Insert)
        if isinstance(i.this, exp.Schema)
    ]
    assert inserted == FACTS
    deletes = [d.sql("tsql") for d in tree.find_all(exp.Delete)]
    assert deletes == [
        "DELETE FROM dw.fct_gl_line WHERE period IN "
        "(SELECT DISTINCT period FROM ledger.dbo.gold_trial_balance)",
        "DELETE FROM dw.fct_ap_open",
        "DELETE FROM dw.fct_ar_open",
    ]


def test_the_procedure_deletes_no_dimension_row() -> None:
    words = " ".join(text_of(PROCEDURE).upper().split())
    assert "BY SOURCE" not in words
    assert "TRUNCATE" not in words
    assert words.count("WHEN NOT MATCHED") == len(DIMENSIONS)
    assert words.count("WHEN NOT MATCHED BY TARGET THEN INSERT") == len(DIMENSIONS)
    tree = create_of(PROCEDURE)
    targets = [d.this.name for d in tree.find_all(exp.Delete)]
    assert targets == FACTS
    assert not set(targets) & set(DIMENSIONS)


def test_the_procedure_deletes_before_it_inserts_inside_one_transaction() -> None:
    text = text_of(PROCEDURE)
    begin = text.index("BEGIN TRANSACTION;")
    commit = text.index("COMMIT TRANSACTION;")
    assert text.count("TRANSACTION") == 2
    for name in FACTS:
        delete = text.index(f"DELETE FROM dw.{name}")
        insert = text.index(f"INSERT INTO dw.{name}")
        assert begin < delete < insert < commit
    assert begin < text.index("MERGE dw.dim_account")


def test_twin_on_hand_built_rows_gives_hand_derived_tables(
    spark: SparkSession, tmp_path: Path
) -> None:
    root = write_gold(spark, tmp_path, TRIAL, AP, AR)
    found = twin_from_lake(spark, root, TWIN)
    assert list(found) == TWIN_NAMES
    for name in TWIN_NAMES:
        assert found[name] == ordered(EXPECTED[name]), name


def test_twin_on_empty_gold_tables_gives_empty_tables(
    spark: SparkSession, tmp_path: Path
) -> None:
    root = write_gold(spark, tmp_path, [], [], [])
    assert twin_from_lake(spark, root, TWIN) == {name: [] for name in TWIN_NAMES}


def test_load_gold_counts_rows_and_keeps_nulls(
    spark: SparkSession, tmp_path: Path
) -> None:
    root = write_gold(spark, tmp_path, TRIAL, AP, AR)
    con = duckdb.connect(":memory:")
    assert load_gold(con, spark, root) == {
        "gold_trial_balance": 3,
        "gold_ar_open_items": 2,
        "gold_ap_open_items": 3,
    }
    query = "SELECT invoice_id FROM gold_ap_open_items WHERE due_date IS NULL"
    assert con.execute(query).fetchall() == [("AP3",)]
    con.close()


def test_a_missing_gold_table_is_named(spark: SparkSession, tmp_path: Path) -> None:
    with refuse("gold table gold_trial_balance is missing"):
        twin_from_lake(spark, tmp_path, TWIN)
    (tmp_path / "Tables" / "gold_trial_balance").mkdir(parents=True)
    with refuse("gold table gold_trial_balance is missing"):
        twin_from_lake(spark, tmp_path, TWIN)


def test_a_gold_column_of_an_unmapped_type_is_named(
    spark: SparkSession, tmp_path: Path
) -> None:
    frame = spark.createDataFrame([("2025-01", 1.5)], "period string, rate double")
    frame.write.format("delta").save(str(tmp_path / "Tables" / GOLD[0]))
    with refuse("gold_trial_balance.rate has type double, not mapped"):
        twin_from_lake(spark, tmp_path, TWIN)


def test_quoted_doubles_a_double_quote_inside_a_column_name() -> None:
    assert quoted('a"b') == '"a""b"'
    con = duckdb.connect(":memory:")
    con.execute(f"CREATE TABLE t ({quoted('a"b')} INTEGER)")
    assert con.execute("SELECT name FROM pragma_table_info('t')").fetchall() == [
        ('a"b',)
    ]
    con.close()


def test_a_gold_int_column_becomes_a_duckdb_integer(
    spark: SparkSession, tmp_path: Path
) -> None:
    frame = spark.createDataFrame([("2025-01", 5)], "period string, n int")
    for name in GOLD:
        frame.write.format("delta").save(str(tmp_path / "Tables" / name))
    con = duckdb.connect(":memory:")
    load_gold(con, spark, tmp_path)
    query = "SELECT type FROM pragma_table_info('gold_trial_balance') WHERE name = 'n'"
    assert con.execute(query).fetchall() == [("INTEGER",)]
    assert con.execute("SELECT n FROM gold_trial_balance").fetchall() == [(5,)]
    con.close()


def empty_gold() -> duckdb.DuckDBPyConnection:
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
    return con


def copy_twin(target: Path) -> Path:
    for path in TWIN.glob("*.sql"):
        (target / path.name).write_text(text_of(path), encoding="utf-8")
    return target


def test_a_twin_file_that_duckdb_refuses_is_named(tmp_path: Path) -> None:
    folder = copy_twin(tmp_path)
    (folder / "dim_vendor.sql").write_text(
        "SELECT nope FROM ledger.dbo.gold_ap_open_items", encoding="utf-8"
    )
    con = empty_gold()
    with refuse('twin dim_vendor failed: Binder Error: Referenced column "nope"'):
        run_twin(con, folder)
    con.close()


def test_a_twin_file_that_is_not_one_select_is_refused(tmp_path: Path) -> None:
    folder = copy_twin(tmp_path)
    (folder / "dim_account.sql").write_text("DELETE FROM x", encoding="utf-8")
    con = empty_gold()
    with refuse("the twin must be one SELECT statement"):
        run_twin(con, folder)
    con.close()


def test_read_sql_refuses_links_folders_big_and_broken_files(tmp_path: Path) -> None:
    good = tmp_path / "good.sql"
    good.write_text("SELECT 1", encoding="utf-8")
    assert read_sql(good) == "SELECT 1"
    (tmp_path / "link.sql").symlink_to(good)
    with refuse("link.sql is not a regular file"):
        read_sql(tmp_path / "link.sql")
    (tmp_path / "folder.sql").mkdir()
    with refuse("folder.sql is not a regular file"):
        read_sql(tmp_path / "folder.sql")
    with refuse("cannot read none.sql: No such file or directory"):
        read_sql(tmp_path / "none.sql")
    (tmp_path / "bytes.sql").write_bytes(b"SELECT '\xff'")
    with refuse("bytes.sql is not valid UTF-8"):
        read_sql(tmp_path / "bytes.sql")
    (tmp_path / "at_cap.sql").write_bytes(b" " * MAX_SQL_BYTES)
    assert len(read_sql(tmp_path / "at_cap.sql")) == MAX_SQL_BYTES
    (tmp_path / "big.sql").write_bytes(b" " * (MAX_SQL_BYTES + 1))
    with refuse(f"big.sql is larger than {MAX_SQL_BYTES} bytes"):
        read_sql(tmp_path / "big.sql")
    hostile = tmp_path / "a\x1b[31m.sql"
    with refuse("cannot read a\\x1b[31m.sql: No such file or directory"):
        read_sql(hostile)


def test_twin_files_are_read_through_a_linked_parent_folder(tmp_path: Path) -> None:
    (tmp_path / "link").symlink_to(TWIN, target_is_directory=True)
    con = empty_gold()
    assert run_twin(con, tmp_path / "link") == {name: [] for name in TWIN_NAMES}
    con.close()


@pytest.fixture(scope="module")
def twin(spark: SparkSession, lake: Path) -> dict[str, Rows]:
    return twin_from_lake(spark, lake, TWIN)


def test_twin_facts_equal_the_lakehouse_gold(
    spark: SparkSession, lake: Path, twin: dict[str, Rows]
) -> None:
    for fact, source in zip(FACTS, SOURCES, strict=True):
        expected = ordered(gold(spark, lake, f"gold_{source}"))
        assert expected
        assert twin[fact] == expected


def test_twin_dimensions_equal_values_derived_in_python(
    spark: SparkSession, lake: Path, twin: dict[str, Rows]
) -> None:
    accounts: dict[str, list[str]] = {}
    for period, account, *_ in gold(spark, lake, "gold_trial_balance"):
        accounts.setdefault(account, []).append(period)
    assert len(accounts) > 1
    assert twin["dim_account"] == ordered(
        [(a, min(p), max(p)) for a, p in accounts.items()]
    )
    dates: set[datetime.date] = set()
    for source, dim in (
        ("gold_ap_open_items", "dim_vendor"),
        ("gold_ar_open_items", "dim_customer"),
    ):
        parties: dict[str, list[datetime.date]] = {}
        for _, who, invoice, due, *_ in gold(spark, lake, source):
            parties.setdefault(who, []).append(invoice)
            dates.update([invoice, due])
        assert len(parties) > 1
        assert twin[dim] == ordered([(w, min(d), max(d)) for w, d in parties.items()])
    assert twin["dim_date"] == ordered(
        [(d, d.year, d.month, f"{d.year:04d}-{d.month:02d}") for d in dates]
    )


def test_twin_output_of_the_fixture_has_no_null(twin: dict[str, Rows]) -> None:
    for name in TWIN_NAMES:
        assert twin[name], name
        assert all(value is not None for row in twin[name] for value in row), name


@pytest.fixture(scope="module")
def built(spark: SparkSession, lake: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    con = duckdb.connect(":memory:")
    load_gold(con, spark, lake)
    for name in TWIN_NAMES:
        con.execute(
            f"CREATE TABLE {name} AS {to_duckdb(text_of(TWIN / f'{name}.sql'))}"
        )
    yield con
    con.close()


def count(con: duckdb.DuckDBPyConnection, query: str) -> int:
    row = con.execute(query).fetchone()
    assert row is not None
    return int(row[0])


ORPHANS = [
    ("fct_gl_line", "account_id", "dim_account", "account_id"),
    ("fct_ap_open", "vendor_id", "dim_vendor", "vendor_id"),
    ("fct_ar_open", "customer_id", "dim_customer", "customer_id"),
    ("fct_ap_open", "invoice_date", "dim_date", "date_key"),
    ("fct_ap_open", "due_date", "dim_date", "date_key"),
    ("fct_ar_open", "invoice_date", "dim_date", "date_key"),
    ("fct_ar_open", "due_date", "dim_date", "date_key"),
]


@pytest.mark.parametrize("fact, column, dim, key", ORPHANS)
def test_no_fact_row_points_at_a_missing_dimension_row(
    built: duckdb.DuckDBPyConnection, fact: str, column: str, dim: str, key: str
) -> None:
    join = f"FROM {fact} f LEFT JOIN {dim} d ON f.{column} = d.{key}"
    assert count(built, f"SELECT COUNT(*) {join}") > 0
    assert count(built, f"SELECT COUNT(*) {join} WHERE d.{key} IS NULL") == 0


def test_the_orphan_query_finds_a_planted_orphan(
    built: duckdb.DuckDBPyConnection,
) -> None:
    built.execute("CREATE TEMP TABLE one_fact AS SELECT 'nope' AS account_id")
    join = "FROM one_fact f LEFT JOIN dim_account d ON f.account_id = d.account_id"
    assert count(built, f"SELECT COUNT(*) {join} WHERE d.account_id IS NULL") == 1
    built.execute("DROP TABLE one_fact")


KEYS = [
    ("dim_account", "account_id"),
    ("dim_vendor", "vendor_id"),
    ("dim_customer", "customer_id"),
    ("dim_date", "date_key"),
    ("fct_gl_line", "(period, account_id)"),
    ("fct_ap_open", "invoice_id"),
    ("fct_ar_open", "invoice_id"),
]


@pytest.mark.parametrize("table, key", KEYS)
def test_business_keys_are_unique(
    built: duckdb.DuckDBPyConnection, table: str, key: str
) -> None:
    total = count(built, f"SELECT COUNT(*) FROM {table}")
    assert total > 0
    assert count(built, f"SELECT COUNT(DISTINCT {key}) FROM {table}") == total


def test_debits_equal_credits_and_open_items_add_up(
    built: duckdb.DuckDBPyConnection,
) -> None:
    unbalanced = "SELECT COUNT(*) FROM (SELECT period FROM fct_gl_line GROUP BY period"
    unbalanced += " HAVING SUM(debit_cents) <> SUM(credit_cents))"
    assert count(built, unbalanced) == 0
    assert count(built, "SELECT SUM(debit_cents) FROM fct_gl_line") > 0
    for fact in ("fct_ap_open", "fct_ar_open"):
        wrong = (
            f"SELECT COUNT(*) FROM {fact} WHERE open_cents <> amount_cents - paid_cents"
        )
        assert count(built, wrong) == 0
        assert count(built, f"SELECT COUNT(*) FROM {fact}") > 0
