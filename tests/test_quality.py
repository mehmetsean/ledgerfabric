import re
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flow_tools import ROOT, SPECS
from ledgerfabric.lakehouse import TableSpec, build_gold
from ledgerfabric.quality import (
    CHECK_NAMES,
    CheckResult,
    Lake,
    QualityError,
    require_clean,
    run_check,
    run_checks,
)
from ledgerfabric.shim import run_notebook

NOTEBOOK = ROOT / "workspace" / "nb_quality.Notebook"
IGNORE = ("spark.sql.files.ignoreMissingFiles", "spark.sql.files.ignoreCorruptFiles")
Change = Callable[[DataFrame], DataFrame]


def copy_lake(lake: Path, target: Path) -> Path:
    shutil.copytree(lake, target / "lake")
    return target / "lake"


def overwrite(spark: SparkSession, root: Path, table: str, change: Change) -> None:
    path = str(root / "Tables" / table)
    frame = change(spark.read.format("delta").load(path))
    writer = frame.write.format("delta").mode("overwrite")
    writer.option("overwriteSchema", "true").save(path)


def failed(spark: SparkSession, root: Path) -> dict[str, int | None]:
    results = run_checks(spark, str(root / "Tables"), SPECS)
    assert [r.name for r in results] == CHECK_NAMES
    return {r.name: r.bad for r in results if not r.passed}


def one_check(spark: SparkSession, root: Path, name: str) -> CheckResult:
    return run_check(name, Lake(spark, str(root / "Tables"), SPECS))


def first_key(spark: SparkSession, root: Path, table: str, key: str) -> str:
    frame = spark.read.format("delta").load(str(root / "Tables" / table))
    return str(min(row[0] for row in frame.select(key).collect()))


def on_row(key: str, value: str, column: str, new: object) -> Change:
    def change(frame: DataFrame) -> DataFrame:
        kind = dict(frame.dtypes)[column]
        picked = F.when(F.col(key) == value, F.lit(new).cast(kind))
        return frame.withColumn(column, picked.otherwise(F.col(column)))

    return change


def plus_one(key: str, value: str, column: str) -> Change:
    def change(frame: DataFrame) -> DataFrame:
        extra = F.when(F.col(key) == value, F.lit(1)).otherwise(F.lit(0))
        kind = dict(frame.dtypes)[column]
        return frame.withColumn(column, (F.col(column) + extra).cast(kind))

    return change


def test_every_check_passes_on_the_clean_fixture(
    spark: SparkSession, lake: Path
) -> None:
    results = run_checks(spark, str(lake / "Tables"), SPECS)
    assert results == [CheckResult(name, 0) for name in CHECK_NAMES]
    require_clean(results)


def test_the_check_names_are_the_expected_ten() -> None:
    assert CHECK_NAMES == [
        "silver_schema",
        "silver_journal_not_empty",
        "silver_values_present",
        "silver_keys_unique",
        "silver_amounts_not_negative",
        "silver_entries_balanced",
        "silver_payments_have_invoice",
        "gold_trial_balance_matches_silver",
        "gold_ap_open_items_match_silver",
        "gold_ar_open_items_match_silver",
    ]


def test_schema_check_fails_on_an_added_column(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    overwrite(
        spark,
        root,
        "silver_ar_receipts",
        lambda f: f.withColumn("extra", F.lit(1)),
    )
    assert failed(spark, root) == {"silver_schema": 1}


def test_not_empty_check_fails_on_an_empty_journal(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    overwrite(spark, root, "silver_journal_lines", lambda f: f.limit(0))
    trial = spark.read.format("delta").load(str(lake / "Tables/gold_trial_balance"))
    assert failed(spark, root) == {
        "silver_journal_not_empty": 1,
        "gold_trial_balance_matches_silver": trial.count(),
    }


def test_a_payments_table_with_no_rows_is_not_a_failure(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    overwrite(spark, root, "silver_ap_payments", lambda f: f.limit(0))
    check = "silver_journal_not_empty"
    assert one_check(spark, root, check) == CheckResult(check, 0)


def test_values_check_fails_on_a_null_amount_and_a_null_party(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_ar_receipts"
    key = first_key(spark, root, table, "receipt_id")
    overwrite(spark, root, table, on_row("receipt_id", key, "customer_id", None))
    assert failed(spark, root) == {"silver_values_present": 1}
    overwrite(spark, root, table, on_row("receipt_id", key, "receipt_date", None))
    assert failed(spark, root) == {"silver_values_present": 1}


def test_values_check_counts_a_null_debit_that_a_sum_would_skip(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_journal_lines"
    path = str(root / "Tables" / table)
    frame = spark.read.format("delta").load(path)
    lines = frame.collect()
    paying = {(r.period, r.account_id) for r in lines if r.debit_cents > 0}
    zero = min(
        r.line_id
        for r in lines
        if r.debit_cents == 0 and (r.period, r.account_id) in paying
    )
    overwrite(spark, root, table, on_row("line_id", zero, "debit_cents", None))
    assert failed(spark, root) == {"silver_values_present": 1}


@pytest.mark.parametrize("column", ["line_no", "memo"])
def test_a_null_in_a_column_outside_the_list_is_not_counted(
    spark: SparkSession, lake: Path, tmp_path: Path, column: str
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_journal_lines"
    key = first_key(spark, root, table, "line_id")
    overwrite(spark, root, table, on_row("line_id", key, column, None))
    check = "silver_values_present"
    assert one_check(spark, root, check) == CheckResult(check, 0)


def test_a_null_period_is_counted(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_journal_lines"
    key = first_key(spark, root, table, "line_id")
    overwrite(spark, root, table, on_row("line_id", key, "period", None))
    check = "silver_values_present"
    assert one_check(spark, root, check) == CheckResult(check, 1)


def test_an_overpaid_invoice_passes_every_check(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_ar_receipts"
    key = first_key(spark, root, table, "receipt_id")
    huge = on_row("receipt_id", key, "amount_cents", 10**12)
    overwrite(spark, root, table, huge)
    build_gold(spark, str(root / "Tables"))
    assert failed(spark, root) == {}


def test_a_receipt_with_another_customer_passes_every_check(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_ar_receipts"
    key = first_key(spark, root, table, "receipt_id")
    other = on_row("receipt_id", key, "customer_id", "SOMEONE-ELSE")
    overwrite(spark, root, table, other)
    assert failed(spark, root) == {}


def test_unique_check_fails_on_a_repeated_key(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_ar_receipts"
    key = first_key(spark, root, table, "receipt_id")

    def repeat(frame: DataFrame) -> DataFrame:
        extra = frame.filter(F.col("receipt_id") == key)
        zero = F.lit(0).cast("long")
        return frame.unionByName(extra.withColumn("amount_cents", zero))

    overwrite(spark, root, table, repeat)
    assert failed(spark, root) == {"silver_keys_unique": 1}


def test_negative_check_fails_on_a_negative_amount(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    path = str(root / "Tables" / "silver_journal_lines")
    frame = spark.read.format("delta").load(path)
    entry = min(r.je_id for r in frame.collect())

    def negate(lines: DataFrame) -> DataFrame:
        extra = lines.filter(F.col("je_id") == entry).limit(1)
        extra = extra.withColumn("line_id", F.lit("PLANTED"))
        extra = extra.withColumn("debit_cents", F.lit(-5).cast("long"))
        extra = extra.withColumn("credit_cents", F.lit(-5).cast("long"))
        return lines.unionByName(extra)

    overwrite(spark, root, "silver_journal_lines", negate)
    bad = failed(spark, root)
    assert bad["silver_amounts_not_negative"] == 1
    assert sorted(bad) == [
        "gold_trial_balance_matches_silver",
        "silver_amounts_not_negative",
    ]


def test_balance_check_fails_on_one_changed_debit(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_journal_lines"
    key = first_key(spark, root, table, "line_id")
    overwrite(spark, root, table, plus_one("line_id", key, "debit_cents"))
    assert failed(spark, root) == {
        "silver_entries_balanced": 1,
        "gold_trial_balance_matches_silver": 2,
    }


@pytest.mark.parametrize(
    "table, key", [("ar_receipts", "receipt_id"), ("ap_payments", "payment_id")]
)
def test_invoice_check_fails_on_a_payment_without_invoice(
    spark: SparkSession, lake: Path, tmp_path: Path, table: str, key: str
) -> None:
    root = copy_lake(lake, tmp_path)
    name = f"silver_{table}"

    def stray(frame: DataFrame) -> DataFrame:
        extra = frame.limit(1).withColumn(key, F.lit("PLANTED"))
        extra = extra.withColumn("invoice_id", F.lit("NO-SUCH-INVOICE"))
        return frame.unionByName(extra)

    overwrite(spark, root, name, stray)
    assert failed(spark, root) == {"silver_payments_have_invoice": 1}


@pytest.mark.parametrize(
    "table, key, column, check",
    [
        (
            "gold_trial_balance",
            "account_id",
            "balance_cents",
            "gold_trial_balance_matches_silver",
        ),
        (
            "gold_ap_open_items",
            "invoice_id",
            "open_cents",
            "gold_ap_open_items_match_silver",
        ),
        (
            "gold_ar_open_items",
            "invoice_id",
            "paid_cents",
            "gold_ar_open_items_match_silver",
        ),
    ],
)
def test_gold_check_fails_on_one_changed_value(
    spark: SparkSession,
    lake: Path,
    tmp_path: Path,
    table: str,
    key: str,
    column: str,
    check: str,
) -> None:
    root = copy_lake(lake, tmp_path)
    value = first_key(spark, root, table, key)
    frame = spark.read.format("delta").load(str(root / "Tables" / table))
    hit = frame.filter(F.col(key) == value).count()
    assert hit > 0
    overwrite(spark, root, table, plus_one(key, value, column))
    assert failed(spark, root) == {check: 2 * hit}


@pytest.mark.parametrize(
    "table", ["gold_trial_balance", "gold_ap_open_items", "gold_ar_open_items"]
)
def test_gold_check_counts_a_lost_row_and_a_doubled_row(
    spark: SparkSession, lake: Path, tmp_path: Path, table: str
) -> None:
    root = copy_lake(lake, tmp_path)
    check = {
        "gold_trial_balance": "gold_trial_balance_matches_silver",
        "gold_ap_open_items": "gold_ap_open_items_match_silver",
        "gold_ar_open_items": "gold_ar_open_items_match_silver",
    }[table]
    overwrite(spark, root, table, lambda f: f.unionByName(f.limit(1)))
    assert one_check(spark, root, check) == CheckResult(check, 1)
    overwrite(spark, root, table, lambda f: f.dropDuplicates().offset(1))
    assert one_check(spark, root, check) == CheckResult(check, 1)


@pytest.mark.parametrize(
    "change",
    [
        lambda f: f.withColumn("extra", F.lit(1)),
        lambda f: f.drop("amount_cents"),
        lambda f: f.withColumn("open_cents", F.col("open_cents").cast("string")),
        lambda f: f.withColumnRenamed("open_cents", "Open_cents"),
    ],
    ids=["added", "dropped", "retyped", "renamed case"],
)
def test_gold_check_fails_on_changed_columns(
    spark: SparkSession, lake: Path, tmp_path: Path, change: Change
) -> None:
    root = copy_lake(lake, tmp_path)
    overwrite(spark, root, "gold_ar_open_items", change)
    check = "gold_ar_open_items_match_silver"
    expected = CheckResult(check, None, "columns or types differ")
    assert one_check(spark, root, check) == expected


def test_a_missing_table_fails_its_checks_and_runs_the_rest(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    shutil.rmtree(root / "Tables" / "gold_ap_open_items")
    assert failed(spark, root) == {"gold_ap_open_items_match_silver": None}


def test_a_lost_data_file_does_not_pass(
    spark: SparkSession, lake: Path, tmp_path: Path
) -> None:
    root = copy_lake(lake, tmp_path)
    files = list((root / "Tables" / "silver_ar_receipts").glob("*.parquet"))
    assert files
    for path in files:
        path.unlink()
    bad = failed(spark, root)
    assert bad["silver_payments_have_invoice"] is None
    assert bad["silver_keys_unique"] is None


@pytest.mark.parametrize(
    "table",
    [f"silver_{name}" for name in sorted(SPECS)]
    + ["gold_trial_balance", "gold_ap_open_items", "gold_ar_open_items"],
)
def test_every_lost_data_file_fails_the_run(
    spark: SparkSession, lake: Path, tmp_path: Path, table: str
) -> None:
    root = copy_lake(lake, tmp_path)
    path = root / "Tables" / table
    frame = spark.read.format("delta").load(str(path))
    used = sorted(frame.inputFiles())
    assert used
    for name in used:
        data = path / name.rsplit("/", 1)[1]
        kept = data.read_bytes()
        data.unlink()
        assert any(one_check(spark, root, c).bad is None for c in CHECK_NAMES), name
        data.write_bytes(kept)
        (path / f".{data.name}.crc").unlink(missing_ok=True)
    require_clean(run_checks(spark, str(root / "Tables"), SPECS))


@pytest.mark.parametrize("value", ["true", " TRUE "])
@pytest.mark.parametrize("option", IGNORE)
def test_a_session_that_skips_files_is_refused(
    spark: SparkSession, lake: Path, option: str, value: str
) -> None:
    spark.conf.set(option, value)
    try:
        message = f"the session sets {option} to true, so rows could be skipped"
        with pytest.raises(QualityError, match=re.escape(message)):
            run_checks(spark, str(lake / "Tables"), SPECS)
    finally:
        spark.conf.unset(option)


@pytest.mark.parametrize("change", ["missing", "added"])
def test_the_table_spec_must_hold_the_five_tables(
    spark: SparkSession, lake: Path, change: str
) -> None:
    specs = dict(SPECS)
    if change == "missing":
        del specs["ap_payments"]
    else:
        specs["other"] = specs["ap_payments"]
    message = (
        "the table spec must hold exactly these tables: ap_invoices, ap_payments, "
        "ar_invoices, ar_receipts, journal_lines"
    )
    with pytest.raises(QualityError, match=re.escape(message)):
        run_checks(spark, str(lake / "Tables"), specs)


@pytest.mark.parametrize(
    "text, bad",
    [
        ("", 1),
        ("   ", 1),
        ("\t\n", 1),
        ("\xa0\u3000", 1),
        ("\u200b", 1),
        (" x ", 0),
    ],
)
def test_values_check_counts_a_blank_text(
    spark: SparkSession, lake: Path, tmp_path: Path, text: str, bad: int
) -> None:
    root = copy_lake(lake, tmp_path)
    table = "silver_journal_lines"
    key = first_key(spark, root, table, "line_id")
    overwrite(spark, root, table, on_row("line_id", key, "account_id", text))
    assert one_check(spark, root, "silver_values_present").bad == bad


def test_amounts_check_passes_over_a_table_without_amounts(
    spark: SparkSession, lake: Path
) -> None:
    specs = {"journal_lines": TableSpec("line_id", {"line_id": "string"})}
    check = Lake(spark, str(lake / "Tables"), specs)
    assert run_check("silver_amounts_not_negative", check).bad == 0


def test_require_clean_names_every_failed_check() -> None:
    results = [
        CheckResult("a", 0),
        CheckResult("b", 3),
        CheckResult("c", None, "AnalysisException"),
    ]
    message = "quality checks failed: b (3), c (AnalysisException)"
    with pytest.raises(QualityError, match=re.escape(message)):
        require_clean(results)
    with pytest.raises(QualityError, match=re.escape("no quality check ran")):
        require_clean([])


def test_the_notebook_passes_on_the_clean_fixture(
    spark: SparkSession, lake: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scope = run_notebook(NOTEBOOK, lake, spark, {"batch_id": "b1"})
    assert all(r.passed for r in scope["results"])
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in lines] == CHECK_NAMES
    assert lines[0] == "silver_schema: passed"


def test_the_notebook_fails_on_a_broken_table(
    spark: SparkSession,
    lake: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = copy_lake(lake, tmp_path)
    overwrite(spark, root, "gold_ap_open_items", lambda f: f.unionByName(f.limit(1)))
    message = "quality checks failed: gold_ap_open_items_match_silver (1)"
    with pytest.raises(QualityError, match=re.escape(message)):
        run_notebook(NOTEBOOK, root, spark, {})
    out = capsys.readouterr().out
    assert "gold_ap_open_items_match_silver: failed (1)\n" in out
