import csv
import hashlib
import shutil
from collections import defaultdict
from pathlib import Path

import pytest
from baseline import full_reload
from pyspark.sql import SparkSession
from run import frames_equal

from flow_tools import ROOT, SPECS
from ledgerfabric.batches import (
    AMEND_SUFFIX,
    Batch,
    split_batches,
    write_batch_files,
)
from ledgerfabric.lakehouse import rows_to_frame
from ledgerfabric.shim import run_notebook

WORKSPACE = ROOT / "workspace"
COUNTS = {
    "journal_lines": 304,
    "ar_invoices": 30,
    "ar_receipts": 14,
    "ap_invoices": 53,
    "ap_payments": 28,
}


def read(source: Path, table: str) -> list[dict[str, str]]:
    with (source / f"{table}.csv").open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


@pytest.fixture(scope="module")
def split(source_dir: Path) -> tuple[list[Batch], dict]:
    return split_batches(source_dir, seed=42)


@pytest.fixture(scope="module")
def lake(
    spark: SparkSession,
    split: tuple[list[Batch], dict],
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    root = tmp_path_factory.mktemp("lake")
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    for batch in split[0]:
        write_batch_files(batch, root / "Files" / "batches")
        params = {"batch_id": batch.batch_id}
        for name in ("nb_bronze_load", "nb_silver_merge", "nb_gold_build"):
            run_notebook(WORKSPACE / f"{name}.Notebook", root, spark, params)
    return root


def table(spark: SparkSession, lake: Path, name: str) -> list[dict]:
    frame = spark.read.format("delta").load(str(lake / "Tables" / name))
    return [r.asDict() for r in frame.collect()]


def test_golden_row_counts(spark: SparkSession, lake: Path, source_dir: Path):
    for name, expected in COUNTS.items():
        in_csv = read(source_dir, name)
        assert len(in_csv) == expected
        assert len(table(spark, lake, f"silver_{name}")) == expected


def test_bronze_holds_the_planted_rows(
    spark: SparkSession, lake: Path, split: tuple[list[Batch], dict]
):
    planted = len(split[1]["replays"]) + len(split[1]["amendments"])
    assert planted > 0
    total = sum(len(table(spark, lake, f"bronze_{name}")) for name in COUNTS)
    assert total == sum(COUNTS.values()) + planted


def test_amendments_win(
    spark: SparkSession, lake: Path, split: tuple[list[Batch], dict]
):
    silver = {r["line_id"]: r for r in table(spark, lake, "silver_journal_lines")}
    amendments = split[1]["amendments"]
    assert len(amendments) > 0
    for plant in amendments:
        row = silver[plant["key"]]
        assert row["memo"] == plant["new"]
        assert row["memo"].endswith(AMEND_SUFFIX)
        assert row["_batch_seq"] == plant["batch"]


def test_trial_balance_matches_csv(spark: SparkSession, lake: Path, source_dir: Path):
    expected: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0])
    for row in read(source_dir, "journal_lines"):
        key = (row["period"], row["account_id"])
        expected[key][0] += int(row["debit_cents"])
        expected[key][1] += int(row["credit_cents"])
    gold = {
        (r["period"], r["account_id"]): [r["debit_cents"], r["credit_cents"]]
        for r in table(spark, lake, "gold_trial_balance")
    }
    assert len(gold) > 0
    assert gold == dict(expected)


def test_debits_equal_credits_per_period(spark: SparkSession, lake: Path):
    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for r in table(spark, lake, "gold_trial_balance"):
        totals[r["period"]][0] += r["debit_cents"]
        totals[r["period"]][1] += r["credit_cents"]
    assert len(totals) == 3
    assert all(debit == credit and debit > 0 for debit, credit in totals.values())


@pytest.mark.parametrize(
    "gold, invoices, paid, party",
    [
        ("gold_ar_open_items", "ar_invoices", "ar_receipts", "customer_id"),
        ("gold_ap_open_items", "ap_invoices", "ap_payments", "vendor_id"),
    ],
)
def test_open_items_match_csv(
    spark: SparkSession, lake: Path, source_dir: Path, gold, invoices, paid, party
):
    totals: dict[str, int] = defaultdict(int)
    for row in read(source_dir, paid):
        totals[row["invoice_id"]] += int(row["amount_cents"])
    expected = {}
    for row in read(source_dir, invoices):
        open_cents = int(row["amount_cents"]) - totals[row["invoice_id"]]
        if open_cents > 0:
            expected[row["invoice_id"]] = (row[party], open_cents)
    actual = {
        r["invoice_id"]: (r[party], r["open_cents"]) for r in table(spark, lake, gold)
    }
    assert len(actual) > 0
    assert actual == expected


def test_merge_equals_full_reload(spark: SparkSession, lake: Path, tmp_path: Path):
    other = tmp_path / "Tables"
    skip = shutil.ignore_patterns("silver_*", "gold_*")
    shutil.copytree(lake / "Tables", other, ignore=skip)
    last = max(r["_batch_seq"] for r in table(spark, lake, "bronze_journal_lines"))
    full_reload(spark, str(other), SPECS, last)
    assert frames_equal(spark, str(lake / "Tables"), str(other), SPECS)


def test_frames_equal_detects_a_difference(
    spark: SparkSession, lake: Path, tmp_path: Path
):
    other = tmp_path / "Tables"
    shutil.copytree(lake / "Tables", other)
    path = f"{other}/silver_ar_receipts"
    first = min(r["receipt_id"] for r in table(spark, lake, "silver_ar_receipts"))
    spark.sql(f"DELETE FROM delta.`{path}` WHERE receipt_id = '{first}'")
    assert not frames_equal(spark, str(lake / "Tables"), str(other), SPECS)


def test_baseline_breaks_ties_like_the_merge(
    spark: SparkSession, lake: Path, tmp_path: Path
):
    other = tmp_path / "Tables"
    skip = shutil.ignore_patterns("silver_*", "gold_*")
    shutil.copytree(lake / "Tables", other, ignore=skip)
    bronze = f"{other}/bronze_ar_receipts"
    last = max(r["_batch_seq"] for r in table(spark, lake, "bronze_ar_receipts"))
    columns = list(SPECS["ar_receipts"].columns) + ["_batch_id", "_batch_seq"]
    rows = []
    for amount in ("111", "222"):
        row = {"receipt_id": "R-TIE", "amount_cents": amount, "_batch_id": "x"}
        rows.append({**row, "_batch_seq": str(last + 1)})
    frame = rows_to_frame(spark, rows, columns)
    frame = frame.withColumn("_batch_seq", frame["_batch_seq"].cast("int"))
    frame.write.format("delta").mode("append").save(bronze)
    full_reload(spark, str(other), SPECS, last + 1)
    tied = spark.read.format("delta").load(f"{other}/silver_ar_receipts")
    amounts = [r["amount_cents"] for r in tied.filter("receipt_id = 'R-TIE'").collect()]

    def digest(amount: int) -> str:
        names = SPECS["ar_receipts"].columns
        cells = {"receipt_id": "R-TIE", "amount_cents": str(amount)}
        text = "\x1f".join(cells.get(name, "\x00") for name in names)
        return hashlib.sha256(text.encode()).hexdigest()

    winner = max([111, 222], key=digest)
    assert amounts == [winner]
