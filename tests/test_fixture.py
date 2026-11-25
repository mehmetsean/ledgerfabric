import csv
from pathlib import Path

TABLES = [
    "ap_invoices",
    "ap_payments",
    "ar_invoices",
    "ar_receipts",
    "bank_transactions",
    "chart_of_accounts",
    "customers",
    "journal_lines",
    "labels",
    "reconciling_items",
    "vendors",
]

JOURNAL_HEADER = [
    "line_id",
    "je_id",
    "line_no",
    "posting_date",
    "period",
    "account_id",
    "debit_cents",
    "credit_cents",
    "memo",
    "source_type",
    "source_id",
    "created_by",
    "approved_by",
]


def read_rows(folder: Path, table: str) -> list[dict[str, str]]:
    with (folder / f"{table}.csv").open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_all_tables_are_written(source_dir: Path):
    for table in TABLES:
        assert (source_dir / f"{table}.csv").is_file()


def test_journal_header(source_dir: Path):
    with (source_dir / "journal_lines.csv").open(encoding="utf-8", newline="") as f:
        assert next(csv.reader(f)) == JOURNAL_HEADER


def test_journal_balances(source_dir: Path):
    rows = read_rows(source_dir, "journal_lines")
    assert len(rows) > 0
    debits = sum(int(r["debit_cents"]) for r in rows)
    credits = sum(int(r["credit_cents"]) for r in rows)
    assert debits > 0
    assert debits == credits


def test_three_posting_months(source_dir: Path):
    rows = read_rows(source_dir, "journal_lines")
    assert {r["posting_date"][:7] for r in rows} == {"2025-01", "2025-02", "2025-03"}
