from collections.abc import Callable
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ledgerfabric.lakehouse import TableSpec, check_schema

PAID_TABLES = (("ar_receipts", "ar_invoices"), ("ap_payments", "ap_invoices"))
TABLES = ("ap_invoices", "ap_payments", "ar_invoices", "ar_receipts", "journal_lines")
NEEDED_NAMES = (
    "account_id",
    "customer_id",
    "invoice_id",
    "je_id",
    "period",
    "vendor_id",
)
SKIP_OPTIONS = (
    "spark.sql.files.ignoreMissingFiles",
    "spark.sql.files.ignoreCorruptFiles",
)


class QualityError(Exception):
    pass


class ColumnsDiffer(Exception):
    pass


@dataclass(frozen=True)
class CheckResult:
    name: str
    bad: int | None
    error: str = ""

    @property
    def passed(self) -> bool:
        return self.bad == 0

    def line(self) -> str:
        if self.passed:
            return f"{self.name}: passed"
        return f"{self.name}: failed ({self.error or self.bad})"


@dataclass(frozen=True)
class Lake:
    spark: SparkSession
    tables: str
    specs: dict[str, TableSpec]

    def read(self, name: str) -> DataFrame:
        return self.spark.read.format("delta").load(f"{self.tables}/{name}")

    def silver(self, name: str) -> DataFrame:
        return self.read(f"silver_{name}")


def silver_schema(lake: Lake) -> int:
    return sum(
        len(check_schema(lake.silver(name), spec.columns))
        for name, spec in lake.specs.items()
    )


def silver_journal_not_empty(lake: Lake) -> int:
    return int(lake.silver("journal_lines").limit(1).count() == 0)


def silver_values_present(lake: Lake) -> int:
    total = 0
    for name, spec in lake.specs.items():
        needed = [
            column
            for column, kind in spec.columns.items()
            if column == spec.key
            or column in NEEDED_NAMES
            or kind in ("date", "bigint")
        ]
        empty = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in needed])
        total += lake.silver(name).filter(empty).count()
    return total


def silver_keys_unique(lake: Lake) -> int:
    return sum(
        lake.silver(name).groupBy(spec.key).count().filter("count > 1").count()
        for name, spec in lake.specs.items()
    )


def silver_amounts_not_negative(lake: Lake) -> int:
    total = 0
    for name, spec in lake.specs.items():
        amounts = [c for c, kind in spec.columns.items() if kind == "bigint"]
        if amounts:
            below = reduce(lambda a, b: a | b, [F.col(c) < 0 for c in amounts])
            total += lake.silver(name).filter(below).count()
    return total


def silver_entries_balanced(lake: Lake) -> int:
    sums = (
        lake.silver("journal_lines")
        .groupBy("je_id")
        .agg(F.sum("debit_cents").alias("d"), F.sum("credit_cents").alias("c"))
    )
    return sums.filter(~F.col("d").eqNullSafe(F.col("c"))).count()


def silver_payments_have_invoice(lake: Lake) -> int:
    return sum(
        lake.silver(paid).join(lake.silver(invoices), "invoice_id", "left_anti").count()
        for paid, invoices in PAID_TABLES
    )


def differences(expected: DataFrame, actual: DataFrame) -> int:
    if sorted(expected.dtypes) != sorted(actual.dtypes):
        raise ColumnsDiffer
    found = actual.select(*expected.columns)
    return expected.exceptAll(found).count() + found.exceptAll(expected).count()


def trial_balance(lake: Lake) -> int:
    expected = (
        lake.silver("journal_lines")
        .groupBy("period", "account_id")
        .agg(
            F.sum("debit_cents").alias("debit_cents"),
            F.sum("credit_cents").alias("credit_cents"),
        )
        .withColumn("balance_cents", F.col("debit_cents") - F.col("credit_cents"))
    )
    return differences(expected, lake.read("gold_trial_balance"))


def open_items(lake: Lake, side: str, paid_table: str, party: str) -> int:
    paid = (
        lake.silver(paid_table)
        .groupBy("invoice_id")
        .agg(F.sum("amount_cents").alias("paid"))
    )
    zero = F.coalesce(F.col("paid"), F.lit(0))
    expected = (
        lake.silver(f"{side}_invoices")
        .join(paid, "invoice_id", "left")
        .select(
            "invoice_id",
            party,
            "invoice_date",
            "due_date",
            "amount_cents",
            zero.alias("paid_cents"),
            (F.col("amount_cents") - zero).alias("open_cents"),
        )
        .filter("open_cents > 0")
    )
    return differences(expected, lake.read(f"gold_{side}_open_items"))


def ap_open_items(lake: Lake) -> int:
    return open_items(lake, "ap", "ap_payments", "vendor_id")


def ar_open_items(lake: Lake) -> int:
    return open_items(lake, "ar", "ar_receipts", "customer_id")


CHECKS: dict[str, Callable[[Lake], int]] = {
    "silver_schema": silver_schema,
    "silver_journal_not_empty": silver_journal_not_empty,
    "silver_values_present": silver_values_present,
    "silver_keys_unique": silver_keys_unique,
    "silver_amounts_not_negative": silver_amounts_not_negative,
    "silver_entries_balanced": silver_entries_balanced,
    "silver_payments_have_invoice": silver_payments_have_invoice,
    "gold_trial_balance_matches_silver": trial_balance,
    "gold_ap_open_items_match_silver": ap_open_items,
    "gold_ar_open_items_match_silver": ar_open_items,
}
CHECK_NAMES = list(CHECKS)


def run_check(name: str, lake: Lake) -> CheckResult:
    try:
        return CheckResult(name, CHECKS[name](lake))
    except ColumnsDiffer:
        return CheckResult(name, None, "columns or types differ")
    except Exception as error:
        return CheckResult(name, None, type(error).__name__)


def run_checks(
    spark: SparkSession, tables: str, specs: dict[str, TableSpec]
) -> list[CheckResult]:
    for option in SKIP_OPTIONS:
        if str(spark.conf.get(option, "false")).lower() == "true":
            raise QualityError(
                f"the session sets {option} to true, so rows could be skipped"
            )
    if sorted(specs) != list(TABLES):
        raise QualityError(
            "the table spec must hold exactly these tables: " + ", ".join(TABLES)
        )
    lake = Lake(spark, tables, specs)
    return [run_check(name, lake) for name in CHECK_NAMES]


def require_clean(results: list[CheckResult]) -> None:
    if not results:
        raise QualityError("no quality check ran")
    bad = [f"{r.name} ({r.error or r.bad})" for r in results if not r.passed]
    if bad:
        raise QualityError("quality checks failed: " + ", ".join(bad))
