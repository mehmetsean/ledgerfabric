import csv
import io
import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ledgerfabric.batches import pick_batch
from ledgerfabric.items import no_duplicates
from ledgerfabric.pipeline import clean
from ledgerfabric.session import refuse_lax_casts, refuse_skipping

ROW_HASH = "_row_hash"
BATCH_SEQ = "_batch_seq"
BATCH_NAME = "_batch_id"
NULL_MARK = "-"
OTHER_VALUES = (
    "Spark reads other values than the file holds, check quotes and line ends"
)
EDGE_SPACE = "(?U)^\\s|\\s\\z"
DATE_FORM = "^[0-9]{4}-[0-9]{2}-[0-9]{2}\\z"

Values = tuple[str | None, ...]


class SpecError(Exception):
    pass


class SchemaDriftError(Exception):
    pass


class BatchFileError(Exception):
    pass


class BadValueError(Exception):
    pass


class BatchOrderError(Exception):
    pass


@dataclass(frozen=True)
class TableSpec:
    key: str
    columns: dict[str, str]


@dataclass(frozen=True)
class Drift:
    kind: str
    column: str
    detail: str


@dataclass(frozen=True)
class MergeCounts:
    incoming: int
    inserted: int
    updated: int
    unchanged: int


def load_spec(path: Path) -> dict[str, TableSpec]:
    try:
        text = path.read_text(encoding="utf-8-sig")
        raw = json.loads(text, object_pairs_hook=no_duplicates)
    except OSError as error:
        raise SpecError(f"cannot read spec: {error.strerror}") from error
    except UnicodeDecodeError as error:
        raise SpecError(f"spec is not valid UTF-8: {error}") from error
    except RecursionError as error:
        raise SpecError("spec is not valid JSON: nested too deep") from error
    except ValueError as error:
        raise SpecError(f"spec is not valid JSON: {error}") from error
    if not isinstance(raw, dict) or not raw:
        raise SpecError("spec must be an object with at least one table")
    return {name: parse_table(name, body) for name, body in raw.items()}


def parse_table(name: str, body: Any) -> TableSpec:
    if not isinstance(body, dict):
        raise SpecError(f"table {name} must be an object")
    key = body.get("key")
    columns = body.get("columns")
    if not isinstance(key, str):
        raise SpecError(f"table {name} needs a string key")
    if not isinstance(columns, dict) or not columns:
        raise SpecError(f"table {name} needs a columns object")
    if not all(isinstance(t, str) for t in columns.values()):
        raise SpecError(f"table {name} has a column type that is not a string")
    if key not in columns:
        raise SpecError(f"table {name} key {key} is not a column")
    return TableSpec(key, dict(columns))


def diff_schema(actual: dict[str, str], expected: dict[str, str]) -> list[Drift]:
    drift = []
    for column in sorted(actual.keys() - expected.keys()):
        drift.append(Drift("added", column, actual[column]))
    for column in sorted(expected.keys() - actual.keys()):
        drift.append(Drift("dropped", column, expected[column]))
    for column in sorted(actual.keys() & expected.keys()):
        if actual[column] != expected[column]:
            drift.append(
                Drift("retyped", column, f"{expected[column]} to {actual[column]}")
            )
    return drift


def check_schema(frame: DataFrame, expected: dict[str, str]) -> list[Drift]:
    actual = {n: t for n, t in frame.dtypes if not n.startswith("_")}
    return diff_schema(actual, expected)


def rows_to_frame(
    spark: SparkSession, rows: list[dict[str, str]], columns: list[str]
) -> DataFrame:
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    return spark.createDataFrame(
        [tuple(r.get(c) for c in columns) for r in rows], schema
    )


def csv_frame(spark: SparkSession, source: str) -> DataFrame:
    reader = spark.read.option("header", True).option("inferSchema", False)
    reader = reader.option("quote", '"').option("escape", '"')
    reader = reader.option("multiLine", True).option("mode", "FAILFAST")
    return reader.csv(source)


def refuse_older(
    spark: SparkSession, paths: list[str], batch_id: str, sequence: int
) -> None:
    newest: int | None = None
    names: set[str] = set()
    for path in paths:
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        frame = spark.read.format("delta").load(path)
        top = frame.agg(F.max(BATCH_SEQ)).collect()[0][0]
        if top is None or (newest is not None and top < newest):
            continue
        if newest is None or top > newest:
            newest, names = top, set()
        if BATCH_NAME in frame.columns:
            stored = frame.filter(F.col(BATCH_SEQ) == top).select(BATCH_NAME)
            names |= {row[0] for row in stored.distinct().collect()}
    if newest is not None and sequence < newest:
        raise BatchOrderError(
            f"batch {clean(batch_id, 80)} has sequence {sequence}, below the"
            f" newest loaded sequence {newest}; load batches in order"
        )
    others = sorted(names - {batch_id})
    if sequence == newest and others:
        raise BatchOrderError(
            f"batch {clean(batch_id, 80)} has sequence {sequence}, the same as"
            f" the loaded batch {clean(others[0], 80)}; give it a new sequence"
        )


def write_bronze(frame: DataFrame, path: str, batch_id: str) -> None:
    pick_batch(batch_id)
    writer = frame.write.format("delta").mode("overwrite")
    writer = writer.option("replaceWhere", f"_batch_id = '{batch_id}'")
    writer.save(path)


def check_header(header: list[str], columns: list[str]) -> None:
    if len(set(header)) != len(header):
        raise BatchFileError("the header names a column twice")
    missing = ", ".join(sorted(set(columns) - set(header)))
    unexpected = ", ".join(sorted(set(header) - set(columns)))
    if missing or unexpected:
        raise BatchFileError(
            "columns differ from the table spec, "
            f"missing: {clean(missing or 'none')}, "
            f"unexpected: {clean(unexpected or 'none')}"
        )


def bad_key(value: str) -> bool:
    return not value or value.strip() != value


def key_message(key: str) -> str:
    return f"the key {key} is empty or has white space at an end"


def parse_csv(
    raw: bytes, columns: list[str], key: str
) -> tuple[list[str], list[Values]]:
    try:
        text = raw.decode("utf-8-sig")
        reader = csv.reader(io.StringIO(text, newline=""), strict=True)
        header = next(reader, [])
        check_header(header, columns)
        rows = []
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise BatchFileError(
                    f"line {reader.line_num} has {len(row)} fields, "
                    f"the header has {len(header)}"
                )
            if bad_key(row[header.index(key)]):
                raise BatchFileError(f"line {reader.line_num}: {key_message(key)}")
            rows.append(tuple(value or None for value in row))
    except UnicodeDecodeError as error:
        raise BatchFileError(f"is not valid UTF-8: {error}") from error
    except csv.Error as error:
        raise BatchFileError(f"is not valid csv: {error}") from error
    return header, rows


def read_batch_file(
    spark: SparkSession, source: str, columns: list[str], key: str
) -> DataFrame:
    label = clean("/".join(source.split("/")[-2:]))
    found = spark.read.format("binaryFile").load(source).select("content").collect()
    if len(found) != 1:
        raise BatchFileError(f"{label}: is not one file with content")
    try:
        header, rows = parse_csv(bytes(found[0][0]), columns, key)
    except BatchFileError as error:
        raise BatchFileError(f"{label}: {error}") from error
    frame = csv_frame(spark, source)
    same = frame.columns == header
    if not same or Counter(map(tuple, frame.collect())) != Counter(rows):
        raise BatchFileError(f"{label}: {OTHER_VALUES}")
    return frame


def refuse_bad_values(frame: DataFrame, spec: TableSpec, name: str) -> None:
    key = F.col(spec.key).cast("string")
    bad = key.isNull() | (key == "") | key.rlike(EDGE_SPACE)
    checks = {key_message(spec.key): bad}
    for column, dtype in spec.columns.items():
        if dtype == "date":
            text = F.col(column).cast("string")
            bad = text.isNotNull() & ~text.rlike(DATE_FORM)
            checks[f"the date {column} is not in the form YYYY-MM-DD"] = bad
    found = frame.agg(*[F.count(F.when(c, 1)) for c in checks.values()]).collect()
    for message, count in zip(checks, found[0], strict=True):
        if count:
            raise BadValueError(f"{name}: {count} rows: {message}")


def cast_strings(frame: DataFrame, spec: TableSpec) -> DataFrame:
    refuse_lax_casts(frame.sparkSession)
    for name, dtype in frame.dtypes:
        wanted = spec.columns.get(name)
        if dtype == "string" and wanted and wanted != "string":
            frame = frame.withColumn(name, F.col(name).cast(wanted))
    return frame


def field(column: str) -> Column:
    text = F.col(column).cast("string")
    sized = F.concat(F.length(text).cast("string"), F.lit(":"), text)
    return F.coalesce(sized, F.lit(NULL_MARK))


def add_hash(frame: DataFrame, spec: TableSpec) -> DataFrame:
    parts = [field(c) for c in spec.columns]
    return frame.withColumn(ROW_HASH, F.sha2(F.concat(*parts), 256))


def one_per_key(frame: DataFrame, key: str) -> DataFrame:
    order = Window.partitionBy(key).orderBy(F.col(ROW_HASH).desc())
    ranked = frame.withColumn("_rank", F.row_number().over(order))
    return ranked.filter("_rank = 1").drop("_rank")


def merge_silver(
    spark: SparkSession,
    tables: str,
    name: str,
    spec: TableSpec,
    batch: DataFrame,
    sequence: int,
) -> MergeCounts:
    refuse_skipping(spark)
    refuse_lax_casts(spark)
    typed = cast_strings(batch, spec)
    drift = check_schema(typed, spec.columns)
    if drift:
        raise SchemaDriftError(f"{name}: {drift}")
    refuse_bad_values(batch, spec, name)
    frame = add_hash(typed.select(*spec.columns), spec)
    frame = one_per_key(frame, spec.key).withColumn(BATCH_SEQ, F.lit(sequence))
    incoming = frame.count()
    path = f"{tables}/silver_{name}"
    if not DeltaTable.isDeltaTable(spark, path):
        frame.write.format("delta").save(path)
        return MergeCounts(incoming, incoming, 0, 0)
    target = DeltaTable.forPath(spark, path)
    before = target.history(1).collect()[0]["version"]
    newer = f"n.{BATCH_SEQ} > t.{BATCH_SEQ}"
    changed = f"{newer} AND n.{ROW_HASH} <> t.{ROW_HASH}"
    (
        target.alias("t")
        .merge(frame.alias("n"), f"t.{spec.key} = n.{spec.key}")
        .whenMatchedUpdateAll(condition=changed)
        .whenMatchedUpdate(condition=newer, set={BATCH_SEQ: f"n.{BATCH_SEQ}"})
        .whenNotMatchedInsertAll()
        .execute()
    )
    last = target.history(1).collect()[0]
    if last["version"] == before:
        return MergeCounts(incoming, 0, 0, incoming)
    metrics = last["operationMetrics"]
    inserted = int(metrics["numTargetRowsInserted"])
    updated = int(metrics["numTargetRowsUpdated"])
    return MergeCounts(incoming, inserted, updated, incoming - inserted - updated)


def save_gold(frame: DataFrame, tables: str, name: str) -> int:
    frame.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(f"{tables}/{name}")
    return frame.count()


def build_gold(spark: SparkSession, tables: str) -> dict[str, int]:
    refuse_skipping(spark)
    refuse_lax_casts(spark)

    def silver(name: str) -> DataFrame:
        return spark.read.format("delta").load(f"{tables}/silver_{name}")

    sums = [
        F.sum("debit_cents").alias("debit_cents"),
        F.sum("credit_cents").alias("credit_cents"),
    ]
    trial = silver("journal_lines").groupBy("period", "account_id").agg(*sums)
    trial = trial.withColumn(
        "balance_cents", F.col("debit_cents") - F.col("credit_cents")
    )
    counts = {"gold_trial_balance": save_gold(trial, tables, "gold_trial_balance")}
    ar = open_items(silver("ar_invoices"), silver("ar_receipts"), "customer_id")
    counts["gold_ar_open_items"] = save_gold(ar, tables, "gold_ar_open_items")
    ap = open_items(silver("ap_invoices"), silver("ap_payments"), "vendor_id")
    counts["gold_ap_open_items"] = save_gold(ap, tables, "gold_ap_open_items")
    return counts


def open_items(invoices: DataFrame, paid: DataFrame, party: str) -> DataFrame:
    totals = paid.groupBy("invoice_id").agg(F.sum("amount_cents").alias("paid_cents"))
    joined = invoices.join(totals, "invoice_id", "left")
    joined = joined.withColumn("paid_cents", F.coalesce("paid_cents", F.lit(0)))
    joined = joined.withColumn(
        "open_cents", F.col("amount_cents") - F.col("paid_cents")
    )
    keep = ["invoice_id", party, "invoice_date", "due_date"]
    keep += ["amount_cents", "paid_cents", "open_cents"]
    return joined.filter("open_cents > 0").select(*keep)
