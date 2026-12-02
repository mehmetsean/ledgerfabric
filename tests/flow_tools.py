import hashlib
from pathlib import Path

from pyspark.sql import SparkSession

from ledgerfabric.batches import Batch
from ledgerfabric.lakehouse import (
    MergeCounts,
    TableSpec,
    load_spec,
    merge_silver,
    rows_to_frame,
)

ROOT = Path(__file__).resolve().parent.parent
SPECS = load_spec(ROOT / "config" / "tables.json")
GOLD = ["gold_trial_balance", "gold_ar_open_items", "gold_ap_open_items"]


def load_batch(
    spark: SparkSession, tables: str, batch: Batch, specs: dict[str, TableSpec]
) -> dict[str, MergeCounts]:
    counts = {}
    for name, spec in specs.items():
        frame = rows_to_frame(spark, batch.rows[name], batch.columns[name])
        counts[name] = merge_silver(spark, tables, name, spec, frame, batch.sequence)
    return counts


def snapshot(spark: SparkSession, tables: str) -> dict[str, list[tuple[object, ...]]]:
    result = {}
    for name, spec in SPECS.items():
        frame = spark.read.format("delta").load(f"{tables}/silver_{name}")
        result[name] = sorted(tuple(r) for r in frame.select(*spec.columns).collect())
    for name in GOLD:
        frame = spark.read.format("delta").load(f"{tables}/{name}")
        result[name] = sorted(tuple(r) for r in frame.collect())
    return result


def row_digest(spec: TableSpec, cells: dict[str, str]) -> str:
    text = ""
    for name in spec.columns:
        if name in cells:
            text += f"{len(cells[name])}:{cells[name]}"
        else:
            text += "-"
    return hashlib.sha256(text.encode()).hexdigest()
