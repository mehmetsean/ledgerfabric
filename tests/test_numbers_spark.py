import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from reproduce_readme import KEYS_AND_DATES, MONTHS, SEED, data_numbers
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import split_batches, write_batch_files
from ledgerfabric.shim import run_notebook

ROOT = Path(__file__).resolve().parent.parent


def test_spark_results_match_the_readme_numbers(
    spark: SparkSession, tmp_path: Path
) -> None:
    source = tmp_path / "source"
    write_dataset(generate(Params(seed=SEED, months=MONTHS)), source)
    data = data_numbers(source, SEED)
    batches, _ = split_batches(source, SEED)
    root = tmp_path / "lake"
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        for name in ("nb_bronze_load", "nb_silver_merge"):
            folder = ROOT / "workspace" / f"{name}.Notebook"
            run_notebook(folder, root, spark, {"batch_id": batch.batch_id})
    gold = ROOT / "workspace" / "nb_gold_build.Notebook"
    run_notebook(gold, root, spark, {"batch_id": batches[-1].batch_id})

    def read(name: str) -> DataFrame:
        return spark.read.format("delta").load(str(root / "Tables" / name))

    loaded = set()
    for name in KEYS_AND_DATES:
        found = read(f"bronze_{name}").select("_batch_id").distinct().collect()
        loaded |= {row["_batch_id"] for row in found}
    assert len(loaded) == data.months
    bronze = sum(read(f"bronze_{name}").count() for name in KEYS_AND_DATES)
    silver = sum(read(f"silver_{name}").count() for name in KEYS_AND_DATES)
    assert bronze == data.bronze_rows
    assert silver == data.silver_rows
    assert read("gold_trial_balance").count() == data.trial_rows
    assert read("gold_ar_open_items").count() == data.ar_open
    assert read("gold_ap_open_items").count() == data.ap_open
    periods = (
        read("gold_trial_balance")
        .groupBy("period")
        .agg(F.sum("debit_cents").alias("d"), F.sum("credit_cents").alias("c"))
        .collect()
    )
    assert len(periods) == data.periods
    assert sum(row["d"] == row["c"] for row in periods) == data.balanced
    assert sum(row["d"] for row in periods) == data.debits
    assert sum(row["c"] for row in periods) == data.credits
