import argparse
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

from baseline import full_reload
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import Batch, split_batches
from ledgerfabric.lakehouse import (
    TableSpec,
    build_gold,
    load_spec,
    merge_silver,
    rows_to_frame,
)
from ledgerfabric.monitor import CleanParser
from ledgerfabric.pipeline import clean
from ledgerfabric.shim import get_spark

ROOT = Path(__file__).resolve().parent.parent
GOLD = ["gold_trial_balance", "gold_ar_open_items", "gold_ap_open_items"]
WORK_ERROR = "--work must be a folder that can be written"
USED_ERROR = (
    "--work is already used: its source entry must be missing or an empty folder"
)


def make_bronze(
    spark: SparkSession, tables: str, batches: list[Batch], specs: dict[str, TableSpec]
) -> None:
    for batch in batches:
        for name in specs:
            frame = rows_to_frame(spark, batch.rows[name], batch.columns[name])
            frame = frame.withColumn("_batch_id", F.lit(batch.batch_id))
            frame = frame.withColumn("_batch_seq", F.lit(batch.sequence))
            frame.write.format("delta").mode("append").save(f"{tables}/bronze_{name}")


def merge_step(
    spark: SparkSession, tables: str, specs: dict[str, TableSpec], k: int
) -> None:
    for name, spec in specs.items():
        bronze = spark.read.format("delta").load(f"{tables}/bronze_{name}")
        merge_silver(spark, tables, name, spec, bronze.filter(f"_batch_seq = {k}"), k)
    build_gold(spark, tables)


def frames_equal(
    spark: SparkSession, a: str, b: str, specs: dict[str, TableSpec]
) -> bool:
    for name, spec in specs.items():
        columns = sorted(spec.columns)
        left = spark.read.format("delta").load(f"{a}/silver_{name}").select(*columns)
        right = spark.read.format("delta").load(f"{b}/silver_{name}").select(*columns)
        if (
            left.count() == 0
            or left.exceptAll(right).count() + right.exceptAll(left).count()
        ):
            return False
    for name in GOLD:
        left = spark.read.format("delta").load(f"{a}/{name}")
        right = spark.read.format("delta").load(f"{b}/{name}")
        if (
            left.count() == 0
            or left.exceptAll(right).count() + right.exceptAll(left).count()
        ):
            return False
    return True


def run_method(
    spark: SparkSession,
    tables: str,
    batches: list[Batch],
    specs: dict[str, TableSpec],
    method: str,
) -> list[float]:
    make_bronze(spark, tables, batches, specs)
    seconds = []
    for batch in batches:
        start = time.perf_counter()
        if method == "merge":
            merge_step(spark, tables, specs, batch.sequence)
        else:
            full_reload(spark, tables, specs, batch.sequence)
        seconds.append(time.perf_counter() - start)
    return seconds


def count_rows(batches: list[Batch]) -> int:
    return sum(len(rows) for b in batches for rows in b.rows.values())


def file_count(tables: Path) -> int:
    folders = [
        p for p in tables.iterdir() if p.name.split("_")[0] in ("silver", "gold")
    ]
    return sum(1 for f in folders for _ in f.glob("*.parquet"))


def machine_line(spark: SparkSession) -> str:
    return (
        f"{platform.system()} {platform.machine()}, {os.cpu_count()} cores, "
        f"Python {platform.python_version()}, Spark {spark.version} local[2]"
    )


def can_write(folder: Path) -> bool:
    try:
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=folder):
            return True
    except (OSError, ValueError):
        return False


def ranged(low: int, high: int) -> Callable[[str], int]:
    def parse(text: str) -> int:
        try:
            value = int(text)
        except ValueError as error:
            raise argparse.ArgumentTypeError("must be a number") from error
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be from {low} to {high}")
        return value

    return parse


def main(argv: list[str]) -> int:
    parser = CleanParser()
    parser.add_argument("--months", type=ranged(1, 120), default=12)
    parser.add_argument("--seed", type=ranged(0, 1_000_000), default=42)
    parser.add_argument("--runs", type=ranged(1, 20), default=3)
    parser.add_argument("--equality-only", action="store_true")
    parser.add_argument("--work", type=Path, default=None)
    args = parser.parse_args(argv)
    if args.work is not None:
        if not can_write(args.work):
            parser.error(WORK_ERROR)
        return run_all(parser, args, args.work)
    work = Path(tempfile.mkdtemp())
    try:
        return run_all(parser, args, work)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def run_all(parser: CleanParser, args: argparse.Namespace, work: Path) -> int:
    source = work / "source"
    try:
        write_dataset(generate(Params(seed=args.seed, months=args.months)), source)
    except FileExistsError:
        parser.error(USED_ERROR)
    except OSError as error:
        reason = clean(error.strerror or error, 100)
        parser.error(f"--work cannot take the data: {reason}")
    batches, _ = split_batches(source, args.seed)
    specs = load_spec(ROOT / "config" / "tables.json")
    shared = SparkSession.getActiveSession()
    spark = get_spark(work / "warehouse")
    try:
        return compare(spark, args, work, batches, specs)
    finally:
        if shared is None:
            spark.stop()


def compare(
    spark: SparkSession,
    args: argparse.Namespace,
    work: Path,
    batches: list[Batch],
    specs: dict[str, TableSpec],
) -> int:
    spark.sparkContext.setLogLevel("ERROR")
    dirs = {m: str(work / f"check_{m}" / "Tables") for m in ("merge", "baseline")}
    for method, tables in dirs.items():
        run_method(spark, tables, batches, specs, method)
    if not frames_equal(spark, dirs["merge"], dirs["baseline"], specs):
        print("silver or gold is empty or differs between merge and full reload")
        return 1
    print(f"equality ok: {len(batches)} batches, seed {args.seed}")
    if args.equality_only:
        return 0
    results: dict[str, list[list[float]]] = {"merge": [], "baseline": []}
    files = {}
    for run in range(args.runs + 1):
        for method in results:
            tables = work / f"run_{method}_{run}" / "Tables"
            seconds = run_method(spark, str(tables), batches, specs, method)
            files[method] = file_count(tables)
            if run > 0:
                results[method].append(seconds)
    print(f"machine: {machine_line(spark)}")
    print(
        "| method | last batch s | whole sequence s | input rows per s | delta files |"
    )
    print("| --- | --- | --- | --- | --- |")
    for method, runs in results.items():
        last = statistics.median(r[-1] for r in runs)
        total = statistics.median(sum(r) for r in runs)
        rate = count_rows(batches) / total
        print(f"| {method} | {last:.2f} | {total:.2f} | {rate:.0f} | {files[method]} |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
