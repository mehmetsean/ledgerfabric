import argparse
import os
import shutil
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from run import WORK_ERROR, can_write, frames_equal, machine_line
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import Batch, split_batches, write_batch_files
from ledgerfabric.lakehouse import load_spec
from ledgerfabric.local import make_procedure_runner, make_runner
from ledgerfabric.monitor import CleanParser, show
from ledgerfabric.pipeline import PipelineRun, run_local
from ledgerfabric.shim import get_spark, run_notebook
from ledgerfabric.twin import twin_from_lake

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
PIPELINE = WORKSPACE / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
TWIN = ROOT / "warehouse_twin"
SPEC = ROOT / "config" / "tables.json"
BEFORE = ["nb_bronze_load", "nb_silver_merge", "nb_gold_build"]
AFTER = ["nb_quality"]
WAYS = ["pipeline", "direct"]
EMPTY_CALLS = 100


class RunFailed(Exception):
    pass


def prepare(root: Path) -> Path:
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(SPEC, root / "Files" / "schema")
    return root


def run_pipeline(spark: SparkSession, root: Path, batches: list[Batch]) -> list[float]:
    runner = make_runner(WORKSPACE, root, spark)
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    seconds = []
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        params = {"batch_id": batch.batch_id}
        start = time.perf_counter()
        done = run_local(PIPELINE, params, runner, run_procedure=procedure)
        seconds.append(time.perf_counter() - start)
        if done.failed:
            raise RunFailed(f"the pipeline run of {batch.batch_id} failed")
    return seconds


def run_direct(spark: SparkSession, root: Path, batches: list[Batch]) -> list[float]:
    seconds = []
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        params: dict[str, Any] = {"batch_id": batch.batch_id}
        start = time.perf_counter()
        for name in BEFORE:
            run_notebook(WORKSPACE / f"{name}.Notebook", root, spark, params)
        twin_from_lake(spark, root, TWIN)
        for name in AFTER:
            run_notebook(WORKSPACE / f"{name}.Notebook", root, spark, params)
        seconds.append(time.perf_counter() - start)
    return seconds


def empty_run() -> PipelineRun:
    return run_local(
        PIPELINE,
        {},
        lambda notebook, params: 0,
        run_procedure=lambda name: (0, ""),
    )


def interpreter_ms(calls: int = EMPTY_CALLS) -> float:
    seconds = []
    for _ in range(calls):
        start = time.perf_counter()
        done = empty_run()
        seconds.append(time.perf_counter() - start)
        if done.failed:
            raise RunFailed("the pipeline run with empty steps failed")
    return statistics.median(seconds) * 1000


def measure(
    spark: SparkSession, work: Path, batches: list[Batch], runs: int
) -> dict[str, list[list[float]]]:
    steps = {"pipeline": run_pipeline, "direct": run_direct}
    results: dict[str, list[list[float]]] = {way: [] for way in WAYS}
    specs = load_spec(SPEC)
    for number in range(runs + 1):
        order = WAYS if number % 2 == 0 else WAYS[::-1]
        roots = {}
        for way in order:
            roots[way] = prepare(work / f"{way}_{number}")
            seconds = steps[way](spark, roots[way], batches)
            if number > 0:
                results[way].append(seconds)
        left, right = (str(roots[way] / "Tables") for way in WAYS)
        if not frames_equal(spark, left, right, specs):
            raise RunFailed(
                "silver or gold is empty or differs between pipeline and direct calls"
            )
    return results


def table_lines(results: dict[str, list[list[float]]]) -> list[str]:
    lines = ["| way | last batch s | whole sequence s |", "| --- | --- | --- |"]
    for way, runs in results.items():
        last = statistics.median(run[-1] for run in runs)
        total = statistics.median(sum(run) for run in runs)
        lines.append(f"| {way} | {last:.2f} | {total:.2f} |")
    return lines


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
    parser = CleanParser(description="Time the pipeline against direct notebook calls")
    parser.add_argument("--months", type=ranged(1, 24), default=3)
    parser.add_argument("--seed", type=ranged(0, 1_000_000), default=42)
    parser.add_argument("--runs", type=ranged(1, 20), default=3)
    parser.add_argument("--work", type=Path, default=None)
    args = parser.parse_args(argv)
    if args.work is not None:
        if not os.path.isdir(args.work):
            parser.error("--work must be a folder that exists")
        if not can_write(args.work):
            parser.error(WORK_ERROR)
    with tempfile.TemporaryDirectory(dir=args.work) as folder:
        work = Path(folder)
        source = work / "source"
        write_dataset(generate(Params(seed=args.seed, months=args.months)), source)
        batches, _ = split_batches(source, args.seed)
        start = os.getloadavg()
        spark = get_spark(work / "warehouse")
        try:
            spark.sparkContext.setLogLevel("ERROR")
            results = measure(spark, work, batches, args.runs)
            empty = interpreter_ms()
            end = os.getloadavg()
            machine = machine_line(spark)
        except RunFailed as error:
            print(f"error: {error}", file=sys.stderr)
            return 1
        finally:
            spark.stop()
        show(
            [
                f"machine: {machine}",
                f"months {args.months}, batches {len(batches)}, seed {args.seed}, "
                f"timed runs {args.runs}",
                "load start " + " ".join(f"{v:.2f}" for v in start),
                "load end " + " ".join(f"{v:.2f}" for v in end),
                *table_lines(results),
                f"interpreter alone, empty steps: {empty:.2f} ms per run "
                f"(median of {EMPTY_CALLS})",
            ]
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
