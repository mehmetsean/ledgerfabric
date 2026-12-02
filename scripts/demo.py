import argparse
import json
import os
import shutil
import sys
import tempfile
import unicodedata
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import SparkSession
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import Batch, split_batches, write_batch_files
from ledgerfabric.items import no_duplicates
from ledgerfabric.local import make_procedure_runner, make_runner
from ledgerfabric.monitor import (
    CleanParser,
    MonitorError,
    check_new_file,
    show,
    write_runs,
)
from ledgerfabric.pipeline import PipelineRun, clean, run_local
from ledgerfabric.report import TABLE_ROWS, TableView, render_page
from ledgerfabric.shim import get_spark

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
PIPELINE = WORKSPACE / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
GOLD = ["gold_trial_balance", "gold_ar_open_items", "gold_ap_open_items"]
MISSING_BATCH = "batch_999_2099-12"


def gold_view(spark: SparkSession, root: Path, name: str) -> TableView:
    frame = spark.read.format("delta").load(str(root / "Tables" / name))
    columns = frame.columns
    rows = sorted([str(v) for v in row] for row in frame.collect())
    return TableView(name, columns, rows[:TABLE_ROWS], len(rows))


def run_all(
    months: int, seed: int, fail: bool, work: Path
) -> tuple[list[tuple[str, PipelineRun]], list[TableView]]:
    source = work / "source"
    source.mkdir()
    write_dataset(generate(Params(seed=seed, months=months)), source)
    batches, _ = split_batches(source, seed)
    root = work / "lake"
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    shared = SparkSession.getActiveSession()
    spark = get_spark(work / "warehouse")
    try:
        return run_batches(spark, root, batches, fail)
    finally:
        if shared is None:
            spark.stop()


def run_batches(
    spark: SparkSession, root: Path, batches: list[Batch], fail: bool
) -> tuple[list[tuple[str, PipelineRun]], list[TableView]]:
    runner = make_runner(WORKSPACE, root, spark)
    procedure = make_procedure_runner(WORKSPACE, root, spark, ROOT / "warehouse_twin")
    runs = []
    chosen = batches[:1] if fail else batches
    for batch in chosen:
        write_batch_files(batch, root / "Files" / "batches")
        params = {"batch_id": batch.batch_id}
        run = run_local(PIPELINE, params, runner, run_procedure=procedure)
        runs.append((batch.batch_id, run))
    if fail:
        params = {"batch_id": MISSING_BATCH}
        run = run_local(PIPELINE, params, runner, run_procedure=procedure)
        runs.append((MISSING_BATCH, run))
    tables = [gold_view(spark, root, name) for name in GOLD]
    return runs, tables


def count_arg(low: int, high: int) -> Callable[[str], int]:
    def parse(text: str) -> int:
        try:
            value = int(text)
        except ValueError as error:
            raise argparse.ArgumentTypeError(
                f"{clean(text)} is not a number"
            ) from error
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be from {low} to {high}")
        return value

    return parse


def check_target(out: Path) -> None:
    try:
        if not out.parent.is_dir():
            raise ValueError(f"folder {clean(out.parent)} does not exist")
        if out.is_symlink():
            raise ValueError(f"{clean(out)} is a link")
        if out.exists() and not out.is_file():
            raise ValueError(f"{clean(out)} is not a file")
    except OSError as error:
        raise ValueError(
            f"cannot write {clean(out)}: {clean(error.strerror)}"
        ) from error


def same_name(first: Path, second: Path) -> bool:
    names = [
        unicodedata.normalize("NFC", str(path.resolve())).casefold()
        for path in (first, second)
    ]
    return names[0] == names[1]


def write_page(out: Path, text: str) -> None:
    check_target(out)
    try:
        fd, temp = tempfile.mkstemp(dir=out.parent, prefix=".demo-", suffix=".tmp")
    except OSError as error:
        raise ValueError(
            f"cannot write {clean(out)}: {clean(error.strerror)}"
        ) from error
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(temp, out)
    except OSError as error:
        Path(temp).unlink(missing_ok=True)
        raise ValueError(
            f"cannot write {clean(out)}: {clean(error.strerror)}"
        ) from error


def main(argv: list[str]) -> int:
    parser = CleanParser(description="Run the pipeline locally")
    parser.add_argument("--fail", action="store_true", help="plant a failure")
    parser.add_argument("--stable", action="store_true", help="leave out seconds")
    parser.add_argument("--months", type=count_arg(1, 24), default=3)
    parser.add_argument("--seed", type=count_arg(0, 1_000_000), default=42)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--records", type=Path, help="new run records file")
    args = parser.parse_args(argv)
    name = "failure.html" if args.fail else "index.html"
    out = args.out or ROOT / "docs" / "demo" / name
    try:
        check_target(out)
        if args.records:
            check_new_file(args.records)
            if same_name(out, args.records):
                raise ValueError("--out and --records must name two different files")
        with tempfile.TemporaryDirectory() as folder:
            runs, tables = run_all(args.months, args.seed, args.fail, Path(folder))
        text = PIPELINE.read_text(encoding="utf-8-sig")
        data = json.loads(text, object_pairs_hook=no_duplicates)
        title = "ledgerfabric: local pipeline run"
        if args.fail:
            title = "ledgerfabric: local pipeline run with a planted failure"
        gold = "Gold tables"
        if args.fail:
            gold = f"Gold tables (after {runs[0][0]} only)"
        page = render_page(title, data, runs, tables, not args.stable, gold)
        write_page(out, page)
        if args.records:
            write_runs(args.records, runs)
    except (ValueError, MonitorError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    lines = []
    for batch_id, run in runs:
        states = ", ".join(f"{r.activity}={r.status}" for r in run.records)
        lines.append(clean(f"{batch_id}: exit {run.exit_code}: {states}", 400))
    show([*lines, clean(f"wrote {out}", 400)])
    return 1 if any(run.failed for _, run in runs) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
