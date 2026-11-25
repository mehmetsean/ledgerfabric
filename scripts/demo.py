import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import split_batches, write_batch_files
from ledgerfabric.local import make_runner
from ledgerfabric.pipeline import PipelineRun, run_local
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
    spark = get_spark(work / "warehouse")
    runner = make_runner(WORKSPACE, root, spark)
    runs = []
    chosen = batches[:1] if fail else batches
    for batch in chosen:
        write_batch_files(batch, root / "Files" / "batches")
        run = run_local(PIPELINE, {"batch_id": batch.batch_id}, runner)
        runs.append((batch.batch_id, run))
    if fail:
        runs.append(
            (MISSING_BATCH, run_local(PIPELINE, {"batch_id": MISSING_BATCH}, runner))
        )
    tables = [gold_view(spark, root, name) for name in GOLD]
    return runs, tables


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Run the pipeline locally")
    parser.add_argument("--fail", action="store_true", help="plant a failure")
    parser.add_argument("--months", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    name = "failure.html" if args.fail else "index.html"
    out = args.out or ROOT / "docs" / "demo" / name
    with tempfile.TemporaryDirectory() as folder:
        runs, tables = run_all(args.months, args.seed, args.fail, Path(folder))
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    title = "ledgerfabric: local pipeline run"
    if args.fail:
        title = "ledgerfabric: local pipeline run with a planted failure"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_page(title, data, runs, tables), encoding="utf-8")
    for batch_id, run in runs:
        states = ", ".join(f"{r.activity}={r.status}" for r in run.records)
        print(f"{batch_id}: exit {run.exit_code}: {states}")
    print(f"wrote {out}")
    return 1 if any(run.failed for _, run in runs) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
