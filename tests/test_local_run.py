import csv
import json
import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from ledgerfabric.batches import split_batches, write_batch_files
from ledgerfabric.local import count_rows, make_runner, notebook_folders
from ledgerfabric.pipeline import PipelineError, run_local

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
PIPELINE = WORKSPACE / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
SILVER_COUNTS = {
    "silver_journal_lines": 304,
    "silver_ar_invoices": 30,
    "silver_ar_receipts": 14,
    "silver_ap_invoices": 53,
    "silver_ap_payments": 28,
}


def csv_rows(source: Path, table: str) -> int:
    with (source / f"{table}.csv").open(encoding="utf-8", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def new_lake(root: Path) -> Path:
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    return root


@pytest.fixture(scope="module")
def good_run(spark: SparkSession, source_dir: Path, tmp_path_factory):
    root = new_lake(tmp_path_factory.mktemp("pipeline_lake"))
    batches, _ = split_batches(source_dir, seed=42)
    runner = make_runner(WORKSPACE, root, spark)
    runs = []
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        runs.append(run_local(PIPELINE, {"batch_id": batch.batch_id}, runner))
    return root, batches, runs


def test_every_batch_runs_clean(good_run):
    _, batches, runs = good_run
    assert len(runs) == 3
    for batch, run in zip(batches, runs, strict=True):
        assert run.exit_code == 0
        assert run.params == {"batch_id": batch.batch_id, "environment": "DEV"}
        seen = {r.activity: r.status for r in run.records}
        assert seen == {
            "nb_bronze_load": "Succeeded",
            "nb_silver_merge": "Succeeded",
            "nb_gold_build": "Succeeded",
            "fail_bronze": "Skipped",
            "fail_silver": "Skipped",
            "fail_gold": "Skipped",
        }


def test_bronze_rows_equal_the_batch_rows(good_run):
    _, batches, runs = good_run
    for batch, run in zip(batches, runs, strict=True):
        expected = sum(len(rows) for rows in batch.rows.values())
        assert run.records[0].rows == expected


def test_silver_counts_equal_the_csv_counts(
    spark: SparkSession, good_run, source_dir: Path
):
    root, _, runs = good_run
    for name, expected in SILVER_COUNTS.items():
        assert csv_rows(source_dir, name.removeprefix("silver_")) == expected
        frame = spark.read.format("delta").load(str(root / "Tables" / name))
        assert frame.count() == expected
    assert runs[-1].records[1].activity == "nb_silver_merge"
    assert runs[-1].records[1].rows == sum(SILVER_COUNTS.values())


def test_notebook_folders_are_found_by_logical_id():
    folders = notebook_folders(WORKSPACE)
    assert sorted(f.name for f in folders.values()) == [
        "nb_bronze_load.Notebook",
        "nb_gold_build.Notebook",
        "nb_silver_merge.Notebook",
    ]
    data = json.loads((WORKSPACE / "nb_gold_build.Notebook" / ".platform").read_text())
    assert folders[data["config"]["logicalId"]].name == "nb_gold_build.Notebook"


def test_planted_failure_takes_the_failure_branch(spark: SparkSession, tmp_path: Path):
    root = new_lake(tmp_path)
    runner = make_runner(WORKSPACE, root, spark)
    run = run_local(PIPELINE, {"batch_id": "batch_999_2099-12"}, runner)
    seen = {r.activity: r.status for r in run.records}
    assert seen == {
        "nb_bronze_load": "Failed",
        "nb_silver_merge": "Skipped",
        "nb_gold_build": "Skipped",
        "fail_bronze": "Failed",
        "fail_silver": "Skipped",
        "fail_gold": "Skipped",
    }
    branch = next(r for r in run.records if r.activity == "fail_bronze")
    assert branch.error_code == "LF_BRONZE"
    assert branch.message == ("Step nb_bronze_load failed for batch batch_999_2099-12")
    assert "<lake>/Files/batches/batch_999_2099-12" in run.records[0].message
    assert str(tmp_path) not in run.records[0].message
    assert run.exit_code == 1


def test_unknown_notebook_id_fails_the_step(spark: SparkSession, tmp_path: Path):
    runner = make_runner(WORKSPACE, new_lake(tmp_path), spark)
    with pytest.raises(
        PipelineError, match="no notebook with id nope in the workspace"
    ):
        runner("nope", {})


def test_count_rows_without_a_batch_filter(spark: SparkSession, good_run):
    root, batches, _ = good_run
    total = sum(len(rows) for batch in batches for rows in batch.rows.values())
    assert count_rows(spark, root, "bronze_", None) == total


def test_unknown_notebook_name_reports_zero_rows(spark: SparkSession, tmp_path: Path):
    folder = tmp_path / "workspace" / "nb_other.Notebook"
    folder.mkdir(parents=True)
    platform = {"config": {"logicalId": "abc"}}
    (folder / ".platform").write_text(json.dumps(platform), encoding="utf-8")
    text = '# PARAMETERS CELL ********************\n\nbatch_id = "x"\n'
    (folder / "notebook-content.py").write_text(text, encoding="utf-8")
    runner = make_runner(tmp_path / "workspace", new_lake(tmp_path / "lake"), spark)
    assert runner("abc", {"batch_id": "y"}) == 0
