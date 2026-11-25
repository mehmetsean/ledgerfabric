import csv
import json
import re
import shutil
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from ledgerfabric.batches import Batch, split_batches, write_batch_files
from ledgerfabric.local import count_rows, make_runner, notebook_folders
from ledgerfabric.pipeline import PipelineError, PipelineRun, run_local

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
GoodRun = tuple[Path, list[Batch], list[PipelineRun]]


def csv_rows(source: Path, table: str) -> int:
    with (source / f"{table}.csv").open(encoding="utf-8", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def new_lake(root: Path) -> Path:
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    return root


def refuse(message: str) -> Any:
    return pytest.raises(PipelineError, match=re.escape(message))


def notebook(root: Path, folder: str, platform: str | None) -> Path:
    path = root / folder
    path.mkdir(parents=True)
    if platform is not None:
        (path / ".platform").write_text(platform, encoding="utf-8")
    return path


def logical(value: str) -> str:
    return json.dumps({"config": {"logicalId": value}})


@pytest.fixture(scope="module")
def good_run(
    spark: SparkSession, source_dir: Path, tmp_path_factory: pytest.TempPathFactory
) -> GoodRun:
    root = new_lake(tmp_path_factory.mktemp("pipeline_lake"))
    batches, _ = split_batches(source_dir, seed=42)
    runner = make_runner(WORKSPACE, root, spark)
    runs = []
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        runs.append(run_local(PIPELINE, {"batch_id": batch.batch_id}, runner))
    return root, batches, runs


def test_every_batch_runs_clean(good_run: GoodRun) -> None:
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


def test_bronze_rows_equal_the_batch_rows(good_run: GoodRun) -> None:
    _, batches, runs = good_run
    for batch, run in zip(batches, runs, strict=True):
        expected = sum(len(rows) for rows in batch.rows.values())
        assert run.records[0].rows == expected


def test_silver_counts_equal_the_csv_counts(
    spark: SparkSession, good_run: GoodRun, source_dir: Path
) -> None:
    root, _, runs = good_run
    for name, expected in SILVER_COUNTS.items():
        assert csv_rows(source_dir, name.removeprefix("silver_")) == expected
        frame = spark.read.format("delta").load(str(root / "Tables" / name))
        assert frame.count() == expected
    assert runs[-1].records[1].activity == "nb_silver_merge"
    assert runs[-1].records[1].rows == sum(SILVER_COUNTS.values())


def test_notebook_folders_are_found_by_logical_id() -> None:
    folders = notebook_folders(WORKSPACE)
    assert sorted(f.name for f in folders.values()) == [
        "nb_bronze_load.Notebook",
        "nb_gold_build.Notebook",
        "nb_silver_merge.Notebook",
    ]
    text = (WORKSPACE / "nb_gold_build.Notebook" / ".platform").read_text()
    logical_id = json.loads(text)["config"]["logicalId"]
    assert folders[logical_id].name == "nb_gold_build.Notebook"


def test_missing_platform_file(tmp_path: Path) -> None:
    notebook(tmp_path, "a.Notebook", None)
    with refuse("cannot read a.Notebook/.platform: No such file or directory"):
        notebook_folders(tmp_path)


@pytest.mark.parametrize(
    "text, message",
    [
        ("{", "a.Notebook/.platform is not valid JSON: Expecting property name"),
        ("[]", "a.Notebook/.platform has no config.logicalId"),
        ("{}", "a.Notebook/.platform has no config.logicalId"),
        ('{"config": []}', "a.Notebook/.platform has no config.logicalId"),
        (
            '{"config": {"logicalId": 5}}',
            "a.Notebook/.platform has no config.logicalId",
        ),
        (
            '{"config": {"logicalId": ""}}',
            "a.Notebook/.platform has no config.logicalId",
        ),
        (
            '{"config": {}, "config": {}}',
            "a.Notebook/.platform is not valid JSON: duplicate key 'config'",
        ),
    ],
)
def test_bad_platform_content(tmp_path: Path, text: str, message: str) -> None:
    notebook(tmp_path, "a.Notebook", text)
    with refuse(message):
        notebook_folders(tmp_path)


def test_platform_that_is_not_utf8(tmp_path: Path) -> None:
    folder = notebook(tmp_path, "a.Notebook", None)
    (folder / ".platform").write_bytes(b"\xff")
    with refuse("a.Notebook/.platform is not valid UTF-8"):
        notebook_folders(tmp_path)


def test_duplicate_logical_id(tmp_path: Path) -> None:
    notebook(tmp_path, "a.Notebook", logical("same"))
    notebook(tmp_path, "b.Notebook", logical("same"))
    with refuse("logicalId same is used by a.Notebook and b.Notebook"):
        notebook_folders(tmp_path)


def test_platform_link_is_not_followed(tmp_path: Path) -> None:
    real = tmp_path / "real.json"
    real.write_text(logical("x"), encoding="utf-8")
    folder = notebook(tmp_path, "a.Notebook", None)
    (folder / ".platform").symlink_to(real)
    with refuse("a.Notebook/.platform is not a regular file"):
        notebook_folders(tmp_path)


def test_notebook_folder_link_is_not_followed(tmp_path: Path) -> None:
    real = notebook(tmp_path, "real", logical("x"))
    (tmp_path / "a.Notebook").symlink_to(real)
    with refuse("a.Notebook is not a folder"):
        notebook_folders(tmp_path)


def test_notebook_folder_that_is_a_file(tmp_path: Path) -> None:
    (tmp_path / "a.Notebook").write_text("x", encoding="utf-8")
    with refuse("a.Notebook is not a folder"):
        notebook_folders(tmp_path)


def test_hostile_folder_name_is_escaped(tmp_path: Path) -> None:
    notebook(tmp_path, "\x1b[31m.Notebook", "{")
    with pytest.raises(PipelineError) as caught:
        notebook_folders(tmp_path)
    assert "\x1b" not in str(caught.value)
    assert str(caught.value).startswith("\\x1b[31m.Notebook/.platform is not valid")


def test_planted_failure_takes_the_failure_branch(
    spark: SparkSession, tmp_path: Path
) -> None:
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
    assert branch.message == "Step nb_bronze_load failed for batch batch_999_2099-12"
    assert "<lake>/Files/batches/batch_999_2099-12" in run.records[0].message
    assert str(tmp_path) not in run.records[0].message
    assert "file:" not in run.records[0].message
    assert run.exit_code == 1


def test_unknown_notebook_id_fails_the_step(
    spark: SparkSession, tmp_path: Path
) -> None:
    runner = make_runner(WORKSPACE, new_lake(tmp_path), spark)
    with refuse("no notebook with id nope in the workspace"):
        runner("nope", {})


def test_count_rows_without_a_batch_filter(
    spark: SparkSession, good_run: GoodRun
) -> None:
    root, batches, _ = good_run
    total = sum(len(rows) for batch in batches for rows in batch.rows.values())
    assert count_rows(spark, root, "bronze_", None) == total


def test_unknown_notebook_name_reports_zero_rows(
    spark: SparkSession, tmp_path: Path
) -> None:
    folder = tmp_path / "workspace" / "nb_other.Notebook"
    folder.mkdir(parents=True)
    (folder / ".platform").write_text(logical("abc"), encoding="utf-8")
    text = '# PARAMETERS CELL ********************\n\nbatch_id = "x"\n'
    (folder / "notebook-content.py").write_text(text, encoding="utf-8")
    runner = make_runner(tmp_path / "workspace", new_lake(tmp_path / "lake"), spark)
    assert runner("abc", {"batch_id": "y"}) == 0
