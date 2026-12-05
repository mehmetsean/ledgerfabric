import csv
import json
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ledgerfabric.batches import Batch, split_batches, write_batch_files
from ledgerfabric.local import (
    TWIN_NOTE,
    count_rows,
    hide_root,
    make_procedure_runner,
    make_runner,
    notebook_folders,
    procedure_names,
)
from ledgerfabric.pipeline import PipelineError, PipelineRun, clean, run_local

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
PIPELINE = WORKSPACE / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
TWIN = ROOT / "warehouse_twin"
WAREHOUSE = WORKSPACE / "wh_ledger.Warehouse"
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
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    runs = []
    for batch in batches:
        write_batch_files(batch, root / "Files" / "batches")
        params = {"batch_id": batch.batch_id}
        runs.append(run_local(PIPELINE, params, runner, run_procedure=procedure))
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
            "wh_load_ledger": "Succeeded",
            "nb_quality": "Succeeded",
            "fail_bronze": "Skipped",
            "fail_silver": "Skipped",
            "fail_gold": "Skipped",
            "fail_warehouse": "Skipped",
            "fail_quality": "Skipped",
        }


def test_warehouse_step_counts_the_twin_rows_and_says_what_ran(
    good_run: GoodRun, spark: SparkSession
) -> None:
    _, _, runs = good_run
    record = next(r for r in runs[-1].records if r.activity == "wh_load_ledger")
    assert record.message == TWIN_NOTE
    assert "did not run" in record.message
    assert record.error_code == ""
    root, _, _ = good_run
    trial, ap, ar = (
        spark.read.format("delta").load(str(root / "Tables" / name)).collect()
        for name in ("gold_trial_balance", "gold_ap_open_items", "gold_ar_open_items")
    )
    assert trial and ap and ar
    dates = {row[key] for row in ap + ar for key in ("invoice_date", "due_date")}
    keys = [
        {row["account_id"] for row in trial},
        {row["vendor_id"] for row in ap},
        {row["customer_id"] for row in ar},
        dates,
    ]
    facts = len(trial) + len(ap) + len(ar)
    assert record.rows == facts + sum(len(found) for found in keys)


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
        "nb_maintenance.Notebook",
        "nb_quality.Notebook",
        "nb_silver_merge.Notebook",
        "nb_stream_events.Notebook",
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
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    params = {"batch_id": "batch_999_2099-12"}
    run = run_local(PIPELINE, params, runner, run_procedure=procedure)
    seen = {r.activity: r.status for r in run.records}
    assert seen == {
        "nb_bronze_load": "Failed",
        "nb_silver_merge": "Skipped",
        "nb_gold_build": "Skipped",
        "wh_load_ledger": "Skipped",
        "nb_quality": "Skipped",
        "fail_bronze": "Failed",
        "fail_silver": "Skipped",
        "fail_gold": "Skipped",
        "fail_warehouse": "Skipped",
        "fail_quality": "Skipped",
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


def test_procedure_runner_refuses_an_unknown_procedure(
    spark: SparkSession, tmp_path: Path
) -> None:
    run = make_procedure_runner(WORKSPACE, new_lake(tmp_path), spark, TWIN)
    for called in (
        "[dw].[nope]",
        "[nope].[usp_load_ledger]",
        "usp_load_ledger",
        "a.b.c",
        "[dw].[usp_load]",
        "[dw].[usp_load_ledger_2]",
        "[DW].[usp_load_ledger]",
        "[dw].[USP_LOAD_LEDGER]",
        "[..].[usp_load_ledger]",
        "[dw].[usp_load_ledger]\n",
        "",
    ):
        with refuse(f"no procedure {clean(called)} in the workspace"):
            run(called)


def warehouse_with(tmp_path: Path, name: str) -> Path:
    folder = tmp_path / "ws" / "wh.Warehouse" / "dw" / "StoredProcedures"
    folder.mkdir(parents=True)
    (folder / f"{name}.sql").write_text("SELECT 1;", encoding="utf-8")
    return tmp_path / "ws"


def test_procedure_names_are_read_from_the_folders(tmp_path: Path) -> None:
    workspace = warehouse_with(tmp_path, "other")
    folder = workspace / "wh.Warehouse" / "dw" / "StoredProcedures"
    (folder / "linked.sql").symlink_to(folder / "other.sql")
    (folder / "folder.sql").mkdir()
    (folder / "note.txt").write_text("x", encoding="utf-8")
    assert procedure_names(workspace) == {("dw", "other")}
    assert procedure_names(WORKSPACE) == {("dw", "usp_load_ledger")}
    assert procedure_names(tmp_path / "none") == set()


def test_a_procedure_without_a_twin_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    workspace = warehouse_with(tmp_path, "other")
    run = make_procedure_runner(workspace, new_lake(tmp_path / "lake"), spark, TWIN)
    with refuse("procedure dw.other has no local twin"):
        run("dw.other")


def test_bracketed_and_plain_names_run_the_same_twin(
    good_run: GoodRun, spark: SparkSession
) -> None:
    root, _, runs = good_run
    run = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    record = next(r for r in runs[-1].records if r.activity == "wh_load_ledger")
    assert run("dw.usp_load_ledger") == (record.rows, TWIN_NOTE)
    assert run("[dw].usp_load_ledger") == (record.rows, TWIN_NOTE)


def test_a_missing_twin_file_fails_the_step_with_a_short_message(
    good_run: GoodRun, spark: SparkSession, tmp_path: Path
) -> None:
    root, _, _ = good_run
    run = make_procedure_runner(WORKSPACE, root, spark, tmp_path)
    with refuse("cannot read dim_account.sql: No such file or directory"):
        run("[dw].[usp_load_ledger]")


def test_other_errors_hide_the_lake_path(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = new_lake(tmp_path)

    def broken(*args: object) -> None:
        raise RuntimeError(f"cannot open file:{root}/Tables/x and {root}/y")

    monkeypatch.setattr("ledgerfabric.local.twin_from_lake", broken)
    run = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    with refuse("cannot open <lake>/Tables/x and <lake>/y"):
        run("[dw].[usp_load_ledger]")


def test_hide_root_covers_the_link_and_the_real_folder(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    text = f"a file:{real.resolve()}/t b {link}/u c file:{link}/v d {real.resolve()}"
    assert hide_root(text, link) == "a <lake>/t b <lake>/u c <lake>/v d <lake>"
    assert hide_root("nothing here", link) == "nothing here"


def test_warehouse_failure_takes_its_failure_branch(
    spark: SparkSession, tmp_path: Path
) -> None:
    root = new_lake(tmp_path)
    runner = make_runner(WORKSPACE, root, spark)
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    for item in data["properties"]["activities"]:
        if item["name"] == "wh_load_ledger":
            item["dependsOn"] = []
    run = run_local(data, {"batch_id": "b1"}, runner, run_procedure=procedure)
    seen = {r.activity: r.status for r in run.records}
    assert seen["wh_load_ledger"] == "Failed"
    assert seen["fail_warehouse"] == "Failed"
    failed = next(r for r in run.records if r.activity == "wh_load_ledger")
    assert failed.message == "gold table gold_trial_balance is missing"
    branch = next(r for r in run.records if r.activity == "fail_warehouse")
    assert branch.error_code == "LF_WAREHOUSE"
    assert branch.message == "Step wh_load_ledger failed for batch b1"
    assert seen["fail_gold"] == "Skipped"
    assert run.exit_code == 1


def test_repo_pipeline_needs_a_procedure_runner(
    spark: SparkSession, tmp_path: Path
) -> None:
    runner = make_runner(WORKSPACE, new_lake(tmp_path), spark)
    with refuse("activity wh_load_ledger has type SqlServerStoredProcedure"):
        run_local(PIPELINE, {}, runner)


def test_the_pipeline_activity_points_at_the_warehouse_item() -> None:
    platform = json.loads((WAREHOUSE / ".platform").read_text(encoding="utf-8"))
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    found = [
        item
        for item in data["properties"]["activities"]
        if item["type"] == "SqlServerStoredProcedure"
    ]
    assert len(found) == 1
    assert found[0]["typeProperties"] == {
        "storedProcedureName": "[dw].[usp_load_ledger]"
    }
    service = found[0]["linkedService"]
    assert service["name"] == platform["metadata"]["displayName"] == "wh_ledger"
    assert service["properties"]["typeProperties"] == {
        "artifactId": platform["config"]["logicalId"],
        "workspaceId": "00000000-0000-0000-0000-000000000000",
    }


def test_a_failed_quality_check_takes_its_failure_branch(
    spark: SparkSession, good_run: GoodRun, tmp_path: Path
) -> None:
    source, batches, _ = good_run
    root = tmp_path / "lake"
    shutil.copytree(source, root)
    path = str(root / "Tables" / "silver_ar_receipts")
    stray = spark.read.format("delta").load(path).limit(1)
    stray = stray.withColumn("receipt_id", F.lit("PLANTED"))
    stray = stray.withColumn("invoice_id", F.lit("NO-SUCH-INVOICE"))
    stray.write.format("delta").mode("append").save(path)
    runner = make_runner(WORKSPACE, root, spark)
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    params = {"batch_id": batches[-1].batch_id}
    run = run_local(PIPELINE, params, runner, run_procedure=procedure)
    seen = {r.activity: r.status for r in run.records}
    assert seen["wh_load_ledger"] == "Succeeded"
    assert seen["nb_quality"] == "Failed"
    assert seen["fail_quality"] == "Failed"
    check = next(r for r in run.records if r.activity == "nb_quality")
    assert check.message == "quality checks failed: silver_payments_have_invoice (1)"
    branch = next(r for r in run.records if r.activity == "fail_quality")
    assert branch.error_code == "LF_QUALITY"
    assert run.exit_code == 1


def test_a_passed_quality_step_reports_zero_rows(good_run: GoodRun) -> None:
    _, _, runs = good_run
    record = next(r for r in runs[-1].records if r.activity == "nb_quality")
    assert (record.status, record.rows) == ("Succeeded", 0)


def test_a_run_without_parameters_loads_the_batch_of_the_trigger_day(
    spark: SparkSession, source_dir: Path, tmp_path: Path
) -> None:
    root = new_lake(tmp_path)
    first = split_batches(source_dir, seed=42)[0][0]
    day = Batch(20250115, "batch_20250115", first.columns, first.rows)
    write_batch_files(day, root / "Files" / "batches")
    runner = make_runner(WORKSPACE, root, spark)
    procedure = make_procedure_runner(WORKSPACE, root, spark, TWIN)
    moment = datetime(2025, 1, 15, 6, 0, tzinfo=UTC)
    run = run_local(PIPELINE, {}, runner, run_procedure=procedure, trigger_time=moment)
    seen = {
        r.activity: r.status for r in run.records if not r.activity.startswith("fail")
    }
    assert set(seen.values()) == {"Succeeded"}
    assert len(seen) == 5
    bronze = next(r for r in run.records if r.activity == "nb_bronze_load")
    total = sum(len(rows) for rows in first.rows.values())
    assert total > 0
    assert bronze.rows == total
    assert run.exit_code == 0
