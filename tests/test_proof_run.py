import io
from pathlib import Path

import pytest

from ledgerfabric.proof import NOTICE, SCREENSHOTS, main
from ledgerfabric.proof_http import ProofError, Reply, Request, say
from proof_tools import (
    API,
    BATCH,
    CAPACITY,
    CLEANUP,
    EH,
    EXPECTED,
    JOB,
    KUSTO,
    LH,
    NAME,
    PL,
    SECRET,
    STAMP,
    WS,
    FakeApi,
    FakeFabric,
    hooks,
    lines,
    read_evidence,
    real_args,
    reply,
)
from proof_tools import evidence as evidence
from proof_tools import files as files
from proof_tools import no_sockets as no_sockets


def full_run(
    files: Path,
    evidence: Path,
    fake: FakeFabric | None = None,
    api: FakeApi | None = None,
) -> tuple[int, list[str], FakeFabric, FakeApi]:
    fake = fake or FakeFabric()
    api = api or FakeApi()
    made, out, _ = hooks(fake, api=api)
    code = main(real_args(files, evidence), made)
    return code, lines(out), fake, api


def test_a_full_run_against_the_fake_passes_and_cleans_up(
    files: Path, evidence: Path
) -> None:
    code, out, fake, api = full_run(files, evidence)
    assert code == 0
    base = f"https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}/Files"
    uploads = []
    names = ["ap_invoices", "ap_payments", "ar_invoices", "ar_receipts"]
    rels = [f"batches/{BATCH}/{n}.csv" for n in [*names, "journal_lines"]]
    for rel in [*rels, "schema/tables.json"]:
        size = (files / rel).stat().st_size
        uploads += [
            f"PUT {base}/{rel}?resource=file",
            f"PATCH {base}/{rel}?action=append&position=0",
            f"PATCH {base}/{rel}?action=flush&position={size}",
        ]
    job = f"{API}/workspaces/{WS}/items/{PL}/jobs/instances"
    tables = f"https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}/Tables"
    logs = [
        f"GET {tables}/{table}/_delta_log/{version:020d}.json"
        for table in EXPECTED
        for version in range(3 if EXPECTED[table] is not None else 2)
    ]
    runs = f"{API}/workspaces/{WS}/datapipelines/pipelineruns/{JOB}"
    assert fake.calls() == [
        f"POST {API}/workspaces",
        f"GET {API}/workspaces/{WS}/items",
        *uploads,
        f"POST {job}?jobType=Pipeline",
        f"GET {job}/{JOB}",
        f"GET {job}/{JOB}",
        f"POST {runs}/queryactivityruns",
        *logs,
        f"GET {API}/workspaces/{WS}/eventhouses/{EH}",
        f"POST {KUSTO}/v1/rest/query",
        f"POST {KUSTO}/v1/rest/query",
        f"POST {KUSTO}/v1/rest/query",
        f"GET {API}/workspaces/{WS}",
        f"DELETE {API}/workspaces/{WS}",
        f"GET {API}/workspaces/{WS}",
    ]
    assert fake.deleted
    workspace = api.calls[0][1]
    assert workspace["workspace_id"] == WS
    assert workspace["environment"] == "PPE"
    assert workspace["repository_directory"] == str(files.parent / "workspace")
    assert [name for name, _ in api.calls] == ["workspace", "publish"]
    assert api.token.token == "tok:https://api.fabric.microsoft.com/.default"
    assert out[:3] == [
        f"target: capacity {CAPACITY}, new workspace {NAME}",
        f"created workspace {NAME} id {WS}",
        f"started pipeline job {JOB}",
    ]
    assert out[3] == CLEANUP.format(f" id {WS}")
    assert out[4] == f"evidence written to {evidence / STAMP}"
    assert out[5:] == [
        f"create workspace: ok {WS}",
        "deploy: ok 13 items found",
        "upload files: ok 6 files",
        "run pipeline: ok Completed",
        "activity runs: ok 5 activity runs, the five main activities Succeeded",
        "row counts: ok 13 tables, bronze and silver rows as expected",
        "kql queries: ok 3 queries ran, rows: 1, 0, 0",
        "delete workspace: ok gone: GET answers 404",
        f"write evidence: ok {STAMP}",
        "result: passed",
    ]
    assert sorted(p.name for p in (evidence / STAMP).iterdir()) == [
        "activity_runs.json",
        "job_status.json",
        "kql_results.json",
        "row_counts.json",
        "screenshots.txt",
        "steps.json",
    ]
    steps = read_evidence(evidence, "steps.json")
    assert steps["workspace"] == NAME
    assert steps["result"] == "passed"
    assert steps["known_limit"] is None
    assert [s["status"] for s in steps["steps"]] == [
        "ok",
        "ok",
        "ok",
        "ok",
        "ok",
        "ok",
        "ok",
        "ok",
    ]
    assert read_evidence(evidence, "job_status.json") == {
        "id": JOB,
        "status": "Completed",
        "startTimeUtc": None,
        "endTimeUtc": None,
        "errorCode": None,
    }
    assert read_evidence(evidence, "activity_runs.json") == [
        {
            "activityName": name,
            "status": "Succeeded",
            "errorCode": None,
            "errorMessage": None,
        }
        for name in [
            "nb_bronze_load",
            "nb_silver_merge",
            "nb_gold_build",
            "wh_load_ledger",
            "nb_quality",
        ]
    ]
    assert read_evidence(evidence, "row_counts.json") == [
        {"table": "bronze_journal_lines", "rows": 3, "expected": 3},
        {"table": "silver_journal_lines", "rows": 2, "expected": 2},
        {"table": "bronze_ar_invoices", "rows": 1, "expected": 1},
        {"table": "silver_ar_invoices", "rows": 1, "expected": 1},
        {"table": "bronze_ar_receipts", "rows": 1, "expected": 1},
        {"table": "silver_ar_receipts", "rows": 1, "expected": 1},
        {"table": "bronze_ap_invoices", "rows": 2, "expected": 2},
        {"table": "silver_ap_invoices", "rows": 2, "expected": 2},
        {"table": "bronze_ap_payments", "rows": 0, "expected": 0},
        {"table": "silver_ap_payments", "rows": 0, "expected": 0},
        {"table": "gold_trial_balance", "rows": 4, "expected": None},
        {"table": "gold_ar_open_items", "rows": 4, "expected": None},
        {"table": "gold_ap_open_items", "rows": 4, "expected": None},
    ]
    assert read_evidence(evidence, "kql_results.json") == [
        {"title": "events_received", "rows": 1},
        {"title": "lines_by_period", "rows": 0},
        {"title": "lines_by_account", "rows": 0},
    ]
    shots = (evidence / STAMP / "screenshots.txt").read_text(encoding="utf-8")
    assert shots.splitlines() == [
        NOTICE,
        "Screenshots to take by hand during the run:",
        *[f"[ ] {item}" for item in SCREENSHOTS],
    ]
    everything = "\n".join(out) + "".join(
        p.read_text(encoding="utf-8") for p in (evidence / STAMP).iterdir()
    )
    assert SECRET not in everything
    assert "tok:" not in everything


def test_a_failed_pipeline_still_reads_runs_queries_and_deletes(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.statuses = ["Failed"]
    fake.runs = [
        {"activityName": "nb_bronze_load", "status": "Failed"},
        {"activityName": "nb_silver_merge", "status": "Skipped"},
    ]
    code, out, fake, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "run pipeline: failed Failed" in out
    assert (
        "activity runs: failed 2 of 2 activities not as expected: nb_bronze_load,"
        " nb_silver_merge; missing: nb_gold_build, wh_load_ledger"
    ) in out
    assert "row counts: ok 13 tables, bronze and silver rows as expected" in out
    assert "kql queries: ok 3 queries ran, rows: 1, 0, 0" in out
    assert fake.deleted
    assert read_evidence(evidence, "job_status.json")["status"] == "Failed"


SHELL_RUNS = [
    {"activityName": "nb_bronze_load", "status": "Succeeded"},
    {"activityName": "nb_silver_merge", "status": "Succeeded"},
    {"activityName": "nb_gold_build", "status": "Succeeded"},
    {"activityName": "wh_load_ledger", "status": "Failed"},
    {"activityName": "fail_warehouse", "status": "Failed"},
]
LIMIT = (
    "wh_load_ledger failed and its cause is not checked; fabric-cicd 1.4.0"
    " publishes a Warehouse as a shell only, see ADR 18 and the error in"
    " activity_runs.json"
)


def test_a_warehouse_shell_failure_ends_unverified_with_the_known_limit(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.statuses = ["Failed"]
    fake.runs = SHELL_RUNS
    code, out, fake, _ = full_run(files, evidence, fake)
    assert code == 3
    assert (
        "run pipeline: known limit Failed, wh_load_ledger failed, cause not"
        " checked, see ADR 18"
    ) in out
    assert (
        "activity runs: known limit wh_load_ledger failed, cause not checked, see"
        " ADR 18; nb_quality did not run; nb_bronze_load, nb_silver_merge,"
        " nb_gold_build Succeeded"
    ) in out
    assert out[-2:] == [f"known limit: {LIMIT}", "result: unverified: known limit"]
    assert fake.deleted
    steps = read_evidence(evidence, "steps.json")
    assert steps["result"] == "unverified: known limit"
    assert steps["known_limit"] == LIMIT
    assert [s["status"] for s in steps["steps"]][3:5] == ["known limit", "known limit"]


def test_the_warehouse_error_is_kept_cleaned_in_the_evidence(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.statuses = ["Failed"]
    long = "x" * 400
    fake.runs = [
        *SHELL_RUNS[:3],
        {
            "activityName": "wh_load_ledger",
            "status": "Failed",
            "error": {"errorCode": "2402\n", "message": "Invalid object\x1bname"},
        },
        {
            "activityName": "fail_warehouse",
            "status": "Failed",
            "error": {"errorCode": 7, "message": long},
        },
        {"activityName": "fail_gold", "status": "Skipped", "error": "odd"},
    ]
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 3
    assert out[-1] == "result: unverified: known limit"
    kept = read_evidence(evidence, "activity_runs.json")
    assert kept[3] == {
        "activityName": "wh_load_ledger",
        "status": "Failed",
        "errorCode": "2402\\x0a",
        "errorMessage": "Invalid object\\x1bname",
    }
    assert kept[4]["errorCode"] is None
    assert kept[4]["errorMessage"] == "x" * 300 + "..."
    assert (kept[5]["errorCode"], kept[5]["errorMessage"]) == (None, None)


def test_a_shell_failure_with_a_failed_later_step_still_fails(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.statuses = ["Failed"]
    fake.runs = SHELL_RUNS
    fake.rows = [[0]]
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert out[-1] == "result: failed"
    assert f"known limit: {LIMIT}" not in out
    steps = read_evidence(evidence, "steps.json")
    assert (steps["result"], steps["known_limit"]) == ("failed", None)


def test_a_failed_job_with_all_activities_succeeded_fails(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.statuses = ["Failed"]
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "run pipeline: failed Failed" in out
    assert out[-1] == "result: failed"


def test_a_completed_job_with_the_shell_failure_keeps_the_job_step_ok(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.runs = SHELL_RUNS
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 3
    assert "run pipeline: ok Completed" in out
    assert any(line.startswith("activity runs: known limit wh_load") for line in out)
    assert out[-2:] == [f"known limit: {LIMIT}", "result: unverified: known limit"]
    steps = read_evidence(evidence, "steps.json")
    assert [s["status"] for s in steps["steps"]][3:5] == ["ok", "known limit"]
    assert (steps["result"], steps["known_limit"]) == (
        "unverified: known limit",
        LIMIT,
    )


def test_no_activity_runs_fail_the_run(files: Path, evidence: Path) -> None:
    fake = FakeFabric()
    fake.runs = []
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "activity runs: failed no activity runs" in out


def test_a_refused_create_looks_up_the_name_and_finds_nothing(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: (
        reply(403) if r.method == "POST" and r.url == f"{API}/workspaces" else None
    )
    code, out, fake, api = full_run(files, evidence, fake)
    assert code == 1
    assert fake.calls() == [f"POST {API}/workspaces", f"GET {API}/workspaces"]
    assert api.calls == []
    assert not any(line.startswith("leftover:") for line in out)
    assert "create workspace: failed create workspace failed: HTTP 403" in out
    assert "delete workspace: ok no workspace with the name exists" in out
    assert "deploy: not reached" in out
    assert out[-1] == "result: failed"


def created_then(error: BaseException) -> FakeFabric:
    fake = FakeFabric()

    def hook(request: Request) -> Reply | None:
        if request.method == "POST" and request.url == f"{API}/workspaces":
            fake.route(request)
            raise error
        return None

    fake.hook = hook
    return fake


def test_a_create_that_made_the_workspace_and_then_failed_is_cleaned_up(
    files: Path, evidence: Path
) -> None:
    fake = created_then(ProofError("POST api.fabric.microsoft.com timed out"))
    code, out, fake, _ = full_run(files, evidence, fake)
    assert code == 1
    assert fake.deleted
    assert fake.calls() == [
        f"POST {API}/workspaces",
        f"GET {API}/workspaces",
        f"GET {API}/workspaces/{WS}",
        f"DELETE {API}/workspaces/{WS}",
        f"GET {API}/workspaces/{WS}",
    ]
    assert f"found workspace {NAME} id {WS} by its name" in out
    assert "delete workspace: ok gone: GET answers 404" in out


def test_an_interrupt_right_after_the_create_still_deletes_it(
    files: Path, evidence: Path
) -> None:
    fake = created_then(KeyboardInterrupt())
    made, out, _ = hooks(fake)
    with pytest.raises(KeyboardInterrupt):
        main(real_args(files, evidence), made)
    assert fake.deleted
    assert "create workspace: failed stopped by KeyboardInterrupt" in lines(out)
    assert read_evidence(evidence, "steps.json")["steps"][7]["status"] == "ok"


def test_two_workspaces_with_the_name_are_left_alone(
    files: Path, evidence: Path
) -> None:
    fake = created_then(ProofError("POST api.fabric.microsoft.com timed out"))
    fake.names[LH] = NAME
    code, out, fake, _ = full_run(files, evidence, fake)
    assert code == 1
    assert not fake.deleted
    assert "DELETE" not in [r.method for r in fake.requests]
    assert "delete workspace: failed 2 workspaces hold the name; none deleted" in out
    assert (
        f"leftover: workspace {NAME} on capacity {CAPACITY} may still exist;"
        " delete it in the Fabric portal"
    ) in out


def test_an_interrupt_during_the_delete_wait_still_writes_everything(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()

    def hook(request: Request) -> Reply | None:
        if fake.deleted and request.method == "GET":
            raise KeyboardInterrupt
        return None

    fake.hook = hook
    made, out, _ = hooks(fake)
    with pytest.raises(KeyboardInterrupt):
        main(real_args(files, evidence), made)
    shown = lines(out)
    assert shown.index(CLEANUP.format(f" id {WS}")) < shown.index(
        f"leftover: workspace {NAME} id {WS} on capacity {CAPACITY} may still"
        " exist; delete it in the Fabric portal"
    )
    assert "delete workspace: failed stopped by KeyboardInterrupt" in shown
    assert shown[-1] == "result: failed"
    assert read_evidence(evidence, "steps.json")["steps"][7]["status"] == "failed"


def test_a_wrong_kql_row_count_fails_the_run(files: Path, evidence: Path) -> None:
    fake = FakeFabric()
    fake.rows = [[0]]
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "kql queries: failed rows 1, 1, 1, expected 1, 0, 0" in out


def test_a_deploy_error_is_named_by_type_and_the_workspace_is_deleted(
    files: Path, evidence: Path
) -> None:
    api = FakeApi(RuntimeError("token abc123 for tenant x"))
    code, out, fake, _ = full_run(files, evidence, api=api)
    assert code == 1
    assert "deploy: failed stopped by RuntimeError" in out
    assert "abc123" not in "\n".join(out)
    assert fake.deleted
    assert "upload files: not reached" in out


def test_an_interrupt_still_deletes_and_writes_evidence(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()

    def stop(request: Request) -> Reply | None:
        if request.url.endswith(f"/jobs/instances/{JOB}"):
            raise KeyboardInterrupt
        return None

    fake.hook = stop
    made, out, _ = hooks(fake)
    with pytest.raises(KeyboardInterrupt):
        main(real_args(files, evidence), made)
    assert fake.deleted
    assert "run pipeline: failed stopped by KeyboardInterrupt" in lines(out)
    steps = read_evidence(evidence, "steps.json")["steps"]
    assert steps[3] == {
        "name": "run pipeline",
        "status": "failed",
        "detail": "stopped by KeyboardInterrupt",
    }


def test_a_failed_delete_prints_the_leftover_with_its_id(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(500) if r.method == "DELETE" else None
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert (
        f"leftover: workspace {NAME} id {WS} on capacity {CAPACITY} may still"
        " exist; delete it in the Fabric portal"
    ) in out
    assert "delete workspace: failed delete workspace failed: HTTP 500" in out


def test_an_unexpected_error_in_the_delete_is_named_by_type(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()

    def broken(request: Request) -> Reply | None:
        if request.method == "DELETE":
            raise RuntimeError("socket text")
        return None

    fake.hook = broken
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "delete workspace: failed stopped by RuntimeError" in out


def test_evidence_that_cannot_be_written_fails_the_run(
    files: Path, evidence: Path
) -> None:
    (evidence / STAMP).mkdir()
    code, out, fake, _ = full_run(files, evidence)
    assert code == 1
    assert fake.deleted
    assert "write evidence: failed cannot write evidence: File exists" in out
    assert list((evidence / STAMP).iterdir()) == []


def test_evidence_is_refused_when_the_folder_became_a_link(
    files: Path, evidence: Path, tmp_path: Path
) -> None:
    fake = FakeFabric()

    def swap(request: Request) -> Reply | None:
        if request.method == "DELETE":
            evidence.rename(tmp_path / "moved")
            evidence.symlink_to(tmp_path / "moved")
        return None

    fake.hook = swap
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert "write evidence: failed --evidence is not a folder" in out
    assert list((tmp_path / "moved").iterdir()) == []


def test_say_survives_a_narrow_encoding_and_a_closed_stream() -> None:
    raw = io.BytesIO()
    narrow = io.TextIOWrapper(raw, encoding="ascii")
    say(narrow, "caf\u00e9")
    narrow.flush()
    assert raw.getvalue() == b"caf\\xe9\n"
    closed = io.StringIO()
    closed.close()
    say(closed, "line")


def test_a_deploy_that_leaves_out_items_fails_the_run(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.items = fake.items[:4]
    code, out, fake, _ = full_run(files, evidence, fake)
    assert code == 1
    assert (
        "deploy: failed 9 item(s) missing after deploy: Environment"
        " env_ledgerfabric, KQLDatabase kdb_events, KQLQueryset qs_events and 6 more"
    ) in out
    assert "upload files: not reached" in out
    assert fake.deleted


def test_three_missing_items_are_all_named(files: Path, evidence: Path) -> None:
    fake = FakeFabric()
    fake.items = fake.items[:5] + fake.items[8:]
    code, out, _, _ = full_run(files, evidence, fake)
    assert code == 1
    assert (
        "deploy: failed 3 item(s) missing after deploy: Environment"
        " env_ledgerfabric, KQLDatabase kdb_events, Notebook nb_bronze_load"
    ) in out
