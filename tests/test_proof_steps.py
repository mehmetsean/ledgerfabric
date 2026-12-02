import json
import re
from pathlib import Path

import pytest

from ledgerfabric.proof_http import ProofError, Reply, Request
from ledgerfabric.proof_steps import (
    JOB_DEADLINE,
    MAX_PAGES,
    MAX_ROWS_KEPT,
    activity_runs,
    create_workspace,
    item_id,
    list_items,
    poll_job,
    run_queries,
    runs_verdict,
    stamp,
    start_job,
    upload_files,
)
from proof_tools import (
    API,
    CAPACITY,
    EH,
    JOB,
    KUSTO,
    LH,
    NAME,
    PL,
    REFUSED,
    SMALL_ITEMS,
    START,
    WS,
    FakeFabric,
    make_context,
    reply,
)
from proof_tools import no_sockets as no_sockets


def test_create_sends_the_name_and_capacity() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    assert create_workspace(ctx, NAME, CAPACITY) == WS
    sent = fake.requests[-1]
    assert sent.url == f"{API}/workspaces"
    assert json.loads(sent.body or b"") == {
        "displayName": NAME,
        "capacityId": CAPACITY,
        "description": "ledgerfabric proof run, deleted at the end",
    }


def test_create_refuses_a_bad_name_before_any_call() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(REFUSED.format("x"))):
        create_workspace(ctx, "x", CAPACITY)
    assert fake.requests == []


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (
            reply(201, {"displayName": "other", "id": WS}),
            "create workspace reply does not name the new workspace",
        ),
        (reply(201, []), "create workspace reply does not name the new workspace"),
        (reply(201, {"displayName": NAME, "id": "x"}), "workspace id is not a GUID"),
        (
            reply(200, {"displayName": NAME, "id": WS}),
            "create workspace failed: HTTP 200",
        ),
        (Reply(201, {}, b"{"), "create workspace reply is not valid JSON"),
    ],
)
def test_create_refuses_odd_replies(answer: Reply, message: str) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: answer if r.url.endswith("/workspaces") else None
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        create_workspace(ctx, NAME, CAPACITY)


def test_list_items_follows_the_continuation_token() -> None:
    fake = FakeFabric()
    pages = [
        reply(200, {"value": SMALL_ITEMS[:1], "continuationToken": "a b/c"}),
        reply(200, {"value": SMALL_ITEMS[1:], "continuationToken": ""}),
    ]
    fake.hook = lambda r: pages.pop(0) if "/items" in r.url else None
    ctx, _ = make_context(fake)
    found = list_items(ctx, WS)
    assert found == {
        ("Lakehouse", "ledger"): LH,
        ("DataPipeline", "pl_ledger_daily"): PL,
        ("Eventhouse", "eh_ledger"): EH,
        ("Notebook", "nb_quality"): WS,
    }
    assert fake.calls()[1] == (
        f"GET {API}/workspaces/{WS}/items?continuationToken=a%20b%2Fc"
    )


def test_list_items_stops_after_the_page_cap() -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(200, {"value": [], "continuationToken": "more"})
    ctx, _ = make_context(fake)
    message = f"list items has more than {MAX_PAGES} pages"
    with pytest.raises(ProofError, match=re.escape(message)):
        list_items(ctx, WS)
    assert len(fake.calls()) == MAX_PAGES


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ({}, "list items reply has no value list"),
        ({"value": [1]}, "list items reply holds a non-object item"),
        (
            {"value": [{"type": "Lakehouse", "displayName": "x", "id": "1"}]},
            "item id is not a GUID",
        ),
        ({"value": [], "continuationToken": 5}, "continuationToken is not a text"),
    ],
)
def test_list_items_refuses_odd_replies(body: object, message: str) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(200, body)
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        list_items(ctx, WS)


def test_item_id_names_a_missing_item() -> None:
    assert item_id({("Lakehouse", "ledger"): LH}, "Lakehouse", "ledger") == LH
    message = "the workspace has no Lakehouse named lake"
    with pytest.raises(ProofError, match=re.escape(message)):
        item_id({("Lakehouse", "ledger"): LH}, "Lakehouse", "lake")


def test_upload_creates_appends_and_flushes_each_file(tmp_path: Path) -> None:
    (tmp_path / "a.csv").write_bytes(b"x,y\n1,2\n")
    (tmp_path / "t.json").write_bytes(b"{}")
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    files = [
        ("batches/b1/a.csv", tmp_path / "a.csv"),
        ("schema/t.json", tmp_path / "t.json"),
    ]
    assert upload_files(ctx, WS, LH, files) == 2
    base = f"https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}/Files"
    assert fake.calls() == [
        f"PUT {base}/batches/b1/a.csv?resource=file",
        f"PATCH {base}/batches/b1/a.csv?action=append&position=0",
        f"PATCH {base}/batches/b1/a.csv?action=flush&position=8",
        f"PUT {base}/schema/t.json?resource=file",
        f"PATCH {base}/schema/t.json?action=append&position=0",
        f"PATCH {base}/schema/t.json?action=flush&position=2",
    ]
    assert fake.uploads == {"batches/b1/a.csv": b"x,y\n1,2\n", "schema/t.json": b"{}"}
    storage = [r for r in fake.requests if "onelake" in r.url]
    assert all(r.headers["x-ms-version"] == "2021-06-08" for r in storage)
    assert all(
        r.headers["Authorization"] == "Bearer tok:https://storage.azure.com/.default"
        for r in storage
    )


def test_upload_refuses_a_file_swapped_for_a_link(tmp_path: Path) -> None:
    (tmp_path / "real.csv").write_bytes(b"a")
    (tmp_path / "a.csv").symlink_to(tmp_path / "real.csv")
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    message = "a.csv is not a regular file"
    with pytest.raises(ProofError, match=re.escape(message)):
        upload_files(ctx, WS, LH, [("a.csv", tmp_path / "a.csv")])
    assert fake.requests == []


def test_upload_stops_on_a_failed_append(tmp_path: Path) -> None:
    (tmp_path / "a.csv").write_bytes(b"a")
    fake = FakeFabric()
    fake.hook = lambda r: reply(403) if "append" in r.url else None
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape("upload a.csv failed: HTTP 403")):
        upload_files(ctx, WS, LH, [("a.csv", tmp_path / "a.csv")])
    assert not any("flush" in r.url for r in fake.requests)


def test_start_job_reads_the_job_id_and_wait() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    assert start_job(ctx, WS, PL) == (JOB, 20)
    assert fake.calls() == [
        f"POST {API}/workspaces/{WS}/items/{PL}/jobs/instances?jobType=Pipeline"
    ]


@pytest.mark.parametrize(
    ("location", "message"),
    [
        ("", "start pipeline reply has no usable Location"),
        (
            f"https://evil.example/v1/workspaces/{WS}/items/{PL}/jobs/instances/{JOB}",
            "start pipeline reply has no usable Location",
        ),
        (
            f"{API}/workspaces/{WS}/items/{LH}/jobs/instances/{JOB}",
            "start pipeline Location points to another item",
        ),
        (
            f"{API}/workspaces/{WS}/items/{PL}/jobs/instances/{JOB}?x=1",
            "job instance id is not a GUID",
        ),
        (
            f"{API}/workspaces/{WS}/items/{PL}/jobs/instances/",
            "job instance id is not a GUID",
        ),
    ],
)
def test_start_job_refuses_odd_locations(location: str, message: str) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(202, headers={"location": location})
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        start_job(ctx, WS, PL)


def test_start_job_accepts_upper_case_ids_in_the_location() -> None:
    fake = FakeFabric()
    where = f"{API}/workspaces/{WS.upper()}/items/{PL}/jobs/instances/{JOB.upper()}"
    fake.hook = lambda r: reply(202, headers={"location": where})
    ctx, _ = make_context(fake)
    assert start_job(ctx, WS, PL) == (JOB, 30)


def test_poll_waits_then_returns_the_final_status() -> None:
    fake = FakeFabric()
    fake.statuses = ["NotStarted", "InProgress", "Failed"]
    ctx, clock = make_context(fake)
    assert poll_job(ctx, WS, PL, JOB, 20)["status"] == "Failed"
    assert clock.sleeps == [20, 30, 30]
    assert len(fake.calls()) == 3


@pytest.mark.parametrize("status", ["Completed", "Failed", "Cancelled", "Deduped"])
def test_each_final_status_ends_the_poll(status: str) -> None:
    fake = FakeFabric()
    fake.statuses = [status]
    ctx, _ = make_context(fake)
    assert poll_job(ctx, WS, PL, JOB, 5)["status"] == status


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ({"status": "Paused"}, "unknown job status Paused"),
        ({}, "unknown job status None"),
        ([], "unknown job status None"),
    ],
)
def test_poll_stops_on_an_unknown_status(body: object, message: str) -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(200, body)
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        poll_job(ctx, WS, PL, JOB, 5)


def test_poll_stops_at_the_deadline() -> None:
    fake = FakeFabric()
    fake.statuses = ["InProgress"]
    ctx, clock = make_context(fake)
    message = "the pipeline job did not finish in 60 minutes"
    with pytest.raises(ProofError, match=re.escape(message)):
        poll_job(ctx, WS, PL, JOB, 30)
    assert sum(clock.sleeps) == JOB_DEADLINE
    assert len(fake.calls()) == int(JOB_DEADLINE // 30)


def test_activity_runs_send_the_window_and_read_a_list() -> None:
    fake = FakeFabric()
    ctx, clock = make_context(fake)
    clock.t += 600
    runs = activity_runs(ctx, WS, JOB, START)
    assert [r["activityName"] for r in runs] == ["nb_bronze_load", "nb_silver_merge"]
    sent = fake.requests[-1]
    assert sent.url == (
        f"{API}/workspaces/{WS}/datapipelines/pipelineruns/{JOB}/queryactivityruns"
    )
    assert json.loads(sent.body or b"") == {
        "filters": [],
        "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
        "lastUpdatedAfter": "2026-12-01T08:30:00Z",
        "lastUpdatedBefore": "2026-12-01T10:40:00Z",
    }


def test_activity_runs_also_read_a_value_list() -> None:
    fake = FakeFabric()
    fake.runs = {"value": [{"activityName": "a", "status": "Failed"}]}
    ctx, _ = make_context(fake)
    assert activity_runs(ctx, WS, JOB, START) == [
        {"activityName": "a", "status": "Failed"}
    ]


@pytest.mark.parametrize(
    ("runs", "message"),
    [
        ({"value": 1}, "activity runs reply is not a list"),
        ("x", "activity runs reply is not a list"),
        ([1], "an activity run has no activityName or status text"),
        ([{"activityName": "a"}], "an activity run has no activityName or status text"),
        (
            [{"activityName": 1, "status": "Succeeded"}],
            "an activity run has no activityName or status text",
        ),
    ],
)
def test_activity_runs_refuse_odd_replies(runs: object, message: str) -> None:
    fake = FakeFabric()
    fake.runs = runs
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        activity_runs(ctx, WS, JOB, START)


def test_the_runs_verdict_needs_runs_and_every_run_succeeded() -> None:
    ok = {"activityName": "a", "status": "Succeeded"}
    bad = {"activityName": "b\n", "status": "Failed"}
    skip = {"activityName": "c", "status": "Skipped"}
    assert runs_verdict([]) == (False, "no activity runs")
    assert runs_verdict([ok]) == (True, "1 activity runs Succeeded")
    assert runs_verdict([ok, bad, skip]) == (
        False,
        "2 of 3 not Succeeded: b\\x0a, c",
    )


def test_stamp_converts_to_utc() -> None:
    from datetime import timedelta, timezone

    moment = START.astimezone(timezone(timedelta(hours=3)))
    assert stamp(moment) == "2026-12-01T09:30:00Z"


def test_queries_run_on_the_eventhouse_query_uri() -> None:
    fake = FakeFabric()
    fake.rows = [[i] for i in range(MAX_ROWS_KEPT + 5)]
    ctx, _ = make_context(fake)
    got = run_queries(ctx, WS, EH, [("one", "T | count"), ("two\u202e", "T")])
    assert [(r["title"], r["rows"], len(r["first_rows"])) for r in got] == [
        ("one", MAX_ROWS_KEPT + 5, MAX_ROWS_KEPT),
        ("two\\u202e", MAX_ROWS_KEPT + 5, MAX_ROWS_KEPT),
    ]
    sent = [r for r in fake.requests if "kusto" in r.url]
    assert [r.url for r in sent] == [f"{KUSTO}/v1/rest/query"] * 2
    assert json.loads(sent[0].body or b"") == {"db": "kdb_events", "csl": "T | count"}
    assert sent[0].headers["Authorization"] == f"Bearer tok:{KUSTO}/.default"


@pytest.mark.parametrize(
    ("eventhouse", "answer", "message"),
    [
        ({}, None, "queryServiceUri is not a text"),
        (
            {"properties": {"queryServiceUri": "https://evil.example"}},
            None,
            "queryServiceUri is not a Fabric Kusto address",
        ),
        (
            {"properties": {"queryServiceUri": KUSTO}},
            {"Tables": []},
            "query one reply has no Tables[0].Rows list",
        ),
        (
            {"properties": {"queryServiceUri": KUSTO}},
            {"Tables": [{"Rows": 3}]},
            "query one reply has no Tables[0].Rows list",
        ),
        (
            {"properties": {"queryServiceUri": KUSTO}},
            [],
            "query one reply has no Tables[0].Rows list",
        ),
    ],
)
def test_queries_refuse_odd_replies(
    eventhouse: object, answer: object, message: str
) -> None:
    fake = FakeFabric()

    def hook(request: Request) -> Reply | None:
        if request.url.endswith(f"/eventhouses/{EH}"):
            return reply(200, eventhouse)
        if "kusto" in request.url:
            return reply(200, answer)
        return None

    fake.hook = hook
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(message)):
        run_queries(ctx, WS, EH, [("one", "T")])
