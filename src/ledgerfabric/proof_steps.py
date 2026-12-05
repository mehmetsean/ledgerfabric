import errno
import os
import re
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

from ledgerfabric.pipeline import clean
from ledgerfabric.proof_http import (
    FABRIC,
    ONELAKE,
    POLL_SECONDS,
    STORAGE_SCOPE,
    Context,
    ProofError,
    call,
    fetch,
    kusto_uri,
    need_id,
    reply_json,
    retry_after,
    split_url,
)

PREFIX = "ledgerfabric-proof-"
PROOF_NAME = re.compile(r"ledgerfabric-proof-[0-9a-f]{16}")
JOB_DEADLINE = 3600.0
DELETE_DEADLINE = 300.0
DELETE_WAIT = 10
MAX_PAGES = 20
MAX_FILE_BYTES = 16 * 1024 * 1024
MAX_TOTAL_BYTES = 64 * 1024 * 1024
DATABASE = "kdb_events"
RUNNING = ("NotStarted", "InProgress")
FINISHED = ("Completed", "Failed", "Cancelled", "Deduped")
LAKE_NOTEBOOKS = ("nb_bronze_load", "nb_silver_merge", "nb_gold_build")
WAREHOUSE_STEP = "wh_load_ledger"
QUALITY_STEP = "nb_quality"
SHELL_LIMIT = (
    "wh_load_ledger failed and its cause is not checked; fabric-cicd 1.4.0"
    " publishes a Warehouse as a shell only, see ADR 18 and the error in"
    " activity_runs.json"
)
SHELL_SHORT = "wh_load_ledger failed, cause not checked, see ADR 18"
OK = "ok"
LIMIT = "known limit"
FAILED = "failed"


def check_proof_name(name: object) -> str:
    if not isinstance(name, str) or not PROOF_NAME.fullmatch(name):
        raise ProofError(
            f"refusing to delete workspace {clean(name)}: the name is not "
            f"{PREFIX} and 16 hex digits"
        )
    return name


def create_workspace(ctx: Context, name: str, capacity: str) -> str:
    check_proof_name(name)
    body = {
        "displayName": name,
        "capacityId": capacity,
        "description": "ledgerfabric proof run, deleted at the end",
    }
    url = f"{FABRIC}/workspaces"
    data = fetch(ctx, "POST", url, "create workspace", ok=(201,), body=body)
    if not isinstance(data, dict) or data.get("displayName") != name:
        raise ProofError("create workspace reply does not name the new workspace")
    return need_id(data.get("id"), "workspace id")


def list_items(ctx: Context, space: str) -> dict[tuple[str, str], str]:
    found: dict[tuple[str, str], str] = {}
    url = f"{FABRIC}/workspaces/{space}/items"
    for _ in range(MAX_PAGES):
        data = fetch(ctx, "GET", url, "list items")
        items = data.get("value") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise ProofError("list items reply has no value list")
        for item in items:
            if not isinstance(item, dict):
                raise ProofError("list items reply holds a non-object item")
            kind, name = item.get("type"), item.get("displayName")
            if isinstance(kind, str) and isinstance(name, str):
                found[(kind, name)] = need_id(item.get("id"), "item id")
        more = data.get("continuationToken")
        if not more:
            return found
        if not isinstance(more, str):
            raise ProofError("continuationToken is not a text")
        token = quote(more, safe="")
        url = f"{FABRIC}/workspaces/{space}/items?continuationToken={token}"
    raise ProofError(f"list items has more than {MAX_PAGES} pages")


def find_workspaces(ctx: Context, name: str) -> list[str]:
    check_proof_name(name)
    found: list[str] = []
    url = f"{FABRIC}/workspaces"
    for _ in range(MAX_PAGES):
        data = fetch(ctx, "GET", url, "list workspaces")
        spaces = data.get("value") if isinstance(data, dict) else None
        if not isinstance(spaces, list):
            raise ProofError("list workspaces reply has no value list")
        for space in spaces:
            if isinstance(space, dict) and space.get("displayName") == name:
                found.append(need_id(space.get("id"), "workspace id"))
        more = data.get("continuationToken")
        if not more:
            return found
        if not isinstance(more, str):
            raise ProofError("continuationToken is not a text")
        url = f"{FABRIC}/workspaces?continuationToken={quote(more, safe='')}"
    raise ProofError(f"list workspaces has more than {MAX_PAGES} pages")


def item_id(items: dict[tuple[str, str], str], kind: str, name: str) -> str:
    if (kind, name) not in items:
        raise ProofError(f"the workspace has no {kind} named {name}")
    return items[(kind, name)]


def read_under(root: Path, rel: str) -> bytes:
    parts = rel.split("/")
    folder = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    opened: list[int] = []
    try:
        opened.append(os.open(root, folder))
        for part in parts[:-1]:
            opened.append(os.open(part, folder, dir_fd=opened[-1]))
        plain = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        fd = os.open(parts[-1], plain, dir_fd=opened[-1])
        opened.append(fd)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ProofError(f"refusing {clean(rel)}: a link or not a plain file")
        chunks = []
        left = MAX_FILE_BYTES + 1
        while left > 0:
            chunk = os.read(fd, left)
            if not chunk:
                break
            chunks.append(chunk)
            left -= len(chunk)
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ProofError(
                f"refusing {clean(rel)}: a link or not a plain file"
            ) from None
        reason = clean(error.strerror or type(error).__name__)
        raise ProofError(f"cannot read {clean(rel)}: {reason}") from None
    finally:
        for number in opened:
            os.close(number)
    data = b"".join(chunks)
    if not 0 < len(data) <= MAX_FILE_BYTES:
        raise ProofError(f"refusing {clean(rel)}: not 1 to {MAX_FILE_BYTES} bytes")
    return data


def upload_files(
    ctx: Context, space: str, lakehouse: str, root: Path, files: list[str]
) -> int:
    total = 0
    for rel in files:
        data = read_under(root, rel)
        total += len(data)
        if total > MAX_TOTAL_BYTES:
            raise ProofError(f"--files grew over {MAX_TOTAL_BYTES} bytes")
        base = f"{ONELAKE}/{space}/{lakehouse}/Files/{quote(rel)}"
        what = f"upload {rel}"
        call(ctx, "PUT", f"{base}?resource=file", what, (201,), scope=STORAGE_SCOPE)
        append = f"{base}?action=append&position=0"
        call(ctx, "PATCH", append, what, (202,), raw=data, scope=STORAGE_SCOPE)
        flush = f"{base}?action=flush&position={len(data)}"
        call(ctx, "PATCH", flush, what, (200,), scope=STORAGE_SCOPE)
    return len(files)


def start_job(ctx: Context, space: str, pipeline: str, batch: str) -> tuple[str, int]:
    url = (
        f"{FABRIC}/workspaces/{space}/items/{pipeline}/jobs/instances?jobType=Pipeline"
    )
    body = {"executionData": {"parameters": {"batch_id": batch}}}
    reply = call(ctx, "POST", url, "start pipeline", (202,), body=body)
    where = reply.headers.get("location", "")
    expected = f"/v1/workspaces/{space}/items/{pipeline}/jobs/instances/"
    try:
        _, path = split_url(where)
    except ProofError:
        raise ProofError("start pipeline reply has no usable Location") from None
    if not path.lower().startswith(expected):
        raise ProofError("start pipeline Location points to another item")
    job = need_id(path[len(expected) :], "job instance id")
    return job, retry_after(reply, POLL_SECONDS)


def poll_job(
    ctx: Context, space: str, pipeline: str, job: str, wait: int
) -> dict[str, Any]:
    url = f"{FABRIC}/workspaces/{space}/items/{pipeline}/jobs/instances/{job}"
    deadline = ctx.clock() + JOB_DEADLINE
    while True:
        left = deadline - ctx.clock()
        if left <= 0:
            minutes = int(JOB_DEADLINE // 60)
            raise ProofError(f"the pipeline job did not finish in {minutes} minutes")
        ctx.sleep(min(wait, left))
        reply = call(ctx, "GET", url, "job status", until=deadline)
        data = reply_json(reply, "job status reply")
        status = data.get("status") if isinstance(data, dict) else None
        if isinstance(data, dict) and status in FINISHED:
            return data
        if status not in RUNNING:
            raise ProofError(f"unknown job status {clean(status)}")
        wait = retry_after(reply, POLL_SECONDS)


def stamp(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def activity_runs(
    ctx: Context, space: str, job: str, started: datetime
) -> list[dict[str, Any]]:
    runs_url = f"{FABRIC}/workspaces/{space}/datapipelines/pipelineruns/{job}"
    url = f"{runs_url}/queryactivityruns"
    body = {
        "filters": [],
        "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
        "lastUpdatedAfter": stamp(started - timedelta(hours=1)),
        "lastUpdatedBefore": stamp(ctx.now() + timedelta(hours=1)),
    }
    data = fetch(ctx, "POST", url, "activity runs", body=body)
    runs = data.get("value") if isinstance(data, dict) else data
    if not isinstance(runs, list):
        raise ProofError("activity runs reply is not a list")
    for run in runs:
        if not isinstance(run, dict) or not all(
            isinstance(run.get(key), str) for key in ("activityName", "status")
        ):
            raise ProofError("an activity run has no activityName or status text")
    return runs


def allowed_statuses(name: str, shell: bool) -> tuple[str, ...]:
    if name == WAREHOUSE_STEP:
        return ("Failed",) if shell else ("Succeeded",)
    if name == QUALITY_STEP:
        return ("Skipped",) if shell else ("Succeeded",)
    if name == "fail_warehouse" and shell:
        return ("Succeeded", "Failed", "Skipped")
    if name.startswith("fail_"):
        return ("Skipped",)
    return ("Succeeded",)


def runs_verdict(runs: list[dict[str, Any]]) -> tuple[str, str]:
    if not runs:
        return FAILED, "no activity runs"
    seen: dict[str, list[str]] = {}
    for run in runs:
        seen.setdefault(run["activityName"], []).append(run["status"])
    needed = [*LAKE_NOTEBOOKS, WAREHOUSE_STEP]
    missing = [name for name in needed if name not in seen]
    shell = WAREHOUSE_STEP in seen and set(seen[WAREHOUSE_STEP]) == {"Failed"}
    if not shell and WAREHOUSE_STEP in seen and QUALITY_STEP not in seen:
        missing.append(QUALITY_STEP)
    bad = [
        clean(name, 40)
        for name, statuses in seen.items()
        if any(s not in allowed_statuses(name, shell) for s in statuses)
    ]
    parts = []
    if bad:
        shown = ", ".join(bad[:10])
        parts.append(f"{len(bad)} of {len(seen)} activities not as expected: {shown}")
    if missing:
        parts.append(f"missing: {', '.join(missing)}")
    if parts:
        return FAILED, "; ".join(parts)
    if shell:
        return LIMIT, (
            f"{SHELL_SHORT}; {QUALITY_STEP} did not run;"
            f" {', '.join(LAKE_NOTEBOOKS)} Succeeded"
        )
    return OK, f"{len(runs)} activity runs, the five main activities Succeeded"


def run_queries(
    ctx: Context, space: str, eventhouse: str, queries: list[tuple[str, str]]
) -> list[dict[str, Any]]:
    url = f"{FABRIC}/workspaces/{space}/eventhouses/{eventhouse}"
    data = fetch(ctx, "GET", url, "get eventhouse")
    props = data.get("properties") if isinstance(data, dict) else None
    uri = kusto_uri(props.get("queryServiceUri") if isinstance(props, dict) else None)
    results = []
    for title, text in queries:
        title = clean(title, 40)
        body = {"db": DATABASE, "csl": text}
        found = fetch(
            ctx,
            "POST",
            f"{uri}/v1/rest/query",
            f"query {title}",
            body=body,
            scope=f"{uri}/.default",
        )
        tables = found.get("Tables") if isinstance(found, dict) else None
        first = tables[0] if isinstance(tables, list) and tables else None
        rows = first.get("Rows") if isinstance(first, dict) else None
        if not isinstance(rows, list):
            raise ProofError(f"query {title} reply has no Tables[0].Rows list")
        results.append({"title": title, "rows": len(rows)})
    return results


def delete_workspace(ctx: Context, space: str, name: str) -> None:
    check_proof_name(name)
    url = f"{FABRIC}/workspaces/{need_id(space, 'workspace id')}"
    data = fetch(ctx, "GET", url, "read workspace before delete")
    shown = data.get("displayName") if isinstance(data, dict) else None
    check_proof_name(shown)
    if shown != name:
        raise ProofError("refusing to delete: the workspace id holds another name")
    call(ctx, "DELETE", url, "delete workspace")
    deadline = ctx.clock() + DELETE_DEADLINE
    while ctx.clock() < deadline:
        reply = call(ctx, "GET", url, "confirm delete", (200, 404))
        if reply.status == 404:
            return
        ctx.sleep(min(DELETE_WAIT, max(deadline - ctx.clock(), 0)))
    raise ProofError("the workspace still answers after the delete")
