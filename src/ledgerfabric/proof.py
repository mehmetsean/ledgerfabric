import argparse
import json
import os
import re
import secrets
import stat
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from ledgerfabric.batches import batch_sequence
from ledgerfabric.deploy import (
    ENVIRONMENTS,
    Api,
    DeployError,
    check_all,
    deploy,
    item_folders,
    load_named,
    parse_json,
    real_api,
)
from ledgerfabric.items import GUID
from ledgerfabric.monitor import CleanParser
from ledgerfabric.pipeline import clean
from ledgerfabric.proof_build import wheel_problem
from ledgerfabric.proof_counts import counts_verdict, expected_counts, row_counts
from ledgerfabric.proof_http import (
    Context,
    FabricCredential,
    HttpTransport,
    ProofError,
    Tokens,
    Transport,
    say,
)
from ledgerfabric.proof_steps import (
    DATABASE,
    JOB_DEADLINE,
    LIMIT,
    MAX_FILE_BYTES,
    MAX_TOTAL_BYTES,
    PREFIX,
    SHELL_LIMIT,
    SHELL_SHORT,
    activity_runs,
    check_proof_name,
    create_workspace,
    delete_workspace,
    find_workspaces,
    item_id,
    list_items,
    poll_job,
    run_queries,
    runs_verdict,
    start_job,
    upload_files,
)

ENV_NAMES = (
    "FABRIC_TENANT_ID",
    "FABRIC_CLIENT_ID",
    "FABRIC_CLIENT_SECRET",
    "FABRIC_CAPACITY_ID",
)
ID_NAMES = ("FABRIC_TENANT_ID", "FABRIC_CLIENT_ID", "FABRIC_CAPACITY_ID")
REFUSED_NAMES = (
    "FABRIC_API_ROOT_URL",
    "DEFAULT_API_ROOT_URL",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "ALL_PROXY",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "FABRIC_CICD_HTTP_TRACE_ENABLED",
    "FABRIC_CICD_HTTP_TRACE_FILE",
    "FABRIC_CICD_FILE_LOGGING_ENABLED",
)
EXPECTED_ROWS = {"events_received": 1, "lines_by_period": 0, "lines_by_account": 0}
MAX_FILES = 200
MAX_DEPTH = 4
SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}")
LAKEHOUSE = "ledger"
PIPELINE = "pl_ledger_daily"
EVENTHOUSE = "eh_ledger"
QUERYSET = "qs_events"
STEPS = (
    "create workspace",
    "deploy",
    "upload files",
    "run pipeline",
    "activity runs",
    "row counts",
    "kql queries",
    "delete workspace",
    "write evidence",
)
UNVERIFIED = "unverified: known limit"
EXIT_CODES = {"passed": 0, "failed": 1, UNVERIFIED: 3}
COUNTS = "row counts from the Delta logs of the lakehouse tables through OneLake"
NOTICE = (
    "Synthetic data. All rights reserved by Mehmet Tuzunkan. You may view this "
    "file and run the code to evaluate it. Commercial use needs a paid license: "
    "https://www.linkedin.com/in/mstuzunkan"
)
SCREENSHOTS = (
    "Workspace list with the proof workspace and its capacity",
    "Workspace item list after the deploy",
    "Lakehouse Files folder with schema/tables.json and the batch folder",
    "Pipeline run in the monitoring hub with each activity status",
    "SQL endpoint: SELECT COUNT(*) for bronze, silver and gold tables",
    "KQL queryset qs_events with the result of each tab",
    "Workspace list after the delete, without the proof workspace",
)


def load_queries(root: Path) -> list[tuple[str, str]]:
    folder = root / f"{QUERYSET}.KQLQueryset"
    data = load_named(folder, "RealTimeQueryset.json", parse_json)
    body = data.get("queryset") if isinstance(data, dict) else None
    tabs = body.get("tabs") if isinstance(body, dict) else None
    if not isinstance(tabs, list) or not tabs:
        raise DeployError("the queryset has no tabs")
    queries = []
    for tab in tabs:
        title = tab.get("title") if isinstance(tab, dict) else None
        text = tab.get("content") if isinstance(tab, dict) else None
        if not isinstance(title, str) or not isinstance(text, str) or not text.strip():
            raise DeployError("a queryset tab needs a title and a query text")
        queries.append((title, text))
    return queries


def expected_items(root: Path) -> set[tuple[str, str]]:
    return {(f.suffix.removeprefix("."), f.stem) for f in item_folders(root)}


def collect_files(folder: Path) -> tuple[list[tuple[str, Path]], str]:
    found: list[tuple[str, Path]] = []
    total = 0
    stack: list[tuple[Path, str, int]] = [(folder, "", 0)]
    try:
        top = os.lstat(folder)
    except (OSError, ValueError):
        raise ProofError("--files is not a folder") from None
    if not stat.S_ISDIR(top.st_mode):
        raise ProofError("--files is not a folder")
    while stack:
        here, prefix, depth = stack.pop()
        try:
            with os.scandir(here) as listing:
                entries = sorted(listing, key=lambda e: e.name)
        except OSError:
            raise ProofError(f"cannot list {clean(prefix or '--files')}") from None
        for entry in entries:
            rel = f"{prefix}{entry.name}"
            if not SEGMENT.fullmatch(entry.name):
                raise ProofError(f"unsupported name in --files: {clean(rel)}")
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError:
                raise ProofError(f"cannot read {clean(rel)}") from None
            if stat.S_ISDIR(info.st_mode) and depth < MAX_DEPTH:
                stack.append((Path(entry.path), f"{rel}/", depth + 1))
            elif stat.S_ISREG(info.st_mode) and 0 < info.st_size <= MAX_FILE_BYTES:
                found.append((rel, Path(entry.path)))
                total += info.st_size
            else:
                raise ProofError(
                    f"refusing {clean(rel)}: not a file of 1 to {MAX_FILE_BYTES}"
                    f" bytes or a folder within {MAX_DEPTH} levels"
                )
            if len(found) > MAX_FILES or total > MAX_TOTAL_BYTES:
                raise ProofError(
                    f"--files holds more than {MAX_FILES} files or "
                    f"{MAX_TOTAL_BYTES} bytes"
                )
    names = sorted(rel for rel, _ in found)
    folders = {
        n.split("/")[1] for n in names if n.count("/") >= 2 and n.startswith("batches/")
    }
    batch = folders.pop() if len(folders) == 1 else ""
    csv_files = [
        n for n in names if n.startswith(f"batches/{batch}/") and n.endswith(".csv")
    ]
    if (
        "schema/tables.json" not in names
        or folders
        or batch_sequence(batch) is None
        or not csv_files
    ):
        raise ProofError(
            "--files needs schema/tables.json and one folder batches/<batch_id>/"
            " with CSV files, named batch_<1 to 7 digits> with an optional"
            " _YYYY-MM, or batch_<YYYYMMDD>"
        )
    return sorted(found), batch


def read_credentials(environ: Mapping[str, str]) -> dict[str, str]:
    missing = [name for name in ENV_NAMES if not environ.get(name, "").strip()]
    if missing:
        raise ProofError(f"missing environment variable(s): {', '.join(missing)}")
    bad = [name for name in ID_NAMES if not GUID.fullmatch(environ[name].strip())]
    if bad:
        raise ProofError(f"not a GUID: {', '.join(bad)}")
    refused = sorted(
        {name for name in environ if name.upper() in REFUSED_NAMES}, key=str.upper
    )
    if refused:
        shown = ", ".join(clean(name, 40) for name in refused)
        raise ProofError(f"unset {shown} before a proof run")
    return {name: environ[name].strip() for name in ENV_NAMES}


def check_evidence(folder: Path) -> None:
    try:
        info = os.lstat(folder)
    except (OSError, ValueError):
        raise ProofError("--evidence is not a folder") from None
    if not stat.S_ISDIR(info.st_mode):
        raise ProofError("--evidence is not a folder")


def write_evidence(folder: Path, name: str, files: dict[str, str]) -> Path:
    check_evidence(folder)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        top = os.open(folder, flags)
        try:
            os.mkdir(name, 0o755, dir_fd=top)
            sub = os.open(name, flags, dir_fd=top)
        finally:
            os.close(top)
        try:
            for file_name, text in files.items():
                fd = os.open(
                    file_name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o644,
                    dir_fd=sub,
                )
                try:
                    data = text.encode("utf-8")
                    while data:
                        data = data[os.write(fd, data) :]
                finally:
                    os.close(fd)
        finally:
            os.close(sub)
    except OSError as error:
        raise ProofError(
            f"cannot write evidence: {clean(error.strerror or type(error).__name__)}"
        ) from None
    return folder / name


@dataclass
class Step:
    name: str
    status: str = "not reached"
    detail: str = ""


@dataclass
class Run:
    name: str
    capacity: str
    started: datetime
    steps: dict[str, Step] = field(
        default_factory=lambda: {name: Step(name) for name in STEPS}
    )
    space: str | None = None
    job: dict[str, Any] | None = None
    runs: list[dict[str, Any]] | None = None
    kql: list[dict[str, Any]] | None = None
    counts: list[dict[str, Any]] | None = None

    def mark(self, step: str, status: str, detail: str) -> None:
        self.steps[step] = Step(step, status, detail)

    def result(self, names: tuple[str, ...] = STEPS) -> str:
        found = {self.steps[name].status for name in names}
        if found == {"ok"}:
            return "passed"
        if found == {"ok", LIMIT}:
            return UNVERIFIED
        return "failed"


@dataclass
class Setup:
    root: Path
    environment: str
    items: set[tuple[str, str]]
    files_root: Path
    files: list[str]
    queries: list[tuple[str, str]]
    evidence: Path
    expected: dict[str, int | None]
    batch: str


def run_steps(ctx: Context, run: Run, setup: Setup, api: Api) -> None:
    current = STEPS[0]
    try:
        run.space = create_workspace(ctx, run.name, run.capacity)
        say(ctx.out, f"created workspace {run.name} id {run.space}")
        run.mark(current, "ok", run.space)
        current = "deploy"
        credential = FabricCredential(ctx.tokens)
        deploy(api, setup.root, setup.environment, run.space, credential)
        items = list_items(ctx, run.space)
        missing = sorted(setup.items - set(items))
        if missing:
            names = ", ".join(f"{kind} {name}" for kind, name in missing[:3])
            more = f" and {len(missing) - 3} more" if len(missing) > 3 else ""
            raise ProofError(
                f"{len(missing)} item(s) missing after deploy: {names}{more}"
            )
        run.mark(current, "ok", f"{len(setup.items)} items found")
        current = "upload files"
        lakehouse = item_id(items, "Lakehouse", LAKEHOUSE)
        count = upload_files(ctx, run.space, lakehouse, setup.files_root, setup.files)
        run.mark(current, "ok", f"{count} files")
        current = "run pipeline"
        pipeline = item_id(items, "DataPipeline", PIPELINE)
        job, wait = start_job(ctx, run.space, pipeline, setup.batch)
        say(ctx.out, f"started pipeline job {job}")
        run.job = poll_job(ctx, run.space, pipeline, job, wait)
        status = run.job["status"]
        run.mark(current, "ok" if status == "Completed" else "failed", status)
        current = "activity runs"
        run.runs = activity_runs(ctx, run.space, job, run.started)
        verdict, detail = runs_verdict(run.runs)
        run.mark(current, verdict, detail)
        if verdict == LIMIT and status == "Failed":
            run.mark("run pipeline", LIMIT, f"{status}, {SHELL_SHORT}")
        current = "row counts"
        try:
            run.counts = row_counts(ctx, run.space, lakehouse, setup.expected)
            good, detail = counts_verdict(run.counts)
            run.mark(current, "ok" if good else "failed", detail)
        except ProofError as error:
            run.mark(current, "failed", str(error))
        current = "kql queries"
        eventhouse = item_id(items, "Eventhouse", EVENTHOUSE)
        run.kql = run_queries(ctx, run.space, eventhouse, setup.queries)
        got = [r["rows"] for r in run.kql]
        want = [EXPECTED_ROWS[title] for title, _ in setup.queries]
        shown = ", ".join(str(n) for n in got)
        if got == want:
            run.mark(current, "ok", f"{len(got)} queries ran, rows: {shown}")
        else:
            expected = ", ".join(str(n) for n in want)
            run.mark(current, "failed", f"rows {shown}, expected {expected}")
    except ProofError as error:
        run.mark(current, "failed", str(error))
    except BaseException as error:
        run.mark(current, "failed", f"stopped by {type(error).__name__}")
        if not isinstance(error, Exception):
            raise


def remove(ctx: Context, run: Run) -> None:
    if run.space is None:
        found = find_workspaces(ctx, run.name)
        if not found:
            run.mark("delete workspace", "ok", "no workspace with the name exists")
            return
        if len(found) > 1:
            raise ProofError(f"{len(found)} workspaces hold the name; none deleted")
        run.space = found[0]
        say(ctx.out, f"found workspace {run.name} id {run.space} by its name")
    delete_workspace(ctx, run.space, run.name)
    run.mark("delete workspace", "ok", "gone: GET answers 404")


def finish(ctx: Context, run: Run, setup: Setup) -> None:
    where = f" id {run.space}" if run.space else ""
    leftover = (
        f"workspace {run.name}{where} on capacity {run.capacity} may still exist;"
        " delete it in the Fabric portal"
    )
    say(
        ctx.out,
        f"cleanup: deleting the proof workspace; if no 'delete workspace: ok'"
        f" line follows, {leftover}",
    )
    stopped: BaseException | None = None
    try:
        remove(ctx, run)
    except ProofError as error:
        run.mark("delete workspace", "failed", str(error))
    except BaseException as error:
        run.mark("delete workspace", "failed", f"stopped by {type(error).__name__}")
        if not isinstance(error, Exception):
            stopped = error
    if run.steps["delete workspace"].status != "ok":
        where = f" id {run.space}" if run.space else ""
        say(
            ctx.out,
            f"leftover: workspace {run.name}{where} on capacity {run.capacity} "
            "may still exist; delete it in the Fabric portal",
        )
    stamp = run.started.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = f"{stamp}-{run.name.removeprefix(PREFIX)}"
    try:
        path = write_evidence(setup.evidence, folder, evidence_files(run))
        run.mark("write evidence", "ok", folder)
        say(ctx.out, f"evidence written to {clean(path, 300)}")
    except ProofError as error:
        run.mark("write evidence", "failed", str(error))
    for step in run.steps.values():
        say(ctx.out, f"{step.name}: {step.status} {clean(step.detail, 200)}".rstrip())
    if run.result() == UNVERIFIED:
        say(ctx.out, f"known limit: {SHELL_LIMIT}")
    say(ctx.out, f"result: {run.result()}")
    if stopped is not None:
        raise stopped


def as_json(value: object) -> str:
    return json.dumps({"notice": NOTICE, "data": value}, indent=2) + "\n"


def error_text(value: object, key: str, limit: int) -> str | None:
    found = value.get(key) if isinstance(value, dict) else None
    return clean(found, limit) if isinstance(found, str) else None


def job_record(job: dict[str, Any] | None) -> object:
    if job is None:
        return None
    keys = ("id", "status", "startTimeUtc", "endTimeUtc")
    kept = {key: job.get(key) for key in keys}
    kept["errorCode"] = error_text(job.get("failureReason"), "errorCode", 80)
    return kept


def runs_record(runs: list[dict[str, Any]] | None) -> object:
    if runs is None:
        return None
    return [
        {
            "activityName": run["activityName"],
            "status": run["status"],
            "errorCode": error_text(run.get("error"), "errorCode", 80),
            "errorMessage": error_text(run.get("error"), "message", 300),
        }
        for run in runs
    ]


def evidence_files(run: Run) -> dict[str, str]:
    steps = [vars(step) for step in run.steps.values() if step.name in STEPS[:-1]]
    result = run.result(STEPS[:-1])
    limit = SHELL_LIMIT if result == UNVERIFIED else None
    lines = [NOTICE, "Screenshots to take by hand during the run:"]
    lines += [f"[ ] {item}" for item in SCREENSHOTS]
    return {
        "steps.json": as_json(
            {
                "workspace": run.name,
                "result": result,
                "known_limit": limit,
                "steps": steps,
            }
        ),
        "job_status.json": as_json(job_record(run.job)),
        "activity_runs.json": as_json(runs_record(run.runs)),
        "row_counts.json": as_json(run.counts),
        "kql_results.json": as_json(run.kql),
        "screenshots.txt": "\n".join(lines) + "\n",
    }


def expected_rows(queries: list[tuple[str, str]]) -> str:
    missing = [title for title, _ in queries if title not in EXPECTED_ROWS]
    if missing:
        raise DeployError(f"no expected row count for query {clean(missing[0], 40)}")
    counts = [str(EXPECTED_ROWS[title]) for title, _ in queries]
    return (
        ", ".join(counts[:-1]) + " and " + counts[-1] if len(counts) > 1 else counts[0]
    )


def plan_lines(root: Path, environment: str) -> list[str]:
    queries = load_queries(root)
    rows = expected_rows(queries)
    return [
        "dry run: nothing is sent and no credential is read",
        f"1 create workspace {PREFIX}<16 hex digits> on FABRIC_CAPACITY_ID",
        f"2 deploy {root.name}/ with fabric-cicd for environment {environment}",
        f"3 upload --files to the Files folder of lakehouse {LAKEHOUSE}"
        " (needs schema/tables.json and one folder batches/<batch_id>/)",
        f"4 run pipeline {PIPELINE} (jobType Pipeline) with batch_id set to"
        f" <batch_id>, poll for up to {int(JOB_DEADLINE // 60)} minutes, read the"
        " activity runs; wh_load_ledger is expected to fail because fabric-cicd"
        " 1.4.0 publishes the Warehouse as a shell only (ADR 18), so the best"
        " expected result is unverified: known limit, exit code 3; the cause of"
        " that failure is not checked",
        f"5 {COUNTS}: bronze and silver against batches/<batch_id>/,"
        " gold tables must exist",
        f"6 run the {len(queries)} queries of {QUERYSET} on {DATABASE} and expect"
        f" {rows} rows (no step loads events)",
        "7 delete the workspace in a finally block and confirm it is gone",
        "8 write the evidence folder under --evidence",
        f"a real run needs --execute, --files, --evidence, --confirm and"
        f" {', '.join(ENV_NAMES)}",
    ]


@dataclass
class Hooks:
    out: TextIO
    environ: Mapping[str, str]
    transport: Transport
    api: Callable[[], Api]
    clock: Callable[[], float]
    sleep: Callable[[float], None]
    now: Callable[[], datetime]
    name_hex: Callable[[], str]


def real_hooks() -> Hooks:
    return Hooks(
        out=sys.stdout,
        environ=os.environ,
        transport=HttpTransport(),
        api=real_api,
        clock=time.monotonic,
        sleep=time.sleep,
        now=lambda: datetime.now(UTC),
        name_hex=lambda: secrets.token_hex(8),
    )


def environment(value: str) -> str:
    if value not in ENVIRONMENTS:
        raise argparse.ArgumentTypeError(
            f"must be one of {', '.join(ENVIRONMENTS)}, not {clean(value, 20)}"
        )
    return value


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = CleanParser(prog="python -m ledgerfabric.proof")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--workspace", type=Path, default=Path("workspace"))
    parser.add_argument("--environment", type=environment, default="PPE")
    parser.add_argument("--files", type=Path)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--confirm")
    args = parser.parse_args(argv)
    extra = [args.files, args.evidence, args.confirm]
    if not args.execute and any(value is not None for value in extra):
        parser.error("--files, --evidence and --confirm need --execute")
    if args.execute and any(value is None for value in extra):
        parser.error("--execute needs --files, --evidence and --confirm")
    return args


def prepare(args: argparse.Namespace, hooks: Hooks) -> tuple[dict[str, str], Setup]:
    creds = read_credentials(hooks.environ)
    if args.confirm.strip().lower() != creds["FABRIC_CAPACITY_ID"].lower():
        raise ProofError("--confirm must repeat the capacity id in FABRIC_CAPACITY_ID")
    try:
        check_all(args.workspace, args.environment)
        items = expected_items(args.workspace)
        queries = load_queries(args.workspace)
        expected_rows(queries)
    except DeployError as error:
        raise ProofError(f"workspace check failed: {error}") from None
    problem = wheel_problem(args.workspace)
    if problem is not None:
        raise ProofError(problem)
    files, batch = collect_files(args.files)
    expected = expected_counts(args.files, batch)
    check_evidence(args.evidence)
    setup = Setup(
        args.workspace,
        args.environment,
        items,
        args.files,
        [rel for rel, _ in files],
        queries,
        args.evidence,
        expected,
        batch,
    )
    return creds, setup


def load_api(hooks: Hooks) -> Api:
    try:
        return hooks.api()
    except ImportError:
        raise ProofError("fabric-cicd is missing: install the deploy extra") from None


def execute(args: argparse.Namespace, hooks: Hooks) -> int:
    try:
        creds, setup = prepare(args, hooks)
        api = load_api(hooks)
        name = check_proof_name(PREFIX + hooks.name_hex())
    except ProofError as error:
        say(hooks.out, f"proof run refused: {error}")
        return 2
    tokens = Tokens(
        hooks.transport,
        hooks.clock,
        creds["FABRIC_TENANT_ID"],
        creds["FABRIC_CLIENT_ID"],
        creds["FABRIC_CLIENT_SECRET"],
    )
    ctx = Context(
        hooks.transport, tokens, hooks.clock, hooks.sleep, hooks.now, hooks.out
    )
    run = Run(name, creds["FABRIC_CAPACITY_ID"].lower(), hooks.now())
    say(hooks.out, f"target: capacity {run.capacity}, new workspace {name}")
    try:
        run_steps(ctx, run, setup, api)
    finally:
        finish(ctx, run, setup)
    return EXIT_CODES[run.result()]


def main(argv: list[str] | None = None, hooks: Hooks | None = None) -> int:
    hooks = hooks or real_hooks()
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if args.execute:
        return execute(args, hooks)
    try:
        lines = plan_lines(args.workspace, args.environment)
    except DeployError as error:
        say(hooks.out, f"proof plan failed: {error}")
        return 2
    for line in lines:
        say(hooks.out, line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
