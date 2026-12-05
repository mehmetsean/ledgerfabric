import io
import json
import shutil
import socket
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from ledgerfabric.deploy import Api
from ledgerfabric.proof import NOTICE, Hooks
from ledgerfabric.proof_build import ENVIRONMENT, LIBRARIES, WHEEL
from ledgerfabric.proof_http import Context, Reply, Request, Tokens

WS = "aaaaaaaa-0000-1111-2222-bbbbbbbbbbbb"
LH = "11111111-aaaa-bbbb-cccc-000000000001"
PL = "11111111-aaaa-bbbb-cccc-000000000002"
EH = "11111111-aaaa-bbbb-cccc-000000000003"
JOB = "f2d65699-dd22-4889-980c-15226deb0e1b"
TENANT = "11111111-2222-3333-4444-555555555555"
CLIENT = "66666666-7777-8888-9999-000000000000"
CAPACITY = "cccccccc-dddd-eeee-ffff-000000000000"
SECRET = "hunter2-not-a-real-secret"
NAME = "ledgerfabric-proof-0123456789abcdef"
KUSTO = "https://trd-abc123.z5.kusto.fabric.microsoft.com"
API = "https://api.fabric.microsoft.com/v1"
START = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)

REFUSED = (
    "refusing to delete workspace {}: the name is not ledgerfabric-proof- "
    "and 16 hex digits"
)

ROOT = Path(__file__).resolve().parent.parent
BATCH = "batch_001_2025-01"
ENV = {
    "FABRIC_TENANT_ID": TENANT,
    "FABRIC_CLIENT_ID": CLIENT,
    "FABRIC_CLIENT_SECRET": SECRET,
    "FABRIC_CAPACITY_ID": CAPACITY,
}
STAMP = "20261201T093000Z-0123456789abcdef"
CLEANUP = (
    "cleanup: deleting the proof workspace; if no 'delete workspace: ok' line"
    " follows, workspace ledgerfabric-proof-0123456789abcdef{} on capacity"
    " cccccccc-dddd-eeee-ffff-000000000000 may still exist; delete it in the"
    " Fabric portal"
)

SMALL_ITEMS: list[object] = [
    {"id": LH, "type": "Lakehouse", "displayName": "ledger"},
    {"id": PL, "type": "DataPipeline", "displayName": "pl_ledger_daily"},
    {"id": EH, "type": "Eventhouse", "displayName": "eh_ledger"},
    {"type": "Notebook", "displayName": "nb_quality", "id": WS},
    {"type": "SQLEndpoint", "id": WS},
]
OTHER_ITEMS: list[object] = [
    {"id": f"22222222-0000-0000-0000-{n:012d}", "type": kind, "displayName": name}
    for n, (kind, name) in enumerate(
        [
            ("Environment", "env_ledgerfabric"),
            ("KQLDatabase", "kdb_events"),
            ("Notebook", "nb_bronze_load"),
            ("Notebook", "nb_gold_build"),
            ("Notebook", "nb_maintenance"),
            ("Notebook", "nb_silver_merge"),
            ("Notebook", "nb_stream_events"),
            ("KQLQueryset", "qs_events"),
            ("Warehouse", "wh_ledger"),
        ]
    )
]

Hook = Callable[[Request], Reply | None]

SPEC = json.loads((ROOT / "config" / "tables.json").read_text(encoding="utf-8"))
KEYS_IN_BATCH = {
    "journal_lines": ["L1", "L2", "L1"],
    "ar_invoices": ["I1"],
    "ar_receipts": ["R1"],
    "ap_invoices": ["P1", "P2"],
    "ap_payments": [],
}
EXPECTED: dict[str, int | None] = {
    "bronze_journal_lines": 3,
    "silver_journal_lines": 2,
    "bronze_ar_invoices": 1,
    "silver_ar_invoices": 1,
    "bronze_ar_receipts": 1,
    "silver_ar_receipts": 1,
    "bronze_ap_invoices": 2,
    "silver_ap_invoices": 2,
    "bronze_ap_payments": 0,
    "silver_ap_payments": 0,
    "gold_trial_balance": None,
    "gold_ar_open_items": None,
    "gold_ap_open_items": None,
}
GOLD_ROWS = 4


def add(path: str, rows: int) -> dict[str, object]:
    stats = json.dumps({"numRecords": rows, "minValues": {}, "maxValues": {}})
    return {"add": {"path": path, "size": 10, "dataChange": True, "stats": stats}}


def remove(path: str) -> dict[str, object]:
    return {"remove": {"path": path, "dataChange": True}}


def commit(*actions: dict[str, object]) -> bytes:
    head = [{"commitInfo": {"operation": "WRITE"}}]
    return "".join(json.dumps(a) + "\n" for a in [*head, *actions]).encode()


def table_log(table: str) -> list[bytes]:
    want = EXPECTED[table]
    if want is None:
        return [
            commit({"protocol": {"minReaderVersion": 1}}, add("g.parquet", GOLD_ROWS))
        ]
    return [
        commit({"metaData": {"id": "m"}}, add("a.parquet", 7), add("b.parquet", 1)),
        commit(remove("a.parquet"), remove("b.parquet"), add("c.parquet", want)),
    ]


@pytest.fixture(autouse=True)
def no_sockets(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("a proof test tried to use the network")

    for name in ("connect", "connect_ex", "sendto", "sendmsg"):
        monkeypatch.setattr(socket.socket, name, refuse)
    yield


@pytest.fixture
def loopback_only(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    real = socket.socket.connect

    def local(sock: socket.socket, address: Any) -> None:
        if not (isinstance(address, tuple) and address[0] == "127.0.0.1"):
            raise AssertionError("a proof test tried to use the network")
        real(sock, address)

    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("a proof test tried to use the network")

    monkeypatch.setattr(socket.socket, "connect", local)
    for name in ("connect_ex", "sendto", "sendmsg"):
        monkeypatch.setattr(socket.socket, name, refuse)
    yield


class Clock:
    def __init__(self) -> None:
        self.t = 5000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds

    def now(self) -> datetime:
        return START + timedelta(seconds=self.t - 5000.0)


def reply(
    status: int, body: object = None, headers: dict[str, str] | None = None
) -> Reply:
    data = b"" if body is None else json.dumps(body).encode()
    return Reply(status, headers or {}, data)


MAIN_RUNS = (
    "nb_bronze_load",
    "nb_silver_merge",
    "nb_gold_build",
    "wh_load_ledger",
    "nb_quality",
)


class FakeFabric:
    def __init__(self) -> None:
        self.requests: list[Request] = []
        self.names: dict[str, str] = {}
        self.deleted = False
        self.statuses = ["InProgress", "Completed"]
        self.runs: object = [
            {"activityName": name, "status": "Succeeded"} for name in MAIN_RUNS
        ]
        self.rows: list[list[object]] | None = None
        self.items: list[object] = [*SMALL_ITEMS, *OTHER_ITEMS]
        self.hook: Hook | None = None
        self.uploads: dict[str, bytes] = {}
        self.logs: dict[str, list[bytes | None]] = {
            name: list(table_log(name)) for name in EXPECTED
        }
        self.checkpoints: dict[str, bytes] = {}

    def send(self, request: Request) -> Reply:
        self.requests.append(request)
        if self.hook is not None and "oauth2" not in request.url:
            found = self.hook(request)
            if found is not None:
                return found
        return self.route(request)

    def calls(self) -> list[str]:
        out = []
        for r in self.requests:
            if "oauth2" in r.url:
                continue
            out.append(f"{r.method} {r.url}")
        return out

    def route(self, request: Request) -> Reply:
        parts = urlsplit(request.url)
        path, query = parts.path, parse_qs(parts.query)
        method = request.method
        if parts.hostname == "login.microsoftonline.com":
            scope = parse_qs((request.body or b"").decode())["scope"][0]
            return reply(200, {"access_token": f"tok:{scope}", "expires_in": 3600})
        if parts.hostname == "onelake.dfs.fabric.microsoft.com" and "/Tables/" in path:
            table, _, name = path.split("/Tables/", 1)[1].split("/")
            log = self.logs.get(table, [])
            if method == "GET" and name == "_last_checkpoint":
                if table in self.checkpoints:
                    return Reply(200, {}, self.checkpoints[table])
                return reply(404, {"errorCode": "PathNotFound"})
            version = int(name.removesuffix(".json"))
            found = log[version] if method == "GET" and version < len(log) else None
            if found is None:
                return reply(404, {"errorCode": "PathNotFound"})
            return Reply(200, {}, found)
        if parts.hostname == "onelake.dfs.fabric.microsoft.com":
            key = path.split("/Files/", 1)[1]
            if method == "PUT":
                return reply(201)
            if query.get("action") == ["append"]:
                self.uploads[key] = request.body or b""
                return reply(202)
            return reply(200)
        if parts.hostname and parts.hostname.endswith("kusto.fabric.microsoft.com"):
            csl = json.loads(request.body or b"{}")["csl"]
            rows = self.rows
            if rows is None:
                rows = [] if " by " in csl else [[0]]
            return reply(200, {"Tables": [{"TableName": "t", "Rows": rows}]})
        if method == "GET" and path == "/v1/workspaces":
            live = [] if self.deleted else self.names.items()
            spaces = [{"id": key, "displayName": value} for key, value in live]
            return reply(200, {"value": spaces})
        if method == "POST" and path == "/v1/workspaces":
            body = json.loads(request.body or b"{}")
            self.names[WS] = body["displayName"]
            return reply(201, {"id": WS, "displayName": body["displayName"]})
        if path == f"/v1/workspaces/{WS}/items":
            return reply(200, {"value": self.items})
        if (
            method == "POST"
            and path == f"/v1/workspaces/{WS}/items/{PL}/jobs/instances"
        ):
            where = f"{API}/workspaces/{WS}/items/{PL}/jobs/instances/{JOB}"
            return reply(202, headers={"location": where, "retry-after": "20"})
        if path == f"/v1/workspaces/{WS}/items/{PL}/jobs/instances/{JOB}":
            status = (
                self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
            )
            return reply(200, {"id": JOB, "status": status, "failureReason": None})
        if path.endswith(f"/pipelineruns/{JOB}/queryactivityruns"):
            return reply(200, self.runs)
        if path == f"/v1/workspaces/{WS}/eventhouses/{EH}":
            return reply(200, {"properties": {"queryServiceUri": KUSTO}})
        if path == f"/v1/workspaces/{WS}":
            if method == "DELETE":
                self.deleted = True
                return reply(200)
            if self.deleted:
                return reply(404, {"errorCode": "WorkspaceNotFound"})
            return reply(200, {"id": WS, "displayName": self.names.get(WS, NAME)})
        return reply(599, {"errorCode": "NotInFake"})


def make_context(fake: FakeFabric, clock: Clock | None = None) -> tuple[Context, Clock]:
    clock = clock or Clock()
    tokens = Tokens(fake, clock, TENANT, CLIENT, SECRET)
    ctx = Context(fake, tokens, clock, clock.sleep, clock.now, io.StringIO())
    return ctx, clock


class FakeApi:
    def __init__(self, fail: BaseException | None = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.fail = fail
        self.token: Any = None

    def workspace(self, **kwargs: Any) -> str:
        self.calls.append(("workspace", kwargs))
        self.token = kwargs["token_credential"].get_token(
            "https://api.fabric.microsoft.com/.default"
        )
        if self.fail is not None:
            raise self.fail
        return "space"

    def publish(self, space: Any) -> None:
        self.calls.append(("publish", space))

    def unpublish(self, space: Any) -> None:
        self.calls.append(("unpublish", space))

    def api(self) -> Api:
        return Api(self.workspace, self.publish, self.unpublish)


def hooks(
    fake: Any = None,
    environ: Mapping[str, str] | None = None,
    api: FakeApi | None = None,
) -> tuple[Hooks, io.StringIO, Clock]:
    out = io.StringIO()
    clock = Clock()
    made = Hooks(
        out=out,
        environ=ENV if environ is None else environ,
        transport=fake if fake is not None else FakeFabric(),
        api=(api or FakeApi()).api,
        clock=clock,
        sleep=clock.sleep,
        now=clock.now,
        name_hex=lambda: "0123456789abcdef",
    )
    return made, out, clock


@pytest.fixture
def files(tmp_path: Path) -> Path:
    folder = tmp_path / "files"
    (folder / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", folder / "schema" / "tables.json")
    batch = folder / "batches" / BATCH
    batch.mkdir(parents=True)
    for name, keys in KEYS_IN_BATCH.items():
        columns = list(SPEC[name]["columns"])
        lines = [",".join(columns)]
        lines += [",".join([key] + ["x"] * (len(columns) - 1)) for key in keys]
        (batch / f"{name}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    space = tmp_path / "workspace"
    shutil.copytree(ROOT / "workspace", space)
    shutil.copytree(ROOT / "deploy", tmp_path / "deploy")
    libraries = space / ENVIRONMENT / LIBRARIES
    libraries.mkdir(parents=True)
    (libraries / WHEEL).write_bytes(b"PK fake wheel")
    return folder


@pytest.fixture
def evidence(tmp_path: Path) -> Path:
    folder = tmp_path / "evidence"
    folder.mkdir()
    return folder


def real_args(files: Path, evidence: Path, *extra: str) -> list[str]:
    return [
        "--execute",
        "--files",
        str(files),
        "--evidence",
        str(evidence),
        "--confirm",
        CAPACITY,
        "--workspace",
        str(files.parent / "workspace"),
        *extra,
    ]


def lines(out: io.StringIO) -> list[str]:
    return out.getvalue().splitlines()


def read_evidence(evidence: Path, name: str) -> Any:
    text = (evidence / STAMP / name).read_text(encoding="utf-8")
    data = json.loads(text)
    assert data["notice"] == NOTICE
    return data["data"]
