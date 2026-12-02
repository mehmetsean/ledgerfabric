import io
import json
import socket
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

import pytest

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

Hook = Callable[[Request], Reply | None]


@pytest.fixture(autouse=True)
def no_sockets(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("a proof test tried to use the network")

    for name in ("connect", "connect_ex", "sendto", "sendmsg"):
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


class FakeFabric:
    def __init__(self) -> None:
        self.requests: list[Request] = []
        self.names: dict[str, str] = {}
        self.deleted = False
        self.statuses = ["InProgress", "Completed"]
        self.runs: object = [
            {"activityName": "nb_bronze_load", "status": "Succeeded"},
            {"activityName": "nb_silver_merge", "status": "Succeeded"},
        ]
        self.rows: list[list[object]] = [[0]]
        self.items: list[object] = [
            {"id": LH, "type": "Lakehouse", "displayName": "ledger"},
            {"id": PL, "type": "DataPipeline", "displayName": "pl_ledger_daily"},
            {"id": EH, "type": "Eventhouse", "displayName": "eh_ledger"},
            {"type": "Notebook", "displayName": "nb_quality", "id": WS},
            {"type": "SQLEndpoint", "id": WS},
        ]
        self.hook: Hook | None = None
        self.uploads: dict[str, bytes] = {}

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
        if parts.hostname == "onelake.dfs.fabric.microsoft.com":
            key = path.split("/Files/", 1)[1]
            if method == "PUT":
                return reply(201)
            if query.get("action") == ["append"]:
                self.uploads[key] = request.body or b""
                return reply(202)
            return reply(200)
        if parts.hostname and parts.hostname.endswith("kusto.fabric.microsoft.com"):
            return reply(200, {"Tables": [{"TableName": "t", "Rows": self.rows}]})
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
