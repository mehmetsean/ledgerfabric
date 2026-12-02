import http.client
import io
import re
import socket
from datetime import UTC, datetime
from typing import Any

import pytest
from azure.core.credentials import TokenCredential

from ledgerfabric.proof_http import (
    CALL_TIMEOUT,
    FABRIC_SCOPE,
    MAX_TOKEN_LIFE,
    ONELAKE_VERSION,
    STORAGE_SCOPE,
    Context,
    FabricCredential,
    HttpTransport,
    ProofError,
    Reply,
    Request,
    Tokens,
    allowed_host,
    call,
    error_code,
    kusto_uri,
    need_id,
    reply_json,
    retry_after,
    scope_allowed,
    split_url,
)
from proof_tools import no_sockets as no_sockets

API = "https://api.fabric.microsoft.com/v1/workspaces"
KUSTO = "https://trd-abc123.z5.kusto.fabric.microsoft.com"
TENANT = "11111111-2222-3333-4444-555555555555"
SECRET = "hunter2-not-a-real-secret"


class Clock:
    def __init__(self) -> None:
        self.t = 1_000_000.0

    def __call__(self) -> float:
        return self.t


class FakeSock:
    def __init__(self) -> None:
        self.timeouts: list[float] = []
        self.shut = 0

    def settimeout(self, value: float) -> None:
        self.timeouts.append(value)

    def shutdown(self, how: int) -> None:
        self.shut += 1
        raise OSError("not connected")


class FakeResponse:
    def __init__(self, chunks: list[bytes], clock: Clock, step: float) -> None:
        self.chunks = chunks
        self.clock = clock
        self.step = step
        self.fire = False
        self.status = 200
        self.sizes: list[int] = []

    def read1(self, size: int) -> bytes:
        if self.fire:
            FakeWatch.made[-1].action()
        self.sizes.append(size)
        self.clock.t += self.step
        return self.chunks.pop(0) if self.chunks else b""

    def getheaders(self) -> list[tuple[str, str]]:
        return [("Retry-After", "20"), ("Content-Type", "application/json")]


class FakeWatch:
    made: list["FakeWatch"] = []

    def __init__(self, seconds: float, action: Any, fire_on_start: bool) -> None:
        self.seconds = seconds
        self.action = action
        self.fire_on_start = fire_on_start
        self.events: list[str] = []
        FakeWatch.made.append(self)

    def start(self) -> None:
        self.events.append("start")
        if self.fire_on_start:
            self.action()

    def cancel(self) -> None:
        self.events.append("cancel")


class FakeConn:
    made: list["FakeConn"] = []

    def __init__(
        self,
        host: str,
        port: int,
        timeout: float,
        reply: FakeResponse,
        error: Exception | None = None,
        connect_error: Exception | None = None,
    ) -> None:
        self.host, self.port, self.timeout = host, port, timeout
        self.reply = reply
        self.error = error
        self.connect_error = connect_error
        self.fire_in_request = False
        self.sock = FakeSock()
        self.sent: tuple[Any, ...] = ()
        self.closed = False
        FakeConn.made.append(self)

    def connect(self) -> None:
        if self.connect_error is not None:
            raise self.connect_error

    def request(self, method: str, target: str, body: Any, headers: Any) -> None:
        if self.fire_in_request:
            FakeWatch.made[-1].action()
        if self.error is not None:
            raise self.error
        self.sent = (method, target, body, headers)

    def getresponse(self) -> FakeResponse:
        return self.reply

    def close(self) -> None:
        self.closed = True


def transport(
    chunks: list[bytes],
    step: float = 0.0,
    error: Exception | None = None,
    cap: int = 100,
    fire: bool = False,
    connect_error: Exception | None = None,
    fire_in_request: bool = False,
) -> tuple[HttpTransport, FakeResponse]:
    clock = Clock()
    reply = FakeResponse(chunks, clock, step)

    def connect(host: str, port: int, timeout: float) -> FakeConn:
        conn = FakeConn(host, port, timeout, reply, error, connect_error)
        conn.fire_in_request = fire_in_request
        return conn

    def timer(seconds: float, action: Any) -> FakeWatch:
        return FakeWatch(seconds, action, fire)

    FakeConn.made = []
    FakeWatch.made = []
    return HttpTransport(connect, clock, cap, timer), reply


def get(url: str = API, timeout: float = 10.0) -> Request:
    return Request("GET", url, {"Authorization": "Bearer x"}, None, timeout)


def test_the_transport_reads_the_body_and_lowercases_headers() -> None:
    sender, reply = transport([b'{"a":', b" 1}"])
    got = sender.send(get(API + "?type=Lakehouse"))
    assert got == Reply(
        200,
        {"retry-after": "20", "content-type": "application/json"},
        b'{"a": 1}',
    )
    conn = FakeConn.made[0]
    assert (conn.host, conn.port, conn.timeout) == (
        "api.fabric.microsoft.com",
        443,
        10.0,
    )
    assert conn.sent[:3] == ("GET", "/v1/workspaces?type=Lakehouse", None)
    assert conn.closed
    assert conn.sock.timeouts == [10.0] * 5
    assert reply.sizes == [101, 96, 93]
    watch = FakeWatch.made[0]
    assert (watch.seconds, watch.events) == (10.0, ["start", "cancel"])


def test_the_reply_repr_hides_the_body() -> None:
    assert "secret-body" not in repr(Reply(200, {}, b"secret-body"))


def test_the_transport_sets_the_time_left_before_each_step() -> None:
    sender, _ = transport([b"a", b"b", b"c"], step=3.0)
    assert sender.send(get()).body == b"abc"
    sock = FakeConn.made[0].sock
    assert sock.timeouts == [10.0, 10.0, 10.0, 7.0, 4.0, 1.0]


def test_a_drip_feed_reply_stops_at_the_deadline() -> None:
    sender, _ = transport([b"a"] * 50, step=3.0)
    with pytest.raises(
        ProofError, match=re.escape("GET api.fabric.microsoft.com timed out")
    ):
        sender.send(get())
    assert FakeConn.made[0].closed
    assert FakeWatch.made[0].events == ["start", "cancel"]


def test_a_fired_watchdog_turns_a_short_body_into_a_timeout() -> None:
    sender, _ = transport([], fire=True)
    message = "GET api.fabric.microsoft.com timed out"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())
    conn = FakeConn.made[0]
    assert conn.sock.shut == 1
    assert conn.sent == ()


def test_a_fired_watchdog_wins_over_a_socket_error() -> None:
    sender, _ = transport([], error=ConnectionResetError("cut"), fire_in_request=True)
    message = "GET api.fabric.microsoft.com timed out"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())
    assert FakeConn.made[0].sock.shut == 1


def test_a_socket_timeout_is_reported_as_a_timeout() -> None:
    sender, _ = transport([], error=TimeoutError("slow"))
    message = "GET api.fabric.microsoft.com timed out"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())


@pytest.mark.parametrize("chunks", [[], [b"partial"]])
def test_a_body_cut_by_the_watchdog_is_a_timeout_not_a_short_body(
    chunks: list[bytes],
) -> None:
    sender, reply = transport(chunks)
    reply.fire = True
    message = "GET api.fabric.microsoft.com timed out"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())


def test_a_connect_error_is_one_clean_line_and_starts_no_watchdog() -> None:
    sender, _ = transport([], connect_error=ConnectionRefusedError("no"))
    message = "GET api.fabric.microsoft.com failed: ConnectionRefusedError"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())
    assert FakeWatch.made == []
    assert FakeConn.made[0].closed


def test_a_reply_over_the_cap_is_refused() -> None:
    sender, _ = transport([b"x" * 60, b"x" * 60])
    message = "reply from api.fabric.microsoft.com is over 100 bytes"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(get())
    assert FakeConn.made[0].closed


def test_a_reply_of_exactly_the_cap_is_kept() -> None:
    sender, _ = transport([b"x" * 60, b"x" * 40])
    assert len(sender.send(get()).body) == 100


@pytest.mark.parametrize(
    ("error", "name"),
    [
        (ConnectionResetError("reset"), "ConnectionResetError"),
        (http.client.RemoteDisconnected("gone"), "RemoteDisconnected"),
        (http.client.InvalidURL("bad"), "InvalidURL"),
    ],
)
def test_socket_and_http_errors_become_one_clean_line(
    error: Exception, name: str
) -> None:
    sender, _ = transport([], error=error)
    message = f"POST api.fabric.microsoft.com failed: {name}"
    with pytest.raises(ProofError, match=re.escape(message)):
        sender.send(Request("POST", API, {}, b"{}", 5.0))
    assert FakeConn.made[0].closed


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        ("http://api.fabric.microsoft.com/v1/workspaces", "api.fabric.microsoft.com"),
        ("https://user:pw@api.fabric.microsoft.com/v1", "api.fabric.microsoft.com"),
        ("https://api.fabric.microsoft.com:8443/v1", "api.fabric.microsoft.com"),
        ("https://api.fabric.microsoft.com/v1#frag", "api.fabric.microsoft.com"),
        ("https://example.com/v1", "example.com"),
        (
            "https://api.fabric.microsoft.com.example.com/v1",
            "api.fabric.microsoft.com.example.com",
        ),
        ("https://evil.example/x.kusto.fabric.microsoft.com", "evil.example"),
        (
            "https://a_b.kusto.fabric.microsoft.com/v1",
            "a_b.kusto.fabric.microsoft.com",
        ),
        ("https://-a.kusto.fabric.microsoft.com/v1", "-a.kusto.fabric.microsoft.com"),
        ("https://.kusto.fabric.microsoft.com/v1", ".kusto.fabric.microsoft.com"),
        ("file:///etc/passwd", "file:///etc/passwd"),
        ("https://\u202e.example/v1", "\\u202e.example"),
    ],
)
def test_the_transport_refuses_other_hosts_and_forms(url: str, shown: str) -> None:
    sender, _ = transport([b"never"])
    message = f"refusing a request to {shown}"
    with pytest.raises(ProofError, match=f"^{re.escape(message)}$"):
        sender.send(get(url))
    assert FakeConn.made == []


def test_a_malformed_port_is_refused() -> None:
    with pytest.raises(ProofError, match=re.escape("refusing a malformed URL")):
        split_url("https://api.fabric.microsoft.com:99999/v1")


def test_split_url_keeps_the_query_and_fills_an_empty_path() -> None:
    assert split_url("https://login.microsoftonline.com") == (
        "login.microsoftonline.com",
        "/",
    )
    assert split_url(KUSTO + "/v1/rest/query?x=1") == (
        "trd-abc123.z5.kusto.fabric.microsoft.com",
        "/v1/rest/query?x=1",
    )
    assert split_url("https://onelake.dfs.fabric.microsoft.com:443/a") == (
        "onelake.dfs.fabric.microsoft.com",
        "/a",
    )


def test_allowed_hosts_are_the_fixed_list_and_kusto_hosts() -> None:
    assert allowed_host("api.fabric.microsoft.com")
    assert allowed_host("trd-1.z5.kusto.fabric.microsoft.com")
    assert not allowed_host("kusto.fabric.microsoft.com")
    assert not allowed_host("api.powerbi.com")


class TokenServer:
    def __init__(self, replies: list[Reply]) -> None:
        self.replies = replies
        self.requests: list[Request] = []

    def send(self, request: Request) -> Reply:
        self.requests.append(request)
        return self.replies.pop(0)


def token_reply(token: str = "tok-1", life: object = 3600) -> Reply:
    body = f'{{"access_token": "{token}", "expires_in": {life}}}'.encode()
    return Reply(200, {}, body)


def make_tokens(replies: list[Reply]) -> tuple[Tokens, TokenServer, Clock]:
    server = TokenServer(replies)
    clock = Clock()
    return Tokens(server, clock, TENANT, "client-1", SECRET), server, clock


def test_a_token_is_fetched_once_and_reused_until_near_expiry() -> None:
    tokens, server, clock = make_tokens([token_reply("tok-1"), token_reply("tok-2")])
    assert tokens.get(FABRIC_SCOPE) == ("tok-1", 3600.0)
    clock.t += 3000
    assert tokens.get(FABRIC_SCOPE) == ("tok-1", 600.0)
    clock.t += 300
    assert tokens.get(FABRIC_SCOPE) == ("tok-2", 3600.0)
    assert len(server.requests) == 2
    first = server.requests[0]
    assert first.url == (
        f"https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/token"
    )
    assert first.timeout == CALL_TIMEOUT
    assert first.body == (
        b"grant_type=client_credentials&client_id=client-1&client_secret="
        b"hunter2-not-a-real-secret&scope=https%3A%2F%2Fapi.fabric.microsoft.com"
        b"%2F.default"
    )
    assert SECRET not in repr(first)


def test_each_scope_has_its_own_token() -> None:
    replies = [token_reply("a"), token_reply("b"), token_reply("c")]
    tokens, server, _ = make_tokens(replies)
    assert tokens.get(FABRIC_SCOPE)[0] == "a"
    assert tokens.get(STORAGE_SCOPE)[0] == "b"
    assert tokens.get(KUSTO + "/.default")[0] == "c"
    assert tokens.get(STORAGE_SCOPE)[0] == "b"
    assert len(server.requests) == 3


@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (Reply(401, {}, b"{}"), "token request failed: HTTP 401"),
        (Reply(200, {}, b"\xff"), "token reply is not UTF-8"),
        (Reply(200, {}, b"nope"), "token reply is not valid JSON"),
        (Reply(200, {}, b"[]"), "token reply has no access_token"),
        (token_reply(" "), "token reply has no access_token"),
        (token_reply(life='"3600"'), "token reply has no whole number expires_in"),
        (token_reply(life="true"), "token reply has no whole number expires_in"),
        (token_reply(life=0), f"token expires_in must be from 1 to {MAX_TOKEN_LIFE}"),
        (
            token_reply(life=MAX_TOKEN_LIFE + 1),
            f"token expires_in must be from 1 to {MAX_TOKEN_LIFE}",
        ),
    ],
)
def test_bad_token_replies_are_refused(reply: Reply, message: str) -> None:
    tokens, _, _ = make_tokens([reply])
    with pytest.raises(ProofError, match=re.escape(message)):
        tokens.get(FABRIC_SCOPE)


def test_token_life_edges_are_accepted() -> None:
    tokens, _, _ = make_tokens([token_reply(life=1), token_reply(life=MAX_TOKEN_LIFE)])
    assert tokens.get(FABRIC_SCOPE)[1] == 1.0
    assert tokens.get(FABRIC_SCOPE)[1] == float(MAX_TOKEN_LIFE)


@pytest.mark.parametrize(
    "scope",
    [
        "https://management.azure.com/.default",
        "https://evil.example/.default",
        KUSTO,
        KUSTO + "/v1/.default",
    ],
)
def test_tokens_for_other_scopes_are_refused(scope: str) -> None:
    tokens, server, _ = make_tokens([])
    message = f"refusing a token for {scope}"
    with pytest.raises(ProofError, match=f"^{re.escape(message)}$"):
        tokens.get(scope)
    assert server.requests == []


def test_allowed_scopes() -> None:
    assert scope_allowed(FABRIC_SCOPE)
    assert scope_allowed(STORAGE_SCOPE)
    assert scope_allowed(KUSTO + "/.default")
    assert not scope_allowed(
        "https://evil.example.kusto.fabric.microsoft.com.x/.default"
    )


def test_the_credential_fits_the_azure_protocol_and_only_the_fabric_scope() -> None:
    tokens, _, _ = make_tokens([token_reply("tok-9", 1200)])
    credential = FabricCredential(tokens, wall=lambda: 1_700_000_000.0)
    assert isinstance(credential, TokenCredential)
    got = credential.get_token(FABRIC_SCOPE)
    assert (got.token, got.expires_on) == ("tok-9", 1_700_001_200)
    message = "the deploy may only ask for the Fabric API scope"
    with pytest.raises(ProofError, match=re.escape(message)):
        credential.get_token(STORAGE_SCOPE)
    with pytest.raises(ProofError, match=re.escape(message)):
        credential.get_token(FABRIC_SCOPE, STORAGE_SCOPE)


def test_reply_json_refuses_repeated_keys() -> None:
    with pytest.raises(ProofError, match=re.escape("x is not valid JSON")):
        reply_json(Reply(200, {}, b'{"a": 1, "a": 2}'), "x")


def test_error_code_is_cleaned_and_cut() -> None:
    long = "Bad\u202e" + "x" * 200
    body = ('{"errorCode": "' + long + '"}').encode()
    assert error_code(Reply(400, {}, body)) == " Bad\\u202e" + "x" * 76 + "..."
    assert error_code(Reply(400, {}, b"<html>")) == ""
    assert error_code(Reply(400, {}, b'{"errorCode": 5}')) == ""
    assert error_code(Reply(400, {}, b"[]")) == ""


class Recorder:
    def __init__(self, reply: Reply, first: list[Reply] | None = None) -> None:
        self.reply = reply
        self.first = first or []
        self.requests: list[Request] = []
        self.sleeps: list[float] = []

    def send(self, request: Request) -> Reply:
        self.requests.append(request)
        if "oauth2" in request.url:
            return token_reply("tok")
        return self.first.pop(0) if self.first else self.reply


def context(reply: Reply, first: list[Reply] | None = None) -> tuple[Context, Recorder]:
    recorder = Recorder(reply, first)
    clock = Clock()

    def sleep(seconds: float) -> None:
        recorder.sleeps.append(seconds)
        clock.t += seconds

    tokens = Tokens(recorder, clock, TENANT, "c", SECRET)
    ctx = Context(
        recorder,
        tokens,
        clock,
        sleep,
        lambda: datetime(2026, 1, 1, tzinfo=UTC),
        io.StringIO(),
    )
    return ctx, recorder


def busy(status: int, wait: str | None = None) -> Reply:
    return Reply(status, {} if wait is None else {"retry-after": wait}, b"{}")


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_a_get_is_retried_after_a_busy_reply(status: int) -> None:
    ctx, recorder = context(Reply(200, {}, b"{}"), [busy(status, "7"), busy(status)])
    assert call(ctx, "GET", API, "read").status == 200
    assert recorder.sleeps == [7, 10]


def test_a_get_stops_retrying_at_the_budget() -> None:
    ctx, recorder = context(busy(429, "60"))
    with pytest.raises(ProofError, match=re.escape("read failed: HTTP 429")):
        call(ctx, "GET", API, "read")
    assert recorder.sleeps == [60]


def test_a_get_retry_respects_a_given_deadline() -> None:
    ctx, recorder = context(busy(503, "20"))
    with pytest.raises(ProofError, match=re.escape("read failed: HTTP 503")):
        call(ctx, "GET", API, "read", until=ctx.clock() + 20)
    assert recorder.sleeps == []


@pytest.mark.parametrize("status", [400, 404, 501])
def test_other_statuses_are_not_retried(status: int) -> None:
    ctx, recorder = context(busy(status, "5"))
    with pytest.raises(ProofError, match=re.escape(f"read failed: HTTP {status}")):
        call(ctx, "GET", API, "read")
    assert recorder.sleeps == []


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_calls_that_change_things_are_not_retried(method: str) -> None:
    ctx, recorder = context(busy(503, "5"))
    with pytest.raises(ProofError, match=re.escape("write failed: HTTP 503")):
        call(ctx, method, API, "write")
    assert recorder.sleeps == []


def test_call_sends_json_with_the_token_and_checks_the_status() -> None:
    ctx, recorder = context(Reply(201, {}, b"{}"))
    assert call(ctx, "POST", API, "create", (201,), body={"a": 1}).status == 201
    sent = recorder.requests[-1]
    assert sent.headers == {
        "Authorization": "Bearer tok",
        "Content-Type": "application/json",
    }
    assert sent.body == b'{"a": 1}'
    assert sent.timeout == CALL_TIMEOUT


def test_storage_calls_carry_the_onelake_version() -> None:
    ctx, recorder = context(Reply(201, {}, b""))
    call(
        ctx,
        "PUT",
        "https://onelake.dfs.fabric.microsoft.com/a",
        "u",
        (201,),
        raw=b"x",
        scope=STORAGE_SCOPE,
    )
    sent = recorder.requests[-1]
    assert sent.headers == {
        "Authorization": "Bearer tok",
        "x-ms-version": ONELAKE_VERSION,
    }
    assert sent.body == b"x"


def test_call_names_the_status_and_error_code_on_failure() -> None:
    ctx, _ = context(Reply(403, {}, b'{"errorCode": "InsufficientPrivileges"}'))
    message = "create failed: HTTP 403 InsufficientPrivileges"
    with pytest.raises(ProofError, match=re.escape(message)):
        call(ctx, "POST", API, "create", (201,))


def test_need_id_lowercases_a_guid_and_refuses_the_rest() -> None:
    assert need_id(TENANT.upper(), "x") == TENANT
    for value in (None, 5, "", TENANT + "\n", TENANT[:-1], "g" * 36):
        with pytest.raises(ProofError, match=re.escape("x is not a GUID")):
            need_id(value, "x")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, 30),
        ("", 30),
        ("abc", 30),
        ("-1", 30),
        ("12345", 30),
        ("0", 5),
        ("5", 5),
        ("20", 20),
        ("60", 60),
        ("61", 60),
        ("9999", 60),
    ],
)
def test_retry_after_is_read_as_digits_and_clamped(
    value: str | None, expected: int
) -> None:
    headers = {} if value is None else {"retry-after": value}
    assert retry_after(Reply(202, headers, b""), 30) == expected


NOT_KUSTO = "queryServiceUri is not a Fabric Kusto address"


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (None, "queryServiceUri is not a text"),
        (
            "https://trd-1.z5.kusto.fabric.microsoft.com:x",
            "queryServiceUri is malformed",
        ),
        ("", NOT_KUSTO),
        ("http://trd-1.z5.kusto.fabric.microsoft.com", NOT_KUSTO),
        ("https://u@trd-1.z5.kusto.fabric.microsoft.com", NOT_KUSTO),
        ("https://trd-1.z5.kusto.fabric.microsoft.com:443", NOT_KUSTO),
        ("https://TRD-1.z5.kusto.fabric.microsoft.com", NOT_KUSTO),
        ("https://trd-1.z5.kusto.fabric.microsoft.com/db", NOT_KUSTO),
        ("https://trd-1.z5.kusto.fabric.microsoft.com?x=1", NOT_KUSTO),
        ("https://trd-1.z5.kusto.fabric.microsoft.com#x", NOT_KUSTO),
        ("https://trd-1.kusto.windows.net", NOT_KUSTO),
        ("https://kusto.fabric.microsoft.com", NOT_KUSTO),
        ("https://a_b.kusto.fabric.microsoft.com", NOT_KUSTO),
    ],
)
def test_kusto_uri_refuses_other_forms(value: object, message: str) -> None:
    with pytest.raises(ProofError, match=re.escape(message)):
        kusto_uri(value)


def test_kusto_uri_accepts_the_documented_form() -> None:
    assert kusto_uri(KUSTO) == KUSTO
    assert kusto_uri(KUSTO + "/") == KUSTO


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("connect", (("127.0.0.1", 9),)),
        ("connect_ex", (("127.0.0.1", 9),)),
        ("sendto", (b"x", ("127.0.0.1", 9))),
        ("sendmsg", ([b"x"], [], 0, ("127.0.0.1", 9))),
    ],
)
def test_the_socket_guard_blocks_every_send_path(
    name: str, args: tuple[object, ...]
) -> None:
    kind = socket.SOCK_DGRAM if name.startswith("send") else socket.SOCK_STREAM
    with socket.socket(socket.AF_INET, kind) as sock:
        with pytest.raises(
            AssertionError, match=re.escape("a proof test tried to use the network")
        ):
            getattr(sock, name)(*args)
