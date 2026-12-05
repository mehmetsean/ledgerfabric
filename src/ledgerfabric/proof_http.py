import http.client
import json
import re
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple, Protocol, TextIO
from urllib.parse import urlencode, urlsplit

from ledgerfabric.deploy import DeployError, parse_json
from ledgerfabric.items import GUID
from ledgerfabric.pipeline import clean

FABRIC = "https://api.fabric.microsoft.com/v1"
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
LOGIN = "https://login.microsoftonline.com"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"
ONELAKE_VERSION = "2021-06-08"
FIXED_HOSTS = (
    "api.fabric.microsoft.com",
    "onelake.dfs.fabric.microsoft.com",
    "login.microsoftonline.com",
)
KUSTO_SUFFIX = ".kusto.fabric.microsoft.com"
HOST_LABEL = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")
CALL_TIMEOUT = 60.0
CHUNK = 65536
MAX_REPLY = 4 * 1024 * 1024
POLL_SECONDS = 30
MIN_WAIT = 5
RETRY_STATUSES = (429, 500, 502, 503, 504)
RETRY_SECONDS = 120.0
RETRY_WAIT = 10
TOKEN_MARGIN = 300.0
MAX_TOKEN_LIFE = 86400


class ProofError(Exception):
    pass


def say(out: TextIO, line: str) -> None:
    try:
        print(line, file=out, flush=True)
    except UnicodeEncodeError:
        say(out, line.encode("ascii", "backslashreplace").decode("ascii"))
    except (OSError, ValueError):
        pass


@dataclass(frozen=True)
class Request:
    method: str
    url: str
    headers: dict[str, str] = field(repr=False)
    body: bytes | None = field(repr=False)
    timeout: float


@dataclass(frozen=True)
class Reply:
    status: int
    headers: dict[str, str]
    body: bytes = field(repr=False)


class Transport(Protocol):
    def send(self, request: Request) -> Reply: ...


def allowed_host(host: str) -> bool:
    if host in FIXED_HOSTS:
        return True
    if not host.endswith(KUSTO_SUFFIX):
        return False
    labels = host.removesuffix(KUSTO_SUFFIX).split(".")
    return all(HOST_LABEL.fullmatch(label) for label in labels)


def split_url(url: str) -> tuple[str, str]:
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        raise ProofError("refusing a malformed URL") from None
    host = parts.hostname or ""
    if (
        parts.scheme != "https"
        or parts.username is not None
        or parts.password is not None
        or port not in (None, 443)
        or parts.fragment
        or not allowed_host(host)
    ):
        raise ProofError(f"refusing a request to {clean(host or url)}")
    path = parts.path or "/"
    return host, path + (f"?{parts.query}" if parts.query else "")


class Watch(Protocol):
    def start(self) -> None: ...

    def cancel(self) -> None: ...


def watchdog(seconds: float, action: Callable[[], None]) -> Watch:
    timer = threading.Timer(seconds, action)
    timer.daemon = True
    return timer


class HttpTransport:
    def __init__(
        self,
        connect: Callable[..., Any] = http.client.HTTPSConnection,
        clock: Callable[[], float] = time.monotonic,
        cap: int = MAX_REPLY,
        timer: Callable[[float, Callable[[], None]], Watch] = watchdog,
    ) -> None:
        self.connect = connect
        self.clock = clock
        self.cap = cap
        self.timer = timer

    def send(self, request: Request) -> Reply:
        host, target = split_url(request.url)
        deadline = self.clock() + request.timeout
        late = f"{request.method} {host} timed out"
        fired = threading.Event()
        watch: Watch | None = None
        conn = self.connect(host, 443, timeout=request.timeout)

        def left(sock: Any) -> None:
            rest = deadline - self.clock()
            if rest <= 0 or fired.is_set():
                raise ProofError(late)
            sock.settimeout(rest)

        try:
            conn.connect()
            sock = conn.sock

            def cut() -> None:
                fired.set()
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

            watch = self.timer(max(deadline - self.clock(), 0.0), cut)
            watch.start()
            left(sock)
            conn.request(
                request.method, target, body=request.body, headers=request.headers
            )
            left(sock)
            reply = conn.getresponse()
            data = bytearray()
            while True:
                left(sock)
                chunk = reply.read1(min(CHUNK, self.cap + 1 - len(data)))
                if not chunk:
                    break
                data += chunk
                if len(data) > self.cap:
                    raise ProofError(f"reply from {host} is over {self.cap} bytes")
            if fired.is_set():
                raise ProofError(late)
            headers = {str(k).lower(): str(v) for k, v in reply.getheaders()}
            return Reply(int(reply.status), headers, bytes(data))
        except (OSError, ValueError, http.client.HTTPException) as error:
            if fired.is_set() or isinstance(error, TimeoutError):
                raise ProofError(late) from None
            name = type(error).__name__
            raise ProofError(f"{request.method} {host} failed: {name}") from None
        finally:
            if watch is not None:
                watch.cancel()
            conn.close()


class Tokens:
    def __init__(
        self,
        transport: Transport,
        clock: Callable[[], float],
        tenant: str,
        client_id: str,
        secret: str,
    ) -> None:
        self.transport = transport
        self.clock = clock
        self.tenant = tenant
        self.client_id = client_id
        self.secret = secret
        self.cache: dict[str, tuple[str, float]] = {}

    def get(self, scope: str) -> tuple[str, float]:
        if not scope_allowed(scope):
            raise ProofError(f"refusing a token for {clean(scope)}")
        held = self.cache.get(scope)
        if held is not None and held[1] - self.clock() > TOKEN_MARGIN:
            return held[0], held[1] - self.clock()
        form = {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.secret,
            "scope": scope,
        }
        url = f"{LOGIN}/{self.tenant}/oauth2/v2.0/token"
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        body = urlencode(form).encode("ascii")
        reply = self.transport.send(Request("POST", url, headers, body, CALL_TIMEOUT))
        if reply.status != 200:
            raise ProofError(f"token request failed: HTTP {reply.status}")
        data = reply_json(reply, "token reply")
        token = data.get("access_token") if isinstance(data, dict) else None
        life = data.get("expires_in") if isinstance(data, dict) else None
        if not isinstance(token, str) or not token.strip():
            raise ProofError("token reply has no access_token")
        if not isinstance(life, int) or isinstance(life, bool):
            raise ProofError("token reply has no whole number expires_in")
        if not 1 <= life <= MAX_TOKEN_LIFE:
            raise ProofError(f"token expires_in must be from 1 to {MAX_TOKEN_LIFE}")
        self.cache[scope] = (token, self.clock() + life)
        return token, float(life)


def scope_allowed(scope: str) -> bool:
    if scope in (FABRIC_SCOPE, STORAGE_SCOPE):
        return True
    if not scope.endswith("/.default"):
        return False
    try:
        kusto_uri(scope.removesuffix("/.default"))
    except ProofError:
        return False
    return True


class AccessToken(NamedTuple):
    token: str
    expires_on: int


class FabricCredential:
    def __init__(self, tokens: Tokens, wall: Callable[[], float] = time.time) -> None:
        self.tokens = tokens
        self.wall = wall

    def get_token(self, *scopes: str, **kwargs: object) -> AccessToken:
        if scopes != (FABRIC_SCOPE,):
            raise ProofError("the deploy may only ask for the Fabric API scope")
        token, left = self.tokens.get(FABRIC_SCOPE)
        return AccessToken(token, int(self.wall() + left))


def reply_json(reply: Reply, what: str) -> Any:
    try:
        return parse_json(reply.body.decode("utf-8"))
    except UnicodeDecodeError:
        raise ProofError(f"{what} is not UTF-8") from None
    except DeployError:
        raise ProofError(f"{what} is not valid JSON") from None


def error_code(reply: Reply) -> str:
    try:
        data = reply_json(reply, "error")
    except ProofError:
        return ""
    code = data.get("errorCode") if isinstance(data, dict) else None
    return f" {clean(code, 80)}" if isinstance(code, str) else ""


@dataclass
class Context:
    transport: Transport
    tokens: Tokens
    clock: Callable[[], float]
    sleep: Callable[[float], None]
    now: Callable[[], datetime]
    out: TextIO


def call(
    ctx: Context,
    method: str,
    url: str,
    what: str,
    ok: tuple[int, ...] = (200,),
    body: object = None,
    raw: bytes | None = None,
    scope: str = FABRIC_SCOPE,
    until: float | None = None,
) -> Reply:
    stop = ctx.clock() + RETRY_SECONDS if until is None else until
    data = raw
    if body is not None:
        data = json.dumps(body).encode("utf-8")
    while True:
        token, _ = ctx.tokens.get(scope)
        headers = {"Authorization": f"Bearer {token}"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if scope == STORAGE_SCOPE:
            headers["x-ms-version"] = ONELAKE_VERSION
        reply = ctx.transport.send(Request(method, url, headers, data, CALL_TIMEOUT))
        if method != "GET" or reply.status not in RETRY_STATUSES:
            break
        wait = retry_after(reply, RETRY_WAIT)
        if ctx.clock() + wait >= stop:
            break
        ctx.sleep(wait)
    if reply.status not in ok:
        raise ProofError(f"{what} failed: HTTP {reply.status}{error_code(reply)}")
    return reply


def fetch(ctx: Context, method: str, url: str, what: str, **kw: Any) -> Any:
    return reply_json(call(ctx, method, url, what, **kw), f"{what} reply")


def need_id(value: object, what: str) -> str:
    if not isinstance(value, str) or not GUID.fullmatch(value):
        raise ProofError(f"{what} is not a GUID")
    return value.lower()


def retry_after(reply: Reply, default: int) -> int:
    text = reply.headers.get("retry-after", "")
    if not re.fullmatch(r"[0-9]{1,4}", text):
        return default
    return min(max(int(text), MIN_WAIT), POLL_SECONDS * 2)


def kusto_uri(value: object) -> str:
    if not isinstance(value, str):
        raise ProofError("queryServiceUri is not a text")
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        raise ProofError("queryServiceUri is malformed") from None
    host = parts.hostname or ""
    if (
        parts.scheme != "https"
        or parts.netloc != host
        or port is not None
        or parts.path not in ("", "/")
        or parts.query
        or parts.fragment
        or not host.endswith(KUSTO_SUFFIX)
        or not allowed_host(host)
    ):
        raise ProofError("queryServiceUri is not a Fabric Kusto address")
    return f"https://{host}"
