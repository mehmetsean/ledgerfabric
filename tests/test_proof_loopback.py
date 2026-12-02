import http.client
import re
import socket
import threading
import time
from typing import Any

import pytest

from ledgerfabric.proof_http import HttpTransport, ProofError, Request
from proof_tools import loopback_only as loopback_only

pytestmark = pytest.mark.usefixtures("loopback_only")

TIMEOUT = 1.0
SLACK = 0.8
URL = "https://api.fabric.microsoft.com/v1/workspaces"
LATE = "GET api.fabric.microsoft.com timed out"


class Server:
    def __init__(self, script: list[tuple[bytes, float]]) -> None:
        self.script = script
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.listener.settimeout(10)
        self.port = self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self) -> None:
        try:
            conn, _ = self.listener.accept()
            with conn:
                conn.settimeout(10)
                data = b""
                while b"\r\n\r\n" not in data:
                    piece = conn.recv(4096)
                    if not piece:
                        return
                    data += piece
                for piece, delay in self.script:
                    time.sleep(delay)
                    conn.sendall(piece)
        except OSError:
            pass
        finally:
            self.listener.close()

    def transport(self) -> HttpTransport:
        def connect(host: str, port: int, timeout: float) -> Any:
            return http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)

        return HttpTransport(connect)


def drip(head: bytes, pieces: list[bytes], delay: float) -> list[tuple[bytes, float]]:
    return [(head, 0.0), *[(piece, delay) for piece in pieces]]


LENGTH = b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n"
CHUNKED = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
CLOSE = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"

SLOW = {
    "length": drip(LENGTH, [b"x"] * 20, 0.3),
    "chunked": drip(CHUNKED, [b"1\r\nx\r\n"] * 20 + [b"0\r\n\r\n"], 0.3),
    "close": drip(CLOSE, [b"x"] * 20, 0.3),
    "headers": drip(b"HTTP/1.1 200 OK\r\n", [b"X-A: 1\r\n"] * 20, 0.3),
}
FAST = {
    "length": drip(LENGTH, [b"x" * 20], 0.0),
    "chunked": drip(CHUNKED, [b"14\r\n" + b"x" * 20 + b"\r\n0\r\n\r\n"], 0.0),
    "close": drip(CLOSE, [b"x" * 20], 0.0),
}


def request() -> Request:
    return Request("GET", URL, {}, None, TIMEOUT)


@pytest.mark.parametrize("framing", sorted(SLOW))
def test_a_drip_server_is_cut_at_the_deadline(framing: str) -> None:
    server = Server(SLOW[framing])
    start = time.monotonic()
    with pytest.raises(ProofError, match=f"^{re.escape(LATE)}$"):
        server.transport().send(request())
    assert time.monotonic() - start < TIMEOUT + SLACK
    server.thread.join(10)
    assert not server.thread.is_alive()


@pytest.mark.parametrize("framing", sorted(FAST))
def test_a_fast_server_gives_the_whole_body(framing: str) -> None:
    server = Server(FAST[framing])
    reply = server.transport().send(request())
    assert (reply.status, reply.body) == (200, b"x" * 20)
    server.thread.join(10)


def test_the_loopback_guard_still_refuses_other_hosts() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        message = "a proof test tried to use the network"
        with pytest.raises(AssertionError, match=re.escape(message)):
            sock.connect(("192.0.2.1", 9))
