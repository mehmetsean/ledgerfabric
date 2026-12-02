import re

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from ledgerfabric.pipeline import clean
from ledgerfabric.proof_http import ProofError, Reply, Request
from ledgerfabric.proof_steps import (
    DELETE_DEADLINE,
    PREFIX,
    check_proof_name,
    delete_workspace,
)
from proof_tools import (
    API,
    NAME,
    REFUSED,
    WS,
    FakeFabric,
    make_context,
    reply,
)
from proof_tools import no_sockets as no_sockets

HEX = "0123456789abcdef"


def reference(name: str) -> bool:
    tail = name[len(PREFIX) :]
    return name.startswith(PREFIX) and len(tail) == 16 and all(c in HEX for c in tail)


NAMES = st.one_of(
    st.text(),
    st.text(alphabet=HEX, min_size=15, max_size=17).map(lambda t: PREFIX + t),
    st.text(alphabet=HEX + "ABCDEF\n -", max_size=17).map(lambda t: PREFIX + t),
    st.from_regex(r"ledgerfabric-proof-[0-9a-f]{16}", fullmatch=True),
)


@settings(max_examples=300)
@given(NAMES)
def test_the_name_guard_agrees_with_a_plain_reference(name: str) -> None:
    if reference(name):
        assert check_proof_name(name) == name
    else:
        message = REFUSED.format(clean(name))
        with pytest.raises(ProofError, match=f"^{re.escape(message)}$"):
            check_proof_name(name)


@settings(max_examples=200)
@given(st.text().filter(lambda t: not t.startswith(PREFIX)))
def test_delete_sends_nothing_for_a_name_without_the_prefix(name: str) -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    message = REFUSED.format(clean(name))
    with pytest.raises(ProofError, match=f"^{re.escape(message)}$"):
        delete_workspace(ctx, WS, name)
    assert fake.requests == []


def test_the_guard_message_is_exact_and_escaped() -> None:
    with pytest.raises(ProofError, match=re.escape(REFUSED.format("prod\\x0a"))):
        check_proof_name("prod\n")
    with pytest.raises(ProofError, match=re.escape(REFUSED.format("None"))):
        check_proof_name(None)
    assert check_proof_name(NAME) == NAME


def test_delete_refuses_when_the_id_holds_another_workspace() -> None:
    fake = FakeFabric()
    fake.names[WS] = "Finance PROD"
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape(REFUSED.format("Finance PROD"))):
        delete_workspace(ctx, WS, NAME)
    assert [r.method for r in fake.requests if "oauth2" not in r.url] == ["GET"]


def test_delete_refuses_another_proof_name_on_the_id() -> None:
    fake = FakeFabric()
    fake.names[WS] = PREFIX + "f" * 16
    ctx, _ = make_context(fake)
    message = "refusing to delete: the workspace id holds another name"
    with pytest.raises(ProofError, match=re.escape(message)):
        delete_workspace(ctx, WS, NAME)
    assert "DELETE" not in [r.method for r in fake.requests]


def test_delete_refuses_a_workspace_id_that_is_not_a_guid() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape("workspace id is not a GUID")):
        delete_workspace(ctx, "../admin", NAME)
    assert fake.requests == []


def test_delete_confirms_the_workspace_is_gone() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    delete_workspace(ctx, WS, NAME)
    assert fake.calls() == [
        f"GET {API}/workspaces/{WS}",
        f"DELETE {API}/workspaces/{WS}",
        f"GET {API}/workspaces/{WS}",
    ]


def test_delete_polls_until_404_within_the_deadline() -> None:
    fake = FakeFabric()
    gets = {"n": 0}

    def late(request: Request) -> Reply | None:
        if request.method == "GET" and fake.deleted and request.url.endswith(WS):
            gets["n"] += 1
            if gets["n"] < 3:
                return reply(200, {"displayName": NAME})
        return None

    fake.hook = late
    ctx, clock = make_context(fake)
    delete_workspace(ctx, WS, NAME)
    assert clock.sleeps == [10, 10]


def test_delete_reports_a_workspace_that_never_goes_away() -> None:
    fake = FakeFabric()

    def stays(request: Request) -> Reply | None:
        if request.method == "GET" and request.url.endswith(WS):
            return reply(200, {"displayName": NAME})
        return None

    fake.hook = stays
    ctx, clock = make_context(fake)
    message = "the workspace still answers after the delete"
    with pytest.raises(ProofError, match=re.escape(message)):
        delete_workspace(ctx, WS, NAME)
    assert sum(clock.sleeps) == DELETE_DEADLINE


def test_delete_stops_on_another_status_after_the_delete() -> None:
    fake = FakeFabric()

    def forbidden(request: Request) -> Reply | None:
        if fake.deleted and request.method == "GET":
            return reply(403, {"errorCode": "InsufficientPrivileges"})
        return None

    fake.hook = forbidden
    ctx, _ = make_context(fake)
    message = "confirm delete failed: HTTP 403 InsufficientPrivileges"
    with pytest.raises(ProofError, match=re.escape(message)):
        delete_workspace(ctx, WS, NAME)


def test_delete_fails_when_the_workspace_is_gone_before_the_delete() -> None:
    fake = FakeFabric()
    fake.hook = lambda r: reply(404, {"errorCode": "WorkspaceNotFound"})
    ctx, _ = make_context(fake)
    message = "read workspace before delete failed: HTTP 404 WorkspaceNotFound"
    with pytest.raises(ProofError, match=re.escape(message)):
        delete_workspace(ctx, WS, NAME)
    assert "DELETE" not in [r.method for r in fake.requests]
