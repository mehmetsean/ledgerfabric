import json
import os
import re
import runpy
import shutil
import sys
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

from ledgerfabric.deploy import Api
from ledgerfabric.proof import (
    ENV_NAMES,
    EXPECTED_ROWS,
    MAX_DEPTH,
    MAX_FILES,
    REFUSED_NAMES,
    collect_files,
    main,
    real_hooks,
)
from ledgerfabric.proof_counts import GOLD, MAX_COMMITS, MAX_TABLES
from ledgerfabric.proof_http import (
    CALL_TIMEOUT,
    MAX_REPLY,
    MIN_WAIT,
    POLL_SECONDS,
    RETRY_SECONDS,
    RETRY_STATUSES,
    RETRY_WAIT,
    HttpTransport,
    ProofError,
    Reply,
    Request,
)
from ledgerfabric.proof_steps import (
    DELETE_DEADLINE,
    DELETE_WAIT,
    JOB_DEADLINE,
    MAX_FILE_BYTES,
    MAX_PAGES,
    MAX_TOTAL_BYTES,
)
from proof_tools import (
    BATCH,
    CAPACITY,
    ENV,
    ROOT,
    FakeFabric,
    hooks,
    lines,
    real_args,
)
from proof_tools import evidence as evidence
from proof_tools import files as files
from proof_tools import no_sockets as no_sockets

PLAN = [
    "dry run: nothing is sent and no credential is read",
    "1 create workspace ledgerfabric-proof-<16 hex digits> on FABRIC_CAPACITY_ID",
    "2 deploy workspace/ with fabric-cicd for environment PPE",
    "3 upload --files to the Files folder of lakehouse ledger (needs"
    " schema/tables.json and one folder batches/<batch_id>/)",
    "4 run pipeline pl_ledger_daily (jobType Pipeline) with batch_id set to"
    " <batch_id>, poll for up to 60 minutes, read the activity runs;"
    " wh_load_ledger is expected to fail because fabric-cicd 1.4.0 publishes"
    " the Warehouse as a shell only (ADR 18), so the best expected result is"
    " unverified: known limit, exit code 3; the cause of that failure is not"
    " checked",
    "5 row counts from the Delta logs of the lakehouse tables through OneLake:"
    " bronze and silver against batches/<batch_id>/, gold tables must exist",
    "6 run the 3 queries of qs_events on kdb_events and expect 1, 0 and 0 rows (no"
    " step loads events)",
    "7 delete the workspace in a finally block and confirm it is gone",
    "8 write the evidence folder under --evidence",
    "a real run needs --execute, --files, --evidence, --confirm and"
    " FABRIC_TENANT_ID, FABRIC_CLIENT_ID, FABRIC_CLIENT_SECRET, FABRIC_CAPACITY_ID",
]


class NoEnv(Mapping[str, str]):
    def __getitem__(self, key: str) -> str:
        raise AssertionError("the dry run read an environment variable")

    def __iter__(self) -> Iterator[str]:
        raise AssertionError("the dry run read the environment")

    def __len__(self) -> int:
        raise AssertionError("the dry run read the environment")


class NoTransport:
    def send(self, request: Request) -> Reply:
        raise AssertionError("the dry run sent a request")


def test_the_dry_run_prints_the_plan_and_touches_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(ROOT)
    made, out, _ = hooks(NoTransport(), NoEnv())
    assert main([], made) == 0
    assert lines(out) == PLAN


def test_the_dry_run_names_the_chosen_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(ROOT)
    made, out, _ = hooks(NoTransport(), NoEnv())
    assert main(["--environment", "PROD"], made) == 0
    assert lines(out)[2] == "2 deploy workspace/ with fabric-cicd for environment PROD"


def test_the_dry_run_names_the_last_part_of_the_workspace_folder(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    space = tmp_path / "out" / "proof-workspace"
    shutil.copytree(ROOT / "workspace", space)
    monkeypatch.chdir(tmp_path)
    made, out, _ = hooks(NoTransport(), NoEnv())
    assert main(["--workspace", "out/proof-workspace"], made) == 0
    assert (
        lines(out)[2]
        == "2 deploy proof-workspace/ with fabric-cicd for environment PPE"
    )


def test_make_proof_plan_runs_the_dry_run() -> None:
    text = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert (
        'proof-plan:\n\t. "$(VENV)/bin/activate" && python -m ledgerfabric.proof\n'
        in text
    )


def test_the_module_entry_runs_the_dry_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(ROOT)
    monkeypatch.setattr(sys, "argv", ["proof"])
    monkeypatch.delitem(sys.modules, "ledgerfabric.proof")
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("ledgerfabric.proof", run_name="__main__")
    assert stop.value.code == 0
    assert capsys.readouterr().out.splitlines() == PLAN


def edit_json(path: Path, change: Any) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    change(data)
    path.write_text(json.dumps(data), encoding="utf-8")


def no_tabs(data: Any) -> None:
    data["queryset"]["tabs"] = []


def odd_queryset(data: Any) -> None:
    data["queryset"] = 5


def blank_query(data: Any) -> None:
    data["queryset"]["tabs"][1]["content"] = " "


def odd_title(data: Any) -> None:
    data["queryset"]["tabs"][2]["title"] = "lines_by\u202e"


QUERYSET = "qs_events.KQLQueryset/RealTimeQueryset.json"


@pytest.mark.parametrize(
    ("name", "change", "message"),
    [
        (QUERYSET, no_tabs, "the queryset has no tabs"),
        (QUERYSET, odd_queryset, "the queryset has no tabs"),
        (QUERYSET, blank_query, "a queryset tab needs a title and a query text"),
        (QUERYSET, odd_title, "no expected row count for query lines_by\\u202e"),
    ],
)
def test_the_plan_names_a_broken_queryset(
    name: str, change: Any, message: str, tmp_path: Path
) -> None:
    copy = tmp_path / "workspace"
    shutil.copytree(ROOT / "workspace", copy)
    edit_json(copy / name, change)
    made, out, _ = hooks(NoTransport(), NoEnv())
    assert main(["--workspace", str(copy)], made) == 2
    assert lines(out) == [f"proof plan failed: {message}"]


def test_main_reads_sys_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["proof", "--workspace", str(ROOT / "nothing")])
    made, out, _ = hooks(NoTransport(), NoEnv())
    assert main(None, made) == 2
    assert lines(out) == [
        "proof plan failed: cannot read RealTimeQueryset.json as small UTF-8 text"
    ]


def test_real_hooks_use_the_http_transport_and_the_process_environment() -> None:
    made = real_hooks()
    assert isinstance(made.transport, HttpTransport)
    assert made.environ is os.environ
    assert re.fullmatch(r"[0-9a-f]{16}", made.name_hex())
    assert made.now().tzinfo is not None


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--files", "x"], "--files, --evidence and --confirm need --execute"),
        (["--confirm", "x"], "--files, --evidence and --confirm need --execute"),
        (["--execute"], "--execute needs --files, --evidence and --confirm"),
        (
            ["--execute", "--files", "a", "--evidence", "b"],
            "--execute needs --files, --evidence and --confirm",
        ),
        (
            ["--environment", "DEV\u202e"],
            "argument --environment: must be one of PPE, PROD, not DEV\\u202e",
        ),
        (["--bogus\u202e"], "unrecognized arguments: --bogus\\u202e"),
    ],
)
def test_usage_errors_exit_2_with_a_clean_line(
    argv: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    made, out, _ = hooks(NoTransport(), NoEnv())
    with pytest.raises(SystemExit) as stop:
        main(argv, made)
    assert stop.value.code == 2
    assert capsys.readouterr().err.splitlines()[-1].endswith(f"error: {message}")
    assert out.getvalue() == ""


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (
            {"FABRIC_CLIENT_SECRET": None, "FABRIC_TENANT_ID": None},
            "missing environment variable(s): FABRIC_TENANT_ID, FABRIC_CLIENT_SECRET",
        ),
        (
            {"FABRIC_CAPACITY_ID": "  "},
            "missing environment variable(s): FABRIC_CAPACITY_ID",
        ),
        ({"FABRIC_CLIENT_ID": "app-name"}, "not a GUID: FABRIC_CLIENT_ID"),
        (
            {"FABRIC_API_ROOT_URL": "https://example.com"},
            "unset FABRIC_API_ROOT_URL before a proof run",
        ),
        ({"DEFAULT_API_ROOT_URL": ""}, "unset DEFAULT_API_ROOT_URL before a proof run"),
        ({"https_proxy": "http://p"}, "unset https_proxy before a proof run"),
        (
            {"ALL_PROXY": "x", "Http_Proxy": "y", "REQUESTS_CA_BUNDLE": "z"},
            "unset ALL_PROXY, Http_Proxy, REQUESTS_CA_BUNDLE before a proof run",
        ),
        ({"CURL_CA_BUNDLE": "z"}, "unset CURL_CA_BUNDLE before a proof run"),
        (
            {"FABRIC_CICD_HTTP_TRACE_ENABLED": "1", "FABRIC_CICD_HTTP_TRACE_FILE": "t"},
            "unset FABRIC_CICD_HTTP_TRACE_ENABLED, FABRIC_CICD_HTTP_TRACE_FILE before"
            " a proof run",
        ),
        (
            {"fabric_cicd_file_logging_enabled": "1"},
            "unset fabric_cicd_file_logging_enabled before a proof run",
        ),
    ],
)
def test_credential_problems_exit_2_before_any_request(
    change: dict[str, str | None], message: str, files: Path, evidence: Path
) -> None:
    environ = {k: v for k, v in {**ENV, **change}.items() if v is not None}
    fake = FakeFabric()
    made, out, _ = hooks(fake, environ)
    assert main(real_args(files, evidence), made) == 2
    assert lines(out) == [f"proof run refused: {message}"]
    assert fake.requests == []
    assert list(evidence.iterdir()) == []


def test_the_confirm_value_must_repeat_the_capacity(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    argv = real_args(files, evidence)
    argv[argv.index(CAPACITY)] = "dddddddd-dddd-eeee-ffff-000000000000"
    assert main(argv, made) == 2
    assert lines(out) == [
        "proof run refused: --confirm must repeat the capacity id in FABRIC_CAPACITY_ID"
    ]
    assert fake.requests == []


def test_a_broken_workspace_folder_stops_before_any_request(
    tmp_path: Path, files: Path, evidence: Path
) -> None:
    copy = tmp_path / "ws"
    shutil.copytree(ROOT / "workspace", copy)
    (copy / "parameter.yml").write_text("find_replace: 5\n", encoding="utf-8")
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    argv = real_args(files, evidence)
    argv[argv.index("--workspace") + 1] = str(copy)
    assert main(argv, made) == 2
    assert lines(out) == [
        "proof run refused: workspace check failed: 1 problem(s) in parameter.yml"
    ]
    assert fake.requests == []


def test_a_missing_fabric_cicd_stops_before_any_request(
    files: Path, evidence: Path
) -> None:
    def missing() -> Api:
        raise ImportError("No module named 'fabric_cicd'")

    fake = FakeFabric()
    made, out, _ = hooks(fake)
    made.api = missing
    assert main(real_args(files, evidence), made) == 2
    assert lines(out) == [
        "proof run refused: fabric-cicd is missing: install the deploy extra"
    ]
    assert fake.requests == []


@pytest.mark.parametrize("kind", ["missing", "file", "link"])
def test_the_evidence_folder_must_be_a_real_folder(
    kind: str, tmp_path: Path, files: Path
) -> None:
    target = tmp_path / "ev"
    if kind == "file":
        target.write_text("x", encoding="utf-8")
    if kind == "link":
        (tmp_path / "real").mkdir()
        target.symlink_to(tmp_path / "real")
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    assert main(real_args(files, target), made) == 2
    assert lines(out) == ["proof run refused: --evidence is not a folder"]
    assert fake.requests == []


def test_collect_files_lists_every_file_in_order(files: Path) -> None:
    (files / "batches" / BATCH / "ar_invoices.csv").write_bytes(b"a\n")
    names = ["ap_invoices", "ap_payments", "ar_invoices", "ar_receipts"]
    found, batch = collect_files(files)
    assert batch == BATCH
    assert [rel for rel, _ in found] == [
        *[f"batches/{BATCH}/{name}.csv" for name in names],
        f"batches/{BATCH}/journal_lines.csv",
        "schema/tables.json",
    ]


NEEDS = (
    "--files needs schema/tables.json and one folder batches/<batch_id>/ with CSV"
    " files, named batch_<1 to 7 digits> with an optional _YYYY-MM, or"
    " batch_<YYYYMMDD>"
)
TOO_BIG = f"not a file of 1 to {MAX_FILE_BYTES} bytes or a folder within 4 levels"


def make_link(files: Path) -> None:
    (files / "batches" / BATCH / "x.csv").symlink_to(files / "schema" / "tables.json")


def make_empty(files: Path) -> None:
    (files / "batches" / BATCH / "x.csv").write_bytes(b"")


def make_big(files: Path) -> None:
    with (files / "batches" / BATCH / "x.csv").open("wb") as handle:
        handle.truncate(MAX_FILE_BYTES + 1)


def make_deep(files: Path) -> None:
    deep = files / "a" / "b" / "c" / "d" / "e"
    deep.mkdir(parents=True)


def make_hidden(files: Path) -> None:
    (files / ".DS_Store").write_bytes(b"x")


def make_many(files: Path) -> None:
    for number in range(MAX_FILES):
        (files / f"f{number}.txt").write_bytes(b"x")


def drop_schema(files: Path) -> None:
    (files / "schema" / "tables.json").unlink()


def drop_csv(files: Path) -> None:
    found = sorted((files / "batches" / BATCH).glob("*.csv"))
    assert len(found) == 5
    for path in found:
        path.rename(path.with_suffix(".txt"))


def odd_batch(files: Path) -> None:
    (files / "batches" / BATCH).rename(files / "batches" / "batch-002")


def two_batches(files: Path) -> None:
    shutil.copytree(files / "batches" / BATCH, files / "batches" / "batch_002")


def csv_outside(files: Path) -> None:
    drop_csv(files)
    (files / "batches" / "x.csv").write_bytes(b"a\n")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (make_link, f"refusing batches/{BATCH}/x.csv: {TOO_BIG}"),
        (make_empty, f"refusing batches/{BATCH}/x.csv: {TOO_BIG}"),
        (make_big, f"refusing batches/{BATCH}/x.csv: {TOO_BIG}"),
        (make_deep, f"refusing a/b/c/d/e: {TOO_BIG}"),
        (make_hidden, "unsupported name in --files: .DS_Store"),
        (make_many, f"--files holds more than {MAX_FILES} files or 67108864 bytes"),
        (drop_schema, NEEDS),
        (drop_csv, NEEDS),
        (odd_batch, NEEDS),
        (two_batches, NEEDS),
        (csv_outside, NEEDS),
    ],
)
def test_the_files_folder_is_checked_before_any_request(
    change: Any, message: str, files: Path, evidence: Path
) -> None:
    change(files)
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    assert main(real_args(files, evidence), made) == 2
    assert lines(out) == [f"proof run refused: {message}"]
    assert fake.requests == []


def test_a_files_folder_at_the_depth_limit_is_read(files: Path) -> None:
    deep = files / "a" / "b" / "c" / "d"
    deep.mkdir(parents=True)
    (deep / "x.txt").write_bytes(b"x")
    assert "a/b/c/d/x.txt" in [rel for rel, _ in collect_files(files)[0]]


@pytest.mark.parametrize("kind", ["missing", "file", "link"])
def test_the_files_argument_must_be_a_real_folder(
    kind: str, tmp_path: Path, files: Path, evidence: Path
) -> None:
    target = tmp_path / "f"
    if kind == "file":
        target.write_text("x", encoding="utf-8")
    if kind == "link":
        (tmp_path / "real").mkdir()
        target.symlink_to(tmp_path / "real")
    made, out, _ = hooks(FakeFabric())
    assert main(real_args(target, evidence), made) == 2
    assert lines(out) == ["proof run refused: --files is not a folder"]


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any folder")
def test_an_unreadable_subfolder_is_one_clean_line(files: Path) -> None:
    locked = files / "batches" / BATCH
    locked.chmod(0)
    try:
        with pytest.raises(
            ProofError, match=re.escape(f"cannot list batches/{BATCH}/")
        ):
            collect_files(files)
    finally:
        locked.chmod(0o755)


def test_a_file_that_vanishes_during_the_listing_is_one_clean_line(
    files: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Gone:
        name = "x.csv"
        path = str(files / "x.csv")

        def stat(self, follow_symlinks: bool = True) -> os.stat_result:
            raise FileNotFoundError("gone")

    class Listing:
        def __enter__(self) -> list[Gone]:
            return [Gone()]

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(os, "scandir", lambda path: Listing())
    with pytest.raises(ProofError, match=re.escape("cannot read x.csv")):
        collect_files(files)


def test_the_proof_page_shows_the_plan_and_the_limits_of_the_code() -> None:
    page = (ROOT / "docs" / "proof.md").read_text(encoding="utf-8")
    assert "```\n" + "\n".join(PLAN) + "\n```" in page
    for name in ENV_NAMES:
        assert f"- `{name}`: " in page
    mib = 1024 * 1024
    phrases = [
        f"at most {MAX_FILES} files, {MAX_TOTAL_BYTES // mib} MiB in total",
        f"each file from 1 byte to {MAX_FILE_BYTES // mib} MiB",
        f"folders at most {MAX_DEPTH} levels deep",
        f"Each call has a {int(CALL_TIMEOUT)} second limit",
        f"A reply body over {MAX_REPLY // mib} MiB is refused",
        f"a missing or unreadable value means {POLL_SECONDS} seconds",
        f"clamped to {MIN_WAIT} to {POLL_SECONDS * 2} seconds",
        f"gives up after {int(JOB_DEADLINE // 60)} minutes",
        f"every {DELETE_WAIT} seconds for up to {int(DELETE_DEADLINE)} seconds",
    ]
    statuses = ", ".join(str(s) for s in RETRY_STATUSES[:-1])
    phrases += [
        f"answers {statuses} or {RETRY_STATUSES[-1]} is sent again",
        f"({RETRY_WAIT} seconds when missing",
        f"within {int(RETRY_SECONDS)} seconds of the first",
        f"(paged, at most {MAX_PAGES} pages)",
        f"until a read answers 404, at most {MAX_COMMITS} commits",
        f"a log of {MAX_COMMITS} or more commits",
        f"must name 1 to {MAX_TABLES} tables",
        "starts after a checkpoint; not read`",
        "`batch_`, 1 to 7 digits and an optional `_YYYY-MM`",
        "or `batch_` and a date `YYYYMMDD` from the year 1000",
        "The gold tables "
        + ", ".join(f"`{name}`" for name in GOLD[:-1])
        + f" and `{GOLD[-1]}` must exist",
        "expected row counts are "
        + ", ".join(str(n) for n in list(EXPECTED_ROWS.values())[:-1])
        + f" and {list(EXPECTED_ROWS.values())[-1]}",
    ]
    for name in REFUSED_NAMES:
        phrases.append(f"`{name}`")
    for phrase in phrases:
        assert phrase in page, phrase
