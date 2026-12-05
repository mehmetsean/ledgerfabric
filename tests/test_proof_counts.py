import json
import re
from collections.abc import Sequence
from pathlib import Path

import pytest

from ledgerfabric.proof import main
from ledgerfabric.proof_build import ENVIRONMENT, LIBRARIES, WHEEL
from ledgerfabric.proof_counts import (
    MAX_COMMITS,
    counts_verdict,
    expected_counts,
    row_counts,
    table_rows,
)
from ledgerfabric.proof_http import ProofError, Reply
from proof_tools import (
    BATCH,
    EXPECTED,
    LH,
    WS,
    FakeFabric,
    add,
    commit,
    hooks,
    lines,
    make_context,
    real_args,
    remove,
)
from proof_tools import evidence as evidence
from proof_tools import files as files
from proof_tools import no_sockets as no_sockets


def test_expected_counts_are_rows_and_distinct_keys_of_the_batch(files: Path) -> None:
    assert expected_counts(files, BATCH) == EXPECTED


def write(files: Path, rel: str, data: bytes) -> None:
    (files / rel).write_bytes(data)


JL = f"batches/{BATCH}/journal_lines.csv"


@pytest.mark.parametrize(
    ("rel", "data", "message"),
    [
        (JL, b"je_id,x\nJ1,1\n", f"{JL} has no column line_id"),
        (JL, b"line_id,x\nL1\n", f"{JL} line 2 is short or long"),
        (JL, b"line_id,x\nL1,1,2\n", f"{JL} line 2 is short or long"),
        (JL, b"line_id\n\xff\n", f"{JL} is not UTF-8"),
        (JL, b'line_id,x\n"L1"x,1\n', f"{JL} is not valid CSV"),
        ("schema/tables.json", b"{", "schema/tables.json is not valid JSON"),
        ("schema/tables.json", b"\xff", "schema/tables.json is not UTF-8"),
        (
            "schema/tables.json",
            b'{"a": {"key": "k"}, "a": {"key": "k"}}',
            "schema/tables.json is not valid JSON",
        ),
        (
            "schema/tables.json",
            b'{"a": {"key": NaN}}',
            "schema/tables.json is not valid JSON",
        ),
        ("schema/tables.json", b"[]", "schema/tables.json must name 1 to 20 tables"),
        ("schema/tables.json", b"{}", "schema/tables.json must name 1 to 20 tables"),
        (
            "schema/tables.json",
            json.dumps({f"t{n}": {"key": "k"} for n in range(21)}).encode(),
            "schema/tables.json must name 1 to 20 tables",
        ),
        (
            "schema/tables.json",
            b'{"a": {"cols": 1}}',
            "table a needs a plain name and a key",
        ),
        (
            "schema/tables.json",
            b'{"a": []}',
            "table a needs a plain name and a key",
        ),
        (
            "schema/tables.json",
            b'{"a/b": {"key": "k"}}',
            "table a/b needs a plain name and a key",
        ),
        (
            "schema/tables.json",
            '{"ä": {"key": "k"}}'.encode(),
            "table ä needs a plain name and a key",
        ),
    ],
)
def test_expected_counts_refuse_bad_files(
    files: Path, rel: str, data: bytes, message: str
) -> None:
    write(files, rel, data)
    with pytest.raises(ProofError, match=re.escape(message)):
        expected_counts(files, BATCH)


def test_expected_counts_need_a_file_for_every_table(files: Path) -> None:
    (files / "batches" / BATCH / "ap_payments.csv").unlink()
    rel = f"batches/{BATCH}/ap_payments.csv"
    message = f"cannot read {rel}: No such file or directory"
    with pytest.raises(ProofError, match=re.escape(message)):
        expected_counts(files, BATCH)


def test_twenty_tables_is_the_limit(files: Path) -> None:
    spec = {f"t{n}": {"key": "k"} for n in range(20)}
    write(files, "schema/tables.json", json.dumps(spec).encode())
    for n in range(20):
        write(files, f"batches/{BATCH}/t{n}.csv", b"k\nA\nB\n\n")
    found = expected_counts(files, BATCH)
    assert len(found) == 43
    assert found["bronze_t19"] == 2
    assert found["silver_t0"] == 2


def rows_of(log: Sequence[bytes | None], checkpoint: bytes | None = None) -> int | None:
    fake = FakeFabric()
    fake.logs = {"t": list(log)}
    if checkpoint is not None:
        fake.checkpoints["t"] = checkpoint
    ctx, _ = make_context(fake)
    return table_rows(ctx, WS, LH, "t")


def test_a_table_without_a_log_has_no_count() -> None:
    assert rows_of([]) is None


def test_removed_files_leave_the_count() -> None:
    log = [
        commit(add("a", 5), add("b", 3)),
        commit(remove("a"), add("c", 2)),
        b"\n" + commit({"txn": {"appId": "x"}}, {"cdc": {"path": "z"}}) + b"\n \n",
    ]
    assert rows_of(log) == 5


def test_a_log_that_starts_after_a_checkpoint_is_refused() -> None:
    log: list[bytes | None] = [None, commit(add("a", 5))]
    message = "the log of t starts after a checkpoint; not read"
    with pytest.raises(ProofError, match=re.escape(message)):
        rows_of(log, b'{"version": 10, "size": 3}')
    assert rows_of(log) is None


def test_a_checkpoint_next_to_a_full_log_is_not_needed() -> None:
    log: list[bytes | None] = [commit(add("a", 5)), commit(add("b", 2))]
    assert rows_of(log, b'{"version": 1, "size": 2}') == 7


def test_paths_are_compared_after_url_decoding() -> None:
    log: list[bytes | None] = [
        commit(add("a%20b", 5), add("c", 2)),
        commit(remove("a b")),
    ]
    assert rows_of(log) == 2


def test_an_empty_table_counts_zero() -> None:
    assert rows_of([commit({"metaData": {"id": "m"}})]) == 0


def dv(rows: int, cardinality: int, where: str, kind: str = "add") -> dict[str, object]:
    stats = json.dumps({"numRecords": rows})
    vector = {
        "storageType": "u",
        "pathOrInlineDv": where,
        "offset": 1,
        "sizeInBytes": 4,
        "cardinality": cardinality,
    }
    return {kind: {"path": "a", "stats": stats, "deletionVector": vector}}


def test_deletion_vectors_subtract_their_rows() -> None:
    log = [
        commit(add("a", 10)),
        commit(remove("a"), dv(10, 2, "v1")),
        commit(dv(10, 2, "v1", "remove"), dv(10, 7, "v2")),
    ]
    assert rows_of(log) == 3


def test_a_remove_of_another_vector_is_refused() -> None:
    log = [commit(dv(10, 2, "v1")), commit(dv(10, 2, "v9", "remove"))]
    message = "t commit 1: a remove names a file that is not in the table"
    with pytest.raises(ProofError, match=re.escape(message)):
        rows_of(log)


def test_a_remove_of_an_unknown_path_is_refused() -> None:
    log = [commit(add("a", 5)), commit(remove("b"))]
    message = "t commit 1: a remove names a file that is not in the table"
    with pytest.raises(ProofError, match=re.escape(message)):
        rows_of(log)


def test_lines_split_only_on_newline() -> None:
    info = {"commitInfo": {"note": "a\u2028b\x85c\x1cd\x1ee"}}
    text = json.dumps(info, ensure_ascii=False) + "\r\n"
    body = text + (json.dumps(add("a", 4)) + "\r\n")
    assert "\u2028" in body
    assert rows_of([body.encode()]) == 4


def raw(*texts: str) -> list[bytes]:
    return [("\n".join(texts) + "\n").encode()]


@pytest.mark.parametrize(
    ("log", "message"),
    [
        (raw("{"), "t commit 0: a log line is not valid JSON"),
        (raw("[1]"), "t commit 0: a log line is not an object with one action"),
        (
            raw('{"add": {}, "x": 1}'),
            "t commit 0: a log line is not an object with one action",
        ),
        (raw('{"add": 1}'), "t commit 0: the add action is not an object"),
        (raw('{"add": {"stats": "{}"}}'), "t commit 0: a log action has no path"),
        (
            raw('{"add": {"path": "a"}}'),
            "t commit 0: an added file has no stats, so its rows are not known",
        ),
        (
            raw('{"add": {"path": "a", "stats": "{"}}'),
            "t commit 0: the stats of an added file is not valid JSON",
        ),
        (
            raw('{"add": {"path": "a", "stats": "[]"}}'),
            "t commit 0: rows is not a whole number of 0 or more",
        ),
        (
            raw('{"add": {"path": "a", "stats": "{\\"numRecords\\": true}"}}'),
            "t commit 0: rows is not a whole number of 0 or more",
        ),
        (
            raw('{"add": {"path": "a", "stats": "{\\"numRecords\\": -1}"}}'),
            "t commit 0: rows is not a whole number of 0 or more",
        ),
        (
            raw('{"add": {"path": "a", "stats": "{\\"numRecords\\": 1.0}"}}'),
            "t commit 0: rows is not a whole number of 0 or more",
        ),
        (
            raw('{"add": {"path": "a", "stats": "{\\"numRecords\\": NaN}"}}'),
            "t commit 0: the stats of an added file is not valid JSON",
        ),
        (
            raw('{"add": {"path": "a", "deletionVector": 1, "stats": "{}"}}'),
            "t commit 0: a deletionVector is not an object",
        ),
        (
            [commit(dv(1, 2, "v"))],
            "t commit 0: a file has more deleted rows than rows",
        ),
        (
            [commit(dv(1, -1, "v"))],
            "t commit 0: deleted rows is not a whole number of 0 or more",
        ),
        ([b"\xff"], "the log of t is not UTF-8"),
    ],
)
def test_a_broken_log_is_one_clean_error(log: list[bytes], message: str) -> None:
    with pytest.raises(ProofError, match=re.escape(message)):
        rows_of(log)


def test_a_log_at_the_commit_cap_is_refused() -> None:
    empty = commit()
    assert rows_of([empty] * (MAX_COMMITS - 1)) == 0
    message = f"t has {MAX_COMMITS} or more commits; not read"
    with pytest.raises(ProofError, match=re.escape(message)):
        rows_of([empty] * MAX_COMMITS)


def test_a_log_read_error_names_the_table() -> None:
    fake = FakeFabric()
    fake.hook = lambda r: Reply(403, {}, b"") if "/Tables/" in r.url else None
    ctx, _ = make_context(fake)
    with pytest.raises(ProofError, match=re.escape("read log of t failed: HTTP 403")):
        table_rows(ctx, WS, LH, "t")


def test_the_verdict_names_missing_and_wrong_tables() -> None:
    fake = FakeFabric()
    ctx, _ = make_context(fake)
    expected = dict(EXPECTED)
    good = row_counts(ctx, WS, LH, expected)
    assert counts_verdict(good) == (
        True,
        "13 tables, bronze and silver rows as expected",
    )
    del fake.logs["gold_ar_open_items"]
    fake.logs["silver_journal_lines"] = [commit(add("a", 3))]
    found = counts_verdict(row_counts(ctx, WS, LH, expected))
    assert found == (
        False,
        "2 of 13 tables wrong: silver_journal_lines 3 not 2,"
        " gold_ar_open_items missing",
    )


def test_the_verdict_cuts_after_five_tables() -> None:
    counts = [{"table": f"t{n}", "rows": None, "expected": 1} for n in range(7)]
    assert counts_verdict(counts) == (
        False,
        "7 of 7 tables wrong: t0 missing, t1 missing, t2 missing, t3 missing,"
        " t4 missing and 2 more",
    )


def test_a_wrong_row_count_fails_the_run_and_the_queries_still_run(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.logs["bronze_journal_lines"] = [commit(add("a", 6))]
    made, out, _ = hooks(fake)
    assert main(real_args(files, evidence), made) == 1
    shown = lines(out)
    assert (
        "row counts: failed 1 of 13 tables wrong: bronze_journal_lines 6 not 3" in shown
    )
    assert "kql queries: ok 3 queries ran, rows: 1, 0, 0" in shown
    assert shown[-1] == "result: failed"
    assert fake.deleted


def test_a_broken_log_fails_only_the_row_count_step(
    files: Path, evidence: Path
) -> None:
    fake = FakeFabric()
    fake.logs["gold_trial_balance"] = [b"{\n"]
    made, out, _ = hooks(fake)
    assert main(real_args(files, evidence), made) == 1
    shown = lines(out)
    message = "gold_trial_balance commit 0: a log line is not valid JSON"
    assert f"row counts: failed {message}" in shown
    assert "kql queries: ok 3 queries ran, rows: 1, 0, 0" in shown


def test_a_files_folder_without_a_table_file_stops_before_any_request(
    files: Path, evidence: Path
) -> None:
    (files / "batches" / BATCH / "ap_payments.csv").unlink()
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    assert main(real_args(files, evidence), made) == 2
    assert lines(out) == [
        f"proof run refused: cannot read batches/{BATCH}/ap_payments.csv:"
        " No such file or directory"
    ]
    assert fake.requests == []


@pytest.mark.parametrize("case", ["missing", "extra", "folder", "renamed"])
def test_a_workspace_without_the_wheel_stops_before_any_request(
    files: Path, evidence: Path, case: str
) -> None:
    libraries = files.parent / "workspace" / ENVIRONMENT / LIBRARIES
    wheel = libraries / WHEEL
    if case == "missing":
        wheel.unlink()
    elif case == "extra":
        (libraries / "other-1.0-py3-none-any.whl").write_bytes(b"x")
    elif case == "folder":
        wheel.unlink()
        wheel.mkdir()
    else:
        wheel.rename(libraries / "ledgerfabric-9.9.9-py3-none-any.whl")
    fake = FakeFabric()
    made, out, _ = hooks(fake)
    assert main(real_args(files, evidence), made) == 2
    assert lines(out) == [
        f"proof run refused: {ENVIRONMENT}/{LIBRARIES} must hold only {WHEEL}:"
        " run make proof-files and pass --workspace out/proof-workspace"
    ]
    assert fake.requests == []
