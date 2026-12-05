import csv
import io
import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from ledgerfabric.items import no_duplicates
from ledgerfabric.pipeline import clean
from ledgerfabric.proof_http import ONELAKE, STORAGE_SCOPE, Context, ProofError, call
from ledgerfabric.proof_steps import read_under

GOLD = ("gold_trial_balance", "gold_ar_open_items", "gold_ap_open_items")
MAX_COMMITS = 100
MAX_TABLES = 20


def strict_json(text: str, what: str) -> Any:
    def refuse(word: str) -> None:
        raise ValueError(word)

    try:
        return json.loads(text, object_pairs_hook=no_duplicates, parse_constant=refuse)
    except (ValueError, RecursionError):
        raise ProofError(f"{what} is not valid JSON") from None


def read_spec(root: Path) -> dict[str, str]:
    try:
        text = read_under(root, "schema/tables.json").decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ProofError("schema/tables.json is not UTF-8") from None
    spec = strict_json(text, "schema/tables.json")
    if not isinstance(spec, dict) or not 0 < len(spec) <= MAX_TABLES:
        raise ProofError(f"schema/tables.json must name 1 to {MAX_TABLES} tables")
    keys = {}
    for name, body in spec.items():
        key = body.get("key") if isinstance(body, dict) else None
        if not isinstance(key, str) or not (name.isascii() and name.isidentifier()):
            raise ProofError(f"table {clean(name, 40)} needs a plain name and a key")
        keys[name] = key
    return keys


def count_file(root: Path, rel: str, key: str) -> tuple[int, int]:
    try:
        text = read_under(root, rel).decode("utf-8-sig")
        reader = csv.reader(io.StringIO(text, newline=""), strict=True)
        header = next(reader, [])
        if key not in header:
            raise ProofError(f"{clean(rel)} has no column {clean(key, 40)}")
        where = header.index(key)
        rows = 0
        keys = set()
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise ProofError(
                    f"{clean(rel)} line {reader.line_num} is short or long"
                )
            rows += 1
            keys.add(row[where])
    except UnicodeDecodeError:
        raise ProofError(f"{clean(rel)} is not UTF-8") from None
    except csv.Error:
        raise ProofError(f"{clean(rel)} is not valid CSV") from None
    return rows, len(keys)


def expected_counts(root: Path, batch: str) -> dict[str, int | None]:
    found: dict[str, int | None] = {}
    for name, key in read_spec(root).items():
        rows, keys = count_file(root, f"batches/{batch}/{name}.csv", key)
        found[f"bronze_{name}"] = rows
        found[f"silver_{name}"] = keys
    for name in GOLD:
        found[name] = None
    return found


def whole(value: object, what: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ProofError(f"{what} is not a whole number of 0 or more")
    return value


def file_key(action: dict[str, Any]) -> tuple[str, str]:
    path = action.get("path")
    if not isinstance(path, str) or not path:
        raise ProofError("a log action has no path")
    path = unquote(path)
    vector = action.get("deletionVector")
    if vector is None:
        return path, ""
    if not isinstance(vector, dict):
        raise ProofError("a deletionVector is not an object")
    parts = (vector.get(k) for k in ("storageType", "pathOrInlineDv", "offset"))
    return path, json.dumps(list(parts))


def file_rows(action: dict[str, Any]) -> int:
    stats = action.get("stats")
    if not isinstance(stats, str):
        raise ProofError("an added file has no stats, so its rows are not known")
    data = strict_json(stats, "the stats of an added file")
    rows = whole(data.get("numRecords") if isinstance(data, dict) else None, "rows")
    vector = action.get("deletionVector")
    gone = 0
    if isinstance(vector, dict):
        gone = whole(vector.get("cardinality"), "deleted rows")
    if gone > rows:
        raise ProofError("a file has more deleted rows than rows")
    return rows - gone


def apply_commit(text: str, live: dict[tuple[str, str], int]) -> None:
    for line in text.split("\n"):
        if not line.strip():
            continue
        action = strict_json(line, "a log line")
        if not isinstance(action, dict) or len(action) != 1:
            raise ProofError("a log line is not an object with one action")
        kind, body = next(iter(action.items()))
        if kind not in ("add", "remove"):
            continue
        if not isinstance(body, dict):
            raise ProofError(f"the {kind} action is not an object")
        key = file_key(body)
        if kind == "add":
            live[key] = file_rows(body)
        elif live.pop(key, None) is None:
            raise ProofError("a remove names a file that is not in the table")


def table_rows(ctx: Context, space: str, lakehouse: str, table: str) -> int | None:
    base = f"{ONELAKE}/{space}/{lakehouse}/Tables/{table}/_delta_log"
    live: dict[tuple[str, str], int] = {}
    for version in range(MAX_COMMITS):
        what = f"read log of {table}"
        url = f"{base}/{version:020d}.json"
        reply = call(ctx, "GET", url, what, (200, 404), scope=STORAGE_SCOPE)
        if reply.status == 404 and version:
            return sum(live.values())
        if reply.status == 404:
            refuse_checkpoint(ctx, base, table)
            return None
        try:
            text = reply.body.decode("utf-8")
        except UnicodeDecodeError:
            raise ProofError(f"the log of {table} is not UTF-8") from None
        try:
            apply_commit(text, live)
        except ProofError as error:
            raise ProofError(f"{table} commit {version}: {error}") from None
    raise ProofError(f"{table} has {MAX_COMMITS} or more commits; not read")


def refuse_checkpoint(ctx: Context, base: str, table: str) -> None:
    url = f"{base}/_last_checkpoint"
    what = f"read checkpoint of {table}"
    reply = call(ctx, "GET", url, what, (200, 404), scope=STORAGE_SCOPE)
    if reply.status == 200:
        raise ProofError(f"the log of {table} starts after a checkpoint; not read")


def row_counts(
    ctx: Context, space: str, lakehouse: str, expected: dict[str, int | None]
) -> list[dict[str, Any]]:
    return [
        {
            "table": table,
            "rows": table_rows(ctx, space, lakehouse, table),
            "expected": want,
        }
        for table, want in expected.items()
    ]


def counts_verdict(counts: list[dict[str, Any]]) -> tuple[bool, str]:
    bad = []
    for entry in counts:
        rows, want = entry["rows"], entry["expected"]
        if rows is None:
            bad.append(f"{entry['table']} missing")
        elif want is not None and rows != want:
            bad.append(f"{entry['table']} {rows} not {want}")
    if bad:
        shown = ", ".join(bad[:5])
        more = f" and {len(bad) - 5} more" if len(bad) > 5 else ""
        return False, f"{len(bad)} of {len(counts)} tables wrong: {shown}{more}"
    return True, f"{len(counts)} tables, bronze and silver rows as expected"
