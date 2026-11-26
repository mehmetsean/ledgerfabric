import argparse
import io
import json
import math
import os
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, NoReturn

from ledgerfabric.pipeline import (
    MAX_BYTES,
    PipelineError,
    PipelineRun,
    Record,
    clean,
    parse_json,
    read_file,
)

FORMAT = "ledgerfabric-runs-1"
LABEL = "run records"
STATUSES = ("Succeeded", "Failed", "Skipped")
RECORD_KEYS = ("activity", "error_code", "message", "rows", "seconds", "status")
MAX_SECONDS = 1_000_000_000
MAX_LINE = 400

Runs = list[tuple[str, list[Record]]]


class MonitorError(Exception):
    pass


class CleanParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        super().error(clean(message, 200))


def show(lines: Sequence[str]) -> None:
    out = sys.stdout
    if isinstance(out, io.TextIOWrapper):
        out.reconfigure(errors="backslashreplace")
    try:
        print("\n".join(lines), file=out, flush=True)
    except BrokenPipeError:
        null = os.open(os.devnull, os.O_WRONLY)
        os.dup2(null, out.fileno())
        os.close(null)


@dataclass(frozen=True)
class ActivitySummary:
    activity: str
    succeeded: int
    failed: int
    skipped: int
    longest: float
    last_rows: int | None


def check_new_file(path: Path) -> None:
    if not os.path.isdir(path.parent):
        raise MonitorError(f"folder {clean(path.parent, 300)} does not exist")
    if os.path.lexists(path):
        raise MonitorError(f"{clean(path, 300)} already exists")


def write_runs(path: Path, runs: Sequence[tuple[str, PipelineRun]]) -> None:
    check_new_file(path)
    body = [
        {"batch_id": batch, "records": [asdict(r) for r in run.records]}
        for batch, run in runs
    ]
    text = json.dumps({"format": FORMAT, "runs": body}, indent=2) + "\n"
    data = text.encode("utf-8")
    if len(data) > MAX_BYTES:
        raise MonitorError(f"{LABEL} would be larger than {MAX_BYTES} bytes")
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        done = False
        try:
            while data:
                data = data[os.write(fd, data) :]
            done = True
        finally:
            os.close(fd)
            if not done:
                path.unlink(missing_ok=True)
    except OSError as error:
        raise MonitorError(
            f"cannot write {clean(path, 300)}: {clean(error.strerror)}"
        ) from error
    except ValueError as error:
        raise MonitorError(f"cannot write {clean(path, 300)}: invalid path") from error


def need(ok: bool, message: str) -> None:
    if not ok:
        raise MonitorError(message)


def fields(value: Any, names: tuple[str, ...], where: str) -> dict[str, Any]:
    if not isinstance(value, dict) or sorted(value) != sorted(names):
        raise MonitorError(
            f"{where} must be an object with exactly the keys {', '.join(names)}"
        )
    return value


def filled(value: Any, where: str) -> list[Any]:
    if not isinstance(value, list) or not value:
        raise MonitorError(f"{where} must be a non-empty list")
    return value


def load_runs(path: Path) -> Runs:
    try:
        data = parse_json(read_file(path, LABEL), LABEL)
    except PipelineError as error:
        raise MonitorError(str(error)) from error
    top = fields(data, ("format", "runs"), LABEL)
    need(top["format"] == FORMAT, f"{LABEL} must have the format {FORMAT}")
    found: Runs = []
    for number, run in enumerate(filled(top["runs"], "runs"), start=1):
        where = f"run {number}"
        body = fields(run, ("batch_id", "records"), where)
        need(isinstance(body["batch_id"], str), f"{where} batch_id must be a text")
        listed = filled(body["records"], f"{where} records")
        records = [
            read_record(item, f"{where} record {index}")
            for index, item in enumerate(listed, start=1)
        ]
        found.append((body["batch_id"], records))
    return found


def read_record(item: Any, where: str) -> Record:
    body = fields(item, RECORD_KEYS, where)
    for key in ("activity", "message", "error_code"):
        need(isinstance(body[key], str), f"{where} {key} must be a text")
    need(
        body["status"] in STATUSES,
        f"{where} status must be one of {', '.join(STATUSES)}",
    )
    seconds, rows = body["seconds"], body["rows"]
    need(
        type(seconds) in (int, float)
        and 0 <= seconds <= MAX_SECONDS
        and math.isfinite(seconds),
        f"{where} seconds must be a number from 0 to {MAX_SECONDS}",
    )
    need(
        rows is None or (type(rows) is int and rows >= 0),
        f"{where} rows must be null or a whole number from 0",
    )
    return Record(**body)


def summarize(runs: Runs) -> list[ActivitySummary]:
    grouped: dict[str, list[Record]] = {}
    for _, records in runs:
        for record in records:
            grouped.setdefault(record.activity, []).append(record)
    found = []
    for name, records in grouped.items():
        states = [r.status for r in records]
        counted = [r.rows for r in records if r.rows is not None]
        found.append(
            ActivitySummary(
                name,
                states.count("Succeeded"),
                states.count("Failed"),
                states.count("Skipped"),
                max(r.seconds for r in records),
                counted[-1] if counted else None,
            )
        )
    return found


def report_lines(runs: Runs) -> list[str]:
    failures = [
        (batch, record)
        for batch, records in runs
        for record in records
        if record.status == "Failed"
    ]
    bad = sum(any(r.status == "Failed" for r in records) for _, records in runs)
    lines = [f"runs: {len(runs)}, failed runs: {bad}"]
    for s in summarize(runs):
        rows = "n/a" if s.last_rows is None else clean(s.last_rows)
        lines.append(
            f"{clean(s.activity)}: succeeded {s.succeeded}, failed {s.failed}, "
            f"skipped {s.skipped}, longest {s.longest:.2f} s, last rows {rows}"
        )
    for batch, r in failures:
        detail = f"{r.error_code} {r.message}".strip()
        text = f"failed: {clean(batch)} {clean(r.activity)}: {clean(detail, 200)}"
        cut = "..." if len(text) > MAX_LINE else ""
        lines.append(text[:MAX_LINE] + cut)
    return lines
