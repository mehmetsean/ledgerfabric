import csv
import json
import random
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from ledgerfabric.pipeline import clean

TABLE_DATES = {
    "journal_lines": "posting_date",
    "ar_invoices": "invoice_date",
    "ar_receipts": "receipt_date",
    "ap_invoices": "invoice_date",
    "ap_payments": "payment_date",
}
KEYS = {
    "journal_lines": "line_id",
    "ar_invoices": "invoice_id",
    "ar_receipts": "receipt_id",
    "ap_invoices": "invoice_id",
    "ap_payments": "payment_id",
}
DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
BATCH_ID = re.compile(
    r"batch_(?:([0-9]{1,7})(?:_[0-9]{4}-(?:0[1-9]|1[0-2]))?|([0-9]{8}))"
)
TRIGGER = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2})"
    r"(?::([0-9]{2})(?:\.[0-9]{1,9})?)?(Z|([+-])([0-9]{2}):([0-9]{2}))"
)
TRIGGER_FORM = "YYYY-MM-DDTHH:MM with seconds optional and Z or an offset"
REQUIRED = {"journal_lines": ["memo"]}
AMEND_SUFFIX = " (amended)"

Row = dict[str, str]


class BatchError(Exception):
    pass


@dataclass
class Batch:
    sequence: int
    batch_id: str
    columns: dict[str, list[str]]
    rows: dict[str, list[Row]]


def read_csv(path: Path, table: str) -> tuple[list[str], list[Row]]:
    rows: list[Row] = []
    try:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, strict=True)
            columns = list(reader.fieldnames or [])
            if len(set(columns)) != len(columns):
                raise BatchError(f"{path.name} names a column twice")
            for needed in [KEYS[table], TABLE_DATES[table], *REQUIRED.get(table, [])]:
                if needed not in columns:
                    raise BatchError(f"{path.name} has no column {needed}")
            for row in reader:
                check_row(row, table, f"{path.name} line {reader.line_num}")
                rows.append(row)
    except OSError as error:
        raise BatchError(f"cannot read {path.name}: {error.strerror}") from error
    except UnicodeDecodeError as error:
        raise BatchError(f"{path.name} is not valid UTF-8: {error}") from error
    except csv.Error as error:
        raise BatchError(f"{path.name} is not valid csv: {error}") from error
    return columns, rows


def check_row(row: dict[str | Any, Any], table: str, where: str) -> None:
    if None in row:
        raise BatchError(f"{where} has more fields than the header")
    if None in row.values():
        raise BatchError(f"{where} has fewer fields than the header")
    key, day = row[KEYS[table]], row[TABLE_DATES[table]]
    if not key or not day:
        raise BatchError(f"{where} is missing a value")
    try:
        valid = DATE.fullmatch(day) is not None
        if valid:
            date.fromisoformat(day)
    except ValueError:
        valid = False
    if not valid:
        raise BatchError(f"{where} has an invalid date")


def batch_sequence(batch_id: str) -> int | None:
    found = BATCH_ID.fullmatch(batch_id)
    if found is None:
        return None
    if found.group(1) is not None:
        return int(found.group(1))
    digits = found.group(2)
    try:
        day = date(int(digits[:4]), int(digits[4:6]), int(digits[6:]))
    except ValueError:
        return None
    return int(digits) if day.year >= 1000 else None


def pick_batch(batch_id: str, trigger_time: str = "") -> tuple[str, int]:
    if batch_id:
        sequence = batch_sequence(batch_id)
        if sequence is None:
            raise BatchError(
                f"batch_id {clean(batch_id, 80)} is not batch_<1 to 7 digits>"
                " with an optional _YYYY-MM, or batch_<YYYYMMDD>"
            )
        return batch_id, sequence
    day = utc_day(trigger_time)
    if day is None:
        raise BatchError(
            f"no batch_id and the trigger time {clean(trigger_time, 80)}"
            f" is not {TRIGGER_FORM}"
        )
    if day.year < 1000:
        raise BatchError(
            f"the trigger time {clean(trigger_time, 80)} is before the year 1000"
        )
    digits = f"{day.year:04d}{day.month:02d}{day.day:02d}"
    return f"batch_{digits}", int(digits)


def utc_day(text: str) -> date | None:
    found = TRIGGER.fullmatch(text) if len(text) <= 80 else None
    if found is None:
        return None
    year, month, day, hour, minute, second = found.groups()[:6]
    sign, hours, minutes = found.group(8), found.group(9), found.group(10)
    try:
        zone = UTC
        if sign is not None:
            if int(hours) > 23 or int(minutes) > 59:
                return None
            shift = timedelta(hours=int(hours), minutes=int(minutes))
            zone = timezone(-shift if sign == "-" else shift)
        moment = datetime(
            int(year),
            int(month),
            int(day),
            int(hour),
            int(minute),
            int(second or 0),
            tzinfo=zone,
        )
        return moment.astimezone(UTC).date()
    except (ValueError, OverflowError):
        return None


def split_batches(
    source: Path, seed: int, replays: int = 2, amends: int = 1
) -> tuple[list[Batch], dict[str, Any]]:
    rng = random.Random(seed)
    columns: dict[str, list[str]] = {}
    data: dict[str, list[Row]] = {}
    for table in TABLE_DATES:
        columns[table], data[table] = read_csv(source / f"{table}.csv", table)
    months = sorted(
        {row[col][:7] for table, col in TABLE_DATES.items() for row in data[table]}
    )
    batches = [
        Batch(i, f"batch_{i:03d}_{m}", columns, {t: [] for t in TABLE_DATES})
        for i, m in enumerate(months, start=1)
    ]
    by_month = dict(zip(months, batches, strict=True))
    for table, col in TABLE_DATES.items():
        for row in data[table]:
            by_month[row[col][:7]].rows[table].append(row)
    answer: dict[str, Any] = {"seed": seed, "replays": [], "amendments": []}
    seen: list[tuple[str, Row, int]] = []
    amended: set[str] = set()
    for batch in batches:
        originals = [(t, r, batch.sequence) for t in TABLE_DATES for r in batch.rows[t]]
        if seen:
            plant(rng, batch, seen, amended, answer, replays, amends)
        seen.extend(originals)
    return batches, answer


def plant(
    rng: random.Random,
    batch: Batch,
    seen: list[tuple[str, Row, int]],
    amended: set[str],
    answer: dict[str, Any],
    replays: int,
    amends: int,
) -> None:
    lines = [
        s for s in seen if s[0] == "journal_lines" and s[1]["line_id"] not in amended
    ]
    for table, row, origin in rng.sample(lines, min(amends, len(lines))):
        new = dict(row)
        new["memo"] = row["memo"] + AMEND_SUFFIX
        amended.add(row["line_id"])
        batch.rows[table].append(new)
        answer["amendments"].append(
            {
                "table": table,
                "key": row["line_id"],
                "batch": batch.sequence,
                "original_batch": origin,
                "column": "memo",
                "old": row["memo"],
                "new": new["memo"],
            }
        )
    pool = [s for s in seen if s[1][KEYS[s[0]]] not in amended]
    for table, row, origin in rng.sample(pool, min(replays, len(pool))):
        batch.rows[table].append(dict(row))
        answer["replays"].append(
            {
                "table": table,
                "key": row[KEYS[table]],
                "batch": batch.sequence,
                "original_batch": origin,
            }
        )


def write_batch_files(batch: Batch, folder: Path) -> None:
    target = folder / batch.batch_id
    target.mkdir(parents=True)
    for table, rows in batch.rows.items():
        with (target / f"{table}.csv").open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=batch.columns[table])
            writer.writeheader()
            writer.writerows(rows)


def write_answer_key(answer: dict[str, Any], path: Path) -> None:
    path.write_text(json.dumps(answer, indent=2) + "\n", encoding="utf-8")
