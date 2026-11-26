import os
from itertools import islice
from pathlib import Path
from typing import Any

import duckdb
from pyspark.sql import SparkSession

from ledgerfabric.pipeline import PipelineError, clean, read_file
from ledgerfabric.stream import (
    METADATA,
    METADATA_PATH,
    StreamError,
    keep_entry,
    parse_event,
)
from ledgerfabric.tsql import TsqlError, to_duckdb

GOLD = ["gold_trial_balance", "gold_ar_open_items", "gold_ap_open_items"]
TWIN_NAMES = [
    "dim_account",
    "dim_vendor",
    "dim_customer",
    "dim_date",
    "fct_gl_line",
    "fct_ap_open",
    "fct_ar_open",
]
DUCK_TYPES = {"string": "VARCHAR", "bigint": "BIGINT", "date": "DATE", "int": "INTEGER"}
MAX_SQL_BYTES = 100_000
KQL_TWIN_NAMES = ["events_received", "lines_by_period", "lines_by_account"]
MAX_EVENT_FILES = 1000
MAX_EVENT_BYTES = 5_000_000
EVENT_TABLE = (
    "line_id VARCHAR, period VARCHAR, account_id VARCHAR, "
    "debit_cents BIGINT, credit_cents BIGINT"
)

Rows = list[tuple[Any, ...]]


def read_sql(path: Path) -> str:
    label = clean(path.name)
    try:
        return read_file(path, label, MAX_SQL_BYTES).decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise TsqlError(f"{label} is not valid UTF-8") from error
    except PipelineError as error:
        raise TsqlError(str(error)) from error


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def load_gold(
    con: duckdb.DuckDBPyConnection, spark: SparkSession, root: Path
) -> dict[str, int]:
    counts = {}
    for name in GOLD:
        if not (root / "Tables" / name / "_delta_log").is_dir():
            raise TsqlError(f"gold table {name} is missing")
        frame = spark.read.format("delta").load(str(root / "Tables" / name))
        columns = []
        for column, dtype in frame.dtypes:
            if dtype not in DUCK_TYPES:
                raise TsqlError(
                    f"{name}.{clean(column)} has type {clean(dtype)}, not mapped"
                )
            columns.append(f"{quoted(column)} {DUCK_TYPES[dtype]}")
        con.execute(f"CREATE TABLE {name} ({', '.join(columns)})")
        rows = [tuple(row) for row in frame.collect()]
        if rows:
            marks = ", ".join("?" for _ in columns)
            con.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)
        counts[name] = len(rows)
    return counts


def run_twin(con: duckdb.DuckDBPyConnection, twin_dir: Path) -> dict[str, Rows]:
    result = {}
    for name in TWIN_NAMES:
        query = to_duckdb(read_sql(twin_dir / f"{name}.sql"))
        try:
            rows = con.execute(query).fetchall()
        except duckdb.Error as error:
            first = (str(error).splitlines() or [""])[0]
            raise TsqlError(f"twin {name} failed: {clean(first, 200)}") from error
        result[name] = sorted(rows, key=repr)
    return result


def twin_from_lake(spark: SparkSession, root: Path, twin_dir: Path) -> dict[str, Rows]:
    con = duckdb.connect(":memory:")
    try:
        load_gold(con, spark, root)
        return run_twin(con, twin_dir)
    finally:
        con.close()


def event_row(line: str, label: str) -> tuple[Any, ...]:
    try:
        event = parse_event(line)
    except StreamError as error:
        raise TsqlError(f"{label}: {error}") from error
    names = ("line_id", "period", "account_id", "debit_cents", "credit_cents")
    return tuple(event[name] for name in names)


def event_rows(folder: Path) -> list[tuple[Any, ...]]:
    if folder.is_symlink():
        raise TsqlError("the event folder is a link")
    if METADATA in folder.absolute().parts:
        raise TsqlError(METADATA_PATH)
    try:
        with os.scandir(folder) as found:
            entries = [
                (e.name, e.is_dir(follow_symlinks=False), e.is_symlink())
                for e in islice(found, MAX_EVENT_FILES + 1)
            ]
    except OSError as error:
        raise TsqlError("cannot list the event folder") from error
    if len(entries) > MAX_EVENT_FILES:
        raise TsqlError(f"the event folder has over {MAX_EVENT_FILES} entries")
    try:
        names = sorted(n for n, sub, link in entries if keep_entry(n, sub, link))
    except StreamError as error:
        raise TsqlError(str(error)) from error
    if not names:
        raise TsqlError("the event folder has no event files")
    rows = []
    left = MAX_EVENT_BYTES
    for name in names:
        label = clean(name)
        try:
            raw = read_file(folder / name, label, left)
            text = raw.decode("utf-8-sig")
        except UnicodeDecodeError as error:
            raise TsqlError(f"{label} is not valid UTF-8") from error
        except PipelineError as error:
            raise TsqlError(str(error)) from error
        left -= len(raw)
        rows += [event_row(line, label) for line in text.split("\n") if line.strip()]
    return rows


def run_kql_twin(events: Path, twin_dir: Path) -> dict[str, Rows]:
    rows = event_rows(events)
    con = duckdb.connect(":memory:")
    try:
        con.execute(f"CREATE TABLE ledger_events ({EVENT_TABLE})")
        if rows:
            con.executemany("INSERT INTO ledger_events VALUES (?, ?, ?, ?, ?)", rows)
        con.execute(
            "CREATE VIEW ledger_lines_latest AS "
            "SELECT DISTINCT ON (line_id) * FROM ledger_events"
        )
        return {
            name: con.execute(read_sql(twin_dir / f"{name}.sql")).fetchall()
            for name in KQL_TWIN_NAMES
        }
    except duckdb.Error as error:
        first = (str(error).splitlines() or [""])[0]
        raise TsqlError(f"kql twin failed: {clean(first, 200)}") from error
    finally:
        con.close()
