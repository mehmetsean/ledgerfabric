from pathlib import Path
from typing import Any

import duckdb
from pyspark.sql import SparkSession

from ledgerfabric.pipeline import PipelineError, clean, read_file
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
EVENT_COLUMNS = (
    "{line_id: 'VARCHAR', period: 'VARCHAR', account_id: 'VARCHAR', "
    "debit_cents: 'BIGINT', credit_cents: 'BIGINT'}"
)

Rows = list[tuple[Any, ...]]


def read_sql(path: Path) -> str:
    label = clean(path.name)
    try:
        return read_file(path, label, MAX_SQL_BYTES).decode("utf-8")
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


def run_kql_twin(events: Path, twin_dir: Path) -> dict[str, Rows]:
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            "CREATE TABLE ledger_events AS SELECT * FROM read_json(?, "
            f"format='newline_delimited', columns={EVENT_COLUMNS})",
            [str(events / "*.json")],
        )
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
