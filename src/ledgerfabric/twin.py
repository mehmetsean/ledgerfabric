from pathlib import Path
from typing import Any

import duckdb
from pyspark.sql import SparkSession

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

Rows = list[tuple[Any, ...]]


def load_gold(
    con: duckdb.DuckDBPyConnection, spark: SparkSession, root: Path
) -> dict[str, int]:
    counts = {}
    for name in GOLD:
        frame = spark.read.format("delta").load(str(root / "Tables" / name))
        columns = []
        for column, dtype in frame.dtypes:
            if dtype not in DUCK_TYPES:
                raise TsqlError(f"{name}.{column} has type {dtype}, not mapped")
            columns.append(f"{column} {DUCK_TYPES[dtype]}")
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
        path = twin_dir / f"{name}.sql"
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as error:
            raise TsqlError(f"cannot read {path.name}: {error.strerror}") from error
        result[name] = sorted(con.execute(to_duckdb(text)).fetchall(), key=repr)
    return result


def twin_from_lake(spark: SparkSession, root: Path, twin_dir: Path) -> dict[str, Rows]:
    con = duckdb.connect(":memory:")
    try:
        load_gold(con, spark, root)
        return run_twin(con, twin_dir)
    finally:
        con.close()
