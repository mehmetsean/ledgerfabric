import ast
import os
import re
import sys
from pathlib import Path
from typing import Any

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

MARKER = re.compile(r"^# (METADATA|CELL|PARAMETERS CELL) \*+$", re.MULTILINE)
PATH_PREFIX = re.compile(
    r"""(?<=["'])(?:/lakehouse/default/)?(Tables|Files)(?=["'/])"""
)


class NotebookError(Exception):
    pass


def get_spark(warehouse: Path) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName("ledgerfabric")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def table_path(root: Path, name: str) -> str:
    return str(root / "Tables" / name)


def map_paths(source: str, root: Path) -> str:
    return PATH_PREFIX.sub(lambda m: f"{root}/{m.group(1)}", source)


def read_cells(text: str) -> list[tuple[str, str]]:
    marks = list(MARKER.finditer(text))
    cells = []
    for index, mark in enumerate(marks):
        end = marks[index + 1].start() if index + 1 < len(marks) else len(text)
        cells.append((mark.group(1), text[mark.end() : end].strip("\n")))
    return [(kind, body) for kind, body in cells if kind != "METADATA"]


def read_parameters(text: str) -> dict[str, Any]:
    for kind, body in read_cells(text):
        if kind == "PARAMETERS CELL":
            return parameters_from(body)
    raise NotebookError("no parameters cell")


def parameters_from(body: str) -> dict[str, Any]:
    found: dict[str, Any] = {}
    try:
        nodes = ast.parse(body).body
    except SyntaxError as error:
        raise NotebookError(f"parameters cell is not valid Python: {error}") from error
    for node in nodes:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            raise NotebookError("parameters cell holds more than assignments")
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            raise NotebookError("parameters cell holds more than assignments")
        try:
            found[target.id] = ast.literal_eval(node.value)
        except ValueError as error:
            raise NotebookError(f"parameter {target.id} is not a literal") from error
    return found


def run_notebook(
    folder: Path, root: Path, spark: SparkSession, params: dict[str, Any]
) -> dict[str, Any]:
    try:
        text = (folder / "notebook-content.py").read_text(encoding="utf-8-sig")
    except OSError as error:
        raise NotebookError(f"cannot read notebook: {error.strerror}") from error
    except UnicodeDecodeError as error:
        raise NotebookError(f"notebook is not valid UTF-8: {error}") from error
    known = read_parameters(text)
    for name in params:
        if name not in known:
            raise NotebookError(f"unknown parameter {name}")
    scope: dict[str, Any] = {"spark": spark}
    for kind, body in read_cells(text):
        exec(map_paths(body, root), scope)
        if kind == "PARAMETERS CELL":
            scope.update(params)
    return scope
