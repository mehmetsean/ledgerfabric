from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from ledgerfabric.pipeline import (
    PipelineError,
    ProcedureRunner,
    Runner,
    clean,
    parse_json,
    procedure_key,
    read_file,
)
from ledgerfabric.shim import run_notebook
from ledgerfabric.tsql import TsqlError
from ledgerfabric.twin import twin_from_lake

TWIN_NOTE = "twin selects ran in DuckDB, the procedure itself did not run"
TWIN_OF = ("dw", "usp_load_ledger")

LAYERS = {
    "nb_bronze_load": "bronze_",
    "nb_silver_merge": "silver_",
    "nb_gold_build": "gold_",
}


def hide_root(text: str, root: Path) -> str:
    for folder in sorted({str(root), str(root.resolve())}, key=len, reverse=True):
        text = text.replace(f"file:{folder}", "<lake>").replace(folder, "<lake>")
    return text


def notebook_folders(workspace: Path) -> dict[str, Path]:
    found: dict[str, Path] = {}
    for folder in sorted(workspace.glob("*.Notebook")):
        label = f"{clean(folder.name)}/.platform"
        if folder.is_symlink() or not folder.is_dir():
            raise PipelineError(f"{clean(folder.name)} is not a folder")
        data = parse_json(read_file(folder / ".platform", label), label)
        config = data.get("config") if isinstance(data, dict) else None
        logical = config.get("logicalId") if isinstance(config, dict) else None
        if not isinstance(logical, str) or not logical:
            raise PipelineError(f"{label} has no config.logicalId")
        if logical in found:
            raise PipelineError(
                f"logicalId {clean(logical)} is used by {clean(found[logical].name)}"
                f" and {clean(folder.name)}"
            )
        found[logical] = folder
    return found


def count_rows(
    spark: SparkSession, root: Path, prefix: str, batch_id: str | None
) -> int:
    total = 0
    for folder in sorted((root / "Tables").glob(prefix + "*")):
        frame = spark.read.format("delta").load(str(folder))
        if prefix == "bronze_" and batch_id is not None:
            frame = frame.filter(frame["_batch_id"] == batch_id)
        total += frame.count()
    return total


def make_runner(workspace: Path, root: Path, spark: SparkSession) -> Runner:
    folders = notebook_folders(workspace)

    def run(notebook_id: str, params: dict[str, Any]) -> int:
        folder = folders.get(notebook_id)
        if folder is None:
            raise PipelineError(
                f"no notebook with id {clean(notebook_id)} in the workspace"
            )
        try:
            scope = run_notebook(folder, root, spark, params)
        except Exception as error:
            raise PipelineError(hide_root(str(error), root)) from error
        prefix = LAYERS.get(folder.name.removesuffix(".Notebook"))
        if prefix is None:
            return 0
        return count_rows(spark, root, prefix, str(scope["batch_id"]))

    return run


def procedure_names(workspace: Path) -> set[tuple[str, str]]:
    found = set()
    for path in sorted(workspace.glob("*.Warehouse/*/StoredProcedures/*.sql")):
        if path.is_file() and not path.is_symlink():
            found.add((path.parent.parent.name, path.stem))
    return found


def make_procedure_runner(
    workspace: Path, root: Path, spark: SparkSession, twin_dir: Path
) -> ProcedureRunner:
    names = procedure_names(workspace)

    def run(called: str) -> tuple[int, str]:
        key = procedure_key(called)
        if key is None or key not in names:
            raise PipelineError(f"no procedure {clean(called)} in the workspace")
        if key != TWIN_OF:
            raise PipelineError(f"procedure {clean(called)} has no local twin")
        try:
            tables = twin_from_lake(spark, root, twin_dir)
        except TsqlError as error:
            raise PipelineError(str(error)) from error
        except Exception as error:
            raise PipelineError(hide_root(str(error), root)) from error
        return sum(len(rows) for rows in tables.values()), TWIN_NOTE

    return run
