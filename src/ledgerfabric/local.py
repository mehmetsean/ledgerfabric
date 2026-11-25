from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from ledgerfabric.pipeline import (
    PipelineError,
    Runner,
    clean,
    parse_json,
    read_file,
)
from ledgerfabric.shim import run_notebook

LAYERS = {
    "nb_bronze_load": "bronze_",
    "nb_silver_merge": "silver_",
    "nb_gold_build": "gold_",
}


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
            run_notebook(folder, root, spark, params)
        except Exception as error:
            text = str(error).replace(f"file:{root}", "<lake>")
            text = text.replace(str(root), "<lake>")
            raise PipelineError(text) from error
        prefix = LAYERS.get(folder.name.removesuffix(".Notebook"))
        if prefix is None:
            return 0
        return count_rows(spark, root, prefix, params.get("batch_id"))

    return run
