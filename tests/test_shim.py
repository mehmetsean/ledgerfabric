import re
from pathlib import Path

import pytest

from ledgerfabric.shim import (
    NotebookError,
    map_paths,
    read_cells,
    read_parameters,
    run_notebook,
    table_path,
)

ROOT = Path(__file__).resolve().parent.parent
NOTEBOOKS = ROOT / "workspace"

SOURCE = """# Fabric notebook source

# METADATA ********************

# META {}

# PARAMETERS CELL ********************

batch_id = "b1"
count = 3

# CELL ********************

total = count + 1
"""


def test_table_path(tmp_path: Path):
    assert table_path(tmp_path, "silver_x") == f"{tmp_path}/Tables/silver_x"


def test_map_paths():
    mapped = map_paths(
        "a = 'Tables/x'; b = f\"Files/{y}\"; c = \"Tables\"; d = 'Other/x'", Path("/r")
    )
    assert (
        mapped
        == "a = '/r/Tables/x'; b = f\"/r/Files/{y}\"; c = \"/r/Tables\"; d = 'Other/x'"
    )


def test_read_cells_skips_metadata():
    cells = read_cells(SOURCE)
    assert [kind for kind, _ in cells] == ["PARAMETERS CELL", "CELL"]
    assert cells[1][1] == "total = count + 1"


def test_read_parameters():
    assert read_parameters(SOURCE) == {"batch_id": "b1", "count": 3}


def test_read_parameters_errors():
    with pytest.raises(NotebookError, match=re.escape("no parameters cell")):
        read_parameters("# CELL ********************\nx = 1\n")
    bad = "# PARAMETERS CELL ********************\nprint(1)\n"
    with pytest.raises(
        NotebookError, match=re.escape("parameters cell holds more than assignments")
    ):
        read_parameters(bad)
    pair = "# PARAMETERS CELL ********************\na = b = 1\n"
    with pytest.raises(
        NotebookError, match=re.escape("parameters cell holds more than assignments")
    ):
        read_parameters(pair)
    attr = "# PARAMETERS CELL ********************\na.b = 1\n"
    with pytest.raises(
        NotebookError, match=re.escape("parameters cell holds more than assignments")
    ):
        read_parameters(attr)


def test_run_notebook_overrides_parameters(tmp_path: Path):
    folder = tmp_path / "nb.Notebook"
    folder.mkdir()
    (folder / "notebook-content.py").write_text(SOURCE, encoding="utf-8")
    scope = run_notebook(folder, tmp_path, None, {"count": 10})  # type: ignore[arg-type]
    assert scope["total"] == 11
    with pytest.raises(NotebookError, match=re.escape("unknown parameter other")):
        run_notebook(folder, tmp_path, None, {"other": 1})  # type: ignore[arg-type]


def test_repo_notebooks_have_batch_id_parameter():
    for name in ("nb_bronze_load", "nb_silver_merge", "nb_gold_build"):
        text = (NOTEBOOKS / f"{name}.Notebook" / "notebook-content.py").read_text(
            encoding="utf-8"
        )
        assert read_parameters(text)["batch_id"] == "batch_001_2025-01"
