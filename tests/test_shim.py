import re
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pyspark.sql import SparkSession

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


def test_map_paths_maps_the_default_lakehouse_mount():
    source = (
        "a = '/lakehouse/default/Files/schema/t.json'; "
        'b = "/lakehouse/default/Tables/x"; c = "/lakehouse/other/Files/x"'
    )
    assert map_paths(source, Path("/r")) == (
        "a = '/r/Files/schema/t.json'; "
        'b = "/r/Tables/x"; c = "/lakehouse/other/Files/x"'
    )


def test_repo_notebooks_read_the_schema_through_the_mount():
    found = 0
    for source in sorted(NOTEBOOKS.glob("*.Notebook/notebook-content.py")):
        text = source.read_text(encoding="utf-8")
        params = read_parameters(text)
        if "schema_path" in params:
            found += 1
            assert (
                params["schema_path"] == "/lakehouse/default/Files/schema/tables.json"
            )
        assert 'Path("Files' not in text and "Path('Files" not in text
    assert found == 3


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


def test_parameter_errors_for_bad_code():
    syntax = "# PARAMETERS CELL ********************\nx = (\n"
    with pytest.raises(
        NotebookError, match=re.escape("parameters cell is not valid Python: ")
    ):
        read_parameters(syntax)
    call = "# PARAMETERS CELL ********************\nx = len([1])\n"
    with pytest.raises(NotebookError, match=re.escape("parameter x is not a literal")):
        read_parameters(call)


def test_run_notebook_file_errors(tmp_path: Path):
    with pytest.raises(
        NotebookError,
        match=re.escape("cannot read notebook: No such file or directory"),
    ):
        run_notebook(tmp_path, tmp_path, None, {})  # type: ignore[arg-type]
    (tmp_path / "notebook-content.py").write_bytes(b"\xff\xfe")
    with pytest.raises(
        NotebookError,
        match=re.escape(
            "notebook is not valid UTF-8: 'utf-8' codec can't decode "
            "byte 0xff in position 0: invalid start byte"
        ),
    ):
        run_notebook(tmp_path, tmp_path, None, {})  # type: ignore[arg-type]


@settings(max_examples=60, deadline=None)
@given(body=st.text(alphabet="ab=1\n\"' (", max_size=30))
def test_property_parameters_never_crash(body: str):
    try:
        found = read_parameters("# PARAMETERS CELL ********************\n" + body)
    except NotebookError:
        return
    assert isinstance(found, dict)


def test_ansi_mode_is_on_and_a_bad_cast_fails(spark: SparkSession):
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        spark.sql("SELECT CAST('12.5x' AS BIGINT)").collect()
