import shutil
from pathlib import Path
from typing import Any

import demo
import pytest

from flow_tools import ROOT
from ledgerfabric.lakehouse import load_spec
from ledgerfabric.pipeline import parse_json
from ledgerfabric.shim import run_notebook
from ledgerfabric.twin import read_sql

MARK = b"\xef\xbb\xbf"


def marked(path: Path, data: bytes) -> Path:
    path.write_bytes(MARK + data)
    return path


def test_the_table_spec_may_start_with_a_mark(tmp_path: Path) -> None:
    source = ROOT / "config" / "tables.json"
    path = marked(tmp_path / "tables.json", source.read_bytes())
    assert load_spec(path) == load_spec(source)


def test_pipeline_json_may_start_with_a_mark() -> None:
    assert parse_json(MARK + b'{"a": 1}', "x") == {"a": 1}


def test_a_sql_file_may_start_with_a_mark(tmp_path: Path) -> None:
    assert read_sql(marked(tmp_path / "a.sql", b"SELECT 1")) == "SELECT 1"


def test_a_notebook_may_start_with_a_mark(tmp_path: Path) -> None:
    text = b"# PARAMETERS CELL ********************\nvalue = 3\n"
    marked(tmp_path / "notebook-content.py", text)
    spark: Any = None
    assert run_notebook(tmp_path, tmp_path, spark, {})["value"] == 3


def test_the_demo_reads_a_pipeline_that_starts_with_a_mark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    copy = tmp_path / "pipeline-content.json"
    shutil.copy(demo.PIPELINE, copy)
    marked(copy, copy.read_bytes())
    monkeypatch.setattr(demo, "PIPELINE", copy)
    monkeypatch.setattr(demo, "run_all", lambda *args: ([], []))
    assert demo.main(["--out", str(tmp_path / "page.html")]) == 0
