import json
import re
from pathlib import Path

from ledgerfabric.pipeline import PipelineRun, Record
from ledgerfabric.report import (
    STATUS_ROWS,
    TABLE_ROWS,
    TableView,
    depths,
    mermaid_text,
    pipeline_svg,
    render_page,
)

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = ROOT / "workspace" / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
DATA = json.loads(PIPELINE.read_text(encoding="utf-8"))


def sample_run(failed: bool) -> PipelineRun:
    status = "Failed" if failed else "Succeeded"
    return PipelineRun(
        {"batch_id": "b<1>"},
        [
            Record("nb_bronze_load", status, 1.5, None if failed else 7, "a<b>"),
            Record("fail_bronze", "Skipped", 0.0, None),
        ],
    )


def test_depths_follow_the_longest_path():
    found = depths(DATA["properties"]["activities"])
    assert found["nb_bronze_load"] == 0
    assert found["nb_gold_build"] == 2
    assert found["fail_gold"] == 3
    assert found["fail_bronze"] == 1


def test_mermaid_text_lists_every_edge():
    lines = mermaid_text(DATA).splitlines()
    assert lines[0] == "flowchart LR"
    assert "  nb_bronze_load --> nb_silver_merge" in lines
    assert "  nb_gold_build -. Failed .-> fail_gold" in lines
    assert len(lines) == 6


def test_svg_has_a_node_per_activity_and_a_dashed_edge_per_failure_path():
    svg = pipeline_svg(DATA)
    assert svg.count("<rect") == 6
    assert svg.count("edge-failed") == 3
    assert svg.count("<line") == 5
    assert 'role="img"' in svg


def test_page_escapes_text_and_states_the_notices():
    tables = [TableView("t", ["c"], [["<x>"]] * 3, 30)]
    page = render_page("T", DATA, [("b<1>", sample_run(True))], tables)
    assert "b&lt;1&gt;: failed, exit code 1" in page
    assert "a&lt;b&gt;" in page
    assert "<x>" not in page
    assert "t: first 3 of 30 rows" in page
    assert "All data on this page is synthetic" in page
    assert "Decision support only" in page
    assert 'name="viewport"' in page
    assert "succeeded, exit code 0" in render_page(
        "T", DATA, [("b", sample_run(False))], []
    )


def test_table_rows_are_capped():
    rows = [[str(i)] for i in range(TABLE_ROWS + 5)]
    page = render_page("T", DATA, [], [TableView("t", ["c"], rows, len(rows))])
    assert f"first {TABLE_ROWS} of {TABLE_ROWS + 5} rows" in page
    assert page.count("<td>") == TABLE_ROWS + len(STATUS_ROWS)


def test_page_loads_nothing_from_outside():
    page = render_page("T", DATA, [("b", sample_run(False))], [])
    assert re.findall(r'(?:src|href)="(?!#)([^"]*)"', page) == [
        "https://www.linkedin.com/in/mstuzunkan"
    ]
    assert "<script" not in page


def test_status_rows_are_named_in_the_readme():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for part, state in STATUS_ROWS:
        assert f"{part}: {state}" in readme
