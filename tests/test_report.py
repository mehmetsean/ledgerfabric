import json
import re
from pathlib import Path
from typing import Any

import pytest

from ledgerfabric.pipeline import PipelineRun, Record
from ledgerfabric.report import (
    DISCLAIMER,
    QUALITY_NOTE,
    STATUS_ROWS,
    TABLE_ROWS,
    WAREHOUSE_NOTE,
    TableView,
    depths,
    mermaid_text,
    pipeline_svg,
    render_page,
)

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = ROOT / "workspace" / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"
DATA: dict[str, Any] = json.loads(PIPELINE.read_text(encoding="utf-8"))
FULL_DISCLAIMER = (
    "Decision support only. Not legal, tax, accounting or assurance advice. "
    "No guarantee of compliance."
)


def sample_run(failed: bool) -> PipelineRun:
    status = "Failed" if failed else "Succeeded"
    return PipelineRun(
        {"batch_id": "b<1>"},
        [
            Record("nb_bronze_load", status, 1.5, None if failed else 7, "a<b>"),
            Record("fail_bronze", "Skipped", 0.0, None),
        ],
    )


def test_depths_follow_the_longest_path() -> None:
    found = depths(DATA["properties"]["activities"])
    assert found["nb_bronze_load"] == 0
    assert found["nb_gold_build"] == 2
    assert found["fail_gold"] == 3
    assert found["fail_bronze"] == 1
    assert found["wh_load_ledger"] == 3
    assert found["fail_warehouse"] == 4
    assert found["nb_quality"] == 4
    assert found["fail_quality"] == 5


def test_mermaid_text_lists_every_edge() -> None:
    lines = mermaid_text(DATA).splitlines()
    assert lines[0] == "flowchart LR"
    assert "  nb_bronze_load --> nb_silver_merge" in lines
    assert "  nb_gold_build -. Failed .-> fail_gold" in lines
    assert "  nb_gold_build --> wh_load_ledger" in lines
    assert "  wh_load_ledger -. Failed .-> fail_warehouse" in lines
    assert "  wh_load_ledger --> nb_quality" in lines
    assert "  nb_quality -. Failed .-> fail_quality" in lines
    assert len(lines) == 10


def test_svg_has_a_node_per_activity_and_a_dashed_edge_per_failure_path() -> None:
    svg = pipeline_svg(DATA)
    assert svg.count("<rect") == 10
    assert svg.count("edge-failed") == 5
    assert svg.count("<line") == 9
    assert ">SqlServerStoredProcedure</text>" in svg
    assert 'role="img"' in svg


def test_page_escapes_text_and_states_the_notices() -> None:
    tables = [TableView("t", ["c"], [["<x>"]] * 3, 30)]
    page = render_page("T", DATA, [("b<1>", sample_run(True))], tables)
    assert "b&lt;1&gt;: failed, exit code 1" in page
    assert "a&lt;b&gt;" in page
    assert "<x>" not in page
    assert "t: first 3 of 30 rows" in page
    assert "All data on this page is synthetic" in page
    assert FULL_DISCLAIMER in page
    assert 'name="viewport"' in page
    ok = render_page("T", DATA, [("b", sample_run(False))], [])
    assert "succeeded, exit code 0" in ok


def test_warehouse_note_is_shown_only_with_a_procedure_activity() -> None:
    page = render_page("T", DATA, [], [])
    assert f"<p>{WAREHOUSE_NOTE}</p>" in page
    assert "have not run on any engine" in WAREHOUSE_NOTE
    assert "DuckDB twin" in WAREHOUSE_NOTE
    plain = json.loads(json.dumps(DATA))
    plain["properties"]["activities"] = [
        item
        for item in plain["properties"]["activities"]
        if item["name"] in ("nb_bronze_load", "nb_silver_merge", "nb_gold_build")
        or item["name"] in ("fail_bronze", "fail_silver", "fail_gold")
    ]
    assert "Warehouse step" not in render_page("T", plain, [], [])


def test_quality_note_is_shown_only_with_the_quality_activity() -> None:
    assert f"<p>{QUALITY_NOTE}</p>" in render_page("T", DATA, [], [])
    plain = json.loads(json.dumps(DATA))
    plain["properties"]["activities"] = plain["properties"]["activities"][:1]
    assert "Quality step" not in render_page("T", plain, [], [])


def test_run_table_shows_the_message_of_a_step_that_succeeded() -> None:
    record = Record("wh_load_ledger", "Succeeded", 0.5, 12, "note <x>")
    page = render_page("T", DATA, [("b", PipelineRun({}, [record]))], [])
    assert '<td class="num">12</td><td class="text">note &lt;x&gt;</td>' in page


def test_seconds_column_can_be_left_out() -> None:
    runs = [("b", sample_run(False))]
    assert '<th scope="col">Seconds</th>' in render_page("T", DATA, runs, [])
    stable = render_page("T", DATA, runs, [], show_seconds=False)
    assert "Seconds" not in stable
    assert "1.50" not in stable


def test_table_rows_are_capped() -> None:
    rows = [[str(i)] for i in range(TABLE_ROWS + 5)]
    page = render_page("T", DATA, [], [TableView("t", ["c"], rows, len(rows))])
    assert f"first {TABLE_ROWS} of {TABLE_ROWS + 5} rows" in page
    assert page.count("<td>") == TABLE_ROWS + len(STATUS_ROWS)


def test_page_loads_nothing_from_outside() -> None:
    page = render_page("T", DATA, [("b", sample_run(False))], [])
    assert re.findall(r'(?:src|href)="(?!#)([^"]*)"', page) == [
        "https://www.linkedin.com/in/mstuzunkan"
    ]
    assert "<script" not in page


def page_status_rows() -> list[tuple[str, str]]:
    text = (ROOT / "docs" / "status.md").read_text(encoding="utf-8")
    section = text.split("## Ran locally and not run\n", 1)[1].split("\n## ", 1)[0]
    found = []
    for line in section.splitlines():
        match = re.fullmatch(r"- (.+): (ran locally|not run|planned)", line)
        if match:
            found.append((match.group(1), match.group(2)))
    return found


def test_status_rows_and_status_page_match_in_both_directions() -> None:
    listed = page_status_rows()
    assert listed == STATUS_ROWS
    assert len(set(listed)) == len(listed)
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "](docs/status.md)" in readme


def test_disclaimer_is_the_same_everywhere() -> None:
    assert DISCLAIMER == FULL_DISCLAIMER
    for name in ["README.md", "docs/spec.md", "docs/benchmark.md"]:
        text = (ROOT / name).read_text(encoding="utf-8")
        assert FULL_DISCLAIMER in text, name


DEMO_PAGES = sorted((ROOT / "docs" / "demo").glob("*.html"))


def test_demo_pages_are_the_two_expected_ones() -> None:
    assert [p.name for p in DEMO_PAGES] == ["failure.html", "index.html"]


@pytest.mark.parametrize("page", DEMO_PAGES, ids=lambda p: p.name)
def test_committed_demo_pages_are_self_contained(page: Path) -> None:
    text = page.read_text(encoding="utf-8")
    assert re.findall(r'(?:src|href)="(?!#)([^"]*)"', text) == [
        "https://www.linkedin.com/in/mstuzunkan"
    ]
    assert sorted(set(re.findall(r"https?://[^\"'<) ]+", text))) == [
        "http://www.w3.org/2000/svg",
        "https://www.linkedin.com/in/mstuzunkan",
    ]
    for bad in ["<script", "<link", "@import", "url(http", "file:", "\x1b"]:
        assert bad not in text, bad
    for path_start in ["/var/", "/tmp/", "/private/", "/Users/", "/home/", "/Volumes/"]:
        assert path_start not in text, path_start
    assert FULL_DISCLAIMER in text
    assert "Seconds" not in text


def test_gold_title_can_be_set() -> None:
    tables = [TableView("t", ["c"], [["1"]], 1)]
    page = render_page("T", DATA, [], tables, gold_title="Gold tables (after b1 only)")
    assert "<h2>Gold tables (after b1 only)</h2>" in page
    assert "<h2>Gold tables</h2>" in render_page("T", DATA, [], tables)
