from dataclasses import dataclass
from html import escape
from typing import Any

from ledgerfabric.pipeline import PROCEDURE_TYPE, PipelineRun, topological_order

NODE_W = 180
NODE_H = 44
GAP_X = 50
GAP_Y = 26
PAD = 16
DISCLAIMER = (
    "Decision support only. Not legal, tax, accounting or assurance advice. "
    "No guarantee of compliance."
)
TABLE_ROWS = 10

STATUS_ROWS = [
    ("Item folder checker on workspace/", "ran locally"),
    ("Pipeline JSON validator", "ran locally"),
    ("Pipeline interpreter with the failure path", "ran locally"),
    ("Bronze, silver and gold notebooks in local Spark", "ran locally"),
    ("T-SQL lint and parse of the Warehouse files", "ran locally"),
    ("DuckDB twin of the Warehouse load selects", "ran locally"),
    ("Event stream into a Delta table in local Spark", "ran locally"),
    ("Structure check of the Eventhouse, KQL database and queryset", "ran locally"),
    ("DuckDB twin of the queryset numbers", "ran locally"),
    ("Data quality notebook in local Spark", "ran locally"),
    ("OPTIMIZE and VACUUM on local Delta tables", "ran locally"),
    ("T-SQL lint of the row level security SQL", "ran locally"),
    ("Shape check of the role assignment and data access role files", "ran locally"),
    ("Summary script over local run records", "ran locally"),
    ("Parameter file checker, schedule file checker and deploy plan", "ran locally"),
    ("fabric-cicd wrapper against a fake workspace", "ran locally"),
    ("Proof script dry run and runs against a fake Fabric service", "ran locally"),
    ("Deploy with fabric-cicd to a workspace", "not run"),
    ("Proof run on Microsoft Fabric", "not run"),
    ("Pipeline schedule on Microsoft Fabric", "not run"),
    ("Pipeline on Microsoft Fabric", "not run"),
    ("Notebooks on Microsoft Fabric", "not run"),
    ("Environment with the package wheel on Microsoft Fabric", "not run"),
    ("Warehouse DDL on a Fabric Warehouse", "not run"),
    ("dw.usp_load_ledger execution", "not run"),
    ("DatabaseSchema.kql commands", "not run"),
    ("Queryset KQL queries", "not run"),
    ("Event ingestion into an Eventhouse", "not run"),
    ("Row level security on a Fabric Warehouse", "not run"),
    ("Workspace role assignment requests", "not run"),
    ("OneLake data access roles request", "not run"),
]
WAREHOUSE_NOTE = (
    "Warehouse step: the local run executes the DuckDB twin of the SELECT "
    "statements inside dw.usp_load_ledger. The procedure itself, its MERGE, "
    "DELETE and INSERT statements and the table DDL have not run on any engine. "
    "The row count of that step is the number of rows the twin selects returned."
)
QUALITY_NOTE = (
    "Quality step: the notebook nb_quality reports no row count, so its row count "
    "is 0. The step succeeds only when every quality check passes."
)

TOKENS = """
:root {
  color-scheme: light dark;
  --color-bg: #f5f7fa;
  --color-surface: #ffffff;
  --color-text: #1a1d23;
  --color-muted: #4a5160;
  --color-border: #767e8c;
  --color-accent: #0b5cad;
  --color-accent-soft: #e6f0fb;
  --color-pass: #14663a;
  --color-fail: #a61b1b;
  --color-focus: #0b5cad;
  --space-2: 0.5rem;
  --space-3: 0.75rem;
  --space-4: 1rem;
  --space-5: 1.5rem;
  --radius: 0.5rem;
  --text-sm: 0.875rem;
  --text-lg: 1.25rem;
  --text-xl: 1.75rem;
  --font-sans: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  --font-mono: ui-monospace, "SF Mono", Menlo, Consolas, monospace;
}
@media (prefers-color-scheme: dark) {
  :root {
    --color-bg: #12151b;
    --color-surface: #1b1f27;
    --color-text: #e8eaee;
    --color-muted: #aab1bf;
    --color-border: #7d8594;
    --color-accent: #7db4f0;
    --color-accent-soft: #1d2a3b;
    --color-pass: #6fd49a;
    --color-fail: #ff9b9b;
    --color-focus: #9cc8f5;
  }
}
"""

STYLE = """
* { box-sizing: border-box; }
body { margin: 0; background: var(--color-bg); color: var(--color-text);
  font-family: var(--font-sans); line-height: 1.5; }
main { max-width: 64rem; margin: 0 auto; padding: var(--space-4); }
h1 { font-size: var(--text-xl); margin: var(--space-4) 0; }
h2 { font-size: var(--text-lg); margin: var(--space-5) 0 var(--space-3); }
p, li { max-width: 46rem; }
a { color: var(--color-accent); }
a:focus-visible, .scroll:focus-visible, summary:focus-visible {
  outline: 3px solid var(--color-focus); outline-offset: 2px; }
.skip { position: absolute; left: -999px; }
.skip:focus { left: var(--space-2); top: var(--space-2);
  background: var(--color-surface); padding: var(--space-2); }
.notice { background: var(--color-accent-soft);
  border: 1px solid var(--color-border);
  border-radius: var(--radius); padding: var(--space-3); }
.scroll { overflow-x: auto; background: var(--color-surface);
  border: 1px solid var(--color-border); border-radius: var(--radius); }
* + .scroll { margin-top: var(--space-4); }
table { border-collapse: collapse; width: 100%; font-size: var(--text-sm); }
caption { text-align: left; padding: var(--space-2) var(--space-3); font-weight: 600; }
th, td { text-align: left; padding: var(--space-2) var(--space-3);
  border-top: 1px solid var(--color-border); white-space: nowrap; }
td.text { white-space: normal; min-width: 14rem; }
td.num { text-align: right; font-family: var(--font-mono); }
.Succeeded { color: var(--color-pass); font-weight: 600; }
.Failed { color: var(--color-fail); font-weight: 600; }
pre { font-family: var(--font-mono); font-size: var(--text-sm); overflow-x: auto;
  background: var(--color-surface); padding: var(--space-3); }
svg { display: block; }
svg .node { fill: var(--color-surface); stroke: var(--color-border);
  stroke-width: 1.5; }
svg .node-fail { stroke: var(--color-fail); }
svg text { fill: var(--color-text); font-family: var(--font-sans);
  font-size: 13px; }
svg .edge { stroke: var(--color-muted); stroke-width: 1.5; fill: none; }
svg .edge-failed { stroke: var(--color-fail); stroke-dasharray: 5 4; }
svg .arrow { fill: var(--color-muted); }
footer { margin: var(--space-5) 0; color: var(--color-muted);
  font-size: var(--text-sm); }
"""


@dataclass(frozen=True)
class TableView:
    name: str
    columns: list[str]
    rows: list[list[str]]
    total: int


def activities_of(data: dict[str, Any]) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = data["properties"]["activities"]
    return found


def depths(activities: list[dict[str, Any]]) -> dict[str, int]:
    by_name = {a["name"]: a for a in activities}
    found: dict[str, int] = {}
    for name in topological_order(activities):
        before = [found[d["activity"]] + 1 for d in by_name[name].get("dependsOn", [])]
        found[name] = max(before, default=0)
    return found


def positions(activities: list[dict[str, Any]]) -> dict[str, tuple[int, int]]:
    level = depths(activities)
    used: dict[int, int] = {}
    found = {}
    for item in activities:
        depth = level[item["name"]]
        row = used.get(depth, 0)
        used[depth] = row + 1
        found[item["name"]] = (
            PAD + depth * (NODE_W + GAP_X),
            PAD + row * (NODE_H + GAP_Y),
        )
    return found


def pipeline_svg(data: dict[str, Any]) -> str:
    activities = activities_of(data)
    spot = positions(activities)
    width = max(x for x, _ in spot.values()) + NODE_W + PAD
    height = max(y for _, y in spot.values()) + NODE_H + PAD
    label = "Pipeline graph. Solid lines run on success, dashed lines run on failure."
    parts = [
        f'<svg role="img" aria-label="{escape(label)}" width="{width}" '
        f'height="{height}" viewBox="0 0 {width} {height}" '
        'xmlns="http://www.w3.org/2000/svg">',
        f"<title>{escape(label)}</title>",
        '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" '
        'markerWidth="7" markerHeight="7" orient="auto">'
        '<path class="arrow" d="M0 0L10 5L0 10z"/></marker></defs>',
    ]
    for item in activities:
        x2, y2 = spot[item["name"]]
        for entry in item.get("dependsOn", []):
            x1, y1 = spot[entry["activity"]]
            failed = "Failed" in entry["dependencyConditions"]
            css = "edge edge-failed" if failed else "edge"
            parts.append(
                f'<line class="{css}" x1="{x1 + NODE_W}" y1="{y1 + NODE_H // 2}" '
                f'x2="{x2 - 2}" y2="{y2 + NODE_H // 2}" marker-end="url(#arrow)"/>'
            )
    for item in activities:
        x, y = spot[item["name"]]
        css = "node node-fail" if item["type"] == "Fail" else "node"
        parts.append(
            f'<rect class="{css}" x="{x}" y="{y}" width="{NODE_W}" '
            f'height="{NODE_H}" rx="6"/>'
        )
        parts.append(
            f'<text x="{x + NODE_W // 2}" y="{y + 19}" text-anchor="middle">'
            f"{escape(item['name'])}</text>"
        )
        parts.append(
            f'<text x="{x + NODE_W // 2}" y="{y + 35}" text-anchor="middle">'
            f"{escape(item['type'])}</text>"
        )
    parts.append("</svg>")
    return "\n".join(parts)


def mermaid_text(data: dict[str, Any]) -> str:
    lines = ["flowchart LR"]
    for item in activities_of(data):
        for entry in item.get("dependsOn", []):
            kind = (
                "-. Failed .->" if "Failed" in entry["dependencyConditions"] else "-->"
            )
            lines.append(f"  {entry['activity']} {kind} {item['name']}")
    return "\n".join(lines)


def activity_list(data: dict[str, Any]) -> str:
    items = []
    for item in activities_of(data):
        after = [
            f"{e['activity']} ({'/'.join(e['dependencyConditions'])})"
            for e in item.get("dependsOn", [])
        ]
        text = f"{item['name']}, type {item['type']}"
        text += ", after " + ", ".join(after) if after else ", first step"
        items.append(f"<li>{escape(text)}</li>")
    return "<ol>" + "".join(items) + "</ol>"


def run_table(run: PipelineRun, title: str, show_seconds: bool = True) -> str:
    head = '<tr><th scope="col">Activity</th><th scope="col">Status</th>'
    if show_seconds:
        head += '<th scope="col">Seconds</th>'
    head += '<th scope="col">Rows after step</th>'
    head += '<th scope="col">Message</th></tr>'
    body = []
    for r in run.records:
        rows = "" if r.rows is None else str(r.rows)
        message = f"{r.error_code} {r.message}".strip()
        seconds = f'<td class="num">{r.seconds:.2f}</td>' if show_seconds else ""
        body.append(
            f'<tr><th scope="row">{escape(r.activity)}</th>'
            f'<td class="{escape(r.status)}">{escape(r.status)}</td>'
            f"{seconds}"
            f'<td class="num">{rows}</td>'
            f'<td class="text">{escape(message)}</td></tr>'
        )
    return scroll(title, head, "".join(body))


def scroll(title: str, head: str, body: str) -> str:
    return (
        f'<div class="scroll" tabindex="0" role="region" aria-label="{escape(title)}">'
        f"<table><caption>{escape(title)}</caption><thead>{head}</thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


def data_table(view: TableView) -> str:
    shown = min(len(view.rows), TABLE_ROWS)
    title = f"{view.name}: first {shown} of {view.total} rows"
    head = (
        "<tr>"
        + "".join(f'<th scope="col">{escape(c)}</th>' for c in view.columns)
        + "</tr>"
    )
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>"
        for row in view.rows[:TABLE_ROWS]
    )
    return scroll(title, head, body)


def status_table() -> str:
    head = '<tr><th scope="col">Part</th><th scope="col">Status</th></tr>'
    body = "".join(
        f'<tr><th scope="row">{escape(part)}</th><td>{escape(state)}</td></tr>'
        for part, state in STATUS_ROWS
    )
    return scroll("What ran locally and what did not", head, body)


def render_page(
    title: str,
    data: dict[str, Any],
    runs: list[tuple[str, PipelineRun]],
    tables: list[TableView],
    show_seconds: bool = True,
    gold_title: str = "Gold tables",
) -> str:
    sections = [
        "<h2>Pipeline</h2>",
        '<div class="scroll" tabindex="0" role="region" '
        'aria-label="Pipeline graph, scroll sideways on a small screen">'
        + pipeline_svg(data)
        + "</div>",
        activity_list(data),
        "<details><summary>Mermaid text of the same graph</summary>"
        f"<pre>{escape(mermaid_text(data))}</pre></details>",
        "<h2>Runs</h2>",
    ]
    if any(a["type"] == PROCEDURE_TYPE for a in activities_of(data)):
        sections.append(f"<p>{escape(WAREHOUSE_NOTE)}</p>")
    if any(a["name"] == "nb_quality" for a in activities_of(data)):
        sections.append(f"<p>{escape(QUALITY_NOTE)}</p>")
    for batch_id, run in runs:
        outcome = "failed, exit code 1" if run.failed else "succeeded, exit code 0"
        sections.append(run_table(run, f"Batch {batch_id}: {outcome}", show_seconds))
    if tables:
        sections.append(f"<h2>{escape(gold_title)}</h2>")
        sections.extend(data_table(view) for view in tables)
    sections.append("<h2>Ran locally and not run</h2>")
    sections.append(status_table())
    return (
        '<!doctype html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f"<title>{escape(title)}</title>\n<style>{TOKENS}{STYLE}</style>\n</head>\n"
        '<body>\n<a class="skip" href="#main">Skip to content</a>\n'
        f'<main id="main">\n<h1>{escape(title)}</h1>\n'
        '<p class="notice">All data on this page is synthetic. Nothing here has run '
        f"on Microsoft Fabric. {DISCLAIMER}</p>\n"
        + "\n".join(sections)
        + "\n<footer>Not affiliated with Microsoft. Microsoft Fabric is a trademark "
        "of Microsoft. All rights reserved by Mehmet Tuzunkan. You may view the "
        "page and run the code to evaluate it. Commercial use needs a paid license: "
        '<a href="https://www.linkedin.com/in/mstuzunkan">'
        "https://www.linkedin.com/in/mstuzunkan</a></footer>\n</main>\n</body>\n</html>\n"
    )
