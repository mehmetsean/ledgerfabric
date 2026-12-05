import csv
import inspect
import json
import re
import subprocess
import tomllib
import unicodedata
from importlib.metadata import PackageNotFoundError, requires, version
from pathlib import Path

import list_licenses
import pytest
from list_licenses import NAMES, license_of, needed_by

from ledgerfabric import __version__
from ledgerfabric.env import PINS
from ledgerfabric.kql import FORMS, MAX_ENTRIES, MAX_FINDINGS, POLICY_FLAGS, RULES
from ledgerfabric.kql import MAX_CHARS as MAX_KQL_CHARS
from ledgerfabric.local import TWIN_NOTE
from ledgerfabric.maintenance import IGNORE_OPTION, MAX_RETAIN_HOURS, MIN_RETAIN_HOURS
from ledgerfabric.monitor import MAX_LINE
from ledgerfabric.pipeline import MAX_BYTES
from ledgerfabric.quality import CHECK_NAMES, NEEDED_NAMES, TABLES
from ledgerfabric.report import DISCLAIMER
from ledgerfabric.security import (
    MAX_ASSIGNMENTS,
    MAX_MEMBERS,
    MAX_ROLES,
    MAX_RULES,
    PRINCIPAL_TYPES,
    WORKSPACE_ROLES,
)
from ledgerfabric.session import ANSI_OPTION, SKIP_OPTIONS
from ledgerfabric.stream import (
    DELAY_SECONDS,
    MAX_DELAY_SECONDS,
    MAX_FILE_AGE,
    TIMEOUT_SECONDS,
    plan_arrivals,
)
from ledgerfabric.tsql import MAX_CHARS, RULE_NAMES
from ledgerfabric.twin import (
    KQL_TWIN_NAMES,
    MAX_EVENT_BYTES,
    MAX_EVENT_FILES,
    MAX_SQL_BYTES,
    TWIN_NAMES,
)

ROOT = Path(__file__).resolve().parent.parent
LINK = re.compile(r"\]\(([^)#]+)(?:#[^)]*)?\)")
ADR_PATH = re.compile(r"docs/adr/[A-Za-z0-9_.-]+\.md")


def read(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def test_readme_links_resolve():
    links = [m for m in LINK.findall(read("README.md")) if "://" not in m]
    assert len(links) >= 5
    for link in links:
        assert (ROOT / link).exists(), link


MERMAID = re.compile(r"^```mermaid\n(.*?)^```$", re.MULTILINE | re.DOTALL)
EDGE = re.compile(r"^\s*(\w+)(?:\[[^\]]*\])? --> (\w+)(?:\[[^\]]*\])?$")


def flow_diagram() -> str:
    found = MERMAID.findall(read("README.md"))
    assert len(found) == 1
    return str(found[0])


def pipeline_edges() -> set[tuple[str, str]]:
    path = "workspace/pl_ledger_daily.DataPipeline/pipeline-content.json"
    data = json.loads(read(path))
    return {
        (dep["activity"], act["name"])
        for act in data["properties"]["activities"]
        for dep in act.get("dependsOn", [])
        if dep["dependencyConditions"] == ["Succeeded"]
    }


def test_the_flow_diagram_follows_the_pipeline_and_the_items() -> None:
    text = flow_diagram()
    edges = {m.groups() for line in text.splitlines() if (m := EDGE.match(line))}
    activities = {name for edge in pipeline_edges() for name in edge}
    shown = {edge for edge in edges if set(edge) <= activities}
    assert len(pipeline_edges()) == 4
    assert shown == pipeline_edges()
    items = {p.name.split(".")[0] for p in (ROOT / "workspace").glob("*.*")}
    named = set(re.findall(r"\b(?:nb|wh|kdb|qs|eh|pl)_\w+", text))
    assert {"pl_ledger_daily", "nb_stream_events", "kdb_events", "qs_events"} <= named
    assert named <= items | activities


def test_adr_paths_in_docs_exist():
    found = []
    for name in ["README.md", "docs/spec.md"]:
        found.extend(ADR_PATH.findall(read(name)))
    assert len(found) >= 4
    for path in found:
        assert (ROOT / path).is_file(), path


def test_every_workflow_job_uses_the_runner_switch():
    text = read(".github/workflows/ci.yml").split("\njobs:\n", 1)[1]
    jobs = re.findall(r"^  (\w+):\n", text, re.MULTILINE)
    runners = re.findall(r"^    runs-on: (.*)$", text, re.MULTILINE)
    assert jobs == ["test", "ci"]
    expected = (
        "${{ github.event.repository.private && "
        "fromJSON('[\"self-hosted\",\"tuzunko-local\"]') || 'ubuntu-latest' }}"
    )
    assert runners == [expected] * len(jobs)


def test_workflow_jobs_have_timeouts():
    text = read(".github/workflows/ci.yml")
    assert len(re.findall(r"^    timeout-minutes: \d+$", text, re.MULTILINE)) == 2


def test_notices_and_readme_state_the_pins():
    notices = read("THIRD_PARTY_NOTICES.md")
    lines = notices.splitlines()
    for name, pin in PINS.items():
        assert f"{name} (pinned {pin})" in notices
    for name in NAMES:
        label = f"{name} {version(name)}"
        assert f"- {label}: {license_of(name)}" in lines, name
    assert set(PINS) <= set(NAMES)
    assert license_of("sqlglot") == "MIT"
    assert license_of("duckdb") == "MIT License (classifier)"
    assert f"pyspark {PINS['pyspark']}" in read("README.md")
    assert f"delta-spark {PINS['delta-spark']}" in read("README.md")


def pyproject_pins() -> dict[str, str]:
    data = tomllib.loads(read("pyproject.toml"))
    listed = [
        *data["project"]["dependencies"],
        *data["project"]["optional-dependencies"]["dev"],
        *data["build-system"]["requires"],
    ]
    return dict(line.split("==") for line in listed if "==" in line)


def test_the_versions_in_the_notices_equal_pyproject() -> None:
    pins = pyproject_pins()
    assert sorted(pins) == sorted([*NAMES, "hatchling"])
    extras = tomllib.loads(read("pyproject.toml"))["project"]["optional-dependencies"]
    assert extras["deploy"] == [f"fabric-cicd=={pins['fabric-cicd']}"]
    notices = read("THIRD_PARTY_NOTICES.md")
    for name, pin in pins.items():
        found = re.findall(
            rf"(?<![\w-]){name} (?:\(pinned |\()?(\d+(?:\.\d+)+)", notices
        )
        assert found, name
        assert set(found) == {pin}, (name, found)
    commit = re.search(r"synthbiz@([0-9a-f]{40})", read("pyproject.toml"))
    assert commit
    assert f"commit {commit.group(1)[:7]}" in notices


def listed_under(heading: str) -> list[tuple[str, str]]:
    text = read("THIRD_PARTY_NOTICES.md")
    section = text.split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    return re.findall(r"^- (\S+): (.+)$", section, re.MULTILINE)


def test_the_notices_list_every_package_the_dependencies_need() -> None:
    runtime = list(PINS)
    dev = [name for name in NAMES if name not in PINS]
    first = needed_by(runtime)[0]
    second = sorted(set(needed_by(dev)[0]) - set(first))
    groups = [
        ("Packages the runtime dependencies need", first),
        ("Packages the dev tools need", second),
    ]
    for heading, names in groups:
        assert names
        expected = [(name, license_of(name)) for name in names]
        assert listed_under(heading) == expected, heading


GRAPH = {
    "root-a": [
        "child>=1",
        'only-extra; extra == "dev"',
        'other-extra ; python_version > "3" and extra == "x"',
        "Under_Score",
    ],
    "root-b": ["child", 'gone-package; sys_platform == "win32"'],
    "child": ["grandchild (>=2)"],
    "grandchild": ["child", "root-a"],
    "under-score": [],
}


def fake_graph(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake(name: str) -> list[str] | None:
        if name not in GRAPH:
            raise PackageNotFoundError(name)
        return GRAPH[name] or None

    monkeypatch.setattr(list_licenses, "requires", fake)


def test_needed_packages_of_a_hand_made_graph(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_graph(monkeypatch)
    found, missing = needed_by(["Root_A", "root-b"])
    assert found == ["child", "grandchild", "under-score"]
    assert missing == ["gone-package"]
    assert needed_by(["absent"]) == ([], ["absent"])


def test_the_license_list_prints_what_is_not_installed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fake_graph(monkeypatch)
    monkeypatch.setattr(list_licenses, "NAMES", ["root-b", "absent"])
    monkeypatch.setattr(list_licenses, "license_of", lambda name: "MIT")
    list_licenses.main()
    assert capsys.readouterr().out.splitlines() == [
        "root-b MIT",
        "child MIT",
        "grandchild MIT",
        "root-a MIT",
        "under-score MIT",
        "absent not installed, license not read",
        "gone-package not installed, license not read",
    ]


def test_the_notices_name_every_ci_action() -> None:
    used = re.findall(r"uses: ([\w.-]+/[\w.-]+)@", read(".github/workflows/ci.yml"))
    assert len(used) >= 3
    notices = read("THIRD_PARTY_NOTICES.md")
    for name in used:
        assert f"- {name}: " in notices, name


def test_dependabot_covers_actions_and_pip():
    text = read(".github/dependabot.yml")
    assert "package-ecosystem: github-actions" in text
    assert "package-ecosystem: pip" in text


def test_notebooks_call_no_notebookutils():
    for path in (ROOT / "workspace").glob("*.Notebook/notebook-content.py"):
        text = path.read_text(encoding="utf-8")
        assert "notebookutils" not in text, path
        assert "mssparkutils" not in text, path
    shim = read("docs/shim.md")
    assert "call no `notebookutils` or `mssparkutils` function" in shim


def test_new_runtime_dependencies_need_no_other_package() -> None:
    for name in ("sqlglot", "duckdb", "py4j", "pyyaml"):
        needed = [line for line in requires(name) or [] if "extra ==" not in line]
        assert needed == [], name


def test_pyspark_needs_the_pinned_py4j() -> None:
    needed = [line for line in requires("pyspark") or [] if line.startswith("py4j")]
    assert needed == ["py4j<0.10.9.10,>=0.10.9.7"]
    assert PINS["py4j"] == "0.10.9.9"


DOCS = [
    "README.md",
    *sorted(str(p.relative_to(ROOT)) for p in ROOT.glob("docs/**/*.md")),
]
TEST_REF = re.compile(r"(tests/\w+\.py)::(\w+)")


def test_every_test_named_in_the_docs_exists() -> None:
    found = [(name, ref) for name in DOCS for ref in TEST_REF.findall(read(name))]
    assert len(found) >= 20
    for name, (path, test) in found:
        assert (ROOT / path).is_file(), (name, path)
        assert re.search(rf"^def {test}\(", read(path), re.MULTILINE), (name, test)


def test_relative_links_in_the_docs_resolve() -> None:
    count = 0
    for name in DOCS:
        for link in LINK.findall(read(name)):
            if "://" not in link:
                count += 1
                assert (ROOT / name).parent.joinpath(link).exists(), (name, link)
    assert count >= 15


def table_first_cells(text: str, heading: str) -> list[str]:
    section = text.split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    rows = [line for line in section.splitlines() if line.startswith("| `")]
    return [row.split("|")[1].strip().strip("`") for row in rows]


def test_warehouse_page_lists_the_rules_tables_and_caps_of_the_code() -> None:
    page = read("docs/warehouse.md")
    assert table_first_cells(page, "Lint rules") == RULE_NAMES
    assert table_first_cells(page, "Files") == TWIN_NAMES
    assert f"the {len(RULE_NAMES)} lint rules below" in page
    assert f"Only the {len(RULE_NAMES)} rules above" in page
    assert f"{len(TWIN_NAMES)} tables, one file each" in page
    assert f"{len(TWIN_NAMES)} SELECT files" in page
    assert f"runs the {len(TWIN_NAMES)} SELECTs" in page
    assert f"at most {MAX_CHARS} characters" in page
    assert f"at most {MAX_SQL_BYTES} bytes" in page
    assert f"reports `{TWIN_NOTE}`" in page
    for path in re.findall(r"`((?:workspace|warehouse_twin|tests)/[^`:*]+)`", page):
        assert (ROOT / path).exists(), path


def test_other_docs_state_the_same_counts_and_note() -> None:
    rules, tables = len(RULE_NAMES), len(TWIN_NAMES)
    assert f"text scan with {rules} rules" in read("docs/limits.md")
    assert f"DDL for {tables} tables" in read("README.md")
    assert f"DDL for {tables} tables" in read("CHANGELOG.md")
    assert f"DDL for the {tables} `dw` tables" in read("docs/spec.md")
    adr = read("docs/adr/0006-local-tsql-strategy.md")
    assert f"{rules} rules, listed in" in adr
    assert f"The cap is {MAX_CHARS} characters" in adr
    pipeline = read("docs/pipeline.md")
    assert f"the message `{TWIN_NOTE}`" in pipeline
    assert f"the {tables} twin SELECT statements" in pipeline


def test_realtime_page_states_the_rules_forms_and_numbers_of_the_code() -> None:
    page = read("docs/realtime.md")
    assert table_first_cells(page, "Checker rules") == RULES
    assert len(table_first_cells(page, "Structure check")) == len(FORMS) == 6
    assert "the six command forms" in page
    defaults = inspect.signature(plan_arrivals).parameters
    assert f"at most {defaults['files'].default} files" in page
    assert f"up to {defaults['duplicates'].default} events arrive twice" in page
    assert f"up to {defaults['late'].default} other events" in page
    assert f"default {DELAY_SECONDS} seconds" in page
    assert f"after {TIMEOUT_SECONDS} seconds" in page
    assert f"`maxFileAge` to `{MAX_FILE_AGE}`" in page
    assert (
        f"a file over {MAX_KQL_CHARS} bytes, or script text over "
        f"{MAX_KQL_CHARS} characters"
    ) in page
    assert f"over {MAX_ENTRIES} entries is refused" in page
    assert f"after the first {MAX_FINDINGS} are replaced" in page
    assert f"from 1 to {MAX_DELAY_SECONDS})" in page
    assert f"at most {MAX_EVENT_FILES} entries and {MAX_EVENT_BYTES} bytes" in page
    for flag in POLICY_FLAGS:
        assert f"`{flag}`" in page
    adr = read("docs/adr/0009-kql-structure-check.md")
    assert f"The cap is {MAX_KQL_CHARS} characters" in adr
    assert len(KQL_TWIN_NAMES) == 3
    assert "three DuckDB queries" in page
    notebook = read("workspace/nb_stream_events.Notebook/notebook-content.py")
    assert f"delay_seconds = {DELAY_SECONDS}\n" in notebook
    assert "Thirteen items in `workspace/`" in read("README.md")
    assert len(list((ROOT / "workspace").glob("*/.platform"))) == 13


def test_public_docs_hold_no_runner_or_owner_notes() -> None:
    banned = ["WAITING_FOR", "self-hosted", "tuzunko-local", "Buyer:", "Money path"]
    for name in [*DOCS, "DATA.md", "CHANGELOG.md", "THIRD_PARTY_NOTICES.md"]:
        text = read(name)
        for word in banned:
            assert word not in text, (name, word)


def test_operations_page_lists_the_checks_and_limits_of_the_code() -> None:
    page = read("docs/operations.md")
    assert table_first_cells(page, "Quality checks") == CHECK_NAMES
    assert f"these {len(CHECK_NAMES)} numbers are 0" in page
    assert "ten data quality checks" in read("README.md")
    assert len(CHECK_NAMES) == 10
    for name in NEEDED_NAMES:
        assert f"`{name}`" in page
    for option in [*SKIP_OPTIONS, ANSI_OPTION]:
        assert f"`{option}`" in page
    assert f"from {MIN_RETAIN_HOURS} to {MAX_RETAIN_HOURS}, default" in page
    assert f"Fewer than {MIN_RETAIN_HOURS} is refused" in page
    assert f"`{IGNORE_OPTION}`" in page
    assert f"accepts 1 to {MAX_ASSIGNMENTS} entries" in page
    assert f"accepts 1 to {MAX_ROLES} roles" in page
    assert f"1 to {MAX_RULES} rules per role" in page
    assert f"1 to {MAX_MEMBERS} Microsoft Entra members" in page
    assert page.count(f"at most {MAX_BYTES} bytes") == 2
    assert f"longer than {MAX_LINE} characters" in page
    for kind in [*PRINCIPAL_TYPES, *WORKSPACE_ROLES]:
        assert f"`{kind}`" in page
    adr = read("docs/adr/0016-vacuum-retention.md")
    assert f"at least {MIN_RETAIN_HOURS} hours" in adr
    assert DISCLAIMER in page
    named = re.findall(r"`(security/[^`]+)`", page)
    assert named
    for path in named:
        assert (ROOT / path).exists(), path


HIDDEN = ("Cc", "Cf", "Cs", "Co", "Zl", "Zp", "Zs")


def hidden(text: str) -> list[str]:
    return [
        f"U+{ord(c):04X}"
        for c in text
        if c not in " \t\n" and unicodedata.category(c) in HIDDEN
    ]


@pytest.mark.parametrize("code", [0, 13, 0xA0, 0x200B, 0x2028, 0x202E, 0xFEFF, 0xE000])
def test_the_hidden_character_rule_finds_a_sample(code: int) -> None:
    assert hidden(f"a{chr(code)}b") == [f"U+{code:04X}"]


BINARY = (".png",)


def text_of(path: Path) -> str:
    if path.suffix in BINARY:
        return ""
    return path.read_bytes().decode("utf-8")


def test_only_png_files_are_left_out_of_the_hidden_character_scan(
    tmp_path: Path,
) -> None:
    data = b"\x89PNG\r\n\x1a\n\x00\xff"
    (tmp_path / "shot.png").write_bytes(data)
    (tmp_path / "other.bin").write_bytes(data)
    (tmp_path / "page.md").write_bytes(b"a\x00b")
    assert text_of(tmp_path / "shot.png") == ""
    assert hidden(text_of(tmp_path / "page.md")) == ["U+0000"]
    with pytest.raises(UnicodeDecodeError):
        text_of(tmp_path / "other.bin")


def test_no_tracked_file_holds_a_hidden_character() -> None:
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        capture_output=True,
        check=True,
        timeout=60,
    ).stdout.decode()
    names = [n for n in listed.split("\0") if n and (ROOT / n).is_file()]
    assert "README.md" in names
    for name in names:
        assert not hidden(name), ascii(name)
        text = text_of(ROOT / name)
        assert not hidden(text), (name, hidden(text)[:5])


def test_the_batch_file_rules_state_the_numbers_of_the_code() -> None:
    page = read("docs/shim.md")
    assert f"default limit of {csv.field_size_limit()} characters" in page
    assert "reads the five files of a batch" in page
    notebook = read("workspace/nb_bronze_load.Notebook/notebook-content.py")
    names = notebook.split("\nnames = [", 1)[1].split("]", 1)[0]
    assert sorted(re.findall(r'"(\w+)"', names)) == list(TABLES)
    assert len(TABLES) == 5


def test_the_readme_record_commands_name_real_options() -> None:
    readme = read("README.md")
    command = "scripts/demo.py --stable --out out/page.html --records out/runs.json"
    assert command in readme
    assert "scripts/monitor.py out/runs.json" in readme
    assert '"--records"' in read("scripts/demo.py")
    assert "/out/\n" in read(".gitignore")
    assert "\n.env\n.env.*\n" in read(".gitignore")


def test_every_equality_stop_in_the_docs_names_the_empty_table() -> None:
    found = [
        (name, line)
        for name in DOCS
        for line in re.split(r"(?<=[.])\s", read(name))
        if "silver or gold differ" in line
    ]
    assert len(found) >= 2
    for name, line in found:
        assert "or a compared table is empty" in line, (name, line)


OPEN_ITEMS = {"gold_ap_open_items", "gold_ar_open_items"}


def test_the_warehouse_grain_notes_follow_the_twin_selects() -> None:
    read_from = {
        name: set(re.findall(r"ledger\.dbo\.(\w+)", read(f"warehouse_twin/{name}.sql")))
        for name in (
            "dim_vendor",
            "dim_customer",
            "dim_date",
            "fct_gl_line",
            "dim_account",
        )
    }
    assert read_from["dim_account"] == {"gold_trial_balance"}
    for name in ("dim_vendor", "dim_customer", "dim_date"):
        assert read_from[name]
        assert read_from[name] <= OPEN_ITEMS, name
    assert read_from["fct_gl_line"] == {"gold_trial_balance"}
    note = (
        "`dim_vendor`, `dim_customer` and `dim_date` are built from the open item "
        "gold tables only"
    )
    rows = "`fct_gl_line` holds trial balance rows"
    for name in ("docs/warehouse.md", "docs/limits.md"):
        assert note in read(name), name
        assert rows in read(name), name


def test_the_changelog_top_heading_is_the_package_version() -> None:
    headings = re.findall(r"^## (.+)$", read("CHANGELOG.md"), re.MULTILINE)
    released = [h for h in headings if h != "Unreleased"]
    assert released
    assert released[0] == __version__
    assert headings[: len(headings) - len(released)] in ([], ["Unreleased"])
