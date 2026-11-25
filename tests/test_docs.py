import re
from pathlib import Path

from ledgerfabric.env import PINS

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
    for name, pin in PINS.items():
        assert f"{name} (pinned {pin})" in notices
        assert f"{name} {pin}: Apache-2.0" in notices
    assert f"pyspark {PINS['pyspark']}" in read("README.md")
    assert f"delta-spark {PINS['delta-spark']}" in read("README.md")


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
