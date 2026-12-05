import shutil
import subprocess
from pathlib import Path

import pytest

from flow_tools import ROOT

POINTS = [
    *range(0x2010, 0x2016),
    0x2053,
    0x2212,
    0x2E17,
    0x2E1A,
    0x2E3A,
    0x2E3B,
    0x2E40,
    0x2E5D,
    0x301C,
    0x3030,
    0x30A0,
    0xFE31,
    0xFE32,
    0xFE58,
    0xFE63,
    0xFF0D,
    0x058A,
    0x02D7,
]


def dash_check(folder: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["make", "-s", "dashes"],
        cwd=folder,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture(scope="module")
def repo(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if shutil.which("make") is None or shutil.which("git") is None:
        pytest.skip("make or git is missing")
    folder = tmp_path_factory.mktemp("dashes")
    subprocess.run(["git", "init", "-q", str(folder)], check=True)
    shutil.copy(ROOT / "Makefile", folder / "Makefile")
    return folder


def test_a_clean_file_passes(repo: Path) -> None:
    (repo / "clean.txt").write_text("plain - text, a hyphen only\n", encoding="utf-8")
    found = dash_check(repo)
    assert found.returncode == 0, found.stdout
    assert found.stdout == "dash check ok\n"


@pytest.mark.parametrize("point", POINTS, ids=[f"U+{p:04X}" for p in POINTS])
def test_each_listed_character_fails(repo: Path, point: int) -> None:
    bad = repo / "bad.txt"
    bad.write_text(f"a {chr(point)} b\n", encoding="utf-8")
    try:
        found = dash_check(repo)
    finally:
        bad.unlink()
    assert found.returncode != 0
    assert "bad.txt:1:" in found.stdout
    assert "dash check ok" not in found.stdout
