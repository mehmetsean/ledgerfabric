from pathlib import Path

from demo import main


def test_demo_writes_the_page_and_exits_zero(tmp_path: Path):
    out = tmp_path / "index.html"
    assert main(["--out", str(out)]) == 0
    page = out.read_text(encoding="utf-8")
    assert page.count("<caption>Batch ") == 3
    assert "gold_trial_balance: first 10 of" in page


def test_planted_failure_exits_one_and_shows_the_branch(tmp_path: Path):
    out = tmp_path / "failure.html"
    assert main(["--fail", "--out", str(out)]) == 1
    page = out.read_text(encoding="utf-8")
    assert "batch_999_2099-12: failed, exit code 1" in page
    assert "LF_BRONZE Step nb_bronze_load failed for batch batch_999_2099-12" in page
