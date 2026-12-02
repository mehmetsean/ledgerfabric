# Data

All data in this repo is synthetic. No data files are stored in the repo: test runs generate them with synthbiz.

Used: synthbiz (https://github.com/mehmetsean/synthbiz, tag v0.2.0, commit e60de623bba11135dac1794a8e883bcc9b02face). Check: `gh api repos/mehmetsean/synthbiz/commits/v0.2.0 --jq .sha` starts with e60de62. The synthbiz LICENSE file at that commit reads: Copyright (c) 2026 Mehmet Tuzunkan. All rights reserved. Check: `gh api "repos/mehmetsean/synthbiz/contents/LICENSE?ref=e60de623bba11135dac1794a8e883bcc9b02face" --jq .content | base64 -d | head -1`

Check the tag: `gh api repos/mehmetsean/synthbiz/git/refs/tags/v0.2.0 -q .object.sha` prints an annotated tag object, and `gh api repos/mehmetsean/synthbiz/git/tags/$(gh api repos/mehmetsean/synthbiz/git/refs/tags/v0.2.0 -q .object.sha) -q .object.sha` prints e60de623bba11135dac1794a8e883bcc9b02face.

Check the pin: `tests/test_env.py` compares the commit in this file with pyproject.toml. By hand: `grep synthbiz pyproject.toml` shows the same commit hash.

The test fixture (`source_dir` in `tests/conftest.py`) writes seed 42 and 3 months with `synthbiz.io.write_dataset`. Facts that `tests/test_fixture.py` checks on it, with the same result from the command line: `.venv/bin/python -m synthbiz generate --seed 42 --months 3 --out DIR --format csv` writes 11 csv tables, and `head -1 DIR/journal_lines.csv` prints `line_id,je_id,line_no,posting_date,period,account_id,debit_cents,credit_cents,memo,source_type,source_id,created_by,approved_by`.

The stream tests make event files from `journal_lines.csv` of the same fixture: `ledgerfabric.stream.load_events` adds a seeded time of day to each posting date, and `plan_arrivals` adds copies and late arrivals. Hand-written events in `tests/test_stream.py` and `tests/test_kql.py` are synthetic too.

The Warehouse twin reads only the gold tables that the tests build from that fixture. The files in `tests/tsql/` are hand-written lint fixtures and hold no data.

Money columns are integer cents. The source is `git show e60de623bba11135dac1794a8e883bcc9b02face:src/synthbiz/schema.py | grep -n _cents`, run in a synthbiz checkout.

No real ledger, bank or company data is used or stored. Any example file carries the same all rights reserved notice as the code.
