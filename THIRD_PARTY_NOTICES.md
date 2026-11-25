# Third-party notices

Runtime dependencies: pyspark (pinned 4.1.0) and delta-spark (pinned 4.1.0). Dev tools: pytest, pytest-cov, hypothesis, ruff, mypy. The build tool hatchling (1.33.0) builds the package. Each keeps its own license. Licenses as listed in the installed package metadata (check: `python scripts/list_licenses.py`):

- pyspark 4.1.0: Apache-2.0
- delta-spark 4.1.0: Apache-2.0
- pytest: MIT
- pytest-cov: MIT
- hypothesis: MPL-2.0
- ruff: MIT
- mypy: MIT

hatchling is the build backend and is not installed in the check environment. Its license is MIT. Check: `gh api repos/pypa/hatch/license --jq .license.spdx_id`.

synthbiz, pinned to commit e60de62 (own repo, all rights reserved), is a dev dependency that generates the input data.
