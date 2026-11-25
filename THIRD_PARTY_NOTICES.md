# Third-party notices

Runtime dependencies: pyspark (pinned 4.1.0), delta-spark (pinned 4.1.0), sqlglot (pinned 30.35.0), duckdb (pinned 2.0.1) and pyyaml (pinned 6.0.4). The optional extra `deploy` and the dev tools add fabric-cicd (pinned 1.4.0), which `ledgerfabric.deploy` imports only inside one function. Dev tools: pytest, pytest-cov, hypothesis, ruff, mypy. The build tool hatchling (1.33.0) builds the package. Each keeps its own license. Licenses as listed in the installed package metadata (check: `python scripts/list_licenses.py`):

- pyspark 4.1.0: Apache-2.0
- delta-spark 4.1.0: Apache-2.0
- sqlglot 30.35.0: MIT
- duckdb 2.0.1: MIT License (classifier)
- pyyaml 6.0.4: MIT
- fabric-cicd 1.4.0: MIT
- pytest: MIT
- pytest-cov: MIT
- hypothesis: MPL-2.0
- ruff: MIT
- mypy: MIT

The duckdb package metadata has no license field. Its line comes from the trove classifier `License :: OSI Approved :: MIT License`. sqlglot and duckdb list no required dependency of their own, only optional extras, which are not installed by this repo.

hatchling is the build backend and is not installed in the check environment. Its license is MIT. Check: `gh api repos/pypa/hatch/license --jq .license.spdx_id`.

synthbiz, pinned to commit e60de62 (own repo, all rights reserved), is a dev dependency that generates the input data.
