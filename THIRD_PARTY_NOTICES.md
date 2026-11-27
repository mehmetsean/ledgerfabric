# Third-party notices

Runtime dependencies: pyspark (pinned 4.1.0), delta-spark (pinned 4.1.0), sqlglot (pinned 30.35.0), duckdb (pinned 2.0.1) and py4j (pinned 0.10.9.9). pyspark 4.1.0 needs py4j, and `ledgerfabric.stream` imports it to catch folder listing errors. Each keeps its own license. Licenses as listed in the installed package metadata (check: `python scripts/list_licenses.py`):

- pyspark 4.1.0: Apache-2.0
- delta-spark 4.1.0: Apache-2.0
- sqlglot 30.35.0: MIT
- duckdb 2.0.1: MIT License (classifier)
- py4j 0.10.9.9: BSD License

The duckdb package metadata has no license field. Its line comes from the trove classifier `License :: OSI Approved :: MIT License`. sqlglot and duckdb list no required dependency of their own, only optional extras, which are not installed by this repo. py4j lists no dependency.

The py4j metadata says only BSD License. The `LICENSE.txt` file in its installed `py4j-0.10.9.9.dist-info` folder holds the three clause BSD text (BSD-3-Clause).

## Packages the runtime dependencies need

These come in through delta-spark. Their versions are not pinned here.

- importlib-metadata: Apache-2.0
- lazy-importer: Apache-2.0
- zipp: MIT

## Dev tools

Pinned in pyproject.toml:

- pytest 9.2.0: MIT
- pytest-cov 7.1.0: MIT
- hypothesis 6.170.17: MPL-2.0
- ruff 0.17.6: MIT
- mypy 2.4.1: MIT

synthbiz, pinned to commit e60de62 (own repo, all rights reserved), is a dev dependency that generates the input data.

## Packages the dev tools need

Their versions are not pinned here.

- ast-serialize: MIT
- coverage: Apache-2.0
- iniconfig: MIT
- librt: MIT
- mypy-extensions: MIT
- packaging: Apache-2.0 OR BSD-2-Clause
- pathspec: Mozilla Public License 2.0 (MPL 2.0) (classifier)
- pluggy: MIT
- pygments: BSD-2-Clause
- sortedcontainers: Apache 2.0
- typing-extensions: PSF-2.0

## Jars that the first Spark run downloads

Spark fetches these from Maven Central through the Delta package setting. They are not stored in this repo. The license names come from the files Spark keeps next to the download (check after a first run: `grep -A2 "<license" ~/.ivy2.5.2/cache/*/*/ivy-*.xml`).

- io.delta delta-spark_4.1_2.13 4.1.0: Apache-2.0
- io.delta delta-storage 4.1.0: Apache-2.0
- io.unitycatalog unitycatalog-client: Apache-2.0
- org.slf4j slf4j-api: MIT License
- org.apache.logging.log4j log4j-slf4j2-impl: Apache-2.0
- org.apache.logging.log4j log4j-api: Apache-2.0
- org.apache.logging.log4j log4j-core: Apache-2.0
- com.google.code.findbugs jsr305: The Apache Software License, Version 2.0

## Build and CI tools

The build tool hatchling (1.33.0) builds the package. It is the build backend and is not installed in the check environment. Its license is MIT. Check: `gh api repos/pypa/hatch/license --jq .license.spdx_id`.

The CI workflow and the setup use the tools below. Check any of them with the same command and its repo name.

- actions/checkout: MIT
- actions/setup-java: MIT
- astral-sh/setup-uv: MIT
- astral-sh/uv: Apache-2.0

JDK 21 is installed apart from this repo. The repo does not ship it, and its license depends on the distribution.
