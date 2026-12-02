# Third-party notices

Runtime dependencies: pyspark (pinned 4.1.0), delta-spark (pinned 4.1.0), sqlglot (pinned 30.35.0), duckdb (pinned 2.0.1), py4j (pinned 0.10.9.9) and pyyaml (pinned 6.0.4). pyspark 4.1.0 needs py4j, and `ledgerfabric.stream` imports it to catch folder listing errors. `ledgerfabric.deploy` uses pyyaml to read `parameter.yml`. The optional extra `deploy` and the dev tools add fabric-cicd (pinned 1.4.0), which `ledgerfabric.deploy` imports only inside one function. Each keeps its own license. Licenses as listed in the installed package metadata (check: `.venv/bin/python scripts/list_licenses.py`):

- pyspark 4.1.0: Apache-2.0
- delta-spark 4.1.0: Apache-2.0
- sqlglot 30.35.0: MIT
- duckdb 2.0.1: MIT License (classifier)
- py4j 0.10.9.9: BSD License
- pyyaml 6.0.4: MIT

The duckdb package metadata has no license field. Its line comes from the trove classifier `License :: OSI Approved :: MIT License`. sqlglot and duckdb list no required dependency of their own, only optional extras, which are not installed by this repo. py4j and pyyaml list no dependency.

The py4j metadata says only BSD License. The `LICENSE.txt` file in its installed `py4j-0.10.9.9.dist-info` folder holds the three clause BSD text (BSD-3-Clause). Check: `cat .venv/lib/python3.13/site-packages/py4j-0.10.9.9.dist-info/LICENSE.txt`.

The pyspark package also ships bundled jars (in its `pyspark/jars` folder). They come under their own licenses.

The two package lists below show what is installed on macOS, where they were made. Platform only packages such as colorama are not listed.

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
- fabric-cicd 1.4.0: MIT

synthbiz, pinned to commit e60de62 (own repo, all rights reserved), is a dev dependency that generates the input data. Check: `gh api repos/mehmetsean/synthbiz/commits/v0.2.0 --jq .sha` starts with e60de62.

## Packages the dev tools need

Their versions are not pinned here. The extra `deploy` installs fabric-cicd, and the packages it needs are in this list too. To check the license of one package, run `.venv/bin/python -c "import importlib.metadata as m; d = m.metadata('NAME'); print(d.get('License-Expression') or d.get('License'))"` with NAME replaced by the package name.

- ast-serialize: MIT
- azure-core: MIT
- azure-identity: MIT
- certifi: MPL-2.0
- cffi: MIT-0
- charset-normalizer: MIT
- coverage: Apache-2.0
- cryptography: Apache-2.0 OR BSD-3-Clause
- dpath: MIT
- filetype: MIT
- idna: BSD-3-Clause
- iniconfig: MIT
- jsonpath-ng: Apache 2.0
- librt: MIT
- msal: MIT
- msal-extensions: MIT License
- mypy-extensions: MIT
- packaging: Apache-2.0 OR BSD-2-Clause
- pathspec: Mozilla Public License 2.0 (MPL 2.0) (classifier)
- pluggy: MIT
- ply: BSD
- pycparser: BSD-3-Clause
- pygments: BSD-2-Clause
- pyjwt: MIT
- requests: Apache-2.0
- sortedcontainers: Apache 2.0
- typing-extensions: PSF-2.0
- urllib3: MIT

The ply metadata says only BSD. The comment at the top of its installed `ply/lex.py` holds the three clause BSD text (BSD-3-Clause). Check: `head -32 .venv/lib/python3.13/site-packages/ply/lex.py`.

## Jars that the first Spark run downloads

Spark fetches these from Maven Central through the Delta package setting. They are not stored in this repo. The license names come from the files Spark keeps next to the download. The versions are the ones a first run with delta-spark 4.1.0 resolved. Check after a first run: `cd ~/.ivy2.5.2/cache && grep -A2 "<license" */delta-spark_4.1_2.13/ivy-4.1.0.xml */delta-storage/ivy-4.1.0.xml */unitycatalog-client/ivy-0.4.0.xml */slf4j-api/ivy-2.0.13.xml */log4j-*/ivy-2.25.3.xml */jsr305/ivy-3.0.2.xml`.

- io.delta delta-spark_4.1_2.13 4.1.0: Apache-2.0
- io.delta delta-storage 4.1.0: Apache-2.0
- io.unitycatalog unitycatalog-client 0.4.0: Apache-2.0
- org.slf4j slf4j-api 2.0.13: MIT License
- org.apache.logging.log4j log4j-slf4j2-impl 2.25.3: Apache-2.0
- org.apache.logging.log4j log4j-api 2.25.3: Apache-2.0
- org.apache.logging.log4j log4j-core 2.25.3: Apache-2.0
- com.google.code.findbugs jsr305 3.0.2: The Apache Software License, Version 2.0

## Build and CI tools

The build tool hatchling (1.33.0) builds the package. It is the build backend and is not installed in the check environment. Its license is MIT. Check: `gh api repos/pypa/hatch/license --jq .license.spdx_id`.

The CI workflow and the setup use the tools below. Check any of them with the same command and its repo name. uv has two license files, and that command names only one of them. Check both: `gh api repos/astral-sh/uv/contents --jq '.[].name' | grep LICENSE` prints `LICENSE-APACHE` and `LICENSE-MIT`.

- actions/checkout: MIT
- actions/setup-java: MIT
- astral-sh/setup-uv: MIT
- astral-sh/uv: Apache-2.0 OR MIT

JDK 21 is installed apart from this repo. The repo does not ship it, and its license depends on the distribution.
