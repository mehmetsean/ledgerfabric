# ledgerfabric

ledgerfabric is one finance ledger flow on synthetic data, laid out after the Microsoft Fabric Git format, not checked against a real export. `make all` runs the checks and tests on a laptop, and docs/status.md lists which parts ran locally and which are marked "not run". Nothing has run on Microsoft Fabric.

## What this shows

- A lakehouse in PySpark and Delta: bronze, silver with an incremental MERGE, and gold tables, compared with a full reload baseline on synthetic data (`tests/test_lakehouse.py`, `tests/test_properties.py`, `tests/test_benchmark.py`, [docs/benchmark.md](docs/benchmark.md)).
- A Fabric Warehouse layer in T-SQL that is linted, parsed and run as a DuckDB twin (`tests/test_warehouse.py`, `tests/test_tsql.py`), and a pipeline JSON with a failure path that a local interpreter runs (`tests/test_pipeline.py`, `tests/test_local_run.py`, `make demo-fail`).
- A Spark stream with a watermark (`tests/test_stream.py`), KQL files with a structure check (`tests/test_kql.py`), quality checks (`tests/test_quality.py`), maintenance (`tests/test_maintenance.py`), role files (`tests/test_security.py`) and deploy as code with fabric-cicd, tested against a fake workspace (`tests/test_deploy.py`).
- A list of what ran locally and what did not run, which `tests/test_report.py` compares with the demo pages: [docs/status.md](docs/status.md).

## Data flow

```mermaid
flowchart LR
  csv[synthbiz CSV files] --> batches[monthly batch files]
  batches --> nb_bronze_load
  subgraph pl_ledger_daily
    nb_bronze_load[nb_bronze_load: bronze] --> nb_silver_merge[nb_silver_merge: silver MERGE]
    nb_silver_merge --> nb_gold_build[nb_gold_build: gold tables]
    nb_gold_build --> wh_load_ledger[wh_load_ledger: Warehouse wh_ledger, DuckDB twin locally]
    wh_load_ledger --> nb_quality[nb_quality: quality checks]
  end
  csv --> events[event files]
  events --> nb_stream_events[nb_stream_events: Spark stream into Delta]
  events -.->|not run| kdb_events[kdb_events and qs_events: KQL]
```

Each step of `pl_ledger_daily` that fails leads to a `Fail` activity: `tests/test_pipeline.py::test_task_without_failure_path` shows the validator refuses a step that has none, and `tests/test_pipeline.py::test_repo_pipeline_is_valid_and_ordered` validates the shipped pipeline. The stream and the KQL items are not steps of the pipeline.

## What is built

Status: version 0.1.0. The parts of [docs/spec.md](docs/spec.md) are built, apart from the ones it lists as not built (among them the bronze file hash and period scoped gold). Built:

- Thirteen items in `workspace/`: a lakehouse, the environment `env_ledgerfabric`, the notebooks `nb_bronze_load`, `nb_silver_merge`, `nb_gold_build`, `nb_stream_events`, `nb_maintenance` and `nb_quality`, the pipeline `pl_ledger_daily`, the Warehouse `wh_ledger`, the Eventhouse `eh_ledger`, the KQL database `kdb_events` and the queryset `qs_events`.
- Lakehouse layer: a seeded monthly batch splitter with planted replayed and amended rows (`ledgerfabric.batches`), the silver MERGE with a schema check and the gold tables (`ledgerfabric.lakehouse`), run through the local shim (`ledgerfabric.shim`).
- Warehouse layer: DDL for 7 tables in the schema `dw`, the load procedure `dw.usp_load_ledger`, a T-SQL lint and parse (`ledgerfabric.tsql`) and a DuckDB twin of the load SELECT statements (`ledgerfabric.twin`, `warehouse_twin/`). See [docs/warehouse.md](docs/warehouse.md).
- Real time layer: a seeded event generator and a Spark stream with a watermark and an insert-only MERGE (`ledgerfabric.stream`), a KQL database script and queryset (not run) with a structure check (`ledgerfabric.kql`), and a DuckDB twin of the queryset numbers (`kql_twin/`). See [docs/realtime.md](docs/realtime.md).
- Deploy as code: `workspace/parameter.yml` for the environments PPE and PROD, a schedule file in `deploy/`, a parameter checker, a dry run plan (`make plan`) and a wrapper around fabric-cicd that is tested against a fake workspace (`ledgerfabric.deploy`). See [docs/deploy.md](docs/deploy.md).
- Proof script for a real Fabric workspace: a dry run that prints the plan (`make proof-plan`) and a run behind `--execute` that creates a workspace, deploys, uploads the batch files, runs the pipeline, reads the row counts of the lakehouse tables from their Delta logs, runs the queryset queries and deletes the workspace in a `finally` block (`ledgerfabric.proof`), and `make proof-files`, which builds the package wheel into a copy of the workspace folder for that run. It is tested only against a fake Fabric service and has never run on Fabric. See [docs/proof.md](docs/proof.md).
- Pipeline: the validator and local interpreter (`ledgerfabric.pipeline`, `ledgerfabric.local`), the HTML report (`ledgerfabric.report`), `make demo` and `make demo-fail` with the pages in `docs/demo/`.
- Operations: ten data quality checks run by `nb_quality` as a pipeline step (`ledgerfabric.quality`), and `OPTIMIZE` and `VACUUM` run by `nb_maintenance` (`ledgerfabric.maintenance`). See [docs/operations.md](docs/operations.md).
- Security files: workspace role assignment and OneLake data access role files for the REST API, with a shape check (`ledgerfabric.security`, `security/`), and row level security SQL (not run).
- Monitoring: a summary script over local run records (`ledgerfabric.monitor`, `scripts/monitor.py`).
- Checks: the item folder checker (`ledgerfabric.items`), the environment pin test (Python 3.13, JDK 21, pyspark 4.1.0, delta-spark 4.1.0, including a Delta MERGE), the synthbiz test fixture, a benchmark script with a full reload baseline and a second script that times the pipeline interpreter against direct notebook calls.
- Numbers: `scripts/reproduce_readme.py` checks the numbers in this file, in [docs/limits.md](docs/limits.md) and in [docs/benchmark.md](docs/benchmark.md), apart from a short list of exempt phrases.

Not affiliated with Microsoft. Microsoft Fabric is a trademark of Microsoft.

## Numbers

Check them with `make numbers` (a part of `make all`) or `.venv/bin/python scripts/reproduce_readme.py --check`. It exits 1 if a number differs. It prints at most 40 mismatch lines and then a count of the rest. Data counts and repo counts are computed again from the code, the files in the repo and the synthbiz CSV files. Delta file counts, load averages, dates, commits, the machine line and run settings of the timing runs are only compared with [benchmarks/measured.json](benchmarks/measured.json), a record of hand runs. Timing values are checked only for consistency with benchmarks/measured.json (rates against seconds, last batch not above sequence); nothing reruns them. The check refuses a recorded merge or full reload time below 1 second. A short list of fixed phrases (list markers, exit codes, example values) is exempt, each with its reason in the script, and so are the file paths of decision records that exist.

Synthetic data, seed 42, 12 months, computed from the CSV files with the Python standard library, without Spark. The planted counts come from the answer key of the batch splitter: 2 replayed rows and 1 amended row per batch after the first. `tests/test_numbers_spark.py` runs the notebooks on the same data and compares these with the Spark results: the batch count, the bronze and silver row totals, the gold row counts, and the trial balance sums and balanced periods. It does not compare the input CSV rows or the replayed and amended counts directly.

| synthetic data | value |
| --- | --- |
| monthly batches | 12 |
| input CSV rows in five tables | 2054 |
| planted replayed rows | 22 |
| planted amended rows | 11 |
| bronze rows | 2087 |
| silver rows | 2054 |
| `gold_trial_balance` rows | 119 |
| `gold_ar_open_items` rows | 28 |
| `gold_ap_open_items` rows | 33 |
| trial balance debits in cents | 550496264 |
| trial balance credits in cents | 550496264 |
| periods where debits equal credits | 12 of 12 |

| in the repo | count |
| --- | --- |
| items in `workspace/` | 13 |
| Warehouse tables | 7 |
| data quality checks | 10 |
| T-SQL lint rules | 10 |
| load orders in the order test | 6 |

In the recorded run, made while other work ran on the machine, at 12 months the merge was slower than the full reload over the whole sequence and slower than the full reload on the last batch. The timing tables are in [docs/benchmark.md](docs/benchmark.md).

These times come from the code of commit 794db32, before the row hash and the merge sequence rule changed, and were not measured again: `git log --oneline 794db32..HEAD -- src/ledgerfabric/lakehouse.py` lists the later changes.

## What ran locally

- On a local machine (Python 3.13, JDK 21, Spark in local mode): ruff, mypy in strict mode, the dash check, the number check and the tests, through `make all`. The tests include a Delta write and MERGE on the pinned stack, the item folder checker and the notebooks run through the shim.
- On synthetic data (seed 42, 3 months) row counts and totals of the three batch notebooks, and the rows of the stream table, are compared with values read straight from the CSV files.
- The notebooks have not run on Fabric. Every notebook in `workspace/` binds the lakehouse `ledger` and the environment `env_ledgerfabric` in its first metadata block, and the item checker requires both ([docs/adr/0017-notebook-bindings.md](docs/adr/0017-notebook-bindings.md)). The environment gets the `ledgerfabric` wheel only in the copy that `make proof-files` builds, and no environment has been published on Fabric.
- The Warehouse files have not run on any T-SQL engine. The tests run the SELECT statements of the load procedure in DuckDB on the gold tables: the fact results equal gold, and the dimension results equal values derived in Python.
- No KQL has run on any engine. The DuckDB twin of the queryset numbers is compared with sums read from the CSV file.
- The merge against full reload equality check runs in the tests (3 months) and by hand with `.venv/bin/python benchmarks/run.py --months 12 --equality-only`, which exits 1 if silver or gold differ or a compared table is empty.

The list of what ran locally and what did not run is in [docs/status.md](docs/status.md). The layers are described in [docs/pipeline.md](docs/pipeline.md), [docs/warehouse.md](docs/warehouse.md), [docs/realtime.md](docs/realtime.md) and [docs/operations.md](docs/operations.md).

## Check it yourself

You need [uv](https://docs.astral.sh/uv/) on the PATH, because `make setup` makes `.venv` with it. JDK 21 must be on the PATH, and the first Spark run downloads the Delta jars from Maven Central.

1. Install: `make setup`
2. Run the checks: `make all`
3. Run the whole flow and write the page `docs/demo/index.html`: `make demo`
4. Print the deploy plan for both environments: `make plan`
5. Run the planted failure and write `docs/demo/failure.html`: `make demo-fail` (it passes when the run exits with 1)
6. Print the plan of the proof script, which sends nothing: `make proof-plan`
7. Build the wheel and the folders a real proof run deploys and uploads into `out/` (needs uv): `make proof-files`

The demo pages load nothing from outside and leave out run times, so `make demo` does not change the committed pages. `tests/test_report.py` checks the committed pages for outside links and local paths. A browser check is not part of this repo.

CI on GitHub Actions runs ruff check, ruff format --check, mypy --strict, the dash check and the tests on pull requests and on pushes to main. The tests also run the number check on README.md, docs/limits.md and docs/benchmark.md.

To check merge against full reload on 12 months of synthetic data: `.venv/bin/python benchmarks/run.py --months 12 --equality-only`. Without `--equality-only` it prints a timing table.

To keep the records of a local run and sum them up:

```
mkdir -p out
.venv/bin/python scripts/demo.py --stable --out out/page.html --records out/runs.json
.venv/bin/python scripts/monitor.py out/runs.json
```

The first script refuses a records file that exists, and refuses the same name for the page and the records. Error messages in a records file may hold local paths or data values, so do not commit or share the file without reading it. The second exits with 0 when no step failed, 1 when a step failed and 2 when the file cannot be used.

To check the item folders by hand: `.venv/bin/python -c "from pathlib import Path; from ledgerfabric.items import check_workspace; print(check_workspace(Path('workspace')))"` prints `[]`.

## Limits

- The Warehouse files have not run on any T-SQL engine, and no KQL has run on any engine. Check: the "not run" rows in [docs/status.md](docs/status.md), which `.venv/bin/pytest tests/test_report.py --no-cov` compares with the demo pages.
- The proof script has never run on Microsoft Fabric, and the environment `env_ledgerfabric` with the package wheel has never been published there. Its request shapes are read from Microsoft Learn pages or not confirmed at all. See [docs/proof.md](docs/proof.md). Check: the "not run" rows for the proof run and the environment in [docs/status.md](docs/status.md), and `.venv/bin/pytest tests/test_proof.py --no-cov` runs it against a fake Fabric service only.
- The Warehouse is published as a shell only by fabric-cicd 1.4.0, so a proof run is expected to fail at `wh_load_ledger` and the best expected result is `result: passed with known limit`, exit code 3. See [docs/adr/0018-warehouse-shell-publish.md](docs/adr/0018-warehouse-shell-publish.md). Check: `.venv/bin/pytest tests/test_proof_steps.py tests/test_deploy.py -k "shell" --no-cov`.
- `dim_vendor`, `dim_customer` and `dim_date` are read from the open item gold tables, and the load deletes no dimension row, so they keep keys whose invoices are paid. `fct_gl_line` holds trial balance rows, not journal lines. See [docs/warehouse.md](docs/warehouse.md#grain-notes). Check: `.venv/bin/pytest tests/test_docs.py tests/test_warehouse.py -k "grain or deletes_no_dimension" --no-cov`.
- The timing record was made on one machine while other work ran on it, so it says little about other machines and nothing about Microsoft Fabric. Check: `make numbers` compares the timing text with [benchmarks/measured.json](benchmarks/measured.json).
- All data is synthetic. Check: [DATA.md](DATA.md) names the generator and its pinned commit, and `tests/test_env.py` compares that pin with pyproject.toml.
- The detailed limits are in [docs/limits.md](docs/limits.md). Check: `make all` runs every test named there, and `tests/test_docs.py` fails if a named test does not exist.

Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.

## License

All rights reserved. You may view the code and run it to evaluate it. Commercial use needs a paid license from Mehmet Tuzunkan: https://www.linkedin.com/in/mstuzunkan

Outside code contributions are not accepted. Bug reports by issue are fine. Third-party parts keep their own licenses, listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
