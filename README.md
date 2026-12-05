# ledgerfabric

ledgerfabric is one finance ledger flow on synthetic data, laid out the way Microsoft Fabric stores items in Git. Every part that can be checked on a laptop is checked there, and every part that cannot is written, linted and marked "not run". Nothing has run on Microsoft Fabric. Check it with `make setup` and `make all`.

## What this shows

- A lakehouse in PySpark and Delta: bronze, silver with an incremental MERGE, and gold tables, compared with a full reload baseline on synthetic data (`tests/test_lakehouse.py`, `tests/test_properties.py`, `tests/test_benchmark.py`, [docs/benchmark.md](docs/benchmark.md)).
- A Fabric Warehouse layer in T-SQL that is linted, parsed and run as a DuckDB twin, and a pipeline JSON with a failure path that a local interpreter runs (`make demo`, `make demo-fail`).
- A Spark stream with a watermark, KQL files with a structure check, quality checks, maintenance, role files and deploy as code with fabric-cicd, tested against a fake workspace (`make plan`).
- A plain line between what ran locally and what did not run, in a list that the tests compare with the demo pages.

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

Every failing step of `pl_ledger_daily` leads to a `Fail` activity. The stream and the KQL items are not steps of the pipeline.

## What is built

Status: version 0.1.0. The parts of [docs/spec.md](docs/spec.md) are built, apart from the ones it lists as not built (among them the bronze file hash and period scoped gold). Built:

- Twelve items in `workspace/`: a lakehouse, the notebooks `nb_bronze_load`, `nb_silver_merge`, `nb_gold_build`, `nb_stream_events`, `nb_maintenance` and `nb_quality`, the pipeline `pl_ledger_daily`, the Warehouse `wh_ledger`, the Eventhouse `eh_ledger`, the KQL database `kdb_events` and the queryset `qs_events`.
- Lakehouse layer: a seeded monthly batch splitter with planted replayed and amended rows (`ledgerfabric.batches`), the silver MERGE with a schema check and the gold tables (`ledgerfabric.lakehouse`), run through the local shim (`ledgerfabric.shim`).
- Warehouse layer: DDL for 7 tables in the schema `dw`, the load procedure `dw.usp_load_ledger`, a T-SQL lint and parse (`ledgerfabric.tsql`) and a DuckDB twin of the load SELECT statements (`ledgerfabric.twin`, `warehouse_twin/`). See [docs/warehouse.md](docs/warehouse.md).
- Real time layer: a seeded event generator and a Spark stream with a watermark and an insert-only MERGE (`ledgerfabric.stream`), a KQL database script and queryset (not run) with a structure check (`ledgerfabric.kql`), and a DuckDB twin of the queryset numbers (`kql_twin/`). See [docs/realtime.md](docs/realtime.md).
- Deploy as code: `workspace/parameter.yml` for the environments PPE and PROD, a schedule file in `deploy/`, a parameter checker, a dry run plan (`make plan`) and a wrapper around fabric-cicd that is tested against a fake workspace (`ledgerfabric.deploy`). See [docs/deploy.md](docs/deploy.md).
- Proof script for a real Fabric workspace: a dry run that prints the plan (`make proof-plan`) and a run behind `--execute` that creates a workspace, deploys, uploads the batch files, runs the pipeline, runs the queryset queries and deletes the workspace in a `finally` block (`ledgerfabric.proof`). It is tested only against a fake Fabric service and has never run on Fabric. See [docs/proof.md](docs/proof.md).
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
| items in `workspace/` | 12 |
| Warehouse tables | 7 |
| data quality checks | 10 |
| T-SQL lint rules | 10 |
| load orders in the order test | 6 |

In the recorded run, made while other work ran on the machine, at 12 months the merge was slower than the full reload over the whole sequence and slower than the full reload on the last batch. The timing tables are in [docs/benchmark.md](docs/benchmark.md).

These times come from the code of commit 794db32, before the row hash and the merge sequence rule changed, and were not measured again: `git log --oneline 794db32..HEAD -- src/ledgerfabric/lakehouse.py` lists the later changes.

## What ran locally

- Nothing has run on Microsoft Fabric.
- On a local machine (Python 3.13, JDK 21, Spark in local mode): ruff, mypy in strict mode, the dash check, the number check and the tests, through `make all`.
- The tests include a Delta write and MERGE on the pinned stack, the item folder checker on the items in `workspace/`, and the notebooks run through the shim.
- On synthetic data (seed 42, 3 months) row counts and totals of the three batch notebooks, and the rows of the stream table, are compared with values read straight from the CSV files.
- Each quality check passes on that data and fails on a table broken on purpose (`tests/test_quality.py`), and the maintenance notebook is run on small Delta tables (`tests/test_maintenance.py`).
- The notebooks have not run on Fabric. Every notebook in `workspace/` imports the `ledgerfabric` package, and a Fabric environment with it attached is not tried.
- The Warehouse files have not run on Fabric or on any T-SQL engine. The tests lint and parse every `.sql` file and run the SELECT statements of the load procedure in DuckDB on the gold tables: the fact results equal gold, and the dimension results equal values derived in Python.
- No KQL has run on any engine. The tests check the structure of the KQL files and compare the DuckDB twin of the queryset numbers with sums read from the CSV file.
- The merge against full reload equality check runs in the tests (3 months) and by hand with `.venv/bin/python benchmarks/run.py --months 12 --equality-only`, which exits 1 if silver or gold differ or a compared table is empty.

## Ran locally and not run

- Item folder checker on workspace/: ran locally
- Pipeline JSON validator: ran locally
- Pipeline interpreter with the failure path: ran locally
- Bronze, silver and gold notebooks in local Spark: ran locally
- T-SQL lint and parse of the Warehouse files: ran locally
- DuckDB twin of the Warehouse load selects: ran locally
- Event stream into a Delta table in local Spark: ran locally
- Structure check of the Eventhouse, KQL database and queryset: ran locally
- DuckDB twin of the queryset numbers: ran locally
- Data quality notebook in local Spark: ran locally
- OPTIMIZE and VACUUM on local Delta tables: ran locally
- T-SQL lint of the row level security SQL: ran locally
- Shape check of the role assignment and data access role files: ran locally
- Summary script over local run records: ran locally
- Parameter file checker, schedule file checker and deploy plan: ran locally
- fabric-cicd wrapper against a fake workspace: ran locally
- Proof script dry run and runs against a fake Fabric service: ran locally
- Deploy with fabric-cicd to a workspace: not run
- Proof run on Microsoft Fabric: not run
- Pipeline schedule on Microsoft Fabric: not run
- Pipeline on Microsoft Fabric: not run
- Notebooks on Microsoft Fabric: not run
- Warehouse DDL on a Fabric Warehouse: not run
- dw.usp_load_ledger execution: not run
- DatabaseSchema.kql commands: not run
- Queryset KQL queries: not run
- Event ingestion into an Eventhouse: not run
- Row level security on a Fabric Warehouse: not run
- Workspace role assignment requests: not run
- OneLake data access roles request: not run

The same list is on the demo pages, as a table. The pipeline definition is described in [docs/pipeline.md](docs/pipeline.md), the Warehouse layer in [docs/warehouse.md](docs/warehouse.md), the real time layer in [docs/realtime.md](docs/realtime.md) and the operations files in [docs/operations.md](docs/operations.md). The stream is not a step of the pipeline or of `make demo`.

## Check it yourself

You need [uv](https://docs.astral.sh/uv/) on the PATH, because `make setup` makes `.venv` with it. JDK 21 must be on the PATH, and the first Spark run downloads the Delta jars from Maven Central.

1. Install: `make setup`
2. Run the checks: `make all`
3. Run the whole flow and write the page `docs/demo/index.html`: `make demo`
4. Print the deploy plan for both environments: `make plan`
5. Run the planted failure and write `docs/demo/failure.html`: `make demo-fail` (it passes when the run exits with 1)
6. Print the plan of the proof script, which sends nothing: `make proof-plan`

The demo pages load nothing from outside and leave out run times, so `make demo` does not change the committed pages. `tests/test_report.py` checks the committed pages for outside links and local paths. A browser check is not part of this repo.

CI on GitHub Actions runs ruff, mypy, the dash check and the tests on pull requests and on pushes to main. The tests also run the number check on README.md, docs/limits.md and docs/benchmark.md. While the repo is private, CI runs on a free runner on the owner's own machine, not on a GitHub-hosted runner.

To check merge against full reload on 12 months of synthetic data: `.venv/bin/python benchmarks/run.py --months 12 --equality-only`. Without `--equality-only` it prints a timing table. The recorded runs are in [docs/benchmark.md](docs/benchmark.md).

To keep the records of a local run and sum them up:

```
mkdir -p out
.venv/bin/python scripts/demo.py --stable --out out/page.html --records out/runs.json
.venv/bin/python scripts/monitor.py out/runs.json
```

The first script refuses a records file that exists, and refuses the same name for the page and the records. Error messages in a records file may hold local paths or data values, so do not commit or share the file without reading it. The second exits with 0 when no step failed, 1 when a step failed and 2 when the file cannot be used.

To check the item folders by hand: `.venv/bin/python -c "from pathlib import Path; from ledgerfabric.items import check_workspace; print(check_workspace(Path('workspace')))"` prints `[]`.

## Limits

- Nothing has run on Microsoft Fabric. The Warehouse files have not run on any T-SQL engine, and no KQL has run on any engine.
- The proof script has never run on Microsoft Fabric. Its request shapes are read from Microsoft Learn pages or not confirmed at all, the row counts through the SQL endpoint are not coded, and the notebooks are expected to fail on Fabric because no environment with the `ledgerfabric` package is attached. See [docs/proof.md](docs/proof.md).
- `dim_vendor`, `dim_customer` and `dim_date` are built from open items only, and `fct_gl_line` holds trial balance rows, not journal lines. See [docs/warehouse.md](docs/warehouse.md).
- The timing record was made on one machine while other work ran on it, so it says little about other machines and nothing about Microsoft Fabric. See [docs/benchmark.md](docs/benchmark.md).
- All data is synthetic. See [DATA.md](DATA.md).
- The detailed limits are in [docs/limits.md](docs/limits.md).

Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.

## License

All rights reserved. You may view the code and run it to evaluate it. Commercial use needs a paid license from Mehmet Tuzunkan: https://www.linkedin.com/in/mstuzunkan

Outside code contributions are not accepted. Bug reports by issue are fine. Third-party parts keep their own licenses, listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
