# ledgerfabric

ledgerfabric is planned to be one finance ledger flow on synthetic data, laid out the way Microsoft Fabric stores items in Git, with every part that can be checked on a laptop checked there, and every part that cannot be checked there written, linted and marked "not run". Nothing has run on Microsoft Fabric. Check what exists with `make setup` and `make all`.

Status: early build. Built today:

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
- Numbers: `scripts/reproduce_readme.py` checks the numbers in this file and in [docs/benchmark.md](docs/benchmark.md), apart from a short list of exempt phrases.

Everything else is planned. The planned design is in [docs/spec.md](docs/spec.md).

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

## What ran locally

- Nothing has run on Microsoft Fabric.
- On a local machine (Python 3.13, JDK 21, Spark in local mode): ruff, mypy in strict mode, the dash check, the number check and the tests, through `make all`.
- The tests include a Delta write and MERGE on the pinned stack, the item folder checker on the items in `workspace/`, and the notebooks run through the shim.
- On synthetic data (seed 42, 3 months) row counts and totals of the three batch notebooks, and the rows of the stream table, are compared with values read straight from the CSV files.
- Each quality check passes on that data and fails on a table broken on purpose (`tests/test_quality.py`), and the maintenance notebook is run on small Delta tables (`tests/test_maintenance.py`).
- The notebooks have not run on Fabric. Every notebook in `workspace/` binds the lakehouse `ledger` and the environment `env_ledgerfabric` in its first metadata block, and the item checker requires both ([docs/adr/0017-notebook-bindings.md](docs/adr/0017-notebook-bindings.md)). The environment gets the `ledgerfabric` wheel only in the copy that `make proof-files` builds, and no environment has been published on Fabric.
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
- Environment with the package wheel on Microsoft Fabric: not run
- Warehouse DDL on a Fabric Warehouse: not run
- dw.usp_load_ledger execution: not run
- DatabaseSchema.kql commands: not run
- Queryset KQL queries: not run
- Event ingestion into an Eventhouse: not run
- Row level security on a Fabric Warehouse: not run
- Workspace role assignment requests: not run
- OneLake data access roles request: not run

The same list is on the demo pages, as a table. The pipeline definition is described in [docs/pipeline.md](docs/pipeline.md), the Warehouse layer in [docs/warehouse.md](docs/warehouse.md), the real time layer in [docs/realtime.md](docs/realtime.md) and the operations files in [docs/operations.md](docs/operations.md). The stream is not a step of the pipeline or of `make demo`.

## Check what exists today

1. Install: `make setup`
2. Run the checks: `make all`
3. Run the whole flow and write the page `docs/demo/index.html`: `make demo`
4. Print the deploy plan for both environments: `make plan`
5. Run the planted failure and write `docs/demo/failure.html`: `make demo-fail` (it passes when the run exits with 1)
6. Print the plan of the proof script, which sends nothing: `make proof-plan`
7. Build the wheel and the folders a real proof run deploys and uploads into `out/` (needs uv): `make proof-files`

The demo pages load nothing from outside and leave out run times, so `make demo` does not change the committed pages. `tests/test_report.py` checks the committed pages for outside links and local paths. A browser check is not part of this repo.

JDK 21 must be on the PATH, and the first Spark run downloads the Delta jars from Maven Central. CI runs ruff, mypy, the dash check and the tests on pull requests and on pushes to main. The tests include the number check on the committed pages.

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

- The item checker is modeled on the Microsoft Learn pages listed in [docs/adr/0001-item-layout-checker.md](docs/adr/0001-item-layout-checker.md). It has not been compared with a real export. The Warehouse folder layout is checked only loosely, and folders that hold items are not supported.
- The notebook cell markers are modeled on the Fabric style and are not checked against a real export, see [docs/adr/0002-notebook-source-format.md](docs/adr/0002-notebook-source-format.md).
- The local Delta version is 4.1.0, see [docs/adr/0013-local-stack-pin.md](docs/adr/0013-local-stack-pin.md).
- Silver `_batch_seq` is the highest sequence loaded for a key: an identical row at a higher sequence moves it up and counts as updated (`tests/test_lakehouse.py::test_an_equal_row_at_a_higher_sequence_advances_the_sequence`). When separate loads have the same sequence and different content it depends on the load order, so order checks compare the table columns without it. See [docs/shim.md](docs/shim.md) for the path mapping limits.
- The pipeline `parameters` block and the `TridentNotebook` and `Fail` activity shapes are written from the Microsoft Learn definition pages and the Data Factory style; they are not confirmed by an export or by a Fabric run, see [docs/pipeline.md](docs/pipeline.md) and [docs/adr/0007-pipeline-json-validator.md](docs/adr/0007-pipeline-json-validator.md).
- The schedule file format is not confirmed by Fabric. A test runs the offline validator of fabric-cicd 1.4.0 on `parameter.yml` for PPE and PROD; no deploy confirms the file. The deploy wrapper never ran against a real workspace, see [docs/deploy.md](docs/deploy.md).
- The pipeline step `wh_load_ledger` runs only the DuckDB twin locally. The procedure, its `MERGE`, `DELETE` and `INSERT` statements and the table DDL are linted and parsed, never run. The shape of the stored procedure activity in the pipeline JSON is written from the Data Factory style and is not confirmed by an export.
- T-SQL integer division and `LEN` differ in DuckDB: `7 / 2` is 3 in T-SQL and 3.5 in DuckDB, and `LEN` ignores trailing spaces only in T-SQL. The shipped twin SELECTs use no slash. The T-SQL values are documented behavior, not run here. See [docs/warehouse.md](docs/warehouse.md).
- The T-SQL lint is a text scan with 10 rules and does not read text inside strings.
- DuckDB is another dialect than the Fabric Warehouse. See the limits in [docs/warehouse.md](docs/warehouse.md) and the decisions in [docs/adr/0004-gold-in-lakehouse.md](docs/adr/0004-gold-in-lakehouse.md), [docs/adr/0005-warehouse-business-keys.md](docs/adr/0005-warehouse-business-keys.md) and [docs/adr/0006-local-tsql-strategy.md](docs/adr/0006-local-tsql-strategy.md).
- The open item facts `fct_ap_open` and `fct_ar_open` are reloaded in full, not by period, because they have no period column.
- The bronze file hash and period scoped gold from the spec are not built.
- The proof script has never run on Microsoft Fabric, so no run has passed the pipeline step there. Its request shapes are read from Microsoft Learn pages or not confirmed at all. A failed environment publish would stop it at the deploy step. The environment asks for the Fabric runtime with the Python and Spark versions of the local stack, and its wheel leaves out the Spark stack requirements that the runtime provides; the runtime versions, their source and the Delta version gap are in [docs/proof.md](docs/proof.md). The environment format, the library install and the Spark and Delta API compatibility are not checked on Fabric.
- Ties: the row hash breaks ties only inside one batch (the higher hash is kept). Across batches a higher sequence number with different content always wins, whatever the hash. Two loads with the same sequence number and different content keep the row loaded first. The baseline breaks ties inside a batch the same way. The hash input writes each column as its length, a colon and its text, or `-` for null, so a value that holds a separator or a null cannot look like another row (`tests/test_lakehouse.py::test_a_separator_or_null_gives_another_hash`).
- In silver (`ledgerfabric.lakehouse`), values are checked by their types, and the key and the dates also by their form. An amount such as `12.5` or `12.5x` makes the cast fail and the merge of that table writes nothing (`tests/test_lakehouse.py::test_merge_rejects_a_malformed_amount`).
- In `ledgerfabric.lakehouse`, an empty field is read as null and the merge stores it, also over a good value (`tests/test_lakehouse.py::test_an_empty_field_replaces_a_good_value_with_null`).
- The quality step (`ledgerfabric.quality`) counts a null in a date or amount column (`tests/test_quality.py`).
- `merge_silver` and the full reload baseline (`benchmarks/baseline.py`) refuse these before they write:
  - a date that is not in the form `YYYY-MM-DD` (`tests/test_lakehouse.py::test_merge_refuses_a_date_in_another_form`);
  - a key that is null, empty or has white space at an end (`tests/test_lakehouse.py::test_merge_refuses_a_null_or_blank_key_and_a_replay_changes_nothing`, `tests/test_lakehouse.py::test_the_full_reload_refuses_a_blank_key_before_it_writes`);
  - for the full reload, any table that fails the checks, checked for every table before the first write (`tests/test_lakehouse.py::test_the_full_reload_checks_every_table_before_the_first_write`).
- In `ledgerfabric.lakehouse`, `cast_strings` alone does not check the form: Spark reads `2025` as `2025-01-01` and drops trailing text such as `T` or a space and a word after the day (`tests/test_lakehouse.py::test_a_partial_date_is_read_as_the_first_day`).
- In the gold build (`ledgerfabric.lakehouse`), a null amount is left out of the sums, so a null payment counts as nothing paid, and an invoice with a null amount is not an open item (`tests/test_lakehouse.py::test_gold_open_items_edge_cases`).
- The batch file rules of the bronze load (`ledgerfabric.shim` runs the notebook) are in [docs/shim.md](docs/shim.md).
- Open items: an invoice paid for more than its amount is dropped from the open items list, and a payment or receipt whose invoice id matches no invoice is ignored.
- The order test loads all 6 orders of 3 batches, not larger sets.
- The equality check compares the final state only, not the state after each batch.
- The stream drops late events without keeping a copy, and which ones are dropped depends on how events are grouped into files. See [docs/realtime.md](docs/realtime.md) and [docs/adr/0010-streaming-in-spark.md](docs/adr/0010-streaming-in-spark.md).
- The KQL check is not a parser: query operators, query column names and column types of the update policy function are not checked, and some valid forms are refused. The queryset file name and data source shape differ between Microsoft Learn pages, see [docs/realtime.md](docs/realtime.md) and [docs/adr/0009-kql-structure-check.md](docs/adr/0009-kql-structure-check.md).
- The quality checks, the retention rule of the maintenance step and the row level security SQL have limits, see [docs/operations.md](docs/operations.md).
- The timing record was made on one machine while other work ran on it, so it says little about other machines and nothing about Microsoft Fabric. See [docs/benchmark.md](docs/benchmark.md).
- The number check compares text. It does not judge whether a sentence around a number is right.
- The number check looks only for digits and for the number words listed as `WORDS` and `MORE_WORDS` in `scripts/reproduce_readme.py`, not inside a longer word (an underscore or a digit next to a word does not hide it). Other forms, such as hundreds, thousands, billion, tenfold, doubled, third, quarter, dozens, both, couple or a fraction sign, are not seen.
- All data is synthetic. See [DATA.md](DATA.md).

Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.

## License

All rights reserved. You may view the code and run it to evaluate it. Commercial use needs a paid license from Mehmet Tuzunkan: https://www.linkedin.com/in/mstuzunkan

Outside code contributions are not accepted. Bug reports by issue are fine. Third-party parts keep their own licenses, listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
