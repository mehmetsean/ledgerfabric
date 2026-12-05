# Changelog

## Unreleased

- The proof run judges the three lakehouse notebooks on their own and reports the Warehouse step, which fabric-cicd 1.4.0 publishes as a shell only, as a known limit (`result: unverified: known limit`, exit code 3, the failure cause not checked, its error code and message kept in the evidence); the deploy plan marks the Lakehouse and the Warehouse as shell only and names the notebook bindings.

## 0.1.0

- Scaffold: pinned stack, license fields, environment tests, local check.
- Item folder checker for the Fabric Git layout, with a first notebook and a lakehouse item.
- synthbiz test fixture.
- Local shim, seeded monthly batch splitter with planted replays and amendments, silver MERGE, schema check, gold tables, silver and gold notebooks.
- Benchmark script and full reload baseline (equality check and small timing run).
- Pipeline item with validator and local interpreter (failure path), report page, make demo and make demo-fail.
- Warehouse item with DDL for 7 tables and the load procedure, T-SQL lint and parse, DuckDB twin of the load selects, and a stored procedure step in the pipeline that runs the twin locally.
- Real time layer: event generator, Spark stream with a watermark and an insert-only MERGE, stream notebook, Eventhouse, KQL database and queryset items (KQL not run), KQL structure check and DuckDB twin of the queryset numbers.
- Operations: data quality notebook as a pipeline step, table maintenance notebook (`OPTIMIZE`, `VACUUM`), role assignment and data access role files with a shape check, row level security SQL (not run) and a summary script over local run records.
- The write steps and the quality step refuse a session that skips missing or corrupt files.
- The bronze load checks all batch files before the first write and reads doubled quotes and line feeds inside values; the batch splitter refuses broken quotes and a repeated column name.
- The silver merge, the gold build and the full reload baseline refuse a session without ANSI mode.
- The bronze load, the silver merge and the full reload baseline refuse a null or blank key; the silver merge and the baseline refuse a date not in the form YYYY-MM-DD.
- Number check (`scripts/reproduce_readme.py --check`, `make numbers`) for README.md, docs/limits.md and docs/benchmark.md, with a record of timing runs in `benchmarks/measured.json`.
- Benchmark page rewritten from a new run of 12 months, and a script that times the pipeline interpreter against direct notebook calls.
- Third-party notices list the packages the dependencies need, the downloaded jars and the CI tools.
- The benchmark scripts refuse a `--work` folder they cannot write, `benchmarks/run.py` says when its data folder is already used, and the demo reports an `--out` path it cannot write in an error line; the number check sees number words next to an underscore or a digit and refuses merge or full reload times below 1 second.
- Proof script for a real Fabric workspace (`python -m ledgerfabric.proof`, `make proof-plan`): a dry run plan and a run behind `--execute`, tested against a fake Fabric service only; never run on Fabric.
- Every notebook binds the lakehouse `ledger` and the new environment `env_ledgerfabric` in its first metadata block, the item checker reports a notebook without these bindings, and the notebooks read the table spec from `/lakehouse/default/Files`. Not checked on Fabric.
- `make proof-files` builds the package wheel into a copy of the workspace folder and the batch files for a proof run; the proof run reads row counts from the Delta logs through OneLake and passes the batch id when it starts the pipeline; the wheel in the environment leaves out the pyspark, delta-spark and py4j requirements. Never run on Fabric.
- The bronze load replaces the rows of its batch on a rerun instead of adding them again.
- A trigger time offset with hours above 23 or minutes above 59 is refused.
- The pipeline passes its trigger time to the notebooks, and with an empty `batch_id` (the new default) they load the batch named after the UTC day of the trigger time; a batch older than the newest loaded one is refused. Not checked on Fabric.
- README: a short summary, a data flow diagram, a status line for the built version, the setup needs (uv, JDK) before the steps and where CI runs; the detailed limits moved to docs/limits.md, which the number check also reads, and the list of what ran locally and what did not run moved to docs/status.md.
- README and docs/benchmark.md say the merge against full reload times come from a commit before the row hash and merge sequence change; the number check reads that from git.
- docs/warehouse.md and docs/limits.md state that three dimensions are built from open items and keep paid keys, and that `fct_gl_line` holds trial balance rows.
- docs/spec.md: shorter status line, and the cut or deferred demo page items with their reasons.
