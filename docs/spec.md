# ledgerfabric spec (v0.1)

Status: early build. Built: the scaffold, the environment pin test, the synthbiz fixture, the item folder checker (`ledgerfabric.items`), the local shim (`ledgerfabric.shim`, docs/shim.md), the batch splitter (`ledgerfabric.batches`), the silver MERGE, schema check and gold builder (`ledgerfabric.lakehouse`), six notebooks (bronze load, silver merge, gold build, stream, quality, maintenance), the benchmark script with its baseline, the pipeline overhead script, the benchmark record `benchmarks/measured.json` with docs/benchmark.md, the number check `scripts/reproduce_readme.py`, the pipeline item with its validator and local interpreter (`ledgerfabric.pipeline`, `ledgerfabric.local`, docs/pipeline.md), `make demo` with `make demo-fail` and the HTML report (`ledgerfabric.report`), and the Warehouse layer: the item `wh_ledger` with DDL for the 7 `dw` tables and `dw.usp_load_ledger`, the T-SQL lint and parse (`ledgerfabric.tsql`), the DuckDB twin (`ledgerfabric.twin`, `warehouse_twin/`, docs/warehouse.md) and the stored procedure activity in the pipeline, which runs the twin locally, and the real time layer: the event generator and stream (`ledgerfabric.stream`), the items `eh_ledger`, `kdb_events` and `qs_events` with their KQL not run, the structure check (`ledgerfabric.kql`) and the DuckDB twin of the queryset numbers (`kql_twin/`, docs/realtime.md). The operations layer is built: the quality checks (`ledgerfabric.quality`), table maintenance (`ledgerfabric.maintenance`), the role files and row level security SQL in `security/` (`ledgerfabric.security`) and the run record summary (`ledgerfabric.monitor`, docs/operations.md). The stream is not a pipeline activity. The pipeline has the three batch notebook activities, the Warehouse activity, the quality activity and the failure path. In the Warehouse layer the two open item facts are reloaded in full and not by period, because they have no period column. Not built in the lakehouse layer: the file hash column in bronze, period scoped gold (gold is rebuilt in full from silver after each batch), the partitioned `journal_lines` table. Not built: deploy as code and the proof script. Everything else below is planned behavior. Nothing has run on Microsoft Fabric.

## Problem

In a repo that only works inside a live workspace, a reader cannot see whether the notebooks run, whether the pipeline JSON is valid, or whether the T-SQL uses features the Fabric Warehouse lacks, without paying for capacity.

ledgerfabric is planned to be one finance ledger flow, laid out the way Fabric stores items in Git, with every part that can be checked on a laptop checked there, and every part that cannot be checked there written, linted and marked "not run". Check: `make all` runs lint, types, the dash check, the number check and the tests, and README lists what ran locally and what is "not run". `scripts/reproduce_readme.py --check` rebuilds the counts in README.md and docs/benchmark.md and compares their timing values with `benchmarks/measured.json`.

## User

- Reader: a data engineer or BI engineer who opens the README, the tests and the demo page.
- Users: engineers who want a Fabric Git layout with local tests; trainers who need known synthetic data.
- Not the user: anyone who needs a managed deployment or a tool for real ledgers.

## Scope (v0.1)

Data: synthbiz output at the same pinned commit as ledgerlake (e60de62, tag v0.2.0), read-only. The repo has its own small seeded batch splitter (monthly batches, planted replayed rows and amended rows, answer key in JSON). It is smaller than the ledgerlake splitter on purpose and does not repeat its quarantine, retry or late-period logic.

Repo layout follows the Fabric Git format (item folder is `{displayName}.{Type}`, each with `.platform` v2 holding `$schema`, `config.logicalId`, `metadata.type`, `metadata.displayName`):

- `workspace/ledger.Lakehouse/` (.platform, metadata only; Learn says tables are not tracked in Git).
- `workspace/nb_*.Notebook/` (.platform, `notebook-content.py`): bronze load, silver merge, gold build, stream, quality checks, maintenance (built).
- `workspace/pl_ledger_daily.DataPipeline/` (.platform, `pipeline-content.json`): activities, dependsOn, parameters, failure path.
- `workspace/wh_ledger.Warehouse/` (.platform plus schema and object `.sql` files, a database project).
- `workspace/eh_ledger.Eventhouse/` (EventhouseProperties.json), `kdb_events.KQLDatabase/` (DatabaseProperties.json, DatabaseSchema.kql), `qs_events.KQLQueryset/` (RealTimeQueryset.json).
- Planned: `parameter.yml` at the root of the deploy folder (fabric-cicd: `find_replace`, `key_value_replace`).

Layers and flow:

1. Lakehouse (PySpark, Delta): bronze append with batch id after all batch files pass a check (a file hash is planned, not built); silver typed, one row per business key (a null or blank key and a date not in the form `YYYY-MM-DD` are refused before the write), incremental MERGE with a row hash and batch sequence (higher sequence wins, equal hash is a no-op; the hash breaks ties only inside one batch, and a higher sequence with different content always wins across batches); gold `gold_trial_balance`, `gold_ar_open_items`, `gold_ap_open_items`. Schema check before each write: expected columns and types per table from a spec file, drift reported as added, dropped or retyped. Money in integer cents.
2. Warehouse (T-SQL): schema `dw`, dimensions `dim_account`, `dim_vendor`, `dim_customer`, `dim_date`, facts `fct_gl_line`, `fct_ap_open`, `fct_ar_open`; load procedure `dw.usp_load_ledger` (MERGE for dimensions, delete and insert by period for `fct_gl_line`, full reload for the two open item facts) reading the lakehouse gold tables.
3. Pipeline: parameters (`batch_id`, `environment`), activities in order: notebook bronze, silver, gold, warehouse load procedure, a quality activity, then a failure path (`dependsOn` condition `Failed`, a `Fail` activity with `message` and `errorCode`). A schedule is planned as a separate definition. A local interpreter runs the same JSON: each notebook activity runs the matching notebook through the shim, `Failed` branches run when a step raises.
4. Real time: Spark Structured Streaming reads event files (generated from synthbiz journal lines, with duplicates and late events) into Delta with a watermark and an idempotent MERGE in `foreachBatch`. KQL, not run: `DatabaseSchema.kql` (table, ingestion mapping, update policy, function, materialized view) and queryset queries over the same events. See docs/realtime.md.
5. Operations (built, see docs/operations.md): data quality checks as code, table maintenance (`OPTIMIZE`, `VACUUM`), workspace role assignments as JSON for the REST API, Warehouse row level security (inline table-valued function plus `CREATE SECURITY POLICY`, not run), OneLake data access roles file, monitoring notes with a small script over local run records.
6. Local shim (`ledgerfabric.shim`): a Spark session with Delta, table paths `Tables/<name>` mapped to a local warehouse folder, a parameter cell reader, no `notebookutils` beyond what the notebooks call (listed in docs/shim.md). Notebooks must run unchanged in both places.
7. Local runtime: Python 3.13 (same as Fabric Runtime 2.0), JDK 21, uv. Spark and Delta: pyspark 4.1.0 and delta-spark 4.1.0 on Python 3.13 and JDK 21 (Runtime 2.0 is Spark 4.1, Delta 4.2). A test asserts the pin and runs a Delta MERGE on it. See docs/adr/0013-local-stack-pin.md.

## Non-goals

- No semantic model, report or Direct Lake model: finkit-pbip owns them. Only table names and grain are documented here.
- No Delta MERGE theory, quarantine, late period rebuild or Databricks bundle: ledgerlake owns them.
- No dbt models: ledgermart-dbt owns them. No Dataflow Gen2, mirroring, Copy job, Eventstream, Activator, Power BI items.
- No real tenant, capacity, workspace or credential in any file. No deploy by us. No SQL Server container, no Kusto emulator (see Limits).
- No claim about Fabric performance, capacity units, V-Order or Native Execution Engine gains: local numbers do not predict them.

## Design choices (ADR list, docs/adr)

1. Item layout from the Git source format page; a checker enforces it (logicalId is a GUID and unique, directory equals `{displayName}.{type}`, `type` is case sensitive, required files per type, no `item.metadata.json` next to `.platform`, path under 250 characters, files under 25 MB). Trade-off: the Learn text names the files for notebooks, pipelines, Eventhouse and KQL database, but the Warehouse folder layout is shown only as a screenshot. The checker is strict where the page is explicit and lenient for Warehouse (needs `.platform` and `.sql` files). A real export and the proof run are planned to confirm it.
2. Notebooks stored as `notebook-content.py`, not `.ipynb`, as Fabric does. The cell markers are written from memory and are not checked against a real export. A parser that reports unknown markers is planned (docs/adr/0002-notebook-source-format.md).
3. Delta incremental load: MERGE on business key with hash condition, versus full reload of silver and gold (the benchmark baseline), versus append and deduplicate on read. Chosen MERGE. Trade-off: shuffle join cost; may lose to full reload at laptop size, published either way.
4. Gold lives in the Lakehouse; the Warehouse reads it. Alternative: build gold in the Warehouse only. Chosen split because it shows both engines and the SQL analytics endpoint path, at the cost of two copies of gold. A test compares both.
5. Warehouse keys: business keys, not IDENTITY. Learn lists `IDENTITY` as supported, but changing identity columns can break Git commit and update. Fabric allows primary key, unique and foreign key only as `NOT ENFORCED`, so integrity is checked by queries in the tests, not by constraints.
6. Local T-SQL strategy, no T-SQL engine: lint rules from the documented unsupported list (triggers, synonyms, materialized views, recursive queries, `FOR XML`, `SET ROWCOUNT`, `SET TRANSACTION ISOLATION LEVEL`, `CREATE USER`, enforced constraints, `vector` type), a sqlglot T-SQL parse of every file, and a DuckDB twin of the set-based SELECT bodies (kept in separate files in a portable subset). Rejected: SQL Server in colima (4 GiB, x86 image on this Mac, and it is not the Fabric dialect).
7. Pipeline JSON validated by our own checker from the REST definition page (activity names unique, every `dependsOn` target exists, conditions in Succeeded, Failed, Skipped, Completed, graph acyclic, each Task has a failure path, `Fail` has `message` and `errorCode`). Rejected: only trusting the portal.
8. Planned: deploy as code with fabric-cicd (`FabricWorkspace`, `publish_all_items`, `unpublish_all_orphan_items`, `parameter.yml`). Rejected: raw REST calls. Deployment pipelines (portal stages and rules) are planned to be described in docs/deploy.md, not coded, because Learn documents them as UI and API steps with no definition file.
9. KQL is not run locally: the emulator does not support ARM, so KQL is text plus a structural check (docs/adr/0009-kql-structure-check.md). 10. Streaming runs in Spark locally (docs/adr/0010-streaming-in-spark.md); KQL queries get a DuckDB twin only for expected numbers. 11. One shared test fixture of synthbiz data. 12. CI runs lint, format check, types, the dash check, the number check and tests on pull requests and on pushes to main. 13. Quality checks are Spark code in one module, run by a notebook (docs/adr/0014-quality-checks-in-code.md). 14. Role files and row level security SQL are kept outside the item folders (docs/adr/0015-security-files-outside-items.md). 15. Maintenance keeps at least 168 hours and refuses a table with its own retention (docs/adr/0016-vacuum-retention.md).

## Modules (typed, small functions, src/ledgerfabric/)

Built modules: `items.py` (read and check item folders, `check_workspace(root) -> list[Problem]`), `shim.py`, `batches.py`, `lakehouse.py` (`read_batch_file`, `merge_silver`, `check_schema`, `build_gold`), `pipeline.py` (`validate`, `run_local`), `tsql.py` (`lint`, `parse`, `to_duckdb`), `twin.py` (`load_gold`, `run_twin`, `run_kql_twin`), `stream.py` (`load_events`, `plan_arrivals`, `run_stream`), `kql.py` (`check_script`, `check_realtime`, the six commands of the Git integration page), `report.py`, `quality.py` (`run_checks`, `require_clean`), `maintenance.py` (`maintain`), `security.py` (`load_role_assignments`, `load_access_roles`), `session.py` (`refuse_skipping`, `refuse_lax_casts`), `monitor.py` (`write_runs`, `load_runs`, `report_lines`). Planned modules: `notebook.py` (parse cells, parameters), `deploy.py` (parameter checker, dry run, wraps fabric-cicd). `mypy --strict` on `src/` is part of `make all`.

## Complexity

N batch rows, T silver rows, C columns, A pipeline activities, D dependencies, F files, S statements. MERGE: join on key, O(N + T) rows moved; with `period` in the condition on partitioned `journal_lines`, closer to O(N + T_touched), measured not assumed. Full reload O(T + N) writes. Schema check O(C) per table. Gold aggregate O(G). Pipeline validate: topological sort O(A + D); local run O(A + D) plus notebook time. Item check O(F). T-SQL lint O(S) tokens. Quality checks: see docs/adr/0014-quality-checks-in-code.md. Run record summary O(R) records. Stream micro-batch: O(batch) duplicate lookups plus an insert-only MERGE, O(batch + T) in the worst case, see docs/adr/0010-streaming-in-spark.md.

## Benchmark (benchmarks/run.py, Spark local[2], workers max 2)

Question: for a batch sequence, how does incremental MERGE (silver, with gold rebuilt in full; period scoped gold is planned) compare with full reload of silver and gold? Baseline in `benchmarks/baseline.py`: read all bronze, deduplicate by key and highest batch sequence, rebuild, overwrite; same checks. Equality of silver and gold as sorted frames is asserted before any timing; otherwise exit nonzero. Inputs: synthbiz seed 42, monthly batches, 12 months run; 36 and 120 months are planned and not run. Metrics: median of 3 runs after one warm up, wall time for the last batch and the whole sequence, rows per second (rows processed per second of wall time), Delta file count, machine line. Second table (`benchmarks/overhead.py`): the local pipeline run against the same notebooks and Warehouse twin called directly, and the interpreter alone with empty steps. Expectation stated in advance: MERGE may be slower at this size. Output: docs/benchmark.md. The tests run the equality check on 3 months of data; the 12 month equality only form is run by hand and is not a CI step.

## Test plan

- Unit: item checker (each rule has a broken fixture), shim table path mapping, schema check (add, drop, retype), MERGE outcomes on small hand-built frames with hand-derived expected counts, pipeline validator (each rule), T-SQL lint (one fixture per unsupported feature, plus a clean file), KQL command whitelist, quality checks (each on a broken table), maintenance on small tables, the shape of the role files, lint of the security SQL and the run record loader. Planned: notebook parser and parameter checker tests.
- Property tests (hypothesis, few examples, Spark startup is slow): (1) replaying any batch leaves silver and gold unchanged; (2) loading batches in any order gives the same silver and gold content; (3) any single column add, drop or retype is reported by the schema check, and an unchanged schema reports nothing; (4) random acyclic activity graphs pass the pipeline validator, and adding one back edge fails; (5) item checker: renaming a directory without its displayName, or duplicating a logicalId, is always reported; (6) planned: `find_replace` preview is idempotent when the replacement does not contain the search text; (7) streaming: duplicates and out of order events inside the watermark give the same table as sorted unique events; (8) every T-SQL file generated from a template with a forbidden feature inserted is flagged; (9) random content gives the run record loader and the role file loaders a result or their own error.
- Regression: golden counts for seed 42 with totals computed straight from the CSV with the standard library; trial balance debits equal credits per period; AR and AP open items match values computed from the CSV (a tie to the control accounts is planned); the Warehouse DuckDB twin equals the lakehouse gold; pipeline local run with a planted failure takes the failure branch and exits nonzero; a stream replay with a new checkpoint adds nothing when one run processed all the files, with the same file times and delay.
- Types and lint: ruff, mypy strict, check for em and en dashes, the number check, coverage 90 percent on `src/`.
- Not run. A test is planned that fails if this list and the README differ: `dw.usp_load_ledger` execution, `CREATE SECURITY POLICY`, the DDL on a real engine, every KQL statement, deployment, scheduling, workspace role assignments, OneLake data access roles.

## Demo plan

`make demo` runs end to end on this Mac: generate batches, interpret the pipeline JSON (notebooks run through the shim), run the DuckDB twin of the Warehouse step, write `docs/demo/index.html`: pipeline graph (Mermaid), per batch counts, gold tables, a "ran locally / not run" table. The quality notebook runs as a pipeline step. A stream replay on the page and a benchmark table are planned additions. Planned for the page: design tokens copied from the synthbiz demo `:root` block, phone layout, keyboard access, no external calls, and a browser check script at desktop and phone sizes. Every page says synthetic data. A second command runs a planted failure and shows the failure path.

## Build order (planned, one feature per step)

1. Scaffold (pyproject, Makefile, CI, license files, env pin test), synthbiz fixture, `items.py` checker with `.platform` rules, first notebook and lakehouse item folders. Tests: checker rules, property 5.
2. Walking skeleton part 1: shim, batch splitter, bronze to silver MERGE, schema check, gold, benchmark script and baseline. Tests: MERGE counts, properties 1 to 3, equality, ties.
3. Walking skeleton part 2: pipeline JSON with parameters and failure path, validator, local interpreter, `make demo` v1 and the HTML report. Tests: validator rules, property 4, planted failure. After this step the whole flow runs locally.
4. Warehouse layer: DDL, load procedure, DuckDB twin files, `tsql.py` lint and parse. Tests: lint fixtures, property 8, twin equals gold.
5. Deploy as code: `parameter.yml`, checker and dry run, schedule definition, fabric-cicd wrapper with a fake workspace, docs/deploy.md. Tests: property 6, dry run output.
6. Real time: stream notebook, event generator, `DatabaseSchema.kql`, queryset, `kql.py` checker. Tests: property 7, replay, KQL whitelist.
7. Operations: quality checks, maintenance, role assignment JSON, row level security SQL, data access roles file, monitoring script and notes. Tests: mutation test per check, lint of security SQL.
8. Proof script, README with numbers and limits, reproduce script, benchmark results, THIRD_PARTY_NOTICES. Tests: proof script dry run, README number check.


## Real-platform proof script plan (scripts/proof/run_proof.py, planned, not built)

Planned: the default is a dry run that prints the plan, and a real run needs `--execute`. Credentials come from environment variables only (tenant id, client id, client secret or an Azure CLI login, capacity id). Steps: 1. create a workspace named `ledgerfabric-proof-<random hex>` on the given capacity; 2. deploy `workspace/` with fabric-cicd and `parameter.yml` for environment PROD or PPE; 3. upload the synthbiz CSV batches to OneLake files; 4. start the pipeline job (Job Scheduler API, jobType Pipeline), poll, then read activity runs; 5. query row counts through the SQL endpoint; 6. run the KQL queries; 7. write `evidence/<timestamp>/` (job status JSON, activity runs, row counts, a checklist of screenshots to take by hand); 8. in a `finally` block delete the workspace and confirm it is gone. It refuses to delete any workspace whose name lacks the prefix. Open risks: service principal access to the Fabric APIs needs a tenant setting; a capacity (trial or paid) is required; notebook jobs started by a service principal may need checking. Free capacity options are not checked yet. Nothing has run on Microsoft Fabric.

## Honest limits

- Nothing ran on a real Fabric workspace. Fabric Runtime 2.0 (Spark 4.1, Delta 4.2, Java 21, Python 3.13) differs from the local pins: the Spark line is the same (4.1), the local Delta version is 4.1.0 and not 4.2.
- No local T-SQL engine for the Fabric dialect, no Kusto emulator: the Kusto emulator page says ARM processors are not supported and recommends 4 GB or more of RAM. So T-SQL is linted, parsed and partly run in DuckDB (a different dialect), and KQL is checked structurally only. Both are marked "not run".
- The pipeline `parameters` block and the schedule file format are not in the Learn definition table that was read; they come from the ADF style schema and the fabric-cicd example, and only a proof run or a real export can confirm them.
- Local timings, Spark local mode, one machine. No capacity unit, V-Order or Native Execution Engine claims. Planted noise rates are not observed rates.
- Not affiliated with Microsoft. Microsoft Fabric is a trademark of Microsoft.

## Sources (Microsoft Learn and docs, read 2026-11-25, treated as data)

- https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format
- https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-integration-process
- https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment
- https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-git-deployment-pipelines
- https://learn.microsoft.com/en-us/fabric/data-warehouse/git-integration
- https://learn.microsoft.com/en-us/fabric/data-warehouse/development-deployment
- https://learn.microsoft.com/en-us/fabric/data-warehouse/tsql-surface-area
- https://learn.microsoft.com/en-us/fabric/data-warehouse/row-level-security
- https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-eventhouse-kql-database
- https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/datapipeline-definition
- https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-rest-api
- https://learn.microsoft.com/en-us/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines
- https://learn.microsoft.com/en-us/fabric/data-engineering/runtime
- https://learn.microsoft.com/en-us/azure/data-explorer/kusto-emulator-install
- https://microsoft.github.io/fabric-cicd/latest/ and https://microsoft.github.io/fabric-cicd/latest/how_to/parameterization/
- https://docs.delta.io/latest/releases.html

## License

All rights reserved by Mehmet Tuzunkan, see LICENSE and README. Package metadata: `license = "LicenseRef-Proprietary"`, `license-files = ["LICENSE"]`, no OSI classifiers. Generated output and sample data carry the same notice. Outside code contributions are not accepted; bug reports by issue are fine. Third-party parts keep their own licenses, listed in THIRD_PARTY_NOTICES.md from installed metadata.

## Liability and honesty notes

README, demo and reports say: "Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance." Synthetic data only; output is an analysis, never an audit, review or compilation. The README names tools and tasks. It makes no statement about any certification or exam. Each claim has a check (test, script or demo), and "not run" items are listed in one table.
