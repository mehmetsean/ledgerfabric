# ledgerfabric spec (v0.1)

Status: early build. Built: the scaffold, the environment pin test, the synthbiz fixture, the item folder checker (`ledgerfabric.items`), the local shim (`ledgerfabric.shim`, docs/shim.md), the batch splitter (`ledgerfabric.batches`), the silver MERGE, schema check and gold builder (`ledgerfabric.lakehouse`), three notebooks (bronze load, silver merge, gold build), the benchmark script with its baseline, the pipeline item with its validator and local interpreter (`ledgerfabric.pipeline`, `ledgerfabric.local`, docs/pipeline.md), `make demo` with `make demo-fail` and the HTML report (`ledgerfabric.report`), the deploy files and checks (`workspace/parameter.yml`, `deploy/pl_ledger_daily.schedule.json`, `ledgerfabric.deploy`, docs/deploy.md: parameter checker, dry run plan, a fabric-cicd wrapper tested against a fake workspace), and the Warehouse layer: the item `wh_ledger` with DDL for the 7 `dw` tables and `dw.usp_load_ledger`, the T-SQL lint and parse (`ledgerfabric.tsql`), the DuckDB twin (`ledgerfabric.twin`, `warehouse_twin/`, docs/warehouse.md) and the stored procedure activity in the pipeline, which runs the twin locally. The pipeline built so far has the three notebook activities, the Warehouse activity and the failure path; the quality activity is planned. In the Warehouse layer the two open item facts are reloaded in full and not by period, because they have no period column. Not built in the lakehouse layer: the file hash column in bronze, period scoped gold (gold is rebuilt in full from silver after each batch), the partitioned `journal_lines` table. Everything else below is planned behavior. Nothing has run on Microsoft Fabric.

## Problem

Fabric data engineering work is stored as item folders in Git (notebooks, pipelines, lakehouse, warehouse, eventhouse) and promoted between workspaces. Most example repos are screenshots of the portal, or code that only works inside a live workspace. A reader cannot see whether the notebooks run, whether the pipeline JSON is valid, or whether the T-SQL uses features the Fabric Warehouse lacks, without paying for capacity.

ledgerfabric is planned to be one finance ledger flow, laid out the way Fabric stores items in Git, with every part that can be checked on a laptop checked there, and every part that cannot be checked there written, linted and marked "not run". Check: `make all` ends with a pass count and a printed table of what ran locally and what is "not run". `scripts/reproduce_readme.py --check` is planned to rebuild every README number.

## User

- Reader: a data engineer or BI engineer who opens the README, the tests and the demo page.
- Users: engineers who want a Fabric Git layout with local tests; trainers who need known synthetic data.
- Buyer: a data team lead who wants a tested starting layout and needs a commercial license to build on it (License section).
- Not the user: anyone who needs a managed deployment or a tool for real ledgers.

## Scope (v0.1)

Data: synthbiz output at the same pinned commit as ledgerlake (e60de62, tag v0.2.0), read-only. The repo has its own small seeded batch splitter (monthly batches, planted replayed rows and amended rows, answer key in JSON). It is smaller than the ledgerlake splitter on purpose and does not repeat its quarantine, retry or late-period logic.

Repo layout follows the Fabric Git format (item folder is `{displayName}.{Type}`, each with `.platform` v2 holding `$schema`, `config.logicalId`, `metadata.type`, `metadata.displayName`):

- `workspace/ledger.Lakehouse/` (.platform, metadata only; Learn says tables are not tracked in Git).
- `workspace/nb_*.Notebook/` (.platform, `notebook-content.py`): bronze load, silver merge, gold build (built); quality checks and stream (planned).
- `workspace/pl_ledger_daily.DataPipeline/` (.platform, `pipeline-content.json`): activities, dependsOn, parameters, failure path.
- `workspace/wh_ledger.Warehouse/` (.platform plus schema and object `.sql` files, a database project).
- Planned: `workspace/eh_ledger.Eventhouse/`, `kdb_events.KQLDatabase/` (DatabaseProperties.json, DatabaseSchema.kql), `qs_events.KQLQueryset/` (RealTimeQueryset.json).
- `workspace/parameter.yml` at the root of the deploy folder (fabric-cicd: `find_replace`, `key_value_replace`, environments PPE and PROD), built, and `deploy/pl_ledger_daily.schedule.json`, built, format unconfirmed.

Layers and flow:

1. Lakehouse (PySpark, Delta): bronze append with batch id and file hash; silver typed, one row per business key, incremental MERGE with a row hash and batch sequence (higher sequence wins, equal hash is a no-op; the hash breaks ties only inside one batch, and a higher sequence with different content always wins across batches); gold `gold_trial_balance`, `gold_ar_open_items`, `gold_ap_open_items`. Schema check before each write: expected columns and types per table from a spec file, drift reported as added, dropped or retyped. Money in integer cents.
2. Warehouse (T-SQL): schema `dw`, dimensions `dim_account`, `dim_vendor`, `dim_customer`, `dim_date`, facts `fct_gl_line`, `fct_ap_open`, `fct_ar_open`; load procedure `dw.usp_load_ledger` (MERGE for dimensions, delete and insert by period for `fct_gl_line`, full reload for the two open item facts) reading the lakehouse gold tables.
3. Pipeline: parameters (`batch_id`, `environment`), activities in order: notebook bronze, silver, gold, warehouse load procedure (built), a quality activity (planned), then a failure path (`dependsOn` condition `Failed`, a `Fail` activity with `message` and `errorCode`). Schedule kept as a separate definition file (`deploy/pl_ledger_daily.schedule.json`, built, format unconfirmed). A local interpreter runs the same JSON: each notebook activity runs the matching notebook through the shim, `Failed` branches run when a step raises.
4. Real time (planned): Spark Structured Streaming is planned to read event files (generated from synthbiz journal lines, with duplicates and late events) into Delta with a watermark and an idempotent MERGE in `foreachBatch`. KQL: `DatabaseSchema.kql` (table, ingestion mapping, update policy, function, materialized view) and queryset queries over the same events.
5. Operations (planned): data quality checks as code, table maintenance (`OPTIMIZE`, `VACUUM`), workspace role assignments as JSON for the REST API, Warehouse row level security (inline table-valued function plus `CREATE SECURITY POLICY`), OneLake data access roles file, monitoring notes with a small script over pipeline run output.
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
2. Notebooks stored as `notebook-content.py`, not `.ipynb`, as Fabric does. The cell marker format is checked against current docs and a real export at build time; the parser is small and the checker reports unknown markers instead of guessing.
3. Delta incremental load: MERGE on business key with hash condition, versus full reload of silver and gold (the benchmark baseline), versus append and deduplicate on read. Chosen MERGE. Trade-off: shuffle join cost; may lose to full reload at laptop size, published either way.
4. Gold lives in the Lakehouse; the Warehouse reads it. Alternative: build gold in the Warehouse only. Chosen split because it shows both engines and the SQL analytics endpoint path, at the cost of two copies of gold. A test compares both.
5. Warehouse keys: business keys, not IDENTITY. Learn lists `IDENTITY` as supported, but changing identity columns can break Git commit and update. Fabric allows primary key, unique and foreign key only as `NOT ENFORCED`, so integrity is checked by queries in the tests, not by constraints.
6. Local T-SQL strategy, no T-SQL engine: lint rules from the documented unsupported list (triggers, synonyms, materialized views, recursive queries, `FOR XML`, `SET ROWCOUNT`, `SET TRANSACTION ISOLATION LEVEL`, `CREATE USER`, enforced constraints, `vector` type), a sqlglot T-SQL parse of every file, and a DuckDB twin of the set-based SELECT bodies (kept in separate files in a portable subset). Rejected: SQL Server in colima (4 GiB, x86 image on this Mac, and it is not the Fabric dialect).
7. Pipeline JSON validated by our own checker from the REST definition page (activity names unique, every `dependsOn` target exists, conditions in Succeeded, Failed, Skipped, Completed, graph acyclic, each Task has a failure path, `Fail` has `message` and `errorCode`). Rejected: only trusting the portal.
8. Deploy as code with fabric-cicd (`FabricWorkspace`, `publish_all_items`, `unpublish_all_orphan_items`, `parameter.yml`). Rejected: raw REST calls. Deployment pipelines (portal stages and rules) are described in docs/deploy.md, not coded, because Learn documents them as UI and API steps with no definition file.
9. KQL is not run locally: the emulator does not support ARM, so KQL is text plus a structural check. 10. Streaming is planned to run in Spark locally; KQL queries are planned to get a DuckDB twin only for expected numbers. 11. One shared test fixture of synthbiz data. 12. CI runs lint, types, tests on `[self-hosted, tuzunko-local]` while private, `ubuntu-latest` after going public.

## Modules (typed, small functions, src/ledgerfabric/)

Built modules: `items.py` (read and check item folders, `check_workspace(root) -> list[Problem]`), `shim.py`, `batches.py`, `lakehouse.py` (`merge_silver`, `check_schema`, `build_gold`), `pipeline.py` (`validate`, `run_local`), `tsql.py` (`lint`, `parse`, `to_duckdb`), `twin.py` (`load_gold`, `run_twin`), `report.py`, `deploy.py` (`check_parameters`, `check_schedule`, `checked_plan`, `replace_text`, `deploy` over a `real_api` wrapper). Planned modules: `notebook.py` (parse cells, parameters), `kql.py` (`check_script`, command whitelist from the supported-commands table), `stream.py`, `quality.py`. `mypy --strict` on `src/` is part of `make all`.

## Complexity

N batch rows, T silver rows, C columns, A pipeline activities, D dependencies, F files, S statements. MERGE: join on key, O(N + T) rows moved; with `period` in the condition on partitioned `journal_lines`, closer to O(N + T_touched), measured not assumed. Full reload O(T + N) writes. Schema check O(C) per table. Gold aggregate O(G). Pipeline validate: topological sort O(A + D); local run O(A + D) plus notebook time. Item check O(F). T-SQL lint O(S) tokens. Parameter check and plan: O(E times B) for E entries and B bytes in the item folder an entry names, because each entry reads that folder. Stream micro-batch: O(batch) plus MERGE as above.

## Benchmark (benchmarks/run.py, Spark local[2], workers max 2)

Question: for a batch sequence, how does incremental MERGE (silver and period scoped gold) compare with full reload of silver and gold? Baseline in `benchmarks/baseline.py`: read all bronze, deduplicate by key and highest batch sequence, rebuild, overwrite; same checks. Equality of silver and gold as sorted frames is asserted before any timing; otherwise exit nonzero. Inputs: synthbiz seed 42, 12, 36, 120 months, monthly batches. Metrics: median of 3 runs after one warm up, wall time for the last batch and the whole sequence, rows per second (rows processed per second of wall time), Delta file count, machine line. Second table: pipeline interpreter overhead against calling the notebooks directly. Expectation stated in advance: MERGE may be slower at this size. Output: docs/benchmark.md. The tests run the equality check on 3 months of data; the 12 month equality only form is run by hand and is not a CI step.

## Test plan

- Unit: item checker (each rule has a broken fixture), notebook parser, shim table path mapping, schema check (add, drop, retype), MERGE outcomes on small hand-built frames with hand-derived expected counts, pipeline validator (each rule), T-SQL lint (one fixture per unsupported feature, plus a clean file), KQL command whitelist, parameter checker.
- Property tests (hypothesis, few examples, Spark startup is slow): (1) replaying any batch leaves silver and gold unchanged; (2) loading batches in any order gives the same silver and gold content; (3) any single column add, drop or retype is reported by the schema check, and an unchanged schema reports nothing; (4) random acyclic activity graphs pass the pipeline validator, and adding one back edge fails; (5) item checker: renaming a directory without its displayName, or duplicating a logicalId, is always reported; (6) `find_replace` preview is idempotent when the replacement shares no character with the search text (built; the weaker condition that the replacement does not contain the search text is not enough, `aab` with `ab` to `b` gives `ab`, then `b`); (7) streaming: duplicates and out of order events inside the watermark give the same table as sorted unique events; (8) every T-SQL file generated from a template with a forbidden feature inserted is flagged.
- Regression: golden counts for seed 42 with totals computed straight from the CSV with the standard library; trial balance debits equal credits per period; AR and AP open items tie to the control accounts; the Warehouse DuckDB twin equals the lakehouse gold; pipeline local run with a planted failure takes the failure branch and exits nonzero; stream replay is idempotent.
- Types and lint: ruff, mypy strict, check for em and en dashes, coverage 90 percent on `src/`.
- Not run. A test is planned that fails if this list and the README differ: `dw.usp_load_ledger` execution, `CREATE SECURITY POLICY`, the DDL on a real engine, every KQL statement, deployment, scheduling, OneLake data access roles.

## Demo plan

`make demo` runs end to end on this Mac: generate batches, interpret the pipeline JSON (notebooks run through the shim), run the DuckDB twin of the Warehouse step, write `docs/demo/index.html`: pipeline graph (Mermaid), per batch counts, gold tables, a "ran locally / not run" table. A quality notebook run, a stream replay and a benchmark table are planned additions. Planned for the page: design tokens copied from the synthbiz demo `:root` block, phone layout, keyboard access, no external calls, and a browser check script at desktop and phone sizes. Every page says synthetic data. A second command runs a planted failure and shows the failure path.

## Build order (planned, one feature per step)

1. Scaffold (pyproject, Makefile, CI, license files, env pin test), synthbiz fixture, `items.py` checker with `.platform` rules, first notebook and lakehouse item folders. Tests: checker rules, property 5.
2. Walking skeleton part 1: shim, batch splitter, bronze to silver MERGE, schema check, gold, benchmark script and baseline. Tests: MERGE counts, properties 1 to 3, equality, ties.
3. Walking skeleton part 2: pipeline JSON with parameters and failure path, validator, local interpreter, `make demo` v1 and the HTML report. Tests: validator rules, property 4, planted failure. After this step the whole flow runs locally.
4. Warehouse layer: DDL, load procedure, DuckDB twin files, `tsql.py` lint and parse. Tests: lint fixtures, property 8, twin equals gold.
5. Deploy as code: `parameter.yml`, checker and dry run, schedule definition, fabric-cicd wrapper with a fake workspace, docs/deploy.md. Tests: property 6, dry run output.
6. Real time: stream notebook, event generator, `DatabaseSchema.kql`, queryset, `kql.py` checker. Tests: property 7, replay, KQL whitelist.
7. Operations: quality checks, maintenance, role assignment JSON, row level security SQL, data access roles file, monitoring script and notes. Tests: mutation test per check, lint of security SQL.
8. Proof script, README with numbers and limits, reproduce script, benchmark results, THIRD_PARTY_NOTICES. Tests: proof script dry run, README number check.


## Real-platform proof script plan (scripts/proof/run_proof.py, never run by us)

Planned: the default is a dry run that prints the plan, and a real run needs `--execute`. Credentials come from environment variables only (tenant id, client id, client secret or an Azure CLI login, capacity id). Steps: 1. create a workspace named `ledgerfabric-proof-<random hex>` on the given capacity; 2. deploy `workspace/` with fabric-cicd and `parameter.yml` for environment PROD or PPE; 3. upload the synthbiz CSV batches to OneLake files; 4. start the pipeline job (Job Scheduler API, jobType Pipeline), poll, then read activity runs; 5. query row counts through the SQL endpoint; 6. run the KQL queries; 7. write `evidence/<timestamp>/` (job status JSON, activity runs, row counts, a checklist of screenshots to take by hand); 8. in a `finally` block delete the workspace and confirm it is gone. It refuses to delete any workspace whose name lacks the prefix. Open risks: service principal access to the Fabric APIs needs a tenant setting; a capacity (trial or paid) is required; notebook jobs started by a service principal may need checking. Exact clicks go to WAITING_FOR_MEHMET.md after a check of the free options on the day. README says: nothing has run on Fabric until Mehmet runs this and commits the evidence.

## Honest limits

- Nothing ran on a real Fabric workspace. Fabric Runtime 2.0 (Spark 4.1, Delta 4.2, Java 21, Python 3.13) differs from the local pins: the Spark line is the same (4.1), the local Delta version is 4.1.0 and not 4.2.
- No local T-SQL engine for the Fabric dialect, no Kusto emulator: the Kusto emulator page says ARM processors are not supported, the image is several GB and wants 4 GB memory. So T-SQL is linted, parsed and partly run in DuckDB (a different dialect), and KQL is checked structurally only. Both are marked "not run".
- `parameter.yml` is checked by our own rules, not by the fabric-cicd validation. The wrapper is tested against a fake workspace and against the argument names of the installed fabric-cicd 1.4.0; no deploy was sent.
- Several Learn features are preview (Warehouse Git integration, Warehouse deployment pipelines, OneLake data access roles) and may change.
- The pipeline `parameters` block and the schedule file format are not in the Learn definition table that was read; they come from the ADF style schema and the fabric-cicd example, and are confirmed only by the proof run or a real export.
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

All rights reserved by Mehmet Tuzunkan. LICENSE is an exact copy of prompts/LICENSE_TEMPLATE.txt with the year the repo is created. Package metadata: `license = "LicenseRef-Proprietary"`, `license-files = ["LICENSE"]`, no OSI classifiers. README License section: "All rights reserved. You may view the code and run it to evaluate it. Commercial use needs a paid license from Mehmet Tuzunkan: https://www.linkedin.com/in/mstuzunkan". Generated output and sample data carry the same notice. Outside code contributions are not accepted; bug reports by issue are fine. Third-party parts (pyspark, delta-spark, sqlglot, duckdb, hypothesis, fabric-cicd, synthbiz) keep their own licenses, listed in THIRD_PARTY_NOTICES.md from installed metadata. Money path: paid commercial license, paid support, consulting.

## Liability and honesty notes

README, demo and reports say: "Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance." Synthetic data only; output is an analysis, never an audit, review or compilation. The README names tools and tasks. It makes no statement about any certification or exam. Each claim has a check (test, script or demo), and "not run" items are listed in one table.
