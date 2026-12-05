# What ran locally and what did not run

Nothing has run on Microsoft Fabric. The same list is on the demo pages, as a table, and `tests/test_report.py::test_status_rows_and_status_page_match_in_both_directions` fails if the two differ.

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

## Known limit of a proof run

fabric-cicd 1.4.0 publishes the Warehouse as a shell only (`SHELL_ONLY_PUBLISH` in its `constants.py`, line 227; check: `grep -n -A5 SHELL_ONLY_PUBLISH <folder>/constants.py` and `grep -n SHELL_ONLY_PUBLISH <folder>/fabric_workspace.py`, with the package folder from [deploy.md](deploy.md)), so a proof run is expected to end with `result: unverified: known limit` at best: the lakehouse notebooks are the part a proof run can judge, and the Warehouse load and the quality notebook are not proven. The cause of the `wh_load_ledger` failure is not checked. See [docs/adr/0018-warehouse-shell-publish.md](adr/0018-warehouse-shell-publish.md).
