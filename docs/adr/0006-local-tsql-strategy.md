# ADR 6: T-SQL is linted, parsed and partly run in DuckDB

Status: accepted.

Context: the Warehouse files are T-SQL for the Fabric Warehouse. This repo has no Fabric capacity, so nothing here can run them on the real engine. The limitations list on https://learn.microsoft.com/en-us/fabric/data-warehouse/tsql-surface-area (read 2026-11-25) names statements the Warehouse does not support.

Options:

- Run the files in a SQL Server container. SQL Server is another product, so the limitations list would still need its own check, and the tests would need a container runtime.
- Write the files and check nothing.
- Three local checks without a T-SQL engine: a lint for the listed unsupported features, a parse with the sqlglot T-SQL dialect, and a DuckDB twin of the SELECT statements.

Decision: the three local checks.

- Lint (`ledgerfabric.tsql.lint`): 10 rules, listed in [../warehouse.md](../warehouse.md). It is a scan of the text after comments and strings are blanked.
- Parse (`ledgerfabric.tsql.parse`): every file must parse as one statement.
- Twin (`ledgerfabric.twin`): the SELECT statements of the load procedure are kept as separate files in `warehouse_twin/`. sqlglot rewrites them to the DuckDB dialect and DuckDB runs them on the gold tables.

Trade-off: none of the three is the Fabric engine. A file that passes can still fail on Fabric, and DuckDB can give other rows than Fabric for the same SELECT. The `MERGE`, `DELETE` and `INSERT` statements are never run.

Complexity: the lint reads the text a fixed number of times, so it is O(n) for n characters. The cap is 200000 characters, and `tests/test_tsql.py::test_lint_stays_fast_on_long_hostile_text` runs it at the cap.

Check: `tests/test_tsql.py` has one fixture per rule, a clean fixture, a property test that inserts each forbidden feature into each Warehouse file, and a test that `lint` and `parse` raise only `TsqlError` on random text. `tests/test_warehouse.py::test_the_procedure_holds_each_twin_select_unchanged` ties the twin files to the procedure text.

Consequence: every Warehouse statement stays marked "not run" in the README until it runs on Fabric.
