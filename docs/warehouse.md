# Warehouse layer

`workspace/wh_ledger.Warehouse/` holds the Warehouse item. Nothing here has run on Microsoft Fabric or on any T-SQL engine. The files are linted, parsed and partly run in DuckDB, which is another dialect.

## Files

- `workspace/wh_ledger.Warehouse/Security/dw.sql`: the schema `dw`.
- `workspace/wh_ledger.Warehouse/dw/Tables/`: 7 tables, one file each.
- `workspace/wh_ledger.Warehouse/dw/StoredProcedures/usp_load_ledger.sql`: the load procedure `dw.usp_load_ledger`.
- `warehouse_twin/`: 7 SELECT files, one per table. Each is the SELECT that feeds that table inside the procedure.

| Table | One row per | Read from |
| --- | --- | --- |
| `dim_account` | account | `gold_trial_balance` |
| `dim_vendor` | vendor that had an open invoice at some load | `gold_ap_open_items` |
| `dim_customer` | customer that had an open invoice at some load | `gold_ar_open_items` |
| `dim_date` | invoice date or due date of an invoice that was open at some load | `gold_ap_open_items`, `gold_ar_open_items` |
| `fct_gl_line` | period and account (trial balance) | `gold_trial_balance` |
| `fct_ap_open` | open vendor invoice | `gold_ap_open_items` |
| `fct_ar_open` | open customer invoice | `gold_ar_open_items` |

Every column is `NOT NULL`, money is `BIGINT` cents, and no table has an `IDENTITY` column or a constraint. Keys are business keys, see [adr/0005-warehouse-business-keys.md](adr/0005-warehouse-business-keys.md).

## Grain notes

- `dim_vendor`, `dim_customer` and `dim_date` are built from the open item gold tables only. Each load adds the keys that have an open invoice in gold at that load. The dimension `MERGE` has no `WHEN NOT MATCHED BY SOURCE` clause and no other statement deletes from a dimension, so a key stays after its invoices are paid.
- `first_invoice_date` and `last_invoice_date` are the dates of the open invoices at the last load where the key had any. They are not dates of all invoices, and they can be out of date for a key whose invoices are all paid.
- `dim_date` is not a calendar: it holds the invoice and due dates of invoices that were open at some load.
- `fct_gl_line` holds trial balance rows from `gold_trial_balance`: one row per period and account with the debit, credit and balance sums. It holds no journal lines, although the name says line.
- `dim_account` is built from `gold_trial_balance`, so it holds only accounts with postings.

Check: the twin SELECT files in `warehouse_twin/` show the source tables, and `tests/test_docs.py::test_the_warehouse_grain_notes_follow_the_twin_selects` fails if a dimension twin reads another table. `tests/test_warehouse.py::test_the_procedure_deletes_no_dimension_row` fails if the procedure gets a `NOT MATCHED BY SOURCE` clause or a delete on a dimension.

## Load procedure

`dw.usp_load_ledger` is written as one transaction that reads the lakehouse gold tables by the three-part names `ledger.dbo.gold_*`:

- Dimensions: one `MERGE` each. A matched row with changed values is updated and a new key is inserted. No row is deleted, so a key that leaves gold stays in the dimension. The `MERGE` has no order guard, because its source is the whole current gold table and not a batch.
- `fct_gl_line`: rows of every period found in `gold_trial_balance` are deleted, then all gold rows are inserted. A period that leaves gold stays in the fact.
- `fct_ap_open` and `fct_ar_open`: all rows are deleted and inserted again. These two tables hold the current open items and have no period column, so they are reloaded in full and not by period.

Check: `tests/test_warehouse.py::test_the_procedure_merges_dimensions_and_reloads_facts` and `tests/test_warehouse.py::test_the_procedure_deletes_before_it_inserts_inside_one_transaction` read these statements from the parsed file.

## What is checked locally

| Check | What it shows | Test |
| --- | --- | --- |
| Lint | No file uses one of the 10 lint rules below | `tests/test_warehouse.py::test_every_sql_file_parses_and_lints_clean` |
| Parse | sqlglot reads each file with its T-SQL dialect as one statement, with no part left as raw text | same test |
| Names | Each file creates the object it is named after | `tests/test_warehouse.py::test_each_object_file_creates_the_object_it_is_named_after` |
| Same text | Each twin SELECT is inside the procedure unchanged, and its columns match the table DDL in order | `tests/test_warehouse.py::test_the_procedure_holds_each_twin_select_unchanged`, `tests/test_warehouse.py::test_table_columns_match_the_twin_select_in_order` |
| Twin on hand-built rows | The twin SELECTs give hand-derived rows in DuckDB, with a duplicate invoice and a NULL date in the input | `tests/test_warehouse.py::test_twin_on_hand_built_rows_gives_hand_derived_tables` |
| Twin equals gold | On the synthetic fixture the fact twins equal the gold tables read with Spark, and the dimension twins equal values derived in Python | `tests/test_warehouse.py::test_twin_facts_equal_the_lakehouse_gold`, `tests/test_warehouse.py::test_twin_dimensions_equal_values_derived_in_python` |
| Keys | In the twin output of the fixture no fact row lacks its dimension row, business keys are unique and debits equal credits per period | `tests/test_warehouse.py::test_no_fact_row_points_at_a_missing_dimension_row`, `tests/test_warehouse.py::test_business_keys_are_unique`, `tests/test_warehouse.py::test_debits_equal_credits_and_open_items_add_up` |
| Pipeline step | The local pipeline run takes the `wh_load_ledger` step and its failure branch | `tests/test_local_run.py::test_every_batch_runs_clean`, `tests/test_local_run.py::test_warehouse_failure_takes_its_failure_branch` |

The twin works like this: `ledgerfabric.twin.load_gold` copies the three gold Delta tables into an in-memory DuckDB database, `ledgerfabric.tsql.to_duckdb` rewrites each twin file from T-SQL to the DuckDB dialect with sqlglot and drops the `ledger.dbo.` prefix, and `ledgerfabric.twin.run_twin` runs the 7 SELECTs.

## What never ran

- The table DDL and `CREATE SCHEMA` on any engine.
- `dw.usp_load_ledger`: its `MERGE`, `DELETE` and `INSERT` statements and its transaction are parsed and linted only. Updating a changed dimension row, keeping old rows and reloading facts are read from the text, not observed.
- The three-part names that read the lakehouse from the Warehouse.
- The pipeline activity `wh_load_ledger` on Fabric. Locally that step runs the twin SELECTs and reports `twin selects ran in DuckDB, the procedure itself did not run`.
- Git sync of the Warehouse folder. The folder layout is not confirmed by an export, see [adr/0001-item-layout-checker.md](adr/0001-item-layout-checker.md).

A twin that passes shows that the SELECT logic gives the expected rows in DuckDB after translation. It does not show that a Fabric Warehouse returns the same rows. One known place where dialects can differ is `LEFT(CAST(d AS VARCHAR(10)), 7)` in `dim_date`, which depends on how a date is written as text.

## Lint rules

`ledgerfabric.tsql.lint(text)` returns findings with a line number, a rule name and a message. The rules come from the limitations list on https://learn.microsoft.com/en-us/fabric/data-warehouse/tsql-surface-area and from https://learn.microsoft.com/en-us/fabric/data-warehouse/table-constraints (both read 2026-11-25).

| Rule | Flags |
| --- | --- |
| `create_user` | `CREATE USER` |
| `enforced_constraint` | `PRIMARY KEY`, `FOREIGN KEY`, `REFERENCES` or `UNIQUE` with no `NOT ENFORCED` in the same clause |
| `for_xml` | `FOR XML` |
| `isolation_level` | `SET TRANSACTION ISOLATION LEVEL` |
| `materialized_view` | `CREATE MATERIALIZED VIEW` |
| `recursive_query` | a common table expression that reads itself |
| `set_rowcount` | `SET ROWCOUNT` |
| `synonym` | `CREATE SYNONYM` |
| `trigger` | `CREATE TRIGGER`, `ALTER TRIGGER` |
| `vector_type` | a column of type `vector(n)` |

Check: `tests/tsql/` has one file per rule and one clean file. `tests/test_tsql.py::test_property_a_forbidden_feature_in_a_template_is_always_flagged` puts each rule file into each Warehouse and twin file at a random line, in upper or lower case and with spaces, tabs, line breaks or comments between the words, and requires a finding of that rule on the inserted lines.

## Lint limits

- The lint is a text scan, not a parser. It blanks comments (nested block comments too) and string literals, and reads a name in brackets or double quotes as a name, never as a keyword.
- Text inside a string is not read, so dynamic SQL such as `EXEC('CREATE USER u')` is not flagged (`tests/test_tsql.py::test_known_miss_text_inside_a_string_is_not_read`).
- Only the 10 rules above are checked. The two pages list more limits, which are not checked. The `NONCLUSTERED` word that the constraints page asks for is not checked.
- `recursive_query` finds the name of a common table expression after `FROM`, `JOIN`, `APPLY`, `USING` or a comma of a `FROM` list inside its own body. A name written with a schema in front is read as a table.
- `CREATE UNIQUE INDEX` is not flagged by `enforced_constraint`, and `REFERENCES` followed by `ON` or `TO` is read as a permission.
- An unclosed block comment hides the rest of the file. An unclosed string hides nothing.
- Keywords are matched in any letter case, with any white space between words. The text may hold at most 200000 characters. `tests/test_tsql.py::test_lint_stays_fast_on_long_hostile_text` runs the lint on text of that length.

## Twin limits

- The gold rows are inserted into DuckDB one by one, with no row cap. Speed is not measured.
- The twin holds the SELECT statements only. The `MERGE`, `DELETE` and `INSERT` logic around them is not run anywhere.
- The twin does not enforce `NOT NULL` or key rules. A NULL date in gold gives a NULL row in the `dim_date` twin and a duplicate invoice stays duplicated (`tests/test_warehouse.py::test_twin_on_hand_built_rows_gives_hand_derived_tables`). On the fixture the twin output has no NULL (`tests/test_warehouse.py::test_twin_output_of_the_fixture_has_no_null`).
- The real procedure has `NOT NULL` columns. What it does with a NULL `due_date` in gold is not run here or on Fabric, and the twin does not show it.
- T-SQL and DuckDB differ in two ways that the twin does not hide. `7 / 2` is 3 in T-SQL (integer division) and 3.5 in DuckDB, and `LEN('ab  ')` ignores trailing spaces in T-SQL (2) and counts them in DuckDB (4). The shipped twin SELECTs use no slash (`tests/test_tsql.py::test_the_shipped_twin_selects_use_no_slash`). The T-SQL values are not run here. The DuckDB values are pinned in `tests/test_tsql.py::test_to_duckdb_divides_integers_like_duckdb_not_like_t_sql`.
- The twin drops the schema name from tables. A twin file that uses one table name with two schemas is refused.
- `MERGE` and `BEGIN TRANSACTION` in the procedure were not checked against the Fabric surface area page by a test. Only the rules in the lint table below are.
- Gold columns of type string, bigint, date and int are copied. Another type stops the twin with an error that names the column.
- A twin file must be one SELECT without `INTO`. A SELECT that sqlglot cannot write for DuckDB (for example one with `FOR JSON`) is refused (`tests/test_tsql.py::test_to_duckdb_refuses_what_it_cannot_translate`). It is read without following a link, must be a regular file and may hold at most 100000 bytes.
- The local pipeline step runs the twin only for `[dw].[usp_load_ledger]`. The name is matched exactly, letter case included. Another procedure in the workspace is refused with `has no local twin`.

Decisions: [adr/0004-gold-in-lakehouse.md](adr/0004-gold-in-lakehouse.md), [adr/0005-warehouse-business-keys.md](adr/0005-warehouse-business-keys.md), [adr/0006-local-tsql-strategy.md](adr/0006-local-tsql-strategy.md).
