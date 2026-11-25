# ADR 5: Warehouse tables use business keys and no constraints

Status: accepted.

Context: the dimensions need a key that the facts can join on. The page https://learn.microsoft.com/en-us/fabric/data-warehouse/table-constraints (read 2026-11-25) says a primary key, a unique constraint and a foreign key are supported only with `NOT ENFORCED`. So a constraint in the DDL would be a note for the reader and not a check.

Options:

- Surrogate keys from an `IDENTITY` column. The key values would come from the engine, so the DuckDB twin could not produce the same rows.
- Business keys from the source data (`account_id`, `vendor_id`, `customer_id`, the date, `invoice_id`, period with account).
- Business keys plus `NOT ENFORCED` constraints as documentation.

Decision: business keys, no `IDENTITY` column and no constraint in the DDL. Integrity is checked by queries on the twin output. Trade-off: a later change of a business key in the source is not handled, and nothing in the Warehouse itself reports a duplicate.

Check: `tests/test_warehouse.py::test_every_sql_file_parses_and_lints_clean` fails on the word `IDENTITY` and on a constraint without `NOT ENFORCED`. `tests/test_warehouse.py::test_business_keys_are_unique` and `tests/test_warehouse.py::test_no_fact_row_points_at_a_missing_dimension_row` run the key queries on the synthetic fixture, and `tests/test_warehouse.py::test_the_orphan_query_finds_a_planted_orphan` shows the orphan query finds a planted row.

Consequence: the key queries run in DuckDB on the twin output only. They are not part of the load procedure and have not run on a Fabric Warehouse.
