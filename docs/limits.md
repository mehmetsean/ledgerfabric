# Limits

The detailed limits of ledgerfabric. The short list is in the [README](../README.md#limits). All data is synthetic. Nothing has run on Microsoft Fabric.

`.venv/bin/python scripts/reproduce_readme.py --check` checks the numbers on this page, apart from the exempt phrases listed with reasons in the script and the file paths of decision records that exist.

## Item folders and notebooks

- The item checker is modeled on the Microsoft Learn pages listed in [docs/adr/0001-item-layout-checker.md](adr/0001-item-layout-checker.md). It has not been compared with a real export. The Warehouse folder layout is checked only loosely, and folders that hold items are not supported.
- The notebook cell markers are modeled on the Fabric style and are not checked against a real export, see [docs/adr/0002-notebook-source-format.md](adr/0002-notebook-source-format.md).
- The local Delta version is 4.1.0, see [docs/adr/0013-local-stack-pin.md](adr/0013-local-stack-pin.md).

## Lakehouse

- Silver `_batch_seq` is the highest sequence loaded for a key: an identical row at a higher sequence moves it up and counts as updated (`tests/test_lakehouse.py::test_an_equal_row_at_a_higher_sequence_advances_the_sequence`). When separate loads have the same sequence and different content it depends on the load order, so order checks compare the table columns without it. See [shim.md](shim.md) for the path mapping limits.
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
- The batch file rules of the bronze load (`ledgerfabric.shim` runs the notebook) are in [shim.md](shim.md).
- Open items: an invoice paid for more than its amount is dropped from the open items list, and a payment or receipt whose invoice id matches no invoice is ignored (`tests/test_lakehouse.py::test_gold_open_items_edge_cases`).
- The bronze file hash and period scoped gold from the spec are not built.
- The order test loads all 6 orders of 3 batches, not larger sets.
- The equality check compares the final state only, not the state after each batch.

## Pipeline and deploy

- The pipeline `parameters` block and the `TridentNotebook` and `Fail` activity shapes are written from the Microsoft Learn definition pages and the Data Factory style; they are not confirmed by an export or by a Fabric run, see [pipeline.md](pipeline.md) and [docs/adr/0007-pipeline-json-validator.md](adr/0007-pipeline-json-validator.md).
- The proof script has never run on Microsoft Fabric, so no run has passed the pipeline step there. Its request shapes are read from Microsoft Learn pages or not confirmed at all. A failed environment publish would stop it at the deploy step. The environment asks for the Fabric runtime with the Python and Spark versions of the local stack, and its wheel leaves out the Spark stack requirements that the runtime provides; the runtime versions, their source and the Delta version gap are in [proof.md](proof.md). The environment format, the library install and the Spark and Delta API compatibility are not checked on Fabric.
- The schedule file format is not confirmed by Fabric. A test runs the offline validator of fabric-cicd 1.4.0 on `parameter.yml` for PPE and PROD; no deploy confirms the file. The deploy wrapper never ran against a real workspace, see [deploy.md](deploy.md).

## Warehouse

- The pipeline step `wh_load_ledger` runs only the DuckDB twin locally. The procedure, its `MERGE`, `DELETE` and `INSERT` statements and the table DDL are linted and parsed, never run. The shape of the stored procedure activity in the pipeline JSON is written from the Data Factory style and is not confirmed by an export.
- The pinned fabric-cicd version publishes the Warehouse as a shell only (`SHELL_ONLY_PUBLISH` in its `constants.py`, used by `_publish_item` in `fabric_workspace.py`; read in the code, not run; check: `grep -n SHELL_ONLY_PUBLISH <folder>/constants.py <folder>/fabric_workspace.py`, with the package folder from [deploy.md](deploy.md)). A deploy therefore creates no `dw` table and no `dw.usp_load_ledger`, and in a proof run `wh_load_ledger` is expected to fail and `nb_quality` not to run. The proof run reports that as `result: unverified: known limit`, not as a pass of the pipeline, and does not check the cause of the failure; the error is kept in the evidence. The planned next step is a proof step that creates the tables and the procedure through the Warehouse SQL endpoint before the pipeline starts; it is planned to need a TDS driver. See [docs/adr/0018-warehouse-shell-publish.md](adr/0018-warehouse-shell-publish.md).
- In that known limit case the proof run also accepts a failed `wh_load_ledger` when the activity runs hold no `fail_warehouse` entry, because it is not confirmed whether Fabric lists that failure path (`tests/test_proof_steps.py::test_a_warehouse_shell_failure_is_the_known_limit`). This rule is planned to be tightened after the first real run.
- T-SQL integer division and `LEN` differ in DuckDB: `7 / 2` is 3 in T-SQL and 3.5 in DuckDB, and `LEN` ignores trailing spaces only in T-SQL. The shipped twin SELECTs use no slash. The T-SQL values are not run here. See [warehouse.md](warehouse.md).
- The T-SQL lint is a text scan with 10 rules and does not read text inside strings.
- DuckDB is another dialect than the Fabric Warehouse. See the limits in [warehouse.md](warehouse.md) and the decisions in [docs/adr/0004-gold-in-lakehouse.md](adr/0004-gold-in-lakehouse.md), [docs/adr/0005-warehouse-business-keys.md](adr/0005-warehouse-business-keys.md) and [docs/adr/0006-local-tsql-strategy.md](adr/0006-local-tsql-strategy.md).
- `dim_vendor`, `dim_customer` and `dim_date` are built from the open item gold tables only. The load deletes no dimension row, so they hold every key that had an open invoice at some load, also after it is paid, and the invoice dates of a paid key can be out of date. `dim_date` holds invoice and due dates of invoices that were open at some load. `fct_gl_line` holds trial balance rows (period and account sums), not journal lines. See [warehouse.md](warehouse.md#grain-notes).
- The open item facts `fct_ap_open` and `fct_ar_open` are reloaded in full, not by period, because they have no period column.

## Real time and operations

- The stream drops late events without keeping a copy, and which ones are dropped depends on how events are grouped into files. See [realtime.md](realtime.md) and [docs/adr/0010-streaming-in-spark.md](adr/0010-streaming-in-spark.md).
- The KQL check is not a parser: query operators, query column names and column types of the update policy function are not checked, and some valid forms are refused. The queryset file name and data source shape differ between Microsoft Learn pages, see [realtime.md](realtime.md) and [docs/adr/0009-kql-structure-check.md](adr/0009-kql-structure-check.md).
- The quality checks, the retention rule of the maintenance step and the row level security SQL have limits, see [operations.md](operations.md).

## Number check

- What the number check computes again and what it only compares with a record is in [benchmark.md](benchmark.md#how-the-number-check-works).
- The number check compares text. It does not judge whether a sentence around a number is right.
- The number check looks only for digits and for the number words listed as `WORDS` and `MORE_WORDS` in `scripts/reproduce_readme.py`, not inside a longer word (an underscore or a digit next to a word does not hide it). Other forms, such as hundreds, thousands, billion, tenfold, doubled, third, quarter, dozens, both, couple or a fraction sign, are not seen.
