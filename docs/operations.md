# Operations

Data quality checks, table maintenance, access files and monitoring. Nothing here has run on Microsoft Fabric. The checks and the maintenance step run in local Spark. The access files and the row level security SQL have never been sent to a service or run on an engine.

## Quality checks

The notebook `nb_quality` reads the table spec, runs every check on the lakehouse tables, prints one line per check and raises when any check does not pass. The pipeline runs it after the Warehouse step (see [pipeline.md](pipeline.md) and [adr/0014-quality-checks-in-code.md](adr/0014-quality-checks-in-code.md)). It declares `batch_id` because the pipeline passes it, but the checks read whole tables.

| Check | The number is |
| --- | --- |
| `silver_schema` | columns added, dropped or retyped in the silver tables against `config/tables.json`; columns that start with `_` are ignored |
| `silver_journal_not_empty` | 1 when `silver_journal_lines` has no row |
| `silver_values_present` | silver rows with a null in the key, in a `date` or `bigint` column, or in `account_id`, `customer_id`, `invoice_id`, `je_id`, `period` or `vendor_id`; in the text columns among these, a blank value counts too |
| `silver_keys_unique` | key values held by more than one row of a silver table |
| `silver_amounts_not_negative` | silver rows with a `bigint` column below zero |
| `silver_entries_balanced` | journal entries whose debit sum and credit sum differ |
| `silver_payments_have_invoice` | receipts and payments whose `invoice_id` matches no invoice |
| `gold_trial_balance_matches_silver` | rows found on one side only, between the gold table and the sums computed from silver |
| `gold_ap_open_items_match_silver` | the same for the open vendor invoices |
| `gold_ar_open_items_match_silver` | the same for the open customer invoices |

A changed gold row counts twice, once on each side. A check passes only with the number 0. A check that raises an error (for example on a missing table, or when it reads a lost data file) does not pass, and the other checks still run. Delta may answer a check from the statistics in its log without reading a file, so that check can pass although the file is gone. In the test lake, losing any one data file that a silver or gold table uses still makes at least one check raise an error (`tests/test_quality.py::test_every_lost_data_file_fails_the_run`). A gold table whose column names or types differ fails with `columns or types differ`. The step refuses to start when the session skips files (see below), and when the table spec does not hold exactly the five tables.

Checks: `tests/test_quality.py` holds one broken table or more for each check.

### Quality limits

- A passed run shows only that these 10 numbers are 0. It does not show that the data is right.
- The three gold checks compute gold from silver with a second copy of the rule. A rule that is wrong in both places passes.
- An invoice paid for more than its amount passes every check (`tests/test_quality.py::test_an_overpaid_invoice_passes_every_check`).
- A null or blank value in `line_no` or in a text column outside the list above is not counted. Blank means empty or made only of Unicode separator, control or format characters (`tests/test_quality.py::test_values_check_counts_a_blank_text`). The empty table check looks at the journal only.
- A receipt that names another customer than its invoice passes every check (`tests/test_quality.py::test_a_receipt_with_another_customer_passes_every_check`).
- Bronze, the stream table and the Warehouse are not checked by this step.
- Run time on large tables is not measured.

## Sessions that skip files

With `spark.sql.files.ignoreMissingFiles` or `spark.sql.files.ignoreCorruptFiles` set to `true`, Spark may skip a file and go on without its rows, and a write would then keep that result. The quality step, the maintenance step, the bronze load notebook, `merge_silver`, `build_gold`, `run_stream` and the full reload baseline in `benchmarks/baseline.py` refuse to start when either option is `true`, in any letter case and with spaces around it (`tests/test_session.py`, `tests/test_quality.py::test_a_session_that_skips_files_is_refused`, `tests/test_maintenance.py::test_a_session_that_skips_files_is_refused_before_anything_runs`). The options are read once at the start. A change during a step is not seen. `benchmarks/run.py` writes its bronze tables from rows in memory without this check; its merge, gold and full reload steps check.

## Sessions without ANSI mode

With `spark.sql.ansi.enabled` set to `false`, Spark turns a value that cannot be cast, such as the amount `12.5x`, into a null (`tests/test_session.py::test_without_ansi_mode_spark_turns_a_bad_amount_into_null`), and a merge would store it, also over a good value. `merge_silver`, `cast_strings`, `build_gold` and the full reload baseline in `benchmarks/baseline.py` refuse a session where the option is not `true`, in any letter case and with spaces around it (`tests/test_session.py::test_a_step_that_casts_or_adds_refuses_a_session_without_ansi_mode`, `tests/test_session.py::test_the_reload_refuses_a_bad_amount_before_it_writes_without_ansi_mode`, `tests/test_session.py::test_cast_strings_alone_refuses_a_session_without_ansi_mode`). A session that does not set the option keeps the default of the local Spark 4.1.0, which is accepted (`tests/test_session.py::test_a_session_that_leaves_ansi_mode_unset_is_accepted`). Defaults on other runtimes are not checked. The option is read at the start of `merge_silver`, `build_gold` and the baseline, and in `cast_strings`. A change during a step may not be seen. The bronze load, stream, quality and maintenance steps do not check this option.

## Table maintenance

The notebook `nb_maintenance` (not a pipeline step) runs `ledgerfabric.maintenance.maintain` on every table under `Tables/`: `OPTIMIZE` (compaction), then `VACUUM`. It prints, per table, the files compacted and written and the data files on disk before and after `VACUUM`.

- `retain_hours` is a whole number from 168 to 87600, default 168. Fewer than 168 is refused, also when the session turns the Delta safety check off.
- `VACUUM` deletes files in a table folder that the table does not use and that are older than the retention, including files Delta did not write (`tests/test_maintenance.py::test_optimize_compacts_and_vacuum_removes_only_old_unused_files`). The Delta docs say directories that begin with `_` are ignored; that is not tested here.
- Before anything is changed, the step refuses: a session that skips files (see above), a missing or empty tables folder, a linked tables folder, an entry that is not a folder with a `_delta_log`, a link anywhere inside a table folder, a table folder that holds another `_delta_log` further down (a nested table, `tests/test_maintenance.py::test_a_table_inside_a_table_is_refused_before_anything_runs`), and a table that sets `delta.deletedFileRetentionDuration`. Names that start with a dot directly under the tables folder are skipped.
- With the local Delta 4.1.0 and default settings the hours given to `vacuum` did not decide what was deleted, so the step turns `spark.databricks.delta.vacuum.retentionWindowIgnore.enabled` off for its call. See [adr/0016-vacuum-retention.md](adr/0016-vacuum-retention.md).
- A failure in one table stops the run. Tables handled before it stay changed (`tests/test_maintenance.py::test_tables_handled_before_a_failure_stay_changed`).

### Maintenance limits

- Not run on Fabric. The Fabric runtime uses another Delta version (see the spec), and its retention behavior is not checked.
- The step lists the tables folder with Python file calls, so it needs a path on the local file system. How the relative path `Tables` resolves for these calls in a Fabric notebook is not tried.
- The step looks at one table at a time. It does not check whether another table refers to files of this one, as a shallow clone does. Not tested.
- V-Order is a Fabric feature. The local run does not apply or test it. `Z-ORDER` is not used.
- The Delta docs say that time travel to versions older than the retention is lost after `VACUUM`, and that the retention must be longer than the longest running write and the longest stream lag. Neither is tested here, and no lock stops a writer during the step.
- Maintenance in schema folders (`Tables/<schema>/<table>`) is not supported: such a folder is refused.

## Workspace role assignments

`security/role_assignments.json` holds a list. Each entry has the shape of the request body of `POST https://api.fabric.microsoft.com/v1/workspaces/{workspaceId}/roleAssignments`: a `principal` with `id` and `type`, and a `role`. One request adds one entry. The outer key `roleAssignments` belongs to this repo. All ids are placeholders.

`ledgerfabric.security.load_role_assignments` accepts 1 to 1000 entries (the Learn page limits a workspace to 1,000 users or groups in roles), the roles `Admin`, `Member`, `Contributor` and `Viewer`, the types `User`, `Group` and `ServicePrincipal`, GUID ids and no id twice. The page also lists the types `ServicePrincipalProfile` and `EntireTenant`, which the loader refuses. The page says the caller needs the member role or higher. No code here sends the request.

## OneLake data access roles

`security/data_access_roles.json` has the shape of the request body of `PUT https://api.fabric.microsoft.com/v1/workspaces/{workspaceId}/items/{itemId}/dataAccessRoles`. It holds one role, `LedgerGoldReaders`, that permits `Read` on the three gold tables for one placeholder member.

Read this before sending it:

- The Learn page says the call creates, updates or deletes roles to match the payload. A role that is not in the file would be removed.
- A lakehouse starts with a `DefaultReader` role. The Learn page on the access control model says users who relied on it lose data access when it is deleted. This file does not hold it.
- The same page says workspace Admins, Members and Contributors keep access through their write permission. These roles do not limit them.
- The REST page offers `dryRun=true`. It has not been tried.

`ledgerfabric.security.load_access_roles` accepts 1 to 250 roles, names of 1 to 128 ASCII letters or digits that start with a letter and differ in more than letter case, 1 to 500 rules per role, effect `Permit`, one `Path` list of `/Tables/<name>` texts, the action `Read`, and 1 to 500 Microsoft Entra members per role. It refuses `constraints`, `fabricItemMembers` and the path `*`. It does not check that a table exists, or the limit on permissions per role.

The Learn page on lakehouse Git integration says these roles are stored in `data-access-roles.json` in the lakehouse folder, and marks that tracking as preview. This repo does not write that file, because its shape was not confirmed.

Both loaders open the file without following a link, require a regular file of at most 1000000 bytes of UTF-8 JSON and refuse duplicate keys. Checks: `tests/test_security.py`.

## Row level security

The files in `security/rls/`, in order: a schema `rls`, a mapping table `rls.account_access` (`user_name`, `account_id`), an inline table-valued function `rls.fn_account_filter` and the policy `rls.account_policy`, a filter predicate on `dw.fct_gl_line`. The filter is written to show a row when the mapping table holds the user name from `USER_NAME()` with that account or with `*`.

Status: **not run**. All four files pass the T-SQL lint. The sqlglot parser reads the first three as `CREATE` statements and keeps the policy as unread text, so the policy is only linted and compared with its expected text (`tests/test_security.py`).

Read this before running it:

- The Learn page says a policy applies to all users, `dbo` users too. With an empty mapping table the function returns no row, so nobody would see a row of the fact.
- The page says filter predicates also apply to `DELETE`. `dw.usp_load_ledger` deletes periods from `dw.fct_gl_line` and inserts them again. A load identity without a `*` row would likely leave hidden rows in place and insert them a second time. Give it a `*` row first. This is read from the documents, not observed.
- Who may write to `rls.account_access`, or alter or drop the policy, decides who sees what. The workspace roles page lists writing data warehouses for Admin, Member and Contributor, so do not treat the policy as a control against them.
- Only `dw.fct_gl_line` is filtered. The dimensions, the open item facts and the lakehouse gold tables are not. The page says row level security applies to queries on a Warehouse or SQL analytics endpoint.
- How user names compare (letter case) depends on the Warehouse collation, which is not checked.
- The example data access role member `33333333-3333-3333-3333-333333333333` is given `Read` on `gold_trial_balance`, so for such users the row filter on `dw.fct_gl_line` does not restrict the accounts they can read (`tests/test_security.py::test_the_example_role_reads_a_table_the_row_filter_does_not_cover`).
- No file here denies `SELECT` on `rls.account_access`, so Warehouse readers may be able to read the mapping (`tests/test_security.py::test_no_file_denies_select_on_the_mapping`). Not verified on an engine.
- The page describes side channel risks, for example errors that leak hidden values. Nothing here guards against them.

## Monitoring

The demo script can keep what each pipeline step did. `scripts/demo.py --records <new file>` writes the records of all runs as JSON: batch id, activity, status, seconds, rows, message and error code. It refuses a path that exists. `scripts/monitor.py <file>` prints the number of runs and failed runs, one line per activity (succeeded, failed, skipped, longest seconds, last row count) and one line per failed step. The last row count is the latest one recorded, so a later step without a count does not clear it (`tests/test_monitor.py::test_last_rows_stay_when_a_later_run_records_none`). A failed step line longer than 400 characters is cut and ends in `...`. It exits with 0 when no step failed, 1 when a step failed and 2 when the file cannot be used. The file may hold at most 1000000 bytes. The commands are in the README. Error messages in a records file may hold local paths or data values, so do not commit or share the file without reading it.

Checks: `tests/test_monitor.py`.

The script reads only these local records. It does not read Fabric. On Fabric, the Learn page on monitoring pipeline runs lists the Monitoring hub, workspace monitoring and pipeline run alerts among the options, and the REST call `GET https://api.fabric.microsoft.com/v1/workspaces/{workspaceId}/items/{itemId}/jobs/instances` lists job runs of an item with status and times. Neither is used or tried here. There is no alert and no schedule.

## Sources

Read 2026-11-25.

- https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/add-workspace-role-assignment
- https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-data-access-security/create-or-update-data-access-roles
- https://learn.microsoft.com/en-us/fabric/onelake/security/data-access-control-model
- https://learn.microsoft.com/en-us/fabric/onelake/security/create-manage-roles
- https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-git-deployment-pipelines
- https://learn.microsoft.com/en-us/fabric/data-warehouse/row-level-security
- https://learn.microsoft.com/en-us/sql/t-sql/statements/create-security-policy-transact-sql
- https://learn.microsoft.com/en-us/fabric/fundamentals/roles-workspaces
- https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-table-maintenance
- https://learn.microsoft.com/en-us/fabric/data-factory/monitor-pipeline-runs
- https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/list-item-job-instances
- https://docs.delta.io/delta-utility/
- https://docs.delta.io/optimizations-oss/

Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.
