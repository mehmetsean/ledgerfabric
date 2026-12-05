# Proof script for a real Fabric workspace

The proof script has never run against Microsoft Fabric. Every request it makes was tested only against a fake Fabric service in the tests. No workspace was created, no deploy was sent and no pipeline job was started by this repo.

The code is in five modules: `ledgerfabric.proof_http` (the HTTP layer, tokens and address checks), `ledgerfabric.proof_steps` (one function per Fabric request), `ledgerfabric.proof_counts` (the expected and the read row counts), `ledgerfabric.proof_build` (the folders a real run deploys and uploads) and `ledgerfabric.proof` (the run, the input checks, the evidence folder and the command line).

## Dry run

`make proof-plan` runs `python -m ledgerfabric.proof` with no options. It prints the ordered plan, reads no environment variable and sends nothing (`tests/test_proof.py::test_the_dry_run_prints_the_plan_and_touches_nothing`, where the fake transport and the fake environment fail the test on any use). It reads one file of the workspace folder: the queryset, to count its queries. The output for the shipped folder is:

```
dry run: nothing is sent and no credential is read
1 create workspace ledgerfabric-proof-<16 hex digits> on FABRIC_CAPACITY_ID
2 deploy workspace/ with fabric-cicd for environment PPE
3 upload --files to the Files folder of lakehouse ledger (needs schema/tables.json and one folder batches/<batch_id>/)
4 run pipeline pl_ledger_daily (jobType Pipeline) with batch_id set to <batch_id>, poll for up to 60 minutes, read the activity runs
5 row counts from the Delta logs of the lakehouse tables through OneLake: bronze and silver against batches/<batch_id>/, gold tables must exist
6 run the 3 queries of qs_events on kdb_events and expect 1, 0 and 0 rows (no step loads events)
7 delete the workspace in a finally block and confirm it is gone
8 write the evidence folder under --evidence
a real run needs --execute, --files, --evidence, --confirm and FABRIC_TENANT_ID, FABRIC_CLIENT_ID, FABRIC_CLIENT_SECRET, FABRIC_CAPACITY_ID
```

`--environment PROD` changes line 2 (`tests/test_proof.py::test_the_dry_run_names_the_chosen_environment`). A broken queryset ends the dry run with one line and exit code 2 (`tests/test_proof.py::test_the_plan_names_a_broken_queryset`).

## What `--execute` would do

A real run needs `--execute`, `--files <folder>`, `--evidence <folder>` and `--confirm <capacity id>`. `--files`, `--evidence` and `--confirm` without `--execute`, or `--execute` without all three, is a usage error with exit code 2 (`tests/test_proof.py::test_usage_errors_exit_2_with_a_clean_line`).

Credentials come only from these environment variables:

- `FABRIC_TENANT_ID`: the tenant id, a GUID
- `FABRIC_CLIENT_ID`: the app id of a service principal, a GUID
- `FABRIC_CLIENT_SECRET`: a client secret of that service principal
- `FABRIC_CAPACITY_ID`: the capacity to put the workspace on, a GUID

A missing or blank variable gives one line that names the missing variables, never their values, and exit code 2. So does a value that is not a GUID, and so does any of these variables when it is set, in any letter case: `FABRIC_API_ROOT_URL` and `DEFAULT_API_ROOT_URL` (fabric-cicd reads them to send its requests to another address), `HTTPS_PROXY`, `HTTP_PROXY` and `ALL_PROXY` (a proxy would see the requests of fabric-cicd), `REQUESTS_CA_BUNDLE` and `CURL_CA_BUNDLE` (they change which certificates are trusted), and `FABRIC_CICD_HTTP_TRACE_ENABLED`, `FABRIC_CICD_HTTP_TRACE_FILE` and `FABRIC_CICD_FILE_LOGGING_ENABLED` (they make fabric-cicd write requests or logs to files) (`tests/test_proof.py::test_credential_problems_exit_2_before_any_request`). `--confirm` must repeat the capacity id (`tests/test_proof.py::test_the_confirm_value_must_repeat_the_capacity`), and the run prints the capacity and the new workspace name as its first line (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`). The secret is sent only in the token request body; tests check that it is in no printed line and no evidence file (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`). An Azure CLI login is not coded.

Before the first request the run checks the workspace folder with the same checks as the deploy wrapper (`tests/test_proof.py::test_a_broken_workspace_folder_stops_before_any_request`), that the environment `env_ledgerfabric` holds the package wheel (see below, `tests/test_proof_counts.py::test_a_workspace_without_the_wheel_stops_before_any_request`), that fabric-cicd can be imported (`tests/test_proof.py::test_a_missing_fabric_cicd_stops_before_any_request`), the `--files` folder, the expected row counts and the `--evidence` folder (see below). Any problem there ends the run with exit code 2 and no request.

The `--files` folder is uploaded as it is to the `Files` folder of the lakehouse `ledger`. It must hold `schema/tables.json` and exactly one folder `batches/<batch_id>/` with at least one CSV file, where `<batch_id>` is `batch_`, 1 to 7 digits and an optional `_YYYY-MM` with a month from 01 to 12 (for example `batch_001_2025-01`), or `batch_` and a date `YYYYMMDD` from the year 1000. The run passes that name as the pipeline parameter `batch_id`. It may hold at most 200 files, 64 MiB in total, each file from 1 byte to 16 MiB, names of letters, digits, `_`, `.` and `-` that do not start with a dot, and folders at most 4 levels deep. Links, empty files, hidden names such as `.DS_Store` and other special files are refused (`tests/test_proof.py::test_the_files_folder_is_checked_before_any_request`). It must also hold one CSV file for each table of `schema/tables.json`, named `batches/<batch_id>/<table>.csv`, because the expected row counts are read from them. `schema/tables.json` must name 1 to 20 tables, each with a name of ASCII letters, digits and `_` and a `key` (`tests/test_proof_counts.py::test_a_files_folder_without_a_table_file_stops_before_any_request`).

## Folders for a real run

The shipped `workspace/` folder holds the environment `env_ledgerfabric` without the package. The wheel is built, never committed (`.gitignore` holds `*.whl`). `make proof-files` builds both folders a real run needs:

1. `uv build --wheel --out-dir out/proof-wheel` builds the `ledgerfabric` wheel.
2. `python -m ledgerfabric.proof_build --wheel-dir out/proof-wheel --out out` copies `workspace/` to `out/proof-workspace/` and `deploy/` to `out/deploy/`, puts the wheel into `env_ledgerfabric.Environment/Libraries/CustomLibraries/` of the copy only, and writes `out/proof-files/` with `schema/tables.json` (a copy of `config/tables.json`) and the first batch of 1 month of synthbiz data, seed 42, split by the batch splitter that the tests and `make demo` use.

The build refuses to write over an existing `out/proof-files`, `out/proof-workspace` or `out/deploy` folder, and needs the wheel named `ledgerfabric-<version>-py3-none-any.whl` for the version of the checkout. It refuses a `deploy/` folder that is a link or holds a link (`tests/test_proof_build.py::test_the_build_refuses_links_in_the_deploy_folder`), and checks the copied folder with the item checker. Each problem ends it with one line and exit code 1 (`tests/test_proof_build.py`). A real run then takes `--workspace out/proof-workspace --files out/proof-files`. The wheel step needs uv and was not run in CI; the tests use a stand-in wheel file.

The run checks that `Libraries/CustomLibraries/` of the environment holds exactly that wheel and nothing else.

The steps, in order:

1. Create a workspace named `ledgerfabric-proof-` and 16 random hex digits on the capacity. Its id is printed at once.
2. Deploy the workspace folder through the existing fabric-cicd wrapper (`ledgerfabric.deploy.deploy`, see [deploy.md](deploy.md)) with a credential object that gets its token through the same HTTP layer and gives out only the Fabric API scope (`tests/test_proof_http.py::test_the_credential_fits_the_azure_protocol_and_only_the_fabric_scope`). Then list the items of the workspace and check that every item folder of the workspace folder is there, by type and name (`tests/test_proof_run.py::test_a_deploy_that_leaves_out_items_fails_the_run`).
3. Upload each file with three OneLake requests: create, append, flush (`tests/test_proof_steps.py::test_upload_creates_appends_and_flushes_each_file`). Each file is opened again at upload time through folder descriptors that follow no link at any level, and its size and the running total are checked again (`tests/test_proof_steps.py::test_read_under_refuses_a_linked_folder_part`, `tests/test_proof_steps.py::test_upload_rechecks_the_total_size`).
4. Start the pipeline `pl_ledger_daily` with the body `{"executionData": {"parameters": {"batch_id": "<batch_id>"}}}` (`tests/test_proof_steps.py::test_start_job_reads_the_job_id_and_wait`), print the job id, then poll its status. The first wait is the `Retry-After` value of the start reply, and each later wait is the `Retry-After` value of the last status reply; a missing or unreadable value means 30 seconds, and a value is clamped to 5 to 60 seconds (`tests/test_proof_http.py::test_retry_after_is_read_as_digits_and_clamped`). The poll ends on `Completed`, `Failed`, `Cancelled` or `Deduped`, stops on any other status, and gives up after 60 minutes (`tests/test_proof_steps.py::test_poll_stops_at_the_deadline`). Then read the activity runs of the job.
5. Read the row counts of the lakehouse tables from their Delta logs through OneLake: for each table, `GET Tables/<table>/_delta_log/<version, 20 digits>.json` from version 0 until a read answers 404, at most 100 commits. The count is the sum of `numRecords` in the stats of each added file that no later `remove` takes out, less the `cardinality` of its deletion vector (`tests/test_proof_counts.py::test_deletion_vectors_subtract_their_rows`). When version 0 answers 404, the run reads `_delta_log/_last_checkpoint`: a table without it is missing, and a table with it fails the step with `the log of <table> starts after a checkpoint; not read` (`tests/test_proof_counts.py::test_a_log_that_starts_after_a_checkpoint_is_refused`). Checkpoint files are never read. Paths of added and removed files are compared after URL decoding (`tests/test_proof_counts.py::test_paths_are_compared_after_url_decoding`). A `remove` that names no live file (path and deletion vector) fails the step with `a remove names a file that is not in the table` (`tests/test_proof_counts.py::test_a_remove_of_an_unknown_path_is_refused`). Log lines are split on line feeds only, so a raw U+2028 inside a JSON string does not split a line (`tests/test_proof_counts.py::test_lines_split_only_on_newline`). A test runs the bronze and silver notebooks locally on a batch, serves their real log files through the fake service and compares the counts with Spark and with the expected counts; three more tests read real logs of a bronze rerun that overwrites its batch with `replaceWhere`, with deletion vectors and with a checkpoint after 12 commits (`tests/test_proof_logs.py`). These are logs written by local delta-spark, not by Fabric. The expected counts come from the `--files` batch: for each table of `schema/tables.json`, bronze is the number of data lines of its CSV file and silver the number of distinct key values (`tests/test_proof_counts.py::test_expected_counts_are_rows_and_distinct_keys_of_the_batch`). The gold tables `gold_trial_balance`, `gold_ar_open_items` and `gold_ap_open_items` must exist; their counts are recorded and not compared. The step fails on any other count or a missing table (`tests/test_proof_counts.py::test_a_wrong_row_count_fails_the_run_and_the_queries_still_run`). An added file without stats, a log line that is not one JSON action, repeated keys, `NaN`, a count that is not a whole number of 0 or more and a log of 100 or more commits each fail the step with one line (`tests/test_proof_counts.py::test_a_broken_log_is_one_clean_error`, `tests/test_proof_counts.py::test_a_log_at_the_commit_cap_is_refused`). A failed row count step does not stop the queries of step 6 (`tests/test_proof_counts.py::test_a_broken_log_fails_only_the_row_count_step`).
6. Read the query address of the Eventhouse `eh_ledger` and run each query of the queryset `qs_events` on the database `kdb_events`. No step of the run loads events, so the expected row counts are 1, 0 and 0: `events_received` is a count and is expected to return one row, and the two grouped queries are expected to return none; what Fabric returns is not checked. The step fails on any other count (`tests/test_proof_run.py::test_a_wrong_kql_row_count_fails_the_run`). This step is designed to show that the queries run on the engine, not that the numbers match.
7. In a `finally` block, print a `cleanup:` line that names the workspace and the capacity, then delete the workspace and confirm it is gone.
8. Write the evidence folder.

The activity runs are judged by the rules in [docs/adr/0018-warehouse-shell-publish.md](adr/0018-warehouse-shell-publish.md). `nb_bronze_load`, `nb_silver_merge` and `nb_gold_build` must each be listed and `Succeeded` (`tests/test_proof_steps.py::test_a_missing_lakehouse_notebook_fails`, `tests/test_proof_steps.py::test_a_failed_lakehouse_notebook_fails`). fabric-cicd 1.4.0 publishes the Warehouse as a shell only (see the risks below), so `wh_load_ledger` is expected to fail on a first run. A run where every `wh_load_ledger` run is `Failed`, `nb_quality` is missing or `Skipped` and no other activity breaks the rules marks the steps `run pipeline` (when the job status is `Failed`) and `activity runs` as `known limit` (`tests/test_proof_steps.py::test_a_warehouse_shell_failure_is_the_known_limit`). That is not a pass of the whole pipeline: the Warehouse load and the quality notebook are not proven. Any other status that is not expected, including one of an activity the pipeline does not have, fails the run (`tests/test_proof_steps.py::test_an_unknown_extra_failure_fails`).

Which statuses Fabric reports here is not confirmed: whether activities that did not run are listed at all, whether they show as `Skipped`, and which status a `Fail` activity that ran gets. The verdict accepts a missing or `Skipped` entry for activities that did not run, and `Succeeded`, `Failed` or `Skipped` for `fail_warehouse` in the known limit case (`tests/test_proof_steps.py::test_fail_activities_reported_as_skipped_still_pass`).

A pipeline status other than `Completed` outside that case, or activity runs that are missing or break the rules, fail the run, and the run still reads the activity runs, the row counts and runs the queries (`tests/test_proof_run.py::test_a_failed_pipeline_still_reads_runs_queries_and_deletes`, `tests/test_proof_run.py::test_no_activity_runs_fail_the_run`). Any other error stops the later steps; the delete and the evidence still run. An error raised by fabric-cicd is shown by its class name only (`tests/test_proof_run.py::test_a_deploy_error_is_named_by_type_and_the_workspace_is_deleted`). An interrupt (Ctrl-C) during the run still deletes the workspace and writes the evidence, then stops the program (`tests/test_proof_run.py::test_an_interrupt_still_deletes_and_writes_evidence`).

Exit codes: 0 when every step is ok, the delete is confirmed and the evidence is written; 3 when the only steps that are not ok are marked `known limit`; 1 when any step failed; 2 for a usage error or a problem found before the first request. The last line of every real run is `result: passed`, `result: passed with known limit` or `result: failed` (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`). With the known limit, a line `known limit: warehouse published as a shell by fabric-cicd 1.4.0, see ADR 18` comes right before it (`tests/test_proof_run.py::test_a_warehouse_shell_failure_passes_with_the_known_limit`).

## Delete guard

The delete refuses any name that is not `ledgerfabric-proof-` followed by exactly 16 lower case hex digits, before any request. It also reads the workspace by its id first and refuses when that id holds another name. A hypothesis test compares the guard with a plain reference on random text, near-miss names and valid names (`tests/test_proof_delete.py::test_the_name_guard_agrees_with_a_plain_reference`), and another checks that no request is sent for any name without the prefix (`tests/test_proof_delete.py::test_delete_sends_nothing_for_a_name_without_the_prefix`). The workspace counts as gone when a read of its id answers 404. A 200 answer means it is still there: the run reads it again every 10 seconds for up to 300 seconds (`tests/test_proof_delete.py::test_delete_polls_until_404_within_the_deadline`, `tests/test_proof_delete.py::test_delete_reports_a_workspace_that_never_goes_away`). Any other answer fails the delete step (`tests/test_proof_delete.py::test_delete_stops_on_another_status_after_the_delete`). The read before the delete must answer 200 with the same name; any other answer, 404 included, fails the delete step without a delete request (`tests/test_proof_delete.py::test_delete_fails_when_the_workspace_is_gone_before_the_delete`).

When the create gave no workspace id (an error reply, a timeout, a reply that fails a check, or Ctrl-C after the request), the run lists the workspaces (paged, at most 20 pages) and looks for the exact random name. No match means nothing was created (`tests/test_proof_run.py::test_a_refused_create_looks_up_the_name_and_finds_nothing`). One match is deleted through the same guard (`tests/test_proof_run.py::test_a_create_that_made_the_workspace_and_then_failed_is_cleaned_up`, `tests/test_proof_run.py::test_an_interrupt_right_after_the_create_still_deletes_it`). More than one match deletes nothing (`tests/test_proof_run.py::test_two_workspaces_with_the_name_are_left_alone`).

The `cleanup:` line comes before the delete starts, so it is on the screen even if the run is stopped during the delete. When the delete is not confirmed, the run prints a `leftover:` line with the workspace name, its id when known and the capacity, so a person can find it in the portal and delete it by hand (`tests/test_proof_run.py::test_a_failed_delete_prints_the_leftover_with_its_id`). Ctrl-C during the delete still prints the `leftover:` line and writes the evidence, then stops the program (`tests/test_proof_run.py::test_an_interrupt_during_the_delete_wait_still_writes_everything`).

## Evidence folder

Only `--execute` writes files. The run makes one new folder `<--evidence>/<start time, UTC, YYYYMMDDTHHMMSSZ>-<the 16 random hex digits of the workspace name>/`, so two runs that start in the same second do not share a folder. It holds:

- `steps.json`: each step before `write evidence` (that step cannot record its own result in the files it writes; its status is in the printed lines) with its status (`ok`, `known limit`, `failed` or `not reached`) and a short detail, the result of those steps (`result`, in the words of the result line) and the limit text when the result is `passed with known limit` (`known_limit`, otherwise `null`)
- `job_status.json`: the job id, status, start and end time and the error code of the failure reason
- `activity_runs.json`: per activity run, only `activityName`, `status` and the error code
- `row_counts.json`: per table, the name, the rows read from the log and the expected rows (`null` for gold)
- `kql_results.json`: per query, the title and the row count, no rows
- `screenshots.txt`: a checklist of screenshots to take by hand during the run

Each JSON file holds the license notice next to the data. The folder must be a real folder, also when it is checked again right before the write; the new folder and files are created without following links and never replace an existing file (`tests/test_proof_run.py::test_evidence_that_cannot_be_written_fails_the_run`, `tests/test_proof_run.py::test_evidence_is_refused_when_the_folder_became_a_link`). A write that fails halfway leaves the files written so far. The writer and the file reads use `O_NOFOLLOW`, `O_DIRECTORY`, `O_NONBLOCK` and folder descriptors, which Linux and macOS have and Windows does not, so the script is written for Linux and macOS only, and Windows is not supported. Check: `python3 -c "import os; print(all(hasattr(os, f) for f in ('O_NOFOLLOW', 'O_DIRECTORY', 'O_NONBLOCK')))"` prints True on macOS and Linux. Error messages, inputs and outputs of activity runs and the rows of query results are not kept. The evidence still holds the workspace name, job ids, error codes and step details from the tenant, so read it before sharing it.

## HTTP layer

All requests go through one transport interface. The real transport uses `http.client` from the standard library, only `https` on port 443, and only these hosts: `api.fabric.microsoft.com`, `onelake.dfs.fabric.microsoft.com`, `login.microsoftonline.com` and hosts under `kusto.fabric.microsoft.com` (`tests/test_proof_http.py::test_the_transport_refuses_other_hosts_and_forms`). It follows no redirect. Each call has a 60 second limit, counted from the start of the call. The connect and the TLS handshake wait at most 60 seconds on the socket; the DNS lookup is not bounded. After the connect a watchdog thread shuts the socket down when the limit is reached, so a slow send, a slow header and a slow body all end there; the body is read with `read1`, one piece at a time, with the socket wait set to the time left before each read (`tests/test_proof_loopback.py::test_a_drip_server_is_cut_at_the_deadline`, `tests/test_proof_http.py::test_a_drip_feed_reply_stops_at_the_deadline`). A reply body over 4 MiB is refused (`tests/test_proof_http.py::test_a_reply_over_the_cap_is_refused`). A socket or HTTP error becomes one line with the error class name.

A `GET` that answers 429, 500, 502, 503 or 504 is sent again after its `Retry-After` value (10 seconds when missing, clamped to 5 to 60 seconds) while the next try still starts within 120 seconds of the first, and the job poll retries the same way within its own 60 minute limit (`tests/test_proof_http.py::test_a_get_is_retried_after_a_busy_reply`, `tests/test_proof_http.py::test_a_get_stops_retrying_at_the_budget`, `tests/test_proof_steps.py::test_poll_retries_a_busy_status_read`). Requests that create, change or delete something are never sent again (`tests/test_proof_http.py::test_calls_that_change_things_are_not_retried`).

The job poll gives up after 60 minutes plus one call, and the delete check after 300 seconds plus one call. The deploy step runs inside fabric-cicd, which makes its own requests with its own limits; this script does not bound that step.

The tests in `tests/test_proof*.py` block `socket.connect`, `connect_ex`, `sendto` and `sendmsg` (`tests/test_proof_http.py::test_the_socket_guard_blocks_every_send_path`). The loopback tests start a small server in a thread and allow `connect` only to 127.0.0.1 (`tests/test_proof_loopback.py::test_the_loopback_guard_still_refuses_other_hosts`), with replies framed by `Content-Length`, by chunks and by closing the connection. No proof test reaches the network.

## Request shapes and where they come from

Read on Microsoft Learn on 2026-12-02 and not confirmed by a real call:

| Request | Source |
| --- | --- |
| `POST /v1/workspaces` with `displayName`, `capacityId`, `description`; 201 with `id` | https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/create-workspace |
| `GET` and `DELETE /v1/workspaces/{id}`; 200 | https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/get-workspace and https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/delete-workspace |
| `GET /v1/workspaces/{id}/items` with `value` and `continuationToken` | https://learn.microsoft.com/en-us/rest/api/fabric/core/items/list-items |
| `POST .../items/{id}/jobs/instances?jobType=Pipeline`; 202 with `Location` and `Retry-After` | https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-rest-api |
| `GET .../jobs/instances/{jobId}` and the statuses | https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/get-item-job-instance |
| `POST .../datapipelines/pipelineruns/{jobId}/queryactivityruns` with `filters`, `orderBy`, `lastUpdatedAfter`, `lastUpdatedBefore`; a list reply | https://learn.microsoft.com/en-us/fabric/data-factory/pipeline-rest-api |
| `GET /v1/workspaces/{id}/eventhouses/{id}` with `properties.queryServiceUri` | https://learn.microsoft.com/en-us/rest/api/fabric/eventhouse/items/get-eventhouse |
| `POST {queryServiceUri}/v1/rest/query` with `db` and `csl` | https://learn.microsoft.com/en-us/kusto/api/rest/request |
| OneLake `PUT ...?resource=file`; 201, and the GUID path form | https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api |

Written without a page that confirms them, so not confirmed at all:

- The `executionData.parameters` body of the pipeline start request is written from the pipeline page above; whether Fabric reads the parameter from it is not checked.
- The Job Scheduler page (https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/run-on-demand-item-job, read 2026-12-02) shows the start request as `POST .../jobs/{jobType}/instances`; the script uses the `?jobType=Pipeline` form of the pipeline page. Which one Fabric accepts today is not checked.
- The activity runs reply may be `{"value": [...]}` instead of a bare list; the script accepts both. Paging of activity runs is not read.
- A read of a deleted workspace answering 404.
- The OneLake append (202) and flush (200) requests and the `x-ms-version` header, which follow the Azure Data Lake Storage Gen2 API.
- The OneLake file read of a Delta log file (`GET` on the file path, 404 for a missing file), which follows the same API.
- That Fabric Spark writes `numRecords` stats into each added file of the Delta log. Without them the row count step fails.
- The token request: the client credentials flow at `https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token` with the scopes `https://api.fabric.microsoft.com/.default`, `https://storage.azure.com/.default` and `<queryServiceUri>/.default`.

## Risks before a first real run

These come from the pages above and from general Fabric setup, and none was tried:

- A tenant admin may need to allow service principals to use the Fabric APIs, and the service principal may need rights to create workspaces and to assign them to the capacity.
- A capacity is required: a trial or a paid one. The script does not create, start or pause a capacity. Free options were not checked.
- The environment `env_ledgerfabric` is modeled on the Fabric Git format and is not checked against an export: the keys of `Setting/Sparkcompute.yml` (`runtime_version` `2.0`, the driver and executor sizes, and `spark_conf` with `spark.sql.ansi.enabled`, which the silver merge requires) and the folder `Libraries/CustomLibraries/`. It names no pool, so no pool id is tied to one workspace.
- Runtime versions from Microsoft Learn: Runtime 2.0 is generally available with Spark 4.1, Python 3.13, Java 21, Scala 2.13 and Delta Lake 4.2 (https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0, read 2026-12-04); Runtime 1.3 (Spark 3.5, Python 3.11, Delta 3.2) has its end of support announced (https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-1-3, read 2026-12-04). The environment asks for Runtime 2.0. The local stack uses delta-spark 4.1.0, not Delta Lake 4.2.
- The wheel in the environment asks for Python 3.13 or later. `make proof-files` removes its `pyspark`, `delta-spark` and `py4j` requirements, which the runtime provides, and keeps `sqlglot`, `duckdb` and `pyyaml` (`tests/test_proof_build.py::test_the_fabric_wheel_drops_only_the_spark_stack`). The library install on Fabric and whether the code works with the Spark and Delta APIs of Runtime 2.0 are not checked on Fabric.
- fabric-cicd 1.4.0 publishes a Warehouse as a shell only: `SHELL_ONLY_PUBLISH` in `constants.py` (line 227) lists `Warehouse`, and `_publish_item` in `fabric_workspace.py` (line 768) then sends no item files. The `dw` tables and `dw.usp_load_ledger` are not created, so `wh_load_ledger` is expected to fail, `fail_warehouse` to run and `nb_quality` not to run. The run reports this as `result: passed with known limit` when the rest is ok. Read in the fabric-cicd 1.4.0 code, not run; see [docs/adr/0018-warehouse-shell-publish.md](adr/0018-warehouse-shell-publish.md) and [deploy.md](deploy.md).
- The wheel pins `sqlglot==30.35.0`, `duckdb==2.0.1` and `pyyaml==6.0.4` exactly (`pyproject.toml`, `tests/test_proof_build.py::test_the_fabric_wheel_keeps_exact_pins_named_in_the_proof_risks`). Runtime 2.0 may ship other versions of these packages, so the environment install may fetch the pinned versions from PyPI or fail. Neither was tried.
- fabric-cicd 1.4.0 publishes an environment and then waits for its publish state, and raises when that state is failed or cancelled (read in its `_items/_environment.py`, function `_check_environment_publish_state`, not run; check: print the package folder with the command in [deploy.md](deploy.md), then run `grep -n _check_environment_publish_state <folder>/_items/_environment.py`). A failed library install therefore stops the proof run at the deploy step, and the pipeline is not reached. That wait is inside the deploy step, which this script does not bound.
- Notebook and pipeline jobs started by a service principal may need extra settings.
- The pipeline `parameters` block, the activity shapes and the schedule file format are not confirmed (see [spec.md](spec.md)); a first run may fail at the deploy.

## Not run

- Any request of this page against Microsoft Fabric, OneLake or an Eventhouse.
- The row count reads of the Delta logs against OneLake.
- The `make proof-files` wheel build in CI.
