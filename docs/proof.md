# Proof script for a real Fabric workspace

The proof script has never run against Microsoft Fabric. Every request it makes was tested only against a fake Fabric service in the tests. No workspace was created, no deploy was sent and no pipeline job was started by this repo.

The code is in three modules: `ledgerfabric.proof_http` (the HTTP layer, tokens and address checks), `ledgerfabric.proof_steps` (one function per Fabric request) and `ledgerfabric.proof` (the run, the input checks, the evidence folder and the command line).

## Dry run

`make proof-plan` runs `python -m ledgerfabric.proof` with no options. It prints the ordered plan, reads no environment variable and sends nothing (`tests/test_proof.py::test_the_dry_run_prints_the_plan_and_touches_nothing`, where the fake transport and the fake environment fail the test on any use). It reads two files of the workspace folder: the queryset, to count its queries, and the pipeline, for the default `batch_id`. The output for the shipped folder is:

```
dry run: nothing is sent and no credential is read
1 create workspace ledgerfabric-proof-<16 hex digits> on FABRIC_CAPACITY_ID
2 deploy workspace/ with fabric-cicd for environment PPE
3 upload --files to the Files folder of lakehouse ledger (needs schema/tables.json and batches/batch_001_2025-01/)
4 run pipeline pl_ledger_daily (jobType Pipeline) with its defaults, poll for up to 60 minutes, read the activity runs
5 row counts through the SQL endpoint: needs a TDS client for the SQL endpoint; not coded
6 run the 3 queries of qs_events on kdb_events and expect 1, 0 and 0 rows (no step loads events)
7 delete the workspace in a finally block and confirm it is gone
8 write the evidence folder under --evidence
a real run needs --execute, --files, --evidence, --confirm and FABRIC_TENANT_ID, FABRIC_CLIENT_ID, FABRIC_CLIENT_SECRET, FABRIC_CAPACITY_ID
```

`--environment PROD` changes line 2 (`tests/test_proof.py::test_the_dry_run_names_the_chosen_environment`). A broken queryset or pipeline default ends the dry run with one line and exit code 2 (`tests/test_proof.py::test_the_plan_names_a_broken_queryset_or_batch_default`).

## What `--execute` would do

A real run needs `--execute`, `--files <folder>`, `--evidence <folder>` and `--confirm <capacity id>`. `--files`, `--evidence` and `--confirm` without `--execute`, or `--execute` without all three, is a usage error with exit code 2 (`tests/test_proof.py::test_usage_errors_exit_2_with_a_clean_line`).

Credentials come only from these environment variables:

- `FABRIC_TENANT_ID`: the tenant id, a GUID
- `FABRIC_CLIENT_ID`: the app id of a service principal, a GUID
- `FABRIC_CLIENT_SECRET`: a client secret of that service principal
- `FABRIC_CAPACITY_ID`: the capacity to put the workspace on, a GUID

A missing or blank variable gives one line that names the missing variables, never their values, and exit code 2. So does a value that is not a GUID, and so does any of these variables when it is set, in any letter case: `FABRIC_API_ROOT_URL` and `DEFAULT_API_ROOT_URL` (fabric-cicd reads them to send its requests to another address), `HTTPS_PROXY`, `HTTP_PROXY` and `ALL_PROXY` (a proxy would see the requests of fabric-cicd), `REQUESTS_CA_BUNDLE` and `CURL_CA_BUNDLE` (they change which certificates are trusted), and `FABRIC_CICD_HTTP_TRACE_ENABLED`, `FABRIC_CICD_HTTP_TRACE_FILE` and `FABRIC_CICD_FILE_LOGGING_ENABLED` (they make fabric-cicd write requests or logs to files) (`tests/test_proof.py::test_credential_problems_exit_2_before_any_request`). `--confirm` must repeat the capacity id (`tests/test_proof.py::test_the_confirm_value_must_repeat_the_capacity`), and the run prints the capacity and the new workspace name as its first line (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`). The secret is sent only in the token request body; tests check that it is in no printed line and no evidence file (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`). An Azure CLI login is not coded.

Before the first request the run checks the workspace folder with the same checks as the deploy wrapper (`tests/test_proof.py::test_a_broken_workspace_folder_stops_before_any_request`), that fabric-cicd can be imported (`tests/test_proof.py::test_a_missing_fabric_cicd_stops_before_any_request`), the `--files` folder and the `--evidence` folder (see below). Any problem there ends the run with exit code 2 and no request.

The `--files` folder is uploaded as it is to the `Files` folder of the lakehouse `ledger`. It must hold `schema/tables.json` and at least one CSV file in `batches/<batch_id>/`, where `<batch_id>` is the default of the pipeline parameter (`batch_001_2025-01`). It may hold at most 200 files, 64 MiB in total, each file from 1 byte to 16 MiB, names of letters, digits, `_`, `.` and `-` that do not start with a dot, and folders at most 4 levels deep. Links, empty files, hidden names such as `.DS_Store` and other special files are refused (`tests/test_proof.py::test_the_files_folder_is_checked_before_any_request`). One way to build the folder from the dev install:

```
mkdir -p out/proof-files/schema
cp config/tables.json out/proof-files/schema/
.venv/bin/python -c "from pathlib import Path; from synthbiz.generate import Params, generate; from synthbiz.io import write_dataset; write_dataset(generate(Params(seed=42, months=1)), Path('out/synthbiz'))"
.venv/bin/python -c "from pathlib import Path; from ledgerfabric.batches import split_batches, write_batch_files; b, _ = split_batches(Path('out/synthbiz'), seed=42); write_batch_files(b[0], Path('out/proof-files/batches'))"
```

No script in this repo runs these commands. Run them, then run the files check on out/proof-files. They use the batch splitter and writer that the tests and `make demo` use.

The steps, in order:

1. Create a workspace named `ledgerfabric-proof-` and 16 random hex digits on the capacity. Its id is printed at once.
2. Deploy the workspace folder through the existing fabric-cicd wrapper (`ledgerfabric.deploy.deploy`, see [deploy.md](deploy.md)) with a credential object that gets its token through the same HTTP layer and gives out only the Fabric API scope (`tests/test_proof_http.py::test_the_credential_fits_the_azure_protocol_and_only_the_fabric_scope`). Then list the items of the workspace and check that every item folder of the workspace folder is there, by type and name (`tests/test_proof_run.py::test_a_deploy_that_leaves_out_items_fails_the_run`).
3. Upload each file with three OneLake requests: create, append, flush (`tests/test_proof_steps.py::test_upload_creates_appends_and_flushes_each_file`). Each file is opened again at upload time through folder descriptors that follow no link at any level, and its size and the running total are checked again (`tests/test_proof_steps.py::test_read_under_refuses_a_linked_folder_part`, `tests/test_proof_steps.py::test_upload_rechecks_the_total_size`).
4. Start the pipeline `pl_ledger_daily` with no parameters, so it uses its defaults, print the job id, then poll its status. The first wait is the `Retry-After` value of the start reply, and each later wait is the `Retry-After` value of the last status reply; a missing or unreadable value means 30 seconds, and a value is clamped to 5 to 60 seconds (`tests/test_proof_http.py::test_retry_after_is_read_as_digits_and_clamped`). The poll ends on `Completed`, `Failed`, `Cancelled` or `Deduped`, stops on any other status, and gives up after 60 minutes (`tests/test_proof_steps.py::test_poll_stops_at_the_deadline`). Then read the activity runs of the job.
5. Row counts through the SQL endpoint are not coded. The SQL endpoint speaks TDS, and this repo adds no TDS client. The step and the evidence file say "not coded", and the last line of the run says so too.
6. Read the query address of the Eventhouse `eh_ledger` and run each query of the queryset `qs_events` on the database `kdb_events`. No step of the run loads events, so the expected row counts are 1, 0 and 0: `events_received` is a count and returns one row, and the two grouped queries return none. The step fails on any other count (`tests/test_proof_run.py::test_a_wrong_kql_row_count_fails_the_run`). This step is designed to show that the queries run on the engine, not that the numbers match.
7. In a `finally` block, print a `cleanup:` line that names the workspace and the capacity, then delete the workspace and confirm it is gone.
8. Write the evidence folder.

A pipeline status other than `Completed`, or activity runs that are missing or not all `Succeeded`, fail the run, and the run still reads the activity runs and runs the queries (`tests/test_proof_run.py::test_a_failed_pipeline_still_reads_runs_queries_and_deletes`, `tests/test_proof_run.py::test_no_activity_runs_fail_the_run`). Any other error stops the later steps; the delete and the evidence still run. An error raised by fabric-cicd is shown by its class name only (`tests/test_proof_run.py::test_a_deploy_error_is_named_by_type_and_the_workspace_is_deleted`). An interrupt (Ctrl-C) during the run still deletes the workspace and writes the evidence, then stops the program (`tests/test_proof_run.py::test_an_interrupt_still_deletes_and_writes_evidence`).

Exit codes: 0 when every coded step is ok, the delete is confirmed and the evidence is written; 1 when any of them failed; 2 for a usage error or a problem found before the first request. Exit code 0 does not mean the row counts were checked: that step is not coded, and the last line of every real run is `result: coded steps passed; not coded: row counts through the SQL endpoint` or `result: failed; not coded: row counts through the SQL endpoint` (`tests/test_proof_run.py::test_a_full_run_against_the_fake_passes_and_cleans_up`).

## Delete guard

The delete refuses any name that is not `ledgerfabric-proof-` followed by exactly 16 lower case hex digits, before any request. It also reads the workspace by its id first and refuses when that id holds another name. A hypothesis test compares the guard with a plain reference on random text, near-miss names and valid names (`tests/test_proof_delete.py::test_the_name_guard_agrees_with_a_plain_reference`), and another checks that no request is sent for any name without the prefix (`tests/test_proof_delete.py::test_delete_sends_nothing_for_a_name_without_the_prefix`). The workspace counts as gone when a read of its id answers 404. A 200 answer means it is still there: the run reads it again every 10 seconds for up to 300 seconds (`tests/test_proof_delete.py::test_delete_polls_until_404_within_the_deadline`, `tests/test_proof_delete.py::test_delete_reports_a_workspace_that_never_goes_away`). Any other answer fails the delete step (`tests/test_proof_delete.py::test_delete_stops_on_another_status_after_the_delete`). The read before the delete must answer 200 with the same name; any other answer, 404 included, fails the delete step without a delete request (`tests/test_proof_delete.py::test_delete_fails_when_the_workspace_is_gone_before_the_delete`).

When the create gave no workspace id (an error reply, a timeout, a reply that fails a check, or Ctrl-C after the request), the run lists the workspaces (paged, at most 20 pages) and looks for the exact random name. No match means nothing was created (`tests/test_proof_run.py::test_a_refused_create_looks_up_the_name_and_finds_nothing`). One match is deleted through the same guard (`tests/test_proof_run.py::test_a_create_that_made_the_workspace_and_then_failed_is_cleaned_up`, `tests/test_proof_run.py::test_an_interrupt_right_after_the_create_still_deletes_it`). More than one match deletes nothing (`tests/test_proof_run.py::test_two_workspaces_with_the_name_are_left_alone`).

The `cleanup:` line comes before the delete starts, so it is on the screen even if the run is stopped during the delete. When the delete is not confirmed, the run prints a `leftover:` line with the workspace name, its id when known and the capacity, so a person can find it in the portal and delete it by hand (`tests/test_proof_run.py::test_a_failed_delete_prints_the_leftover_with_its_id`). Ctrl-C during the delete still prints the `leftover:` line and writes the evidence, then stops the program (`tests/test_proof_run.py::test_an_interrupt_during_the_delete_wait_still_writes_everything`).

## Evidence folder

Only `--execute` writes files. The run makes one new folder `<--evidence>/<start time, UTC, YYYYMMDDTHHMMSSZ>-<the 16 random hex digits of the workspace name>/`, so two runs that start in the same second do not share a folder. It holds:

- `steps.json`: each step before `write evidence` (that step cannot record its own result in the files it writes; its status is in the printed lines) with its status (`ok`, `failed`, `not coded` or `not reached`) and a short detail
- `job_status.json`: the job id, status, start and end time and the error code of the failure reason
- `activity_runs.json`: per activity run, only `activityName`, `status` and the error code
- `row_counts.json`: `not coded`
- `kql_results.json`: per query, the title and the row count, no rows
- `screenshots.txt`: a checklist of screenshots to take by hand during the run

Each JSON file holds the license notice next to the data. The folder must be a real folder, also when it is checked again right before the write; the new folder and files are created without following links and never replace an existing file (`tests/test_proof_run.py::test_evidence_that_cannot_be_written_fails_the_run`, `tests/test_proof_run.py::test_evidence_is_refused_when_the_folder_became_a_link`). A write that fails halfway leaves the files written so far. The writer and the file reads use `O_NOFOLLOW`, `O_DIRECTORY`, `O_NONBLOCK` and folder descriptors, which Linux and macOS have and Windows does not, so the script is written for Linux and macOS only, and Windows is not supported. Error messages, inputs and outputs of activity runs and the rows of query results are not kept. The evidence still holds the workspace name, job ids, error codes and step details from the tenant, so read it before sharing it.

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

- The Job Scheduler page (https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/run-on-demand-item-job, read 2026-12-02) shows the start request as `POST .../jobs/{jobType}/instances`; the script uses the `?jobType=Pipeline` form of the pipeline page. Which one Fabric accepts today is not checked.
- The activity runs reply may be `{"value": [...]}` instead of a bare list; the script accepts both. Paging of activity runs is not read.
- A read of a deleted workspace answering 404.
- The OneLake append (202) and flush (200) requests and the `x-ms-version` header, which follow the Azure Data Lake Storage Gen2 API.
- The token request: the client credentials flow at `https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token` with the scopes `https://api.fabric.microsoft.com/.default`, `https://storage.azure.com/.default` and `<queryServiceUri>/.default`.

## Risks before a first real run

These come from the pages above and from general Fabric setup, and none was tried:

- A tenant admin may need to allow service principals to use the Fabric APIs, and the service principal may need rights to create workspaces and to assign them to the capacity.
- A capacity is required: a trial or a paid one. The script does not create, start or pause a capacity. Free options were not checked.
- Every notebook imports the `ledgerfabric` package, and the script attaches no environment with it, so the first notebook activity is expected to fail on Fabric. The run then records a failed pipeline and failed activity runs.
- Notebook and pipeline jobs started by a service principal may need extra settings.
- The pipeline `parameters` block, the activity shapes and the schedule file format are not confirmed (see [spec.md](spec.md)); a first run may fail at the deploy.

## Not run

- Any request of this page against Microsoft Fabric, OneLake or an Eventhouse.
- Row counts through the SQL endpoint (not coded).
