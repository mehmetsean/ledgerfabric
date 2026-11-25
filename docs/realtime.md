# Real time layer

A stream of journal line events into a Delta table, and the files of an Eventhouse, a KQL database and a KQL queryset. Nothing here has run on Microsoft Fabric. No KQL in this repo has run on any engine. All data is synthetic.

## Files

- `src/ledgerfabric/stream.py`: the seeded event generator, the stream and the MERGE.
- `workspace/nb_stream_events.Notebook/notebook-content.py`: the notebook that calls the stream.
- `workspace/eh_ledger.Eventhouse/`: the Eventhouse item.
- `workspace/kdb_events.KQLDatabase/`: `DatabaseProperties.json` and `DatabaseSchema.kql` (not run).
- `workspace/qs_events.KQLQueryset/`: `RealTimeQueryset.json` with three queries (not run).
- `src/ledgerfabric/kql.py`: the structure check.
- `kql_twin/`: three DuckDB queries, one per queryset tab.

Run the checks of this page: `.venv/bin/pytest tests/test_stream.py tests/test_kql.py --no-cov`

## Events

`load_events` reads the synthbiz file `journal_lines.csv` and makes one event per line, keyed by `line_id`. The file has a posting date and no time, so a seeded random time of that day is added. `plan_arrivals` then puts the events into at most 10 files:

- Order: each arrival is shifted by at most half the delay, so these events are out of order inside the watermark.
- Duplicates: up to 20 events arrive twice.
- Late events: up to 5 other events are moved to a file where they are behind the watermark. The plan lists their ids.

`write_event_files` writes one JSON lines file per group and sets rising file times, because the file source is read oldest file first.

Checks: `tests/test_stream.py::test_the_plan_is_late_exactly_where_it_says` compares each arrival with a watermark computed in the test, and `tests/test_stream.py::test_the_notebook_keeps_all_lines_except_the_late_ones` compares the table with the CSV file.

## Stream

`run_stream` reads one file per micro-batch with the trigger `availableNow`, sets a watermark on `event_time` (default 86400 seconds), drops copies with `dropDuplicatesWithinWatermark` on `line_id`, and inserts new ids with a Delta MERGE inside `foreachBatch`. It returns the number of rows in the table. It stops the query after 600 seconds. The reasons are in [adr/0010-streaming-in-spark.md](adr/0010-streaming-in-spark.md).

| Behavior | Test |
| --- | --- |
| Copies and disorder inside the watermark give the unique events | `tests/test_stream.py::test_duplicates_and_disorder_inside_the_watermark_give_the_unique_events` |
| Hand-written files give hand-written rows, with one late event dropped | `tests/test_stream.py::test_hand_files_give_hand_rows` |
| A second run and a replay with a new checkpoint change nothing | `tests/test_stream.py::test_a_second_run_and_a_full_replay_change_nothing` |
| A batch that runs again after a crash adds no row twice | `tests/test_stream.py::test_a_batch_rerun_after_a_crash_adds_no_row_twice` |
| A stored row is never changed by a later copy | `tests/test_stream.py::test_a_stored_row_is_never_changed_by_a_later_copy` |
| An event with a missing field stops the stream, and that batch is not written | `tests/test_stream.py::test_a_missing_field_stops_the_stream_before_the_write` |
| A broken JSON line stops the stream | `tests/test_stream.py::test_a_broken_json_line_stops_the_stream` |

Which late events are dropped: with one file per micro-batch in one run, a row is dropped when its event time is at or before the newest event time of the files before the previous one, minus the delay. So a row that is behind the watermark in the very next file is still kept (`tests/test_stream.py::test_a_row_behind_the_watermark_in_the_next_file_is_still_kept`). The result depends on how events are grouped into files. Files that arrive across separate runs are not tested.

Limits:

- A dropped late event is not stored anywhere else and is not counted by `run_stream`.
- Copies of one `line_id` are assumed to be identical. If two copies in the same micro-batch differ, which one is kept is not defined.
- A missing field or a broken line surfaces as the Spark error `StreamingQueryException`. Spark and Delta errors are not wrapped.
- The file order uses file times. Whether files in OneLake keep a useful order is not checked.
- Speed and state size are not measured.

## KQL database

`DatabaseSchema.kql` holds, in this order: the table `ledger_events`, the table `ledger_lines`, a JSON ingestion mapping, the function `to_ledger_lines`, an update policy written to fill `ledger_lines` from `ledger_events`, and the materialized view `ledger_lines_latest`, written to keep one row per `line_id` with `take_any(*)`. The script has not run.

The script has no watermark step, so the late events that the Spark table drops are meant to be counted here. The DuckDB twin counts them. The queryset has three tabs: events received, lines and totals by period, and lines and totals by account.

## Structure check

`check_script(text)` reads one script and `check_realtime(folder)` reads the three items. This is not a KQL parser. It accepts the six command forms that the Git integration page lists as supported:

| Command | Form read |
| --- | --- |
| `.create-merge table` | name, typed columns, optional `with (...)` |
| `.create-or-alter function` | optional `with (...)`, name, parameters without brackets, one body |
| `.create-or-alter table ... ingestion` | `json` or `csv` mapping with a quoted name and a quoted JSON list |
| `.alter table ... policy update` | a quoted JSON list |
| `.alter column ... policy encoding` | `type=` with a quoted value |
| `.create-or-alter materialized-view` | optional `with (...)`, name, `on table`, one body |

## Checker rules

| Rule | Reports |
| --- | --- |
| `file` | a missing, unreadable, oversized (over 100000 characters), linked, unexpected or badly shaped item file or folder |
| `string` | an unterminated or verbatim string |
| `outside` | text before the first command |
| `command` | a command that is not one of the six |
| `bracket` | brackets that do not match |
| `syntax` | a supported command in a form that is not read |
| `duplicate` | an object or mapping defined twice |
| `column` | a bad type or a repeated column in a table |
| `reference` | a table, column or function that is not defined above the command |
| `mapping` | a mapping list with bad JSON, an unknown column, or no path or ordinal |
| `policy` | a bad update policy, or a function whose last step does not project the target columns in order |
| `view` | a view that does not read its source table or does not end in one `summarize` |
| `queryset` | a bad queryset: sources, tabs, database id, or a query that starts with an unknown name |
| `properties` | database properties that do not match the Eventhouse item |

Every rule has a broken case in `tests/test_kql.py`.

Not checked: query operators and functions, column names inside queries, function bodies apart from the last `project` of a policy function, column types between a policy function and its target, and the encoding type value. Refused although KQL may allow them: queries that start with `let`, a view over another view, and mapping kinds other than `json` and `csv`.

## DuckDB twin

`ledgerfabric.twin.run_kql_twin` loads the event files into DuckDB, builds `ledger_lines_latest` as one row per `line_id`, and runs the three files in `kql_twin/`. It gives expected numbers for the queryset. It does not run or translate KQL, and it does not mirror the update policy. The queries are written by hand: only the tab titles are tied to the file names. `tests/test_kql.py::test_the_twin_numbers_equal_sums_from_the_csv` compares the numbers with sums read from the CSV file.

## Not run

| Part | Status |
| --- | --- |
| `DatabaseSchema.kql` commands | not run |
| Queryset KQL queries | not run |
| Event ingestion into an Eventhouse | not run |
| `nb_stream_events` on Microsoft Fabric | not run |

## Unconfirmed

Read on 2026-11-25. These points are not confirmed by an export or a Fabric run:

- The queryset file name. The [Git integration page](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-kql-queryset) shows `RealTimeQueryset.json` in its folder tree and heads the file section `KQLQueryset.json`. The [definition page](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/kql-queryset-definition) says `RealTimeQueryset.json`, which is used here.
- The data source. The type `Fabric` with `databaseItemId` and `databaseItemName` comes from the Git integration page. The definition page lists only `AzureDataExplorer`. The empty `clusterUri` and the use of the logical id as `databaseItemId` are choices made here.
- `parentEventhouseItemId`. The [Eventhouse Git page](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-eventhouse-kql-database) calls it the logical id of the Eventhouse, and the [database definition page](https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/kql-database-definition) calls it the item id. The logical id is used here.
- Whether the workspace sync accepts the script as written, including the multi-line string literals around the mapping and the policy.

## Sources

Syntax pages, read on 2026-11-25:

- https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/eventhouse-definition
- https://learn.microsoft.com/en-us/kusto/management/create-merge-table-command?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/create-or-alter-ingestion-mapping-command?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/json-mapping?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/create-alter-function?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/alter-table-update-policy-command?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/update-policy?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/alter-encoding-policy?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/materialized-views/materialized-view-create-or-alter?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/management/materialized-views/materialized-view-create?view=microsoft-fabric
- https://learn.microsoft.com/en-us/kusto/query/scalar-data-types/string?view=microsoft-fabric
- https://spark.apache.org/docs/4.1.0/streaming/apis-on-dataframes-and-datasets.html
