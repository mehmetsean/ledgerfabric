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

`load_events` reads the synthbiz file `journal_lines.csv` and makes one event per line, keyed by `line_id`. The file has a posting date and no time, so a seeded random time of that day is added. A posting date on or before `1970-01-01` is refused (`tests/test_stream.py::test_bad_journal_lines_are_refused`). `plan_arrivals` then puts the events into at most 10 files:

- Order: each arrival is shifted by at most half the delay, so these events are out of order inside the watermark.
- Duplicates: up to 20 events arrive twice.
- Late events: up to 5 other events are moved to a file where they are behind the watermark. The plan lists their ids.

`write_event_files` writes one JSON lines file per group and sets rising file times, because the file source is read oldest file first.

Checks: `tests/test_stream.py::test_the_plan_is_late_exactly_where_it_says` compares each arrival with a watermark computed in the test, and `tests/test_stream.py::test_the_notebook_keeps_all_lines_except_the_late_ones` compares the table with the CSV file.

## Stream

`run_stream` first checks the events folder by the folder rules below. It then reads one file per micro-batch as text with the trigger `availableNow`, checks every line of each file it reads by the line rules below, sets a watermark on `event_time` (default 86400 seconds, from 1 to 31536000), drops copies with `dropDuplicatesWithinWatermark` on `line_id`, and inserts new ids with a Delta MERGE inside `foreachBatch`. It returns the number of rows in the table. It stops the query after 600 seconds. It refuses a session that skips missing or corrupt files, see [operations.md](operations.md). It refuses an events path that holds `*`, `?`, `[`, `]`, `{`, `}` or a backslash, because Spark reads such a path as a pattern. It sets the file source option `maxFileAge` to `1000000d`: the [Spark guide](https://spark.apache.org/docs/4.1.0/streaming/apis-on-dataframes-and-datasets.html) (read on 2026-11-25) says that by default a file more than one week older than the newest file is ignored after the first batch. With the option, a later run still reads such a file (`tests/test_stream.py::test_an_old_file_on_a_later_run_is_read`), and a broken line in it stops the stream (`tests/test_stream.py::test_an_old_broken_file_on_a_later_run_stops_the_stream`). The reasons are in [adr/0010-streaming-in-spark.md](adr/0010-streaming-in-spark.md).

| Behavior | Test |
| --- | --- |
| Copies and disorder inside the watermark give the unique events | `tests/test_stream.py::test_duplicates_and_disorder_inside_the_watermark_give_the_unique_events` |
| Hand-written files give hand-written rows, with one late event dropped | `tests/test_stream.py::test_hand_files_give_hand_rows` |
| A second run changes nothing, and so does a replay with a new checkpoint of files that one run processed | `tests/test_stream.py::test_a_second_run_and_a_replay_of_one_run_change_nothing` |
| After files arrived across separate runs, a replay with a new checkpoint can add a row that was dropped | `tests/test_stream.py::test_a_replay_after_separate_runs_can_add_a_dropped_row` |
| A batch that runs again after a crash adds no row twice | `tests/test_stream.py::test_a_batch_rerun_after_a_crash_adds_no_row_twice` |
| A stored row is never changed by a later copy | `tests/test_stream.py::test_a_stored_row_is_never_changed_by_a_later_copy` |
| An event with a missing field stops the stream, and that batch is not written | `tests/test_stream.py::test_a_missing_field_stops_the_stream_before_the_write` |
| A late event or a later copy with a missing field stops the stream too | `tests/test_stream.py::test_a_bad_event_that_would_be_dropped_still_stops_the_stream` |
| A line that breaks a line rule stops the stream, and that batch is not written | `tests/test_stream.py::test_a_bad_line_stops_the_stream_before_the_write` |
| Bytes that are not UTF-8 stop the stream | `tests/test_stream.py::test_bytes_that_are_not_utf_8_stop_the_stream` |
| An events path with a pattern character is refused | `tests/test_stream.py::test_an_events_path_with_a_pattern_character_is_refused` |

Folder rules, used by the stream and the DuckDB twin (`tests/test_stream.py::test_the_stream_and_the_twin_refuse_the_same_entries`):

- A file or folder whose name starts with `.` is skipped (`tests/test_stream.py::test_names_that_start_with_a_dot_are_skipped_by_both`).
- Any other folder inside the events folder is refused, also one that appears before a later run (`tests/test_stream.py::test_a_subfolder_added_before_a_later_run_is_refused`).
- Any other link is refused, also a broken one (`tests/test_stream.py::test_the_stream_and_the_twin_refuse_links`). `run_stream` looks for links only when the events folder is on the local disk (`tests/test_stream.py::test_links_are_not_looked_for_on_a_remote_file_system`). The twin also refuses an events folder that is itself a link (`tests/test_kql.py::test_the_twin_refuses_links_and_folders`); `run_stream` follows such a link (`tests/test_stream.py::test_the_stream_follows_a_linked_events_folder`).
- Any other file must have a name that ends with `.json`, does not start with `_` and holds no `:`. So names such as `a.JSON`, `a.json.gz`, `a.json._COPYING_`, `_x.json`, `_k=v.json`, `_SUCCESS` and `a:b.json` are refused.
- An events path with a folder named `_spark_metadata` anywhere in it is refused, because Spark reads no file under such a folder and gives no error. The same test turns the check off and gets no rows (`tests/test_stream.py::test_a_spark_metadata_folder_in_the_events_path_is_refused`). Parent folders whose names start with `_` or `.`, hold `=` or hold `:` are read (`tests/test_stream.py::test_other_special_parent_folders_are_read`).
- `run_stream` refuses a missing events folder and an events path that is a file (`tests/test_stream.py::test_a_missing_folder_or_a_file_path_is_refused`), and an events path that Hadoop cannot read as a path, such as an empty text or `a:b` (`tests/test_stream.py::test_an_events_path_hadoop_cannot_read_is_refused`).

Checkpoint and table:

- If the checkpoint has finished batches and the table is missing, `run_stream` refuses to run, because the next run would store only the new files. The same test turns the check off and gets only the new row (`tests/test_stream.py::test_a_missing_table_with_a_used_checkpoint_is_refused`). Use a new checkpoint to load all files again.
- A checkpoint is meant for one events path and one table. Using it with another events path is not checked, also when the table is another existing one: Spark then reads only the files that the checkpoint has not seen, so the other table does not get the rows of earlier runs (`tests/test_stream.py::test_a_checkpoint_used_with_another_folder_or_table_is_not_checked`).
- After a run stops on a bad line, fix the file in place under the same name: the next run reads it again (`tests/test_stream.py::test_a_failed_file_fixed_in_place_is_read_on_the_next_run`). A file that is moved away before the next run is skipped by that run without an error, and putting it back later under the same name does not bring its rows. A replay with a new checkpoint reads it again (`tests/test_stream.py::test_a_failed_file_moved_away_is_skipped_by_the_next_run`).

Line rules, used by the stream and the DuckDB twin (`tests/test_stream.py::test_the_twin_and_the_line_reader_refuse_the_same_lines`):

- A line ends at LF. A line with only white space is skipped. A UTF-8 byte order mark at the start of a file is accepted (`tests/test_stream.py::test_a_mark_blank_lines_and_windows_line_ends_are_read`).
- Every other line is UTF-8 and holds one JSON object and nothing else. A repeated key, `NaN` and `Infinity` are refused.
- Every field is present and not null. `line_no`, `debit_cents` and `credit_cents` are whole numbers that fit the column. The other fields are texts, so a number as `account_id` is refused.
- `event_time` is written like `2025-01-01T00:00:00Z`: no fraction and no other offset. It is after `1970-01-01T00:00:00Z`.
- `line_id` is not blank and holds no NUL character.
- Extra fields are ignored.

Which late events are dropped: with one file per micro-batch in one run, a row is dropped when its event time is at or before the newest event time of the files before the previous one, minus the delay. So a row that is behind the watermark in the very next file is still kept (`tests/test_stream.py::test_a_row_behind_the_watermark_in_the_next_file_is_still_kept`). The result depends on how events are grouped into files. A later run with the same checkpoint starts from the saved watermark, so an old file that arrives after an earlier run can lose rows that a replay of all files in one run keeps (`tests/test_stream.py::test_a_replay_after_separate_runs_can_add_a_dropped_row`).

Limits:

- A dropped late event is not stored anywhere else and is not counted by `run_stream`.
- Copies of one `line_id` are assumed to be identical. If two copies in the same micro-batch differ, which one is kept is not defined.
- A line that breaks a line rule surfaces as the Spark error `StreamingQueryException`. Spark and Delta errors are not wrapped.
- `run_stream` checks the folder once, before the query starts. A file or folder added while it runs is not checked by the folder rules.
- A file that changes after a run read it is not read again by a later run with the same checkpoint (`tests/test_stream.py::test_a_file_changed_after_a_run_is_not_read_again`). The Spark guide asks for files to be placed whole, for example by a move.
- `run_stream` has no cap on the size of a file or a line, and on a remote file system it does not look for links.
- Each line is checked in a Python function, so the Spark workers need the `ledgerfabric` package.
- The file order uses file times. Whether files in OneLake keep a useful order is not checked.
- Speed and state size are not measured.

## KQL database

`DatabaseSchema.kql` holds, in this order: the table `ledger_events`, the table `ledger_lines`, a JSON ingestion mapping, the function `to_ledger_lines`, an update policy written to fill `ledger_lines` from `ledger_events`, and the materialized view `ledger_lines_latest`, written to keep one row per `line_id` with `take_any(*)`. The script has not run.

The script has no watermark step, so the late events that the Spark table drops are meant to be counted here. The DuckDB twin counts them. The queryset has three tabs: events received, lines and totals by period, and lines and totals by account.

## Structure check

`check_script(text)` reads one script and `check_realtime(folder)` reads the three items. This is not a KQL parser. It accepts the six command forms that the [Git integration page](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-eventhouse-kql-database) lists as supported:

| Command | Form read |
| --- | --- |
| `.create-merge table` | name, typed columns, optional `with (...)` |
| `.create-or-alter function` | optional `with (...)`, name, parameters without brackets, one body |
| `.create-or-alter table ... ingestion` | `json` or `csv` mapping with a name in single or double quotes and a quoted JSON list |
| `.alter table ... policy update` | a quoted JSON list |
| `.alter column ... policy encoding` | `type=` with a quoted value |
| `.create-or-alter materialized-view` | optional `with (...)`, name, `on table`, one body |

## Checker rules

| Rule | Reports |
| --- | --- |
| `file` | a missing, unreadable, oversized (a file over 100000 bytes, or script text over 100000 characters), linked, unexpected or badly shaped item file or folder; the queryset `.platform` is not read by this check. A folder with over 100 entries is refused, and findings after the first 100 are replaced by one line |
| `character` | a line break other than LF or CRLF, anywhere, or a character outside strings and comments that is not printable ASCII, a tab or a line break |
| `string` | an unterminated, verbatim or `~~~` string |
| `outside` | text before the first command |
| `command` | a command that is not one of the six |
| `bracket` | brackets that do not match |
| `syntax` | a supported command in a form that is not read |
| `duplicate` | a table, function or view name used twice, a mapping with the same table, kind and name, or a second update policy on one table |
| `column` | a bad type or a repeated column in a table |
| `reference` | a table, column or function that is not defined above the command |
| `mapping` | another kind than `json` or `csv`, bad JSON, an unknown or repeated column, or no `Path` starting with `$` (json) or `Ordinal` as digits in quotes (csv) |
| `policy` | bad JSON, an unknown key, a wrong type, a `Query` other than `name()`, equal source and target, or a function that does not start with the source table or does not end by projecting the target columns in order |
| `view` | a view that does not read its source table or does not end in one `summarize`; only pipes outside brackets separate steps |
| `queryset` | no version, data sources or tabs; an empty or repeated source id; an unknown source type; a `Fabric` source whose `databaseItemId` or `databaseItemName` differs from the database item; an `AzureDataExplorer` source without `clusterUri` and `databaseName`; a tab without its four text fields, a repeated tab id or an unknown source; a query with bad brackets, an unread character or string, a dot at the start or after whitespace or `;` that is not followed by a dot or a digit, or a statement that starts with an unknown name |
| `properties` | a database type other than `ReadWrite`, a parent id that is not the logical id of the Eventhouse, or a period not written like `P30D` |

Every rule has a broken case in `tests/test_kql.py`. A UTF-8 byte order mark at the start of a file is accepted.

Not checked:

- Query operators and functions, and column names inside queries.
- A second statement in a query is found only after a `;` or a blank line.
- Function bodies apart from the first and the last step of an update policy function. Other tables that such a function reads, for example in a `join`, are not checked.
- Column types between a policy function and its target, and the encoding type value.
- Command text after other text on a line inside a function or view body, for example `print 1 .drop table t`, passes (`tests/test_kql.py::test_known_miss_the_check_passes_this_script`).
- A policy function that is declared with parameters and called as `name()` passes (the same test).
- Operators inside brackets in a view body.

Refused although KQL or Fabric may allow them:

- Escape sequences in a quoted JSON list are not decoded, and JSON written with single quotes is not read. So the csv mapping example on the Git integration page is rejected (`tests/test_kql.py::test_escaped_and_single_quoted_json_is_refused`).
- Type names outside the list read here (`bool datetime decimal dynamic guid int long real string timespan`), so aliases such as `double` and `date`, and the key `properties` in lower case in a mapping (`tests/test_kql.py::test_known_refusal_of_aliases_and_lowercase_keys`).
- A csv `Ordinal` written as a number, mapping kinds other than `json` and `csv`, and a mapping name in triple backticks.
- An update policy `Query` other than `name()`, policy keys other than `Source`, `Query`, `IsEnabled`, `IsTransactional` and `PropagateIngestionProperties` (so `ManagedIdentity` too), and a policy function that starts with `let`.
- Queries that start with `let`, a view over another view, verbatim and `~~~` strings, and non-ASCII characters outside strings and comments.

Other limits: the link check and the file read are separate steps, so a link swapped in between them is not caught by the folder check (the read itself does not follow a link at the file name). A linked workspace root folder is followed. The item folder checker `ledgerfabric.items` has no cap on entries or findings.

## DuckDB twin

`ledgerfabric.twin.run_kql_twin` reads the `.json` files of one folder in Python, applies the folder rules and the line rules above, reads at most 1000 entries and 5000000 bytes (rows are inserted one by one, and `tests/test_kql.py::test_the_twin_runs_a_folder_at_the_byte_cap_in_seconds` runs a folder at the byte cap in under 60 seconds), loads the rows into DuckDB, builds `ledger_lines_latest` as one row per `line_id`, and runs the three files in `kql_twin/`. It gives expected numbers for the queryset. It does not run or translate KQL, and it does not mirror the update policy. The queries are written by hand: only the tab titles are tied to the file names. `tests/test_kql.py::test_the_twin_numbers_equal_sums_from_the_csv` compares the numbers with sums read from the CSV file.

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
