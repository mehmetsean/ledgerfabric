# Pipeline

`workspace/pl_ledger_daily.DataPipeline/pipeline-content.json` holds the pipeline. Nothing here has run on Microsoft Fabric.

## Definition

- Parameters: `batch_id` and `environment`, both of type `string`. The default of `batch_id` is empty, so a run without parameters loads the batch named after the UTC day of its trigger time (see Batch of a scheduled run). That a scheduled run on Fabric passes no parameters is not checked on Fabric.
- Activities in order: `nb_bronze_load`, `nb_silver_merge`, `nb_gold_build` (type `TridentNotebook`), then `wh_load_ledger` (type `SqlServerStoredProcedure`), then `nb_quality` (type `TridentNotebook`), each after the one before with condition `Succeeded`.
- Failure path: `fail_bronze`, `fail_silver`, `fail_gold`, `fail_warehouse` and `fail_quality` (type `Fail`, each with `message` and `errorCode`), each after its step with condition `Failed`.
- `wh_load_ledger` names the procedure `[dw].[usp_load_ledger]`. Its `linkedService` block holds the `logicalId` of the Warehouse item as `artifactId` and the all zero GUID as `workspaceId`, with no endpoint address (`tests/test_local_run.py::test_the_pipeline_activity_points_at_the_warehouse_item`).
- Each notebook activity passes `batch_id` from `@pipeline().parameters.batch_id` and `trigger_time` from `@pipeline().TriggerTime`. The notebook id is the `logicalId` from the notebook's `.platform`, and the workspace id is the all zero GUID.

## Validator

`ledgerfabric.pipeline.validate(path or dict)` returns a list of problem texts, empty when the file is fine. Bad JSON, a wrong shape and missing keys are problems, not exceptions. Rules:

- activity names are unique
- every `dependsOn` target exists
- conditions are `Succeeded`, `Failed`, `Skipped` or `Completed`
- the graph has no cycle (Kahn topological sort, O(A + D) for A activities and D dependencies)
- every task activity has another activity that depends on it with the condition `Failed`
- a `Fail` activity has a non-empty `message` and `errorCode`
- a `TridentNotebook` activity has a `notebookId`
- a `SqlServerStoredProcedure` activity has a `storedProcedureName` of two parts, schema and name, each made of ASCII letters, digits and `_`, with or without brackets (`[dw].[usp_load_ledger]` or `dw.usp_load_ledger`). An expression is not allowed there. The `linkedService` block is not checked
- each parameter has a known type (`string`, `int`, `float`, `bool`, `array` or `object`, `string` when `type` is missing) and its `defaultValue` fits that type. A number that is not finite (`NaN`, `Infinity`) fits no type, in a `defaultValue` and in a value given to the local run (`tests/test_pipeline.py::test_run_refuses_a_parameter_of_the_wrong_type`)
- expressions are read in two places only: a notebook parameter value and a `Fail` message. The whole values `@pipeline().parameters.<name>` and `@pipeline().TriggerTime` are allowed in a notebook parameter, and the text form `@{pipeline().parameters.<name>}` is allowed in both places. Each name must be declared. Any `@pipeline(` or `@{` left after the text forms are taken out is a problem, so nested paths such as `.p.y` or `.p['y']` and mixed forms such as `x @pipeline().parameters.p` are refused
- a notebook parameter is a text, a number, `true` or `false`, or an object whose `value` holds one of these or holds an object with a text `value` (the expression form). A missing `value`, a null, a list, a number that is not finite (`NaN`, `Infinity`), a deeper object or a non-text `value` in the inner object is a problem (`tests/test_pipeline.py::test_a_malformed_notebook_parameter_is_refused`)
- any other value that starts with `@` in a notebook parameter (for example `@utcnow()`) is not checked by `validate`; the step fails when it runs
- limits: at most 500 activities, at most 1000 `dependsOn` entries per activity, a file of at most 1000000 bytes

The file is opened once without following links, must be a regular file, and duplicate JSON keys are refused. Names and values in problem texts are shortened and control and bidirectional characters are shown as escapes.

Check: `tests/test_pipeline.py` has one broken fixture per rule, a hypothesis test that random acyclic graphs pass and one back edge fails, a differential test against a naive reference written in the test, and tests that `validate` and `run_local` raise nothing but `PipelineError` on random shapes and random file content.

## Batch of a scheduled run

The schedule file `deploy/pl_ledger_daily.schedule.json` holds no parameters; that Fabric then starts the pipeline with its defaults is not checked on Fabric. With the empty `batch_id` default, each batch notebook calls `pick_batch(batch_id, trigger_time)` and loads the folder `Files/batches/batch_<YYYYMMDD>/` of the UTC day of the trigger time, with that number as the batch sequence. In the local interpreter a run without parameters loads that folder and not a fixed default (`tests/test_local_run.py::test_a_run_without_parameters_loads_the_batch_of_the_trigger_day`); a daily run on Fabric is not checked. A run given `batch_id` uses it. A folder for the day must exist, or the bronze step fails. `pick_batch` reads `YYYY-MM-DDTHH:MM`, optional seconds and fraction, and `Z` or an offset such as `+05:00`, converts the time to UTC and takes that date (`tests/test_batches.py::test_pick_batch_takes_the_utc_day_of_the_trigger_time`); any other form is refused. The format of `@pipeline().TriggerTime` on Fabric is written from the Data Factory style and not checked on Fabric. A rerun of a failed scheduled run on a later day gets a new trigger time and so another batch folder; to load the batch of the earlier day again, pass its `batch_id`. The `Fail` messages show the `batch_id` parameter, which is empty for a scheduled run.

Order of batches: the bronze and silver notebooks refuse a batch whose sequence is below the highest `_batch_seq` already stored in their tables, with the message `batch <id> has sequence <n>, below the newest loaded sequence <m>; load batches in order`, before they write (`tests/test_bronze.py::test_an_older_batch_after_a_newer_one_is_refused`). A rerun of the newest batch is allowed. A dated sequence such as 20270102 is above every hand-named sequence of up to 8 digits below it, so after a scheduled run a hand-named batch such as `batch_005` is refused; `merge_silver` itself does not check the order.

## Local interpreter

`ledgerfabric.pipeline.run_local(pipeline, params, runner, run_procedure=...)` walks the activities in topological order. `run_local` takes `trigger_time` (a `datetime`, the current time when left out) and passes it to `@pipeline().TriggerTime` as UTC text such as `2027-01-02T06:00:00Z` (`tests/test_pipeline.py::test_the_trigger_time_is_passed_in_utc`). An activity runs when each dependency ended in one of its listed conditions, and is `Skipped` otherwise. A notebook that raises ends as `Failed`, and the `Failed` branches then run. A `Fail` activity that runs ends as `Failed` with its message and error code. The run exits with 1 when any record is `Failed`. If the runner raises something that is not an `Exception` (for example `KeyboardInterrupt`), the step is recorded as `Failed` with the message `interrupted: <name>` and the error is raised again. A caller that passes a list as `trace` keeps the records written so far. Checks: `tests/test_pipeline.py::test_base_exception_keeps_the_partial_trace`.

`ledgerfabric.local.make_runner` runs the notebook through the shim (see [shim.md](shim.md)).

`ledgerfabric.local.make_procedure_runner` handles the stored procedure activity. It does not run the procedure. It looks the name up in the `StoredProcedures` folders of the workspace (exact match, letter case included), and for `[dw].[usp_load_ledger]` it runs the DuckDB twin of the SELECT statements on the gold tables (see [warehouse.md](warehouse.md)). The record of that step carries the message `twin selects ran in DuckDB, the procedure itself did not run`. A missing gold table ends the step as `Failed`, and `fail_warehouse` then runs (`tests/test_local_run.py::test_warehouse_failure_takes_its_failure_branch`). The runner raises `PipelineError` for a twin file that cannot be read and for a procedure with no twin (`tests/test_local_run.py::test_a_missing_twin_file_fails_the_step_with_a_short_message`, `tests/test_local_run.py::test_a_procedure_without_a_twin_is_refused`), and `run_local` records any error of the runner as `Failed` (`tests/test_pipeline.py::test_procedure_failure_takes_its_failure_branch`). Without a procedure runner `run_local` refuses a pipeline that has such an activity before anything runs (`tests/test_local_run.py::test_repo_pipeline_needs_a_procedure_runner`). Parameter values passed to `run_local` are checked against the declared type. A bad value is a `PipelineError`.

The `rows` value in a record is the row count of the tables of that layer after the step: bronze counts the rows of the batch, silver and gold count all rows. A notebook other than `nb_bronze_load`, `nb_silver_merge` and `nb_gold_build` reports 0, so `nb_quality` shows 0 when it passes. A failed check ends `nb_quality` as `Failed` and `fail_quality` runs; the Warehouse step ran before it and is not undone (`tests/test_local_run.py::test_a_failed_quality_check_takes_its_failure_branch`). For `wh_load_ledger` the value is the number of rows the 7 twin SELECT statements returned together, not rows written to a Warehouse. A `Fail` or skipped activity has no value.

## Limits

- The `parameters` block and the activity field names are written from the Microsoft Learn definition pages and the Data Factory style. They are confirmed only by an export or a Fabric run, which has not happened.
- The `SqlServerStoredProcedure` activity and its `linkedService` block (type `DataWarehouse`, `artifactId`, `workspaceId`) are written from the Data Factory style, not from a Learn definition page or an export. No endpoint address is in the file.
- The interpreter supports only the activity types `TridentNotebook`, `Fail` and, with a procedure runner, `SqlServerStoredProcedure`. A type it does not support is refused before anything runs. For expressions it supports only the forms listed under Validator. Nested parameter paths, functions and other expression syntax are not supported: `validate` refuses nested paths and leftover `@pipeline(` or `@{` text, and a notebook parameter such as `@utcnow()` fails its step at run time.
- `step` records a `Fail` message it cannot fill in as `Failed` when it is called directly (`tests/test_pipeline.py::test_fill_text_refuses_leftovers_when_called_directly`). `run_local` refuses such a pipeline before running.
- A dependency with several conditions is met when any one of them holds. How Fabric combines several dependencies is not tried here.
- No schedule, timeout, retry or concurrency setting is read.
