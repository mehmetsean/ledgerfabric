# Pipeline

`workspace/pl_ledger_daily.DataPipeline/pipeline-content.json` holds the pipeline. Nothing here has run on Microsoft Fabric.

## Definition

- Parameters: `batch_id` and `environment`, both text, with default values.
- Activities in order: `nb_bronze_load`, `nb_silver_merge`, `nb_gold_build` (type `TridentNotebook`, each after the one before with condition `Succeeded`). A quality activity and a Warehouse load activity are planned and not in the file.
- Failure path: `fail_bronze`, `fail_silver` and `fail_gold` (type `Fail`, each with `message` and `errorCode`), each after its step with condition `Failed`.
- Each notebook activity passes `batch_id` from `@pipeline().parameters.batch_id`. The notebook id is the `logicalId` from the notebook's `.platform`, and the workspace id is the all zero GUID.

## Validator

`ledgerfabric.pipeline.validate(path or dict)` returns a list of problem texts, empty when the file is fine. Bad JSON, a wrong shape and missing keys are problems, not exceptions. Rules:

- activity names are unique
- every `dependsOn` target exists
- conditions are `Succeeded`, `Failed`, `Skipped` or `Completed`
- the graph has no cycle (Kahn topological sort, O(A + D) for A activities and D dependencies)
- every task activity has another activity that depends on it with the condition `Failed`
- a `Fail` activity has a non-empty `message` and `errorCode`
- a `TridentNotebook` activity has a `notebookId`

Check: `tests/test_pipeline.py` has one broken fixture per rule, and a hypothesis test that random acyclic graphs pass and one back edge fails.

## Local interpreter

`ledgerfabric.pipeline.run_local(pipeline, params, runner)` walks the activities in topological order. An activity runs when each dependency ended in one of its listed conditions, and is `Skipped` otherwise. A notebook that raises ends as `Failed`, and the `Failed` branches then run. A `Fail` activity that runs ends as `Failed` with its message and error code. The run exits with 1 when any record is `Failed`.

`ledgerfabric.local.make_runner` runs the notebook through the shim (see [shim.md](shim.md)). The `rows` value in a record is the row count of the tables of that layer after the step: bronze counts the rows of the batch, silver and gold count all rows.

## Limits

- The `parameters` block and the activity field names are written from the Microsoft Learn definition pages and the Data Factory style. They are confirmed only by an export or a Fabric run, which has not happened.
- The interpreter supports only `TridentNotebook` and `Fail`, the parameter expression `@pipeline().parameters.<name>` and the text form `@{pipeline().parameters.<name>}` in a `Fail` message. Anything else is refused or fails the step.
- A dependency with several conditions is met when any one of them holds. How Fabric combines several dependencies is not tried here.
- No schedule, timeout, retry or concurrency setting is read.
