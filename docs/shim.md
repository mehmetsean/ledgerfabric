# Local shim

`ledgerfabric.shim` runs the notebooks in `workspace/` on a laptop. Nothing here has run on Microsoft Fabric.

## What it does

- `get_spark(warehouse)` starts a local Spark session (local[2]) with the Delta extension and catalog.
- Paths: a notebook writes `Tables/<name>` and `Files/<path>` through Spark, and reads the table spec with the Python file API from `/lakehouse/default/Files/schema/tables.json`, the path where Fabric is assumed to show the default lakehouse, not checked ([ADR 17](adr/0017-notebook-bindings.md)). `run_notebook(folder, root, spark, params)` rewrites the string prefixes `Tables`, `Files`, `/lakehouse/default/Tables` and `/lakehouse/default/Files` in each code cell to `<root>/Tables` and `<root>/Files`, then runs the cells in order in one namespace. `table_path(root, name)` gives the same location for tests.
- Parameters: `read_parameters(text)` reads the assignments in the cell marked `PARAMETERS CELL` with `ast.literal_eval`. `run_notebook` sets the values passed in `params` after that cell runs. An unknown name raises `NotebookError`.
- Cells marked `METADATA` are skipped. The `dependencies` block in the first one is read only by the item checker, not by the shim.

## Batch files

The notebook `nb_bronze_load` reads the five files of a batch and the table spec (`schema_path`). It checks all five files before the first write, so a refused file leaves the bronze tables as they were (`tests/test_bronze.py::test_a_bad_file_fails_the_step_and_appends_nothing`). A file is refused when:

- it is empty, or its path does not give exactly one file with content (`tests/test_bronze.py::test_a_folder_with_two_files_is_refused`)
- it is not UTF-8 (`tests/test_bronze.py::test_a_file_that_is_not_utf8_is_refused`)
- the strict mode of the Python `csv` module cannot read it, for example text after a closing quote or a quote that is not closed. That module also refuses a field longer than its default limit of 131072 characters (`tests/test_bronze.py::test_a_bad_file_fails_the_step_and_appends_nothing`)
- the header does not name each column of the table spec exactly once, with the same letter case. Another column order is accepted (`tests/test_bronze.py::test_columns_in_another_order_are_read_by_name`)
- a line that is not empty has more or fewer fields than the header
- the key column of the table spec is empty in a line, made only of white space or has white space at an end (`tests/test_bronze.py::test_a_bad_file_fails_the_step_and_appends_nothing`)
- Spark reads other values than the Python `csv` module, for example a carriage return and line feed inside a value of a file with such line ends, which Spark turns into a line feed (`tests/test_bronze.py::test_spark_turns_crlf_inside_a_value_into_a_line_feed`), or a file with both kinds of line ends where Spark keeps a line end character in a value

Spark reads the files with `"` as quote and escape character, `multiLine` and `FAILFAST` (`tests/test_bronze.py::test_the_spark_reader_alone_refuses_short_and_long_rows`). An empty field is stored as null. A value with quotes, commas, line feeds or backslashes reaches silver unchanged (`tests/test_bronze.py::test_quotes_commas_and_newlines_reach_silver_unchanged`).

Limits:

- The check holds each file in driver memory. Large files are not measured.
- Each file is read again for the write. A file that changes during the step is not checked again.
- Each bronze table is written with `replaceWhere` on `_batch_id`, so a rerun of a batch replaces its rows instead of adding them again (`tests/test_bronze.py::test_a_rerun_of_a_batch_replaces_its_bronze_rows`). The five writes are not one transaction. A write that fails can leave some tables written; a rerun of the batch replaces them, so each table holds one copy of the batch (`tests/test_bronze.py::test_a_rerun_after_a_partial_write_leaves_one_copy_per_table`). A corrected file needs a new batch id with a higher sequence for silver to change: the silver MERGE ignores rows of the same sequence, so a rerun under the old id changes bronze only (`tests/test_bronze.py::test_a_corrected_file_needs_a_new_batch_id_to_change_silver`).
- The batch comes from `pick_batch(batch_id, trigger_time)` in `ledgerfabric.batches`: a given `batch_id` must be `batch_`, 1 to 7 digits and an optional `_YYYY-MM` with a month from 01 to 12, or `batch_` and a date `YYYYMMDD` from the year 1000, and its digits are the batch sequence (`tests/test_batches.py::test_pick_batch_refuses_other_batch_ids`). An empty `batch_id` takes `batch_<YYYYMMDD>` from the UTC day of `trigger_time` (`tests/test_bronze.py::test_a_scheduled_run_loads_the_batch_of_the_trigger_day`, `tests/test_batches.py::test_pick_batch_takes_the_utc_day_of_the_trigger_time`). Any other value stops the notebook before it reads a file.
- The bronze and silver notebooks refuse a batch whose sequence is below the highest one already stored, before they write; see [pipeline.md](pipeline.md).
- Not run on Fabric.

## notebookutils calls

The notebooks in `workspace/` call no `notebookutils` or `mssparkutils` function. The shim provides none. Check: `tests/test_docs.py::test_notebooks_call_no_notebookutils`.

## Limits

- Run only trusted notebooks: `run_notebook` executes the cell text as Python.
- The path rewrite is textual: a regex on quoted string literals, not a parse of the code. A notebook that builds a path from pieces is not mapped. The shim also maps a relative `Files/...` path given to the Python file API, which is assumed, not checked on Fabric, to resolve on Fabric only for Spark; `tests/test_shim.py::test_repo_notebooks_read_the_schema_through_the_mount` checks that the shipped notebooks pass no relative `Files` path to `Path`.
- The bronze, silver, gold, stream, quality and maintenance notebooks import the `ledgerfabric` package. They bind the environment `env_ledgerfabric`, which gets the package wheel only in the copy that `make proof-files` builds; that environment has never been published or run on Fabric.
- Spark local mode is not a Fabric Spark pool.
