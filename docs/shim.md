# Local shim

`ledgerfabric.shim` runs the notebooks in `workspace/` on a laptop. Nothing here has run on Microsoft Fabric.

## What it does

- `get_spark(warehouse)` starts a local Spark session (local[2]) with the Delta extension and catalog.
- Paths: a notebook writes `Tables/<name>` and `Files/<path>`. `run_notebook(folder, root, spark, params)` rewrites the string prefixes `Tables` and `Files` in each code cell to `<root>/Tables` and `<root>/Files`, then runs the cells in order in one namespace. `table_path(root, name)` gives the same location for tests.
- Parameters: `read_parameters(text)` reads the assignments in the cell marked `PARAMETERS CELL` with `ast.literal_eval`. `run_notebook` sets the values passed in `params` after that cell runs. An unknown name raises `NotebookError`.
- Cells marked `METADATA` are skipped.

## notebookutils calls

The notebooks in `workspace/` call no `notebookutils` or `mssparkutils` function. The shim provides none. Check: `tests/test_docs.py::test_notebooks_call_no_notebookutils`.

## Limits

- Run only trusted notebooks: `run_notebook` executes the cell text as Python.
- The path rewrite is textual: a regex on quoted string literals, not a parse of the code. A notebook that builds a path from pieces is not mapped.
- The bronze, silver, gold, stream, quality and maintenance notebooks import the `ledgerfabric` package. A Fabric environment with that package attached is not tried.
- Spark local mode is not a Fabric Spark pool.
