# ADR 2: Notebooks as notebook-content.py

Status: accepted.

Context: the page https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment (not checked again) says a PySpark notebook is stored as `notebook-content.py` and not as `.ipynb`, and that cell output is not stored. The text of the page does not show the cell markers, only a screenshot.

Options: store `.ipynb` files (the page says Fabric does not); store `notebook-content.py` with the cell markers written by hand.

Decision: `notebook-content.py`. The first notebook, `nb_bronze_load`, has a header line, a metadata block, a parameter cell and one code cell, in the marker style modeled on Fabric notebook exports (`# METADATA ********************`, `# META` lines, `# CELL ********************`, `# PARAMETERS CELL ********************`). The markers are modeled on that style and are not checked against a real export.

Consequence: the checker asks that `notebook-content.py` or `notebook-content.sql` exists, and reads the first `META` block of `notebook-content.py` for the lakehouse and environment bindings ([ADR 17](0017-notebook-bindings.md)). A parser that reports unknown markers is planned. The notebooks in `workspace/` run locally through the shim (`docs/shim.md`): the three batch notebooks in `tests/test_flow.py`, `nb_stream_events` in `tests/test_stream.py`, `nb_quality` in `tests/test_quality.py` and `nb_maintenance` in `tests/test_maintenance.py`. They have not run on Fabric.
