# ADR 2: Notebooks as notebook-content.py

Status: accepted.

Context: the page https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment says a PySpark notebook is stored as `notebook-content.py` and not as `.ipynb`, and that cell output is not stored. The text of the page does not show the cell markers, only a screenshot.

Options: store `.ipynb` files (the page says Fabric does not); store `notebook-content.py` with the cell markers written by hand.

Decision: `notebook-content.py`. The first notebook, `nb_bronze_load`, has a header line, a metadata block, a parameter cell and one code cell, in the marker style that Fabric writes (`# METADATA ********************`, `# META` lines, `# CELL ********************`, `# PARAMETERS CELL ********************`). The markers were written from memory of that style and are not checked against a real export.

Consequence: the checker only asks that `notebook-content.py` or `notebook-content.sql` exists. A parser that reports unknown markers is planned. The three notebooks in `workspace/` run locally through the shim (`docs/shim.md`) in `tests/test_flow.py`. They have not run on Fabric.
