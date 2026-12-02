# ADR 15: Role files and row level security SQL are kept outside the item folders

Status: accepted.

Context: the repo needs workspace role assignments, OneLake data access roles and row level security for the Warehouse. None of them can run here.

Options:

- Put the row level security SQL inside the Warehouse item and the roles inside the lakehouse item as `data-access-roles.json`. The Learn page on lakehouse Git integration names that file (https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-git-deployment-pipelines, read 2026-11-25), but the part that was read does not show its shape.
- Keep all of them in `security/`, in the shapes of the REST request bodies and as plain SQL files.

Decision: `security/`. The two JSON files follow the request bodies on the Learn REST pages, with placeholder GUIDs. The SQL filters `dw.fct_gl_line`. As written, the filter returns no row to a user with no row in the mapping table, so it should not arrive with an item before that table is filled.

Trade-off: nothing in this repo applies the files. A person has to send the requests and run the SQL.

Check: `tests/test_security.py` checks the shape of the JSON files, lints the SQL and pins its text.
