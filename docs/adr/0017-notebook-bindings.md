# ADR 17: Notebook bindings to the lakehouse and the environment

Status: accepted.

Context: the notebooks read and write the relative paths `Tables/...` and `Files/...` through Spark, and the bronze, silver and quality notebooks read `schema/tables.json` with the Python file API. Every notebook also imports the `ledgerfabric` package, which must come from an environment. This repo assumes, without a page read for it and without a Fabric run, that on Fabric a relative Spark path resolves against the default lakehouse of the notebook, that the Python file API sees that lakehouse under `/lakehouse/default/`, and that a notebook names its default lakehouse and its environment in the `dependencies` object of its first `META` block. None of this is checked.

The ids in that block must be the ids of the deployed items, which differ per workspace. fabric-cicd 1.4.0 handles this in two ways, read in its code and not run against Fabric (print the package folder with `.venv/bin/python -c "import fabric_cicd, pathlib; print(pathlib.Path(fabric_cicd.__file__).parent)"`):

- `FabricWorkspace._replace_logical_ids` in `fabric_workspace.py` replaces any `logicalId` of an item in the folder, wherever it appears in another item's file, with the id of the deployed item. `FabricWorkspace._replace_workspace_ids` replaces the all-zero GUID in a `default_lakehouse_workspace_id` or `workspaceId` field with the target workspace id. `_publish_item` runs both on every text file of an item except `.platform`.
- `parameter.yml` `find_replace` entries with the dynamic values `$items.Lakehouse.<name>.$id` and `$workspace.$id`.

Options:

1. Put the `logicalId` of `ledger.Lakehouse` and of `env_ledgerfabric.Environment` and the all-zero workspace id in the block, and let the automatic replacement fill in the deployed ids.
2. Put placeholder text in the block and add `find_replace` entries per notebook to `parameter.yml`.

Decision: option 1. It needs no entry per notebook, and the pipeline already uses the same form (`notebookId` holds a notebook `logicalId`). `tests/test_items.py::test_fabric_cicd_replaces_the_shipped_binding_ids` calls the two fabric-cicd functions on the shipped `nb_bronze_load` source with made up deployed ids and checks the result. That test calls the functions directly, not a deploy. The publish order of fabric-cicd 1.4.0 (`SERIAL_ITEM_PUBLISH_ORDER` in `constants.py`) puts `Lakehouse` and `Environment` before `Notebook`, so the ids should exist when the notebooks are published (read in the fabric-cicd 1.4.0 code, not run; check: print the package folder with the command in [deploy.md](../deploy.md), then run `grep -n -A12 SERIAL_ITEM_PUBLISH_ORDER <folder>/constants.py`).

The environment asks for Runtime 2.0, which Microsoft Learn lists with Spark 4.1, Python 3.13 and Delta Lake 4.2 (https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0, read 2026-12-04). The wheel it carries is built by `make proof-files` without the `pyspark`, `delta-spark` and `py4j` requirements, because the runtime provides Spark. Moving those three to an optional extra was not chosen: the notices, the pin tests and the local setup treat them as runtime dependencies of the local stack. Locally the stack is delta-spark 4.1.0, not Delta Lake 4.2. The library install and the Spark API on Fabric are not checked.

The Python file API reads the schema from `/lakehouse/default/Files/schema/tables.json`. Spark keeps the relative paths. The local shim maps `/lakehouse/default/Tables` and `/lakehouse/default/Files` to the same local folders as `Tables` and `Files` (`tests/test_shim.py::test_map_paths_maps_the_default_lakehouse_mount`).

Consequence: the item checker reads the first `META` block of every `notebook-content.py` and reports `lakehouse_binding` unless `default_lakehouse` is the `logicalId` of a lakehouse in the folder (same letter case, because the fabric-cicd replacement is a plain text search), `default_lakehouse_name` is that lakehouse's `displayName` and `default_lakehouse_workspace_id` is the all-zero GUID, and `environment_binding` unless `environmentId` is the `logicalId` of an environment in the folder and `workspaceId` is the all-zero GUID. A missing, unreadable or broken block is `notebook_meta`. `notebook-content.sql` files are not read by this rule. The block format is modeled on the Fabric export style and is not checked against a real export.
