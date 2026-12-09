# Summary

A two minute read on what this repo is and how to check it.

## What it solves

Monthly ledger batches arrive with rows sent again (replayed) and rows changed later (amended). The silver layer has to keep the latest row per key, and the gold trial balance has to balance in every period. This repo lays out that flow as Microsoft Fabric Git item folders (notebooks, a Warehouse, a pipeline, KQL items and deploy files) and checks them as files on a laptop, before any Fabric workspace exists. Nothing has run on Microsoft Fabric.

## How it works

1. A seeded splitter cuts synthetic CSV data into monthly batches and plants replayed and amended rows.
2. PySpark notebooks with Delta load bronze, merge silver incrementally and build gold tables. Tests compare the merge with a full reload.
3. The Warehouse T-SQL is linted, parsed and run as a DuckDB twin. The KQL files get a structure check.
4. The pipeline `pl_ledger_daily` runs through a local interpreter with a failure path, followed by ten data quality checks.
5. Deploy as code uses fabric-cicd, tested against a fake workspace. A proof script for a real workspace is tested only against a fake Fabric service.

## How to run it

You need [uv](https://docs.astral.sh/uv/) and JDK 21 on the PATH. The first Spark run downloads the Delta jars from Maven Central.

```
make setup
make all
make demo
make plan
```

`make all` runs ruff, mypy in strict mode, the dash check, the number check of the README and the tests. `make demo` runs the whole flow and writes `docs/demo/index.html`. `make plan` prints the deploy plan for both environments and sends nothing. CI on GitHub Actions runs the same checks on pull requests and on pushes to main.

## What it shows

- A medallion flow in PySpark and Delta with an incremental MERGE and a schema check.
- Fabric items kept as Git folders and checked as files: item layout, pipeline JSON, T-SQL, KQL and the deploy parameter file.
- Tests that tie numbers in the docs to the code, and a status page that lists what ran locally and what did not run.

## Limits

The data is synthetic. Nothing has run on Microsoft Fabric, the Warehouse files have not run on any T-SQL engine and no KQL has run on any engine. In the recorded timing run the incremental MERGE was not faster than a full reload. The full list is in [limits.md](limits.md) and [status.md](status.md).
