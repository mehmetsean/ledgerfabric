# Duet notes

Short notes on choices made during a review pass, one line each.

- 2026-12-09: docs/SUMMARY.md repeats only what the README, docs/status.md and docs/limits.md already state. It gives no counts or timings, so `make numbers` does not need to cover it.
- 2026-12-09: No CONTRIBUTING.md added. The README says outside code contributions are not accepted, and none of the related ledger repos has one. SECURITY.md was already in place.
- 2026-12-09: fabric-cicd 1.5.0 drops `Warehouse` from `SHELL_ONLY_PUBLISH`, but its `_items/_warehouse.py` still publishes a shell unless the feature flag `enable_warehouse_definition_publish` is on and the item folder holds a `.sqlproj` file. `wh_ledger.Warehouse` has no `.sqlproj`, so the known limit of ADR 18 stays. The tests and docs that read the 1.4.0 code need an update before that bump. Read in the package code, not run.
- 2026-12-09: delta-spark 4.4.1 asks for pyspark 4.2.0 or lower, so the pyspark 4.3.0 bump cannot go in with any delta-spark release read on PyPI that day. delta-spark 4.4.1 with pyspark 4.1.0 moves further from the Delta 4.2 of Fabric Runtime 2.0 (ADR 13), so both Spark bumps are left to the owner.
- 2026-12-09: README commands run in a Linux sandbox (Python 3.13, OpenJDK 21): `make setup`, `make numbers`, `make plan`, `make proof-plan`, `make demo` (the committed demo pages stayed the same), `make demo-fail`, `make proof-files`, the item checker one liner (prints `[]`) and the `scripts/demo.py --records` plus `scripts/monitor.py` pair (exit 0). All worked as the README says. The full test suite was left to CI.
