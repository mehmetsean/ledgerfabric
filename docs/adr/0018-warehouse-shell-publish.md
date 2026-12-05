# ADR 18: The proof run treats the Warehouse step as a known limit

Status: accepted.

Context: fabric-cicd 1.4.0 publishes a Warehouse as a shell only. `SHELL_ONLY_PUBLISH` in its `constants.py` (line 227) lists `Warehouse`, and `_publish_item` in `fabric_workspace.py` (line 768) sends no item files for the types in that list. So a deploy of `workspace/` creates the Warehouse `wh_ledger` without the `dw` tables and without `dw.usp_load_ledger`. In a proof run the pipeline step `wh_load_ledger` is then expected to fail, `fail_warehouse` runs and `nb_quality` does not run. This was read in the fabric-cicd 1.4.0 code and not run against Fabric. Check: print the package folder with the command in [deploy.md](../deploy.md), then run `grep -n -A5 SHELL_ONLY_PUBLISH <folder>/constants.py` and `grep -n SHELL_ONLY_PUBLISH <folder>/fabric_workspace.py`; `tests/test_deploy.py::test_the_plan_marks_every_shipped_kind_fabric_cicd_publishes_as_a_shell` checks the installed package.

Options:

- (a) Add a proof step that runs the Warehouse DDL and the procedure through the SQL endpoint of the Warehouse before the pipeline starts. Trade-off: it needs a TDS driver and a new dependency, and the step cannot be tested without Fabric either.
- (b) Keep the pipeline as it is. The proof run judges the three lakehouse notebooks on their own and reports a failed `wh_load_ledger` with a missing `nb_quality` as a known limit, not as a pass of the whole pipeline. Trade-off: the Warehouse load and the quality notebook are not proven on Fabric.

Decision: (b). It adds no dependency and keeps the proof result honest: the result line says `result: unverified: known limit`, the exit code is 3, and `steps.json` holds the result and the limit text, which says that the failure cause is not checked.

Rules of the verdict (`ledgerfabric.proof_steps.runs_verdict`):

- `nb_bronze_load`, `nb_silver_merge` and `nb_gold_build` must each be listed, and every run of each must be `Succeeded`.
- When every run of `wh_load_ledger` is `Failed`, the run is the known limit: `nb_quality` must be missing or `Skipped`, `fail_warehouse` may be missing, `Succeeded`, `Failed` or `Skipped`, and the other `fail_` activities may only be missing or `Skipped`.
- Otherwise `wh_load_ledger` and `nb_quality` must be listed and `Succeeded`, and every `fail_` activity must be missing or `Skipped`.
- Any other status of any activity fails the run.

Any `Failed` of `wh_load_ledger` counts as the known limit, also one with another cause such as a SQL, permission or data error; the run cannot tell them apart without a real run. That is why the result is called unverified and never passed. The error code and message of each activity run are kept, cleaned, in `activity_runs.json`: the first 80 and 300 characters of the text Fabric sends, counted before each control character becomes an escape such as `\x07`, so a kept value can be longer (`tests/test_proof_run.py::test_the_warehouse_error_is_kept_cleaned_in_the_evidence`).

Not confirmed: whether Fabric lists activities that did not run, whether it shows them as `Skipped`, and which status a `Fail` activity that ran gets. The verdict accepts the forms above for that reason.

Next step: option (a), listed in [limits.md](../limits.md).

Complexity: one pass over the activity runs, O(R) for R runs.

Check: `tests/test_proof_steps.py` and `tests/test_proof_run.py::test_a_warehouse_shell_failure_ends_unverified_with_the_known_limit`.
