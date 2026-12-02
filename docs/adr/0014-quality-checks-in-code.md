# ADR 14: Quality checks are Spark code in one module

Status: accepted.

Context: the silver and gold tables need checks that run in a notebook, locally through the shim and, as planned, on Fabric.

Options:

- Add a data quality library as a dependency.
- Write the checks as T-SQL against the SQL analytics endpoint. This repo has no T-SQL engine.
- Write a small set of checks in PySpark in `ledgerfabric.quality` and call it from the notebook `nb_quality`.

Decision: the PySpark module. Each check is a function that returns the number of things that are wrong, and 0 is a pass. All checks run even when one fails, then the notebook raises if any did not pass.

Where it runs: the pipeline order in the spec puts the quality activity after the Warehouse step. A failed check marks the run as failed, but the Warehouse step has already run. Moving the checks before it is planned only if the checks are meant to gate the load.

Complexity: let T be the rows of the tables a check reads. A check is a fixed number of scans, group bys, joins or set differences. A scan is O(T). A group by, join or set difference by sorting is O(T log T) in the worst case. The number of checks is fixed, and every run reads whole tables, not only the new batch. Run time is not measured.

Trade-off: no library of ready rules, and the three gold checks compute gold from silver with a second copy of the rule, so a rule that is wrong in both places passes.

Check: `tests/test_quality.py` runs each check on the clean fixture and on a table broken on purpose.
