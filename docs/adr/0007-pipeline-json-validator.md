# ADR 7: Pipeline JSON checked by our own validator

Status: accepted.

Context: the pipeline definition is a JSON file (`pipeline-content.json`) next to a `.platform` file. The Microsoft Learn definition page lists the fields, but this repo holds no schema file for it, and nothing here can import the pipeline into a workspace. Without a check, a broken `dependsOn` or a missing failure path shows up only after a deploy.

Options:

- Trust the portal: open the item in a workspace and see whether it loads. Needs a capacity and cannot run in tests.
- Validate against a JSON schema. It needs a schema file, which this repo does not hold, and a schema cannot express a cycle check or "every task has a failure path".
- A small validator in Python, written from the definition page: it checks names, `dependsOn` targets, conditions, cycles, failure paths, `Fail` fields, declared parameters and parameter types.

Decision: the Python validator in `ledgerfabric.pipeline`, plus a local interpreter that runs the same file. Trade-off: the rules are our reading of the page. A file that passes may still be refused by Fabric, and a file Fabric accepts may fail here. The `parameters` block and the activity field names stay unconfirmed until an export or a run on Fabric is compared.

Complexity: A activities and D dependency entries. Name, target and condition checks are O(A + D). The cycle check is a topological sort (Kahn) in O(A + D). The failure path check builds one set of guarded names in O(D). Input size is capped: 500 activities, 1000 `dependsOn` entries per activity and a file of 1000000 bytes, so the worst case is bounded. `tests/test_pipeline.py::test_large_capped_graph_with_duplicate_entries_is_fast` times a graph at the cap.

Check: `tests/test_pipeline.py` has a broken fixture per rule, a property test (random acyclic graphs pass, one back edge fails), a differential test against a naive reference and a never-raises test on random input.

Expressions: only two forms are read, the whole value `@pipeline().parameters.<name>` in a notebook parameter and the text form `@{pipeline().parameters.<name>}` in a notebook parameter or a `Fail` message. Nested paths (`.p.y`, `.p['y']`) and any other leftover `@pipeline(` or `@{` text are refused by the validator. Supporting nested paths is planned only if a parameter of type `object` is added to the pipeline.

Consequence: each new activity type needs its own rules. The stored procedure activity has one rule (a two-part `storedProcedureName`). The local interpreter runs notebook and `Fail` activities, and a stored procedure activity only when the caller passes a procedure runner. The repo's runner executes the DuckDB twin and not the procedure, see [../warehouse.md](../warehouse.md).
