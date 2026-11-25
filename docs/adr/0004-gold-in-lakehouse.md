# ADR 4: Gold lives in the Lakehouse and the Warehouse reads it

Status: accepted.

Context: the flow has a Spark side (bronze, silver, gold as Delta tables) and a T-SQL side (dimensions and facts in the schema `dw`). The gold numbers must be built in one place, or the two sides can drift apart.

Options:

- Build gold only in the Warehouse with T-SQL. One copy of the numbers, but nothing in this repo can run T-SQL, so the gold logic would have no local test.
- Build gold in the Lakehouse and have the Warehouse load procedure read it.

Decision: gold is built by the notebook `nb_gold_build`, and `dw.usp_load_ledger` reads `ledger.dbo.gold_trial_balance`, `ledger.dbo.gold_ap_open_items` and `ledger.dbo.gold_ar_open_items`. Trade-off: the facts are a second copy of gold, and the load adds a step that can fail.

Check: `tests/test_warehouse.py::test_twin_facts_equal_the_lakehouse_gold` runs the SELECT statements of the load in DuckDB on the gold tables of the synthetic fixture and compares the result with the gold rows read with Spark.

Consequence: the comparison runs in DuckDB, not in a Fabric Warehouse. Reading the lakehouse from the Warehouse by a three-part name is written from the T-SQL text only and has not run. See [../warehouse.md](../warehouse.md).
