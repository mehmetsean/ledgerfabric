# ADR 9: KQL is checked for structure and not run

Status: accepted.

Context: the KQL database script and the queryset are KQL. The [Kusto emulator page](https://learn.microsoft.com/en-us/azure/data-explorer/kusto-emulator-install) (read 2026-11-25) says ARM processors are not supported, so it does not run on an ARM laptop.

Options:

- Run the script in the emulator on another machine. This adds a second machine to the check.
- Write the files and check nothing.
- Check the structure in Python and compute the expected numbers in DuckDB.

Decision: the third option. `ledgerfabric.kql` accepts only the command forms that the [Git integration page](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/git-eventhouse-kql-database) lists as supported, and follows references between them. `kql_twin/` holds one hand-written DuckDB query per queryset tab.

Complexity: the check reads the text a fixed number of times, O(n) for n characters. A mapping, policy or encoding command also costs O(c) per entry for the c columns of its table. The cap is 100000 characters, and `tests/test_kql.py::test_the_checker_stays_fast_at_the_size_cap` runs the check at the cap.

Trade-off: a script that passes can still fail in an Eventhouse. The DuckDB numbers show what the queries are meant to return, not what KQL returns.

Consequence: every KQL statement stays marked "not run". The limits of the check are listed in [../realtime.md](../realtime.md).
