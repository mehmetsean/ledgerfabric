# ADR 16: VACUUM keeps at least 168 hours and uses the hours it is given

Status: accepted.

Context: `VACUUM` deletes files. The Delta docs recommend a retention of at least 7 days (https://docs.delta.io/delta-utility/, read 2026-11-25). With the local Delta 4.1.0 and default session settings, the hours passed to `vacuum` did not decide what was deleted: a file 8 days old was removed by a call with 240 hours (`tests/test_maintenance.py::test_delta_alone_ignores_the_hours_it_is_given`).

Options:

- Pass hours and trust them.
- Offer no hours setting and let each table decide.
- Turn `spark.databricks.delta.vacuum.retentionWindowIgnore.enabled` off for the call, refuse fewer than 168 hours and refuse a table that sets `delta.deletedFileRetentionDuration`.

Decision: the third. The session setting is put back after the call. A session that sets `spark.sql.files.ignoreMissingFiles` or `spark.sql.files.ignoreCorruptFiles` to `true` is refused, so that `OPTIMIZE` does not rewrite a table without the rows of a skipped file. Every check runs before any table is changed.

Trade-off: a table that wants its own retention, longer or shorter, cannot be maintained by this step. The behavior of the Fabric runtime is not checked.

Complexity: the checks before the work walk every file of every table once, O(F) for F files. The time of `OPTIMIZE` and `VACUUM` is not measured.

Check: `tests/test_maintenance.py`.
