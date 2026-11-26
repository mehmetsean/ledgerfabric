# ADR 10: Spark Structured Streaming with a watermark and an insert-only MERGE

Status: accepted.

Context: journal line events can arrive twice, out of order or late. A micro-batch can run again after a failure, and a stream can be started again with an empty checkpoint. A batch or a replay of one run must not store a row twice, and the code must run as a notebook on a laptop.

Options:

- Append every event to Delta and remove copies when reading. Every reader has to repeat the rule.
- Remove copies with a watermark only. A new checkpoint starts with an empty state, so a replay can insert the same id again.
- Remove copies with a watermark, then insert new ids with a MERGE in `foreachBatch`.
- Reload the whole table from all files in each run. No state to manage, and the work grows with the number of files.

Decision: the third option. `withWatermark` plus `dropDuplicatesWithinWatermark` limits the copies and drops late rows. The MERGE on `line_id` only inserts, so running a batch again adds no row twice. A replay with a new checkpoint adds nothing when one run processed all the files, with the same file times and delay. After files arrived across separate runs, a replay can add rows that were dropped as late, because the saved watermark is gone. A stored row is never updated, because a posted journal line is treated as fixed, so no order guard is needed.

Complexity, for b rows in a micro-batch, W distinct ids held inside the watermark and T rows in the table:

- Duplicate state: O(b) lookups per micro-batch, O(W) rows of state in total. Removing old state is bounded by O(W) per micro-batch.
- MERGE: a join of b rows with the table. The table is not partitioned, so the worst case reads all T rows: O(b + T) per micro-batch.
- Line check: each line is parsed once in a Python function, O(bytes) per micro-batch.
- Event generator: O(n log n + n F) for n events and F files.

These are bounds from the design. Run time and state size are not measured.

Trade-off: late events are dropped without a copy elsewhere, and which ones are dropped depends on how events are grouped into files. The stream reads only the files that the folder rules allow, and a file that changes after a run read it is not read again. Both are described in [../realtime.md](../realtime.md). The MERGE cost grows with the table.

Check: `tests/test_stream.py::test_duplicates_and_disorder_inside_the_watermark_give_the_unique_events`, `tests/test_stream.py::test_a_second_run_and_a_replay_of_one_run_change_nothing`, `tests/test_stream.py::test_a_replay_after_separate_runs_can_add_a_dropped_row` and `tests/test_stream.py::test_a_batch_rerun_after_a_crash_adds_no_row_twice`.

Consequence: the stream is marked "not run" on Microsoft Fabric until it runs there.
