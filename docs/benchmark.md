# Benchmark

Synthetic data only. Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.

Every number on this page is checked by `python scripts/reproduce_readme.py --check`. Counts are computed again; timing values are compared with [benchmarks/measured.json](../benchmarks/measured.json), which was typed in by hand from the script output. Nothing reruns the timings.

## Merge against full reload

Question: for a sequence of monthly batches, how does the incremental silver MERGE (with a full gold rebuild after each batch) compare with a full reload of silver and gold from all bronze rows so far?

Measured on 2026-11-27 with the code of commit 794db32: seed 42, one warm up and 3 timed runs per method, the median of the timed runs. Machine: Darwin arm64, 10 cores, Python 3.13.13, Spark 4.1.0 local[2].

This was not a quiet machine. Other work ran on it during the runs, and the load averages below show it.

The data holds 2 planted replays and 1 planted amendment per batch after the first. The script checks that silver (table columns) and the gold tables are equal for both methods and exits 1 if they differ, before it times anything.

### 12 months

Command: `python benchmarks/run.py --months 12`. 12 batches, 2087 input rows with the planted rows. Load average (1, 5 and 15 minutes) at the start 3.01 2.12 1.86, at the end 26.51 18.64 12.96. A reading during the run showed a 1 minute load of 10.48.

| method | last batch s | whole sequence s | input rows per s | delta files |
| --- | --- | --- | --- | --- |
| merge | 12.62 | 112.32 | 19 | 117 |
| baseline | 8.66 | 78.94 | 26 | 96 |

Merge time divided by full reload time: 1.42 over the whole sequence, 1.46 on the last batch.

How to read it:

- A ratio above 1 means the merge was slower than the full reload.
- Input rows per second is the same input row count divided by the wall time of the whole sequence, for both methods.
- The load average counts every process on the machine, so the value at the end includes the benchmark itself.
- Delta files are the parquet files under the silver and gold folders at the end of the last run.
- Gold is rebuilt in full in both methods, so this does not measure period scoped gold, which is not built.

## Pipeline interpreter against direct notebook calls

What it measures: the time of a local pipeline run through `ledgerfabric.pipeline.run_local` against a plain loop that calls the same notebooks and the DuckDB twin of the Warehouse step. The pipeline way also validates the definition, keeps run records and counts table rows with Spark after each batch notebook, so the difference includes these extra steps and is not split into parts here. The last line times the interpreter alone. It is not the overhead of a Microsoft Fabric pipeline. The script stops with an error if silver or gold differ between the ways. The ways take turns going first from round to round.

Command: `python benchmarks/overhead.py --months 3 --runs 1`. Measured with the library, notebook and twin code of commit 794db32, seed 42: one warm up and 1 timed run, with the direct way first in it, so the difference can be noise. Load average (1, 5 and 15 minutes) at the start 11.93 15.53 12.51, at the end 19.82 18.22 14.48.

| way | last batch s | whole sequence s |
| --- | --- | --- |
| pipeline | 20.76 | 62.46 |
| direct | 18.10 | 56.40 |

Pipeline time divided by direct time over the whole sequence: 1.11 (difference 6.06 s). The interpreter alone, with steps that do nothing: 0.08 ms per pipeline run.

## Limits

- One machine, one recorded run of each command, and the machine was not quiet: other work ran on it at the same time. The times and their ratios can differ on a quiet machine. Other machines, data sizes and Spark settings are not measured.
- No time has an interval around it.
- Month inputs not run to the end, so with no result: 36 and 120.
- The equality check compares the final state only, not the state after each batch.
- These numbers say nothing about Microsoft Fabric.
