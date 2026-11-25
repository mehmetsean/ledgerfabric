# Benchmark (small form)

Synthetic data only. Decision support only. Not legal, tax, accounting or assurance advice. No guarantee of compliance.

Question: for a sequence of monthly batches, how does the incremental silver MERGE (with a full gold rebuild after each batch) compare with a full reload of silver and gold from all bronze rows so far?

Command: `python benchmarks/run.py --months 12`. Seed 42, 12 months of synthbiz data, 12 batches with 2 planted replays and 1 planted amendment per batch after the first. The script checks that silver (table columns) and the three gold tables are equal for both methods and exits 1 if not, before it times anything. Then it runs one warm up and 3 timed runs per method and prints the median.

Measured on 2026-11-25 with the code of commit 648a5d9 (the first commit that has `benchmarks/run.py`), one run of that command, each row a median of 3 timed runs. The baseline tie rule changed after that run, so the table is not re-measured on the current head:

machine: Darwin arm64, 10 cores, Python 3.13.13, Spark 4.1.0 local[2]

| method | last batch s | whole sequence s | rows per s (older column) | delta files |
| --- | --- | --- | --- | --- |
| merge | 16.14 | 158.57 | 13 | 117 |
| baseline | 11.03 | 117.78 | 111 | 96 |

How to read it:

- The rows per second column in the table above was computed from different row counts for the two methods (merge rows read, baseline rows re-read) and should not be compared. The script now divides the input batch rows by wall time for both methods. The table above is not re-measured.
- Delta files are the parquet files under the silver and gold folders at the end of the last run.
- This is one noisy run at high load (load average about 30 on 10 cores). It is unproven on a quiet machine. At this size the merge was slower than the full reload in that run, which matches the expectation written in the spec.
- The equality check compares the final state only, not the state after each batch.
- Only the 12 month form was run. The 36 and 120 month inputs and the pipeline interpreter table from the spec are not built.
- Gold is rebuilt in full in both methods, so this does not measure period scoped gold.
- These numbers say nothing about Microsoft Fabric.
