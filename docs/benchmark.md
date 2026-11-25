# Benchmark (small form)

Synthetic data only. Decision support only.

Question: for a sequence of monthly batches, how does the incremental silver MERGE (with a full gold rebuild after each batch) compare with a full reload of silver and gold from all bronze rows so far?

Command: `python benchmarks/run.py --months 12`. Seed 42, 12 months of synthbiz data, 12 batches with 2 planted replays and 1 planted amendment per batch after the first. The script checks that silver (table columns) and the three gold tables are equal for both methods and exits 1 if not, before it times anything. Then it runs one warm up and 3 timed runs per method and prints the median.

Measured on 2026-11-25, one run of that command:

machine: Darwin arm64, 10 cores, Python 3.13.13, Spark 4.1.0 local[2]

| method | last batch s | whole sequence s | rows per s | delta files |
| --- | --- | --- | --- | --- |
| merge | 16.14 | 158.57 | 13 | 117 |
| baseline | 11.03 | 117.78 | 111 | 96 |

How to read it:

- Rows per second is rows read from bronze divided by the wall time of the whole sequence. The merge reads each batch once. The baseline reads every bronze row again at each step, so it reads more rows in total.
- Delta files are the parquet files under the silver and gold folders at the end of the last run.
- The Mac was busy with other jobs during this run (load average about 30 on 10 cores), so the seconds are noisy. The order of the two methods, not the absolute seconds, is the result: at this size the merge was slower than the full reload, which matches the expectation written in the spec.
- Only the 12 month form was run. The 36 and 120 month inputs and the pipeline interpreter table from the spec are not built.
- Gold is rebuilt in full in both methods, so this does not measure period scoped gold.
- These numbers say nothing about Microsoft Fabric.
