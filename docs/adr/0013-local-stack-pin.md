# ADR 13: Local Spark and Delta pin

Status: accepted.

Context: the spec names Fabric Runtime 2.0 (Spark 4.1, Delta 4.2, Java 21, Python 3.13) from https://learn.microsoft.com/en-us/fabric/data-engineering/runtime. The local stack is a Python 3.13 venv and JDK 21.

Options: pyspark 4.1.x with delta-spark 4.1.x; fall back to pyspark 4.0.1 with delta-spark 4.0.0.

Tried on 2026-11-25, Python 3.13.13, OpenJDK 21.0.13, Spark in local mode:

- delta-spark 4.1.0 with pyspark 4.1.4 (what pip picks): a MERGE failed with `NoClassDefFoundError: org/apache/spark/sql/catalyst/plans/logical/IgnoreCachedData` and the Delta classes were missing in the JVM.
- delta-spark 4.1.0 with pyspark 4.1.0: write and MERGE worked.

Decision: pyspark 4.1.0 and delta-spark 4.1.0. The fall back to 4.0.x is not needed. Check: `tests/test_env.py::test_delta_merge_on_pinned_stack` writes a Delta table and runs a MERGE on the pinned stack. To see the failure, install pyspark 4.1.4 next to delta-spark 4.1.0 and run that test.

Consequence: the Delta version is 4.1.0, not the 4.2 of the runtime, so behavior that differs between them is not covered. Delta jars are fetched from Maven Central by `configure_spark_with_delta_pip` on first use, so the first test run needs network access.
