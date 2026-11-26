# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# PARAMETERS CELL ********************

batch_id = "batch_001_2025-01"
schema_path = "Files/schema/tables.json"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "tags": [
# META     "parameters"
# META   ]
# META }

# CELL ********************

from pathlib import Path

from pyspark.sql import functions as F

from ledgerfabric.lakehouse import load_spec, read_batch_file
from ledgerfabric.session import refuse_skipping

refuse_skipping(spark)
names = ["journal_lines", "ar_invoices", "ar_receipts", "ap_invoices", "ap_payments"]
sequence = int(batch_id.split("_")[1])
specs = load_spec(Path(schema_path))
frames = {}
for name in names:
    source = f"Files/batches/{batch_id}/{name}.csv"
    spec = specs[name]
    frames[name] = read_batch_file(spark, source, list(spec.columns), spec.key)
for name, frame in frames.items():
    frame = frame.withColumn("_batch_id", F.lit(batch_id))
    frame = frame.withColumn("_batch_seq", F.lit(sequence))
    frame = frame.withColumn("_source_file", F.input_file_name())
    frame.write.format("delta").mode("append").save(f"Tables/bronze_{name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
