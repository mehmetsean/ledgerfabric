# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5b2f0c9e-3a41-4d7b-9c1e-6f8a2d4b7e10",
# META       "default_lakehouse_name": "ledger",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "8545befd-54c6-4261-98d1-0b9fef0bf335",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

batch_id = "batch_001_2025-01"
trigger_time = ""
schema_path = "/lakehouse/default/Files/schema/tables.json"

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

from ledgerfabric.batches import pick_batch
from ledgerfabric.lakehouse import (
    load_spec,
    read_batch_file,
    refuse_older,
    write_bronze,
)
from ledgerfabric.session import refuse_skipping

refuse_skipping(spark)
names = ["journal_lines", "ar_invoices", "ar_receipts", "ap_invoices", "ap_payments"]
batch_id, sequence = pick_batch(batch_id, trigger_time)
refuse_older(spark, [f"Tables/bronze_{n}" for n in names], batch_id, sequence)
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
    write_bronze(frame, f"Tables/bronze_{name}", batch_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
