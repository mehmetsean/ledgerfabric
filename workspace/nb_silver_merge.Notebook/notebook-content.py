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

from ledgerfabric.batches import pick_batch
from ledgerfabric.lakehouse import load_spec, merge_silver, refuse_older

specs = load_spec(Path(schema_path))
batch_id, sequence = pick_batch(batch_id, trigger_time)
refuse_older(spark, [f"Tables/silver_{n}" for n in specs], batch_id, sequence)
for name, spec in specs.items():
    bronze = spark.read.format("delta").load(f"Tables/bronze_{name}")
    batch = bronze.filter(bronze["_batch_id"] == batch_id)
    counts = merge_silver(spark, "Tables", name, spec, batch, sequence)
    print(name, counts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
