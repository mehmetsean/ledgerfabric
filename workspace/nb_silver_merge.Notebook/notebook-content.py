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

from ledgerfabric.lakehouse import load_spec, merge_silver

specs = load_spec(Path(schema_path))
sequence = int(batch_id.split("_")[1])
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
