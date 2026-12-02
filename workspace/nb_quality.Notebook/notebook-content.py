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

from ledgerfabric.lakehouse import load_spec
from ledgerfabric.quality import require_clean, run_checks

results = run_checks(spark, "Tables", load_spec(Path(schema_path)))
for result in results:
    print(result.line())
require_clean(results)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
