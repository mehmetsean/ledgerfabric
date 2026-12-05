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

events_path = "Files/events"
checkpoint_path = "Files/checkpoints/stream_journal_lines"
table_path = "Tables/stream_journal_lines"
delay_seconds = 86400

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "tags": [
# META     "parameters"
# META   ]
# META }

# CELL ********************

from ledgerfabric.stream import run_stream

count = run_stream(spark, events_path, table_path, checkpoint_path, delay_seconds)
print("rows", count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
