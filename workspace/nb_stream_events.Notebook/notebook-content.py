# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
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
