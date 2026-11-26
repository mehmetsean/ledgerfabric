# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# PARAMETERS CELL ********************

batch_id = "batch_001_2025-01"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "tags": [
# META     "parameters"
# META   ]
# META }

# CELL ********************

from pyspark.sql import functions as F

from ledgerfabric.session import refuse_skipping

refuse_skipping(spark)
names = ["journal_lines", "ar_invoices", "ar_receipts", "ap_invoices", "ap_payments"]
sequence = int(batch_id.split("_")[1])
for name in names:
    source = f"Files/batches/{batch_id}/{name}.csv"
    frame = spark.read.option("header", True).option("inferSchema", False).csv(source)
    frame = frame.withColumn("_batch_id", F.lit(batch_id))
    frame = frame.withColumn("_batch_seq", F.lit(sequence))
    frame = frame.withColumn("_source_file", F.input_file_name())
    frame.write.format("delta").mode("append").save(f"Tables/bronze_{name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
