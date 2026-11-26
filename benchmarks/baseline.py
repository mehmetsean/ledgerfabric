from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from ledgerfabric.lakehouse import (
    ROW_HASH,
    TableSpec,
    add_hash,
    build_gold,
    refuse_bad_values,
)
from ledgerfabric.session import refuse_lax_casts, refuse_skipping


def full_reload(
    spark: SparkSession, tables: str, specs: dict[str, TableSpec], upto: int
) -> None:
    refuse_skipping(spark)
    refuse_lax_casts(spark)
    frames = {}
    for name, spec in specs.items():
        bronze = spark.read.format("delta").load(f"{tables}/bronze_{name}")
        frames[name] = bronze.filter(F.col("_batch_seq") <= upto)
        refuse_bad_values(frames[name], spec, name)
    for name, spec in specs.items():
        frame = frames[name]
        for column, dtype in spec.columns.items():
            if dtype != "string":
                frame = frame.withColumn(column, F.col(column).cast(dtype))
        frame = add_hash(frame, spec)
        order = Window.partitionBy(spec.key).orderBy(
            F.col("_batch_seq").desc(), F.col(ROW_HASH).desc()
        )
        frame = frame.withColumn("_rank", F.row_number().over(order))
        frame = frame.filter("_rank = 1").select(*spec.columns)
        frame.write.format("delta").mode("overwrite").save(f"{tables}/silver_{name}")
    build_gold(spark, tables)
