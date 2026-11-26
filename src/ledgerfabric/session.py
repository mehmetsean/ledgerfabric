from pyspark.sql import SparkSession

SKIP_OPTIONS = (
    "spark.sql.files.ignoreMissingFiles",
    "spark.sql.files.ignoreCorruptFiles",
)
JAVA_TRIM = "".join(map(chr, range(33)))


class SkipFilesError(Exception):
    pass


def refuse_skipping(
    spark: SparkSession, error: type[Exception] = SkipFilesError
) -> None:
    for option in SKIP_OPTIONS:
        value = str(spark.conf.get(option, "false"))
        if value.strip(JAVA_TRIM).strip().lower() == "true":
            raise error(f"the session sets {option} to true, so rows could be skipped")
