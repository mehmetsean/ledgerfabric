from pyspark.sql import SparkSession

SKIP_OPTIONS = (
    "spark.sql.files.ignoreMissingFiles",
    "spark.sql.files.ignoreCorruptFiles",
)
ANSI_OPTION = "spark.sql.ansi.enabled"
JAVA_TRIM = "".join(map(chr, range(33)))


class SkipFilesError(Exception):
    pass


class LaxCastError(Exception):
    pass


def is_true(value: object) -> bool:
    return str(value).strip(JAVA_TRIM).strip().lower() == "true"


def refuse_skipping(
    spark: SparkSession, error: type[Exception] = SkipFilesError
) -> None:
    for option in SKIP_OPTIONS:
        if is_true(spark.conf.get(option, "false")):
            raise error(f"the session sets {option} to true, so rows could be skipped")


def refuse_lax_casts(spark: SparkSession) -> None:
    if not is_true(spark.conf.get(ANSI_OPTION)):
        raise LaxCastError(
            f"the session does not set {ANSI_OPTION} to true, "
            "so a bad value could be stored as null"
        )
