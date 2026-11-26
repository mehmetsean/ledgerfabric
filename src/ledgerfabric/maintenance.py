import os
from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from ledgerfabric.pipeline import clean
from ledgerfabric.session import refuse_skipping

MIN_RETAIN_HOURS = 168
MAX_RETAIN_HOURS = 87_600
RETAIN_PROPERTY = "delta.deletedfileretentionduration"
IGNORE_OPTION = "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled"


class MaintenanceError(Exception):
    pass


@dataclass(frozen=True)
class Maintained:
    table: str
    compacted: int
    written: int
    files_before_vacuum: int
    files_after_vacuum: int


def delta_tables(tables: Path) -> list[Path]:
    if os.path.islink(tables):
        raise MaintenanceError("the tables folder is a link")
    try:
        children = sorted(tables.iterdir())
    except OSError as error:
        raise MaintenanceError(
            f"cannot list the tables folder: {clean(error.strerror)}"
        ) from error
    except ValueError as error:
        raise MaintenanceError("cannot list the tables folder: invalid path") from error
    found = [child for child in children if not child.name.startswith(".")]
    if not found:
        raise MaintenanceError("the tables folder holds no table")
    for folder in found:
        log = os.path.join(folder, "_delta_log")
        if os.path.islink(folder) or not os.path.isdir(log):
            raise MaintenanceError(f"{clean(folder.name)} is not a Delta table folder")
        check_inside(folder)
    return found


def stop(error: OSError) -> None:
    raise MaintenanceError(f"cannot read a table folder: {clean(error.strerror)}")


def check_inside(folder: Path) -> None:
    top = str(folder)
    for parent, folders, files in os.walk(top, onerror=stop):
        if any(os.path.islink(os.path.join(parent, n)) for n in folders + files):
            raise MaintenanceError(f"{clean(folder.name)} holds a link")
        if parent != top and "_delta_log" in folders:
            raise MaintenanceError(f"{clean(folder.name)} holds another Delta table")


def data_files(folder: Path) -> int:
    return sum(
        "_delta_log" not in path.relative_to(folder).parts
        for path in folder.rglob("*.parquet")
    )


def vacuum(spark: SparkSession, table: DeltaTable, hours: int) -> None:
    before = spark.conf.get(IGNORE_OPTION, None)
    spark.conf.set(IGNORE_OPTION, "false")
    try:
        table.vacuum(hours)
    finally:
        if before is None:
            spark.conf.unset(IGNORE_OPTION)
        else:
            spark.conf.set(IGNORE_OPTION, before)


def maintain_table(spark: SparkSession, folder: Path, hours: int) -> Maintained:
    table = DeltaTable.forPath(spark, str(folder))
    metrics = table.optimize().executeCompaction().collect()[0]["metrics"]
    before = data_files(folder)
    vacuum(spark, table, hours)
    return Maintained(
        folder.name,
        metrics["numFilesRemoved"],
        metrics["numFilesAdded"],
        before,
        data_files(folder),
    )


def sets_retention(spark: SparkSession, folder: Path) -> bool:
    detail = DeltaTable.forPath(spark, str(folder)).detail().collect()[0]
    return any(key.lower() == RETAIN_PROPERTY for key in detail["properties"])


def failed(folder: Path, error: Exception) -> MaintenanceError:
    return MaintenanceError(
        f"maintenance of {clean(folder.name)} failed: {type(error).__name__}"
    )


def maintain(
    spark: SparkSession, tables: str, retain_hours: int = MIN_RETAIN_HOURS
) -> list[Maintained]:
    if type(retain_hours) is not int or not (
        MIN_RETAIN_HOURS <= retain_hours <= MAX_RETAIN_HOURS
    ):
        raise MaintenanceError(
            f"retain_hours must be a whole number from {MIN_RETAIN_HOURS} "
            f"to {MAX_RETAIN_HOURS}"
        )
    refuse_skipping(spark, MaintenanceError)
    folders = delta_tables(Path(tables))
    for folder in folders:
        try:
            own = sets_retention(spark, folder)
        except Exception as error:
            raise failed(folder, error) from error
        if own:
            raise MaintenanceError(
                f"{clean(folder.name)} sets delta.deletedFileRetentionDuration"
            )
    done = []
    for folder in folders:
        try:
            done.append(maintain_table(spark, folder, retain_hours))
        except Exception as error:
            raise failed(folder, error) from error
    return done
