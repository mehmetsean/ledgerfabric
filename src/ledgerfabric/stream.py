import json
import os
import random
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ledgerfabric.batches import BatchError, read_csv
from ledgerfabric.pipeline import clean

SCHEMA = (
    "line_id string, je_id string, line_no int, period string, account_id string, "
    "debit_cents bigint, credit_cents bigint, source_type string, event_time timestamp"
)
COLUMNS = [part.split()[0] for part in SCHEMA.split(", ")]
WHOLE = ("line_no", "debit_cents", "credit_cents")
NUMBER = re.compile(r"[0-9]{1,18}")
DELAY_SECONDS = 86_400
MAX_DELAY_SECONDS = 31_536_000
MAX_LINE_NO = 2**31 - 1
MISSING = "an event has a missing field"
TIMEOUT_SECONDS = 600
FIRST_MTIME = 1_700_000_000

Event = dict[str, Any]


class StreamError(Exception):
    pass


@dataclass
class Plan:
    files: list[list[Event]]
    duplicates: list[str]
    late: list[str]


def check_delay(delay: object) -> None:
    if type(delay) is not int or not 1 <= delay <= MAX_DELAY_SECONDS:
        raise StreamError(
            f"delay_seconds must be a whole number from 1 to {MAX_DELAY_SECONDS}"
        )


def load_events(path: Path, seed: int) -> list[Event]:
    try:
        columns, rows = read_csv(path, "journal_lines")
    except BatchError as error:
        raise StreamError(clean(error, 200)) from error
    for name in COLUMNS[:-1]:
        if name not in columns:
            raise StreamError(f"journal lines lack column {name}")
    rng = random.Random(seed)
    events = []
    for row in rows:
        event: Event = {name: row[name] for name in COLUMNS[:-1]}
        for name in WHOLE:
            if not NUMBER.fullmatch(row[name]):
                raise StreamError(
                    f"{clean(row['line_id'])}: {name} is not a whole number"
                )
            event[name] = int(row[name])
        if event["line_no"] > MAX_LINE_NO:
            raise StreamError(f"{clean(row['line_id'])}: line_no is too large")
        day = datetime.fromisoformat(row["posting_date"])
        moment = day + timedelta(seconds=rng.randrange(86_400))
        event["event_time"] = f"{moment.isoformat()}Z"
        events.append(event)
    return events


def seconds(event: Event) -> float:
    return datetime.fromisoformat(event["event_time"]).timestamp()


def late_marks(files: list[list[Event]], delay: int) -> list[float]:
    marks, top = [], float("-inf")
    for index in range(len(files)):
        if index >= 2:
            top = max([top, *map(seconds, files[index - 2])])
        marks.append(top - delay)
    return marks


def plan_arrivals(
    events: list[Event],
    seed: int,
    delay_seconds: int = DELAY_SECONDS,
    files: int = 10,
    duplicates: int = 20,
    late: int = 5,
) -> Plan:
    check_delay(delay_seconds)
    if files < 1 or duplicates < 0 or late < 0:
        raise StreamError("plan counts are out of range")
    if len({e["line_id"] for e in events}) != len(events):
        raise StreamError("a line_id is used twice")
    rng = random.Random(seed)
    ordered = sorted(events, key=lambda e: (e["event_time"], e["line_id"]))
    doubled = rng.sample(ordered, min(duplicates, len(ordered)))
    jitter = delay_seconds // 2 + 1
    arrivals = sorted(
        [*ordered, *doubled], key=lambda e: seconds(e) + rng.randrange(jitter)
    )
    size = max(1, -(-len(arrivals) // files))
    groups = [arrivals[i : i + size] for i in range(0, len(arrivals), size)]
    twice = {e["line_id"] for e in doubled}
    single = [
        (index, event)
        for index, group in enumerate(groups)
        for event in group
        if event["line_id"] not in twice
    ]
    marks = late_marks(groups, delay_seconds)
    newest = [max(map(seconds, group)) for group in groups]
    moved: set[str] = set()
    incoming: list[list[Event]] = [[] for _ in groups]
    for source, event in rng.sample(single, len(single)):
        if len(moved) == late:
            break
        moment = seconds(event)
        targets = [k for k in range(source + 1, len(groups)) if moment < marks[k]]
        if targets and moment < newest[source]:
            incoming[rng.choice(targets)].append(event)
            moved.add(event["line_id"])
    mixed = [mix(rng, g, new, moved) for g, new in zip(groups, incoming, strict=True)]
    return Plan(mixed, sorted(twice), sorted(moved))


def mix(
    rng: random.Random, group: list[Event], new: list[Event], moved: set[str]
) -> list[Event]:
    placed: list[tuple[float, Event]] = [
        (index, event)
        for index, event in enumerate(group)
        if event["line_id"] not in moved
    ]
    placed += [(rng.random() * len(group), event) for event in new]
    return [event for _, event in sorted(placed, key=lambda pair: pair[0])]


def write_event_files(files: Sequence[list[Event]], folder: Path) -> None:
    try:
        folder.mkdir(parents=True)
    except OSError as error:
        raise StreamError(
            f"cannot create the event folder: {error.strerror}"
        ) from error
    for index, group in enumerate(files):
        path = folder / f"events_{index:04d}.json"
        text = "".join(json.dumps(event) + "\n" for event in group)
        try:
            path.write_text(text, encoding="utf-8")
            os.utime(path, (FIRST_MTIME + index, FIRST_MTIME + index))
        except OSError as error:
            raise StreamError(f"cannot write {path.name}: {error.strerror}") from error


def merge_events(spark: SparkSession, table: str, batch: DataFrame) -> None:
    batch.persist()
    try:
        rows = batch.dropDuplicates(["line_id"])
        if not DeltaTable.isDeltaTable(spark, table):
            rows.write.format("delta").save(table)
            return
        (
            DeltaTable.forPath(spark, table)
            .alias("t")
            .merge(rows.alias("n"), "t.line_id = n.line_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    finally:
        batch.unpersist()


def require_fields(frame: DataFrame) -> DataFrame:
    missing = F.expr(" OR ".join(f"{name} IS NULL" for name in COLUMNS))
    checked = F.when(missing, F.raise_error(F.lit(MISSING)))
    return frame.withColumn("line_id", checked.otherwise(F.col("line_id")))


def run_stream(
    spark: SparkSession,
    events: str,
    table: str,
    checkpoint: str,
    delay_seconds: int = DELAY_SECONDS,
) -> int:
    check_delay(delay_seconds)
    raw = (
        spark.readStream.schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .option("mode", "FAILFAST")
        .json(events)
    )
    source = (
        require_fields(raw)
        .withWatermark("event_time", f"{delay_seconds} seconds")
        .dropDuplicatesWithinWatermark(["line_id"])
    )

    def write(batch: DataFrame, batch_id: int) -> None:
        merge_events(batch.sparkSession, table, batch)

    query = (
        source.writeStream.foreachBatch(write)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    if not query.awaitTermination(TIMEOUT_SECONDS):
        query.stop()
        raise StreamError("stream did not finish in time")
    if not DeltaTable.isDeltaTable(spark, table):
        return 0
    return spark.read.format("delta").load(table).count()
