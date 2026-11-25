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

from ledgerfabric.batches import read_csv
from ledgerfabric.pipeline import clean

SCHEMA = (
    "line_id string, je_id string, line_no int, period string, account_id string, "
    "debit_cents bigint, credit_cents bigint, source_type string, event_time timestamp"
)
COLUMNS = [part.split()[0] for part in SCHEMA.split(", ")]
WHOLE = ("line_no", "debit_cents", "credit_cents")
NUMBER = re.compile(r"[0-9]{1,18}")
DELAY_SECONDS = 86_400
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
    if type(delay) is not int or delay < 1:
        raise StreamError("delay_seconds must be a whole number of at least 1")


def load_events(path: Path, seed: int) -> list[Event]:
    columns, rows = read_csv(path, "journal_lines")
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
    moved: list[str] = []
    for source, event in rng.sample(single, len(single)):
        if len(moved) == late:
            break
        moment = seconds(event)
        targets = [k for k in range(source + 1, len(groups)) if moment < marks[k]]
        if targets and moment < newest[source]:
            groups[source].remove(event)
            target = groups[rng.choice(targets)]
            target.insert(rng.randrange(len(target) + 1), event)
            moved.append(event["line_id"])
    return Plan(groups, sorted(twice), sorted(moved))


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
        path.write_text(text, encoding="utf-8")
        os.utime(path, (FIRST_MTIME + index, FIRST_MTIME + index))


def merge_events(spark: SparkSession, table: str, batch: DataFrame) -> None:
    batch.persist()
    try:
        missing = " OR ".join(f"{name} IS NULL" for name in COLUMNS)
        if not batch.filter(missing).isEmpty():
            raise StreamError("an event has a missing field")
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


def run_stream(
    spark: SparkSession,
    events: str,
    table: str,
    checkpoint: str,
    delay_seconds: int = DELAY_SECONDS,
) -> int:
    check_delay(delay_seconds)
    source = (
        spark.readStream.schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .option("mode", "FAILFAST")
        .json(events)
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
