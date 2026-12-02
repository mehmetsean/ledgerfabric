import json
import os
import random
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from py4j.protocol import Py4JError
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ledgerfabric.batches import BatchError, read_csv
from ledgerfabric.items import no_duplicates
from ledgerfabric.pipeline import clean
from ledgerfabric.session import refuse_skipping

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
NOT_JSON = "a line is not one JSON object"
NOT_UTF8 = "a line is not valid UTF-8"
BAD_TIME = "event_time must look like 2025-01-01T00:00:00Z"
TOO_OLD = "event_time must be after 1970-01-01T00:00:00Z"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
BAD_ID = "line_id is blank or holds a NUL"
BAD_PATH = "the events path must not hold * ? [ ] { } or a backslash"
TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
SURROGATE = re.compile("[\ud800-\udfff]")
PATTERN = re.compile(r"[*?\[\]{}\\]")
TIMEOUT_SECONDS = 600
FIRST_MTIME = 1_700_000_000
MAX_FILE_AGE = "1000000d"
METADATA = "_spark_metadata"
METADATA_PATH = f"the events path must not hold a folder {METADATA}"
OLD_DAY = "posting_date must be after 1970-01-01"
NO_TABLE = "the table is missing but the checkpoint has finished batches"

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
        if day <= datetime(1970, 1, 1):
            raise StreamError(f"{clean(row['line_id'])}: {OLD_DAY}")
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


def refuse_constant(name: str) -> None:
    raise ValueError(name)


def parse_time(text: str) -> datetime:
    if not TIME.fullmatch(text):
        raise StreamError(BAD_TIME)
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        raise StreamError(BAD_TIME) from None
    if moment <= EPOCH:
        raise StreamError(TOO_OLD)
    return moment


def parse_event(line: str) -> Event:
    try:
        event = json.loads(
            line, object_pairs_hook=no_duplicates, parse_constant=refuse_constant
        )
    except (ValueError, RecursionError):
        raise StreamError(NOT_JSON) from None
    if not isinstance(event, dict):
        raise StreamError(NOT_JSON)
    if any(event.get(name) is None for name in COLUMNS):
        raise StreamError(MISSING)
    for name in COLUMNS:
        value = event[name]
        if name in WHOLE:
            limit = MAX_LINE_NO if name == "line_no" else 2**63 - 1
            good = type(value) is int and -limit - 1 <= value <= limit
        else:
            good = isinstance(value, str) and not SURROGATE.search(value)
        if not good:
            raise StreamError(f"{name} has the wrong type")
    if not event["line_id"].strip() or "\0" in event["line_id"]:
        raise StreamError(BAD_ID)
    values = {name: event[name] for name in COLUMNS}
    values["event_time"] = parse_time(event["event_time"])
    return values


def stream_row(raw: bytes) -> tuple[Any, ...] | None:
    try:
        line = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise StreamError(NOT_UTF8) from None
    if not line.strip():
        return None
    return tuple(parse_event(line).values())


def parse_lines(frame: DataFrame) -> DataFrame:
    reader = F.udf(stream_row, SCHEMA, useArrow=False).asNondeterministic()
    row = reader(F.col("value").cast("binary")).alias("row")
    return frame.select(row).where("row IS NOT NULL").select("row.*")


def keep_entry(name: str, folder: bool, link: bool = False) -> bool:
    if name.startswith("."):
        return False
    label = clean(name)
    if link:
        raise StreamError(f"the events folder holds a link {label}")
    if folder:
        raise StreamError(f"the events folder holds a subfolder {label}")
    if name.startswith("_") or ":" in name or not name.endswith(".json"):
        raise StreamError(f"unexpected event file {label}")
    return True


def local_links(path: Any) -> list[str]:
    if path.toUri().getScheme() != "file":
        return []
    with os.scandir(path.toUri().getPath()) as found:
        return [entry.name for entry in found if entry.is_symlink()]


def hadoop_path(spark: SparkSession, text: str) -> tuple[Any, Any]:
    jvm: Any = spark.sparkContext._jvm
    conf = spark._jsparkSession.sessionState().newHadoopConf()
    path = jvm.org.apache.hadoop.fs.Path(text)
    system = path.getFileSystem(conf)
    return system, system.makeQualified(path)


def check_folder(spark: SparkSession, events: str) -> None:
    try:
        system, path = hadoop_path(spark, events)
        here = path
        while here is not None:
            if here.getName() == METADATA:
                raise StreamError(METADATA_PATH)
            here = here.getParent()
        if not system.getFileStatus(path).isDirectory():
            raise StreamError("the events path is not a folder")
        entries = [
            (e.getPath().getName(), e.isDirectory()) for e in system.listStatus(path)
        ]
        links = local_links(path)
    except (Py4JError, PySparkException, OSError):
        raise StreamError("cannot list the events folder") from None
    for name in links:
        keep_entry(name, False, True)
    for name, folder in entries:
        keep_entry(name, folder)


def has_batches(spark: SparkSession, checkpoint: str) -> bool:
    try:
        system, base = hadoop_path(spark, checkpoint)
        path = base.suffix("/commits")
        if not system.exists(path):
            return False
        names = [e.getPath().getName() for e in system.listStatus(path)]
    except (Py4JError, PySparkException):
        raise StreamError("cannot read the checkpoint folder") from None
    return any(NUMBER.fullmatch(name) for name in names)


def run_stream(
    spark: SparkSession,
    events: str,
    table: str,
    checkpoint: str,
    delay_seconds: int = DELAY_SECONDS,
) -> int:
    check_delay(delay_seconds)
    refuse_skipping(spark, StreamError)
    if PATTERN.search(events):
        raise StreamError(BAD_PATH)
    check_folder(spark, events)
    if has_batches(spark, checkpoint) and not DeltaTable.isDeltaTable(spark, table):
        raise StreamError(NO_TABLE)
    raw = (
        spark.readStream.option("maxFilesPerTrigger", 1)
        .option("maxFileAge", MAX_FILE_AGE)
        .option("lineSep", "\n")
        .text(events)
    )
    source = (
        parse_lines(raw)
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
