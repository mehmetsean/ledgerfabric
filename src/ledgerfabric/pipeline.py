import errno
import json
import math
import os
import re
import stat
import time
import unicodedata
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ledgerfabric.items import no_duplicates

CONDITIONS = ("Succeeded", "Failed", "Skipped", "Completed")
FAIL_TYPE = "Fail"
NOTEBOOK_TYPE = "TridentNotebook"
PROCEDURE_TYPE = "SqlServerStoredProcedure"
PARAM_EXPR = re.compile(r"@pipeline\(\)\.parameters\.(\w+)")
PARAM_TEXT = re.compile(r"@\{pipeline\(\)\.parameters\.(\w+)\}")
TRIGGER_EXPR = "@pipeline().TriggerTime"
PROCEDURE_NAME = re.compile(r"(?:\[(\w+)\]|(\w+))\.(?:\[(\w+)\]|(\w+))", re.ASCII)
MAX_MESSAGE = 200
MAX_SHOWN = 80
MAX_BYTES = 1_000_000
MAX_ACTIVITIES = 500
MAX_DEPENDS = 1000
HIDDEN = ("Cc", "Cf", "Cs", "Co", "Zl", "Zp")
TYPES: dict[str, type | tuple[type, ...]] = {
    "string": str,
    "int": int,
    "float": (int, float),
    "bool": bool,
    "array": list,
    "object": dict,
}

Runner = Callable[[str, dict[str, Any]], int]
ProcedureRunner = Callable[[str], tuple[int, str]]


def clean(value: object, limit: int = MAX_SHOWN) -> str:
    text = str(value)
    cut = len(text) > limit
    out = []
    for ch in text[:limit]:
        if unicodedata.category(ch) in HIDDEN:
            code = ord(ch)
            out.append(f"\\x{code:02x}" if code < 256 else f"\\u{code:04x}")
        else:
            out.append(ch)
    return "".join(out) + ("..." if cut else "")


def fits(value: Any, kind: str) -> bool:
    if kind in ("int", "float") and isinstance(value, bool):
        return False
    if isinstance(value, float) and not math.isfinite(value):
        return False
    return isinstance(value, TYPES[kind])


class PipelineError(Exception):
    pass


def procedure_key(called: object) -> tuple[str, str] | None:
    match = PROCEDURE_NAME.fullmatch(called) if isinstance(called, str) else None
    if match is None:
        return None
    return match.group(1) or match.group(2), match.group(3) or match.group(4)


@dataclass(frozen=True)
class Record:
    activity: str
    status: str
    seconds: float
    rows: int | None
    message: str = ""
    error_code: str = ""


@dataclass
class PipelineRun:
    params: dict[str, Any]
    records: list[Record] = field(default_factory=list)

    @property
    def failed(self) -> bool:
        return any(r.status == "Failed" for r in self.records)

    @property
    def exit_code(self) -> int:
        return 1 if self.failed else 0


def read_file(path: Path, label: str, cap: int = MAX_BYTES) -> bytes:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        fd = os.open(path, flags)
    except ValueError as error:
        raise PipelineError(f"cannot read {label}: invalid path") from error
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise PipelineError(f"{label} is not a regular file") from error
        raise PipelineError(f"cannot read {label}: {clean(error.strerror)}") from error
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PipelineError(f"{label} is not a regular file")
        chunks = []
        left = cap + 1
        while left > 0:
            chunk = os.read(fd, left)
            if not chunk:
                break
            chunks.append(chunk)
            left -= len(chunk)
        raw = b"".join(chunks)
    except OSError as error:
        raise PipelineError(f"cannot read {label}: {clean(error.strerror)}") from error
    finally:
        os.close(fd)
    if len(raw) > cap:
        raise PipelineError(f"{label} is larger than {cap} bytes")
    return raw


def parse_json(raw: bytes, label: str) -> Any:
    try:
        return json.loads(raw.decode("utf-8-sig"), object_pairs_hook=no_duplicates)
    except UnicodeDecodeError as error:
        raise PipelineError(f"{label} is not valid UTF-8") from error
    except RecursionError as error:
        raise PipelineError(f"{label} is not valid JSON: nested too deep") from error
    except ValueError as error:
        raise PipelineError(f"{label} is not valid JSON: {clean(error)}") from error


def load(source: Path | dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    if isinstance(source, dict):
        return source, []
    try:
        data = parse_json(read_file(source, "pipeline"), "pipeline")
    except PipelineError as error:
        return None, [str(error)]
    if not isinstance(data, dict):
        return None, ["pipeline must be a JSON object"]
    return data, []


def validate(source: Path | dict[str, Any]) -> list[str]:
    data, problems = load(source)
    if data is None:
        return problems
    return check(data)


def check(data: dict[str, Any]) -> list[str]:
    activities, problems = read_activities(data)
    problems.extend(parameter_problems(data))
    if activities is None:
        return problems
    shape = shape_problems(activities)
    if shape:
        return problems + shape
    problems.extend(graph_problems(activities))
    problems.extend(content_problems(activities, declared_types(data)))
    return problems


def read_activities(data: dict[str, Any]) -> tuple[list[Any] | None, list[str]]:
    properties = data.get("properties")
    if not isinstance(properties, dict):
        return None, ["pipeline needs a properties object"]
    activities = properties.get("activities")
    if not isinstance(activities, list) or not activities:
        return None, ["properties needs a non-empty activities list"]
    if len(activities) > MAX_ACTIVITIES:
        return None, [f"pipeline has more than {MAX_ACTIVITIES} activities"]
    return activities, []


def declared_types(data: dict[str, Any]) -> dict[str, str]:
    properties = data.get("properties")
    declared = properties.get("parameters") if isinstance(properties, dict) else None
    if not isinstance(declared, dict):
        return {}
    found = {}
    for name, spec in declared.items():
        kind = spec.get("type", "string") if isinstance(spec, dict) else "string"
        found[name] = kind if isinstance(kind, str) and kind in TYPES else "string"
    return found


def parameter_problems(data: dict[str, Any]) -> list[str]:
    properties = data.get("properties")
    if not isinstance(properties, dict) or "parameters" not in properties:
        return []
    declared = properties["parameters"]
    if not isinstance(declared, dict):
        return ["properties.parameters must be an object"]
    problems = []
    for name, spec in declared.items():
        label = clean(name)
        if not isinstance(spec, dict):
            problems.append(f"parameter {label} must be an object")
            continue
        kind = spec.get("type", "string")
        if not isinstance(kind, str) or kind not in TYPES:
            problems.append(f"parameter {label} has unknown type {clean(kind)}")
        elif "defaultValue" in spec and not fits(spec["defaultValue"], kind):
            problems.append(f"parameter {label} defaultValue is not of type {kind}")
    return problems


def shape_problems(activities: list[Any]) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()
    for index, item in enumerate(activities):
        if not isinstance(item, dict):
            problems.append(f"activity {index} must be an object")
            continue
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            problems.append(f"activity {index} needs a name")
            continue
        if name in seen:
            problems.append(f"activity name {clean(name)} is used twice")
        seen.add(name)
        if not isinstance(item.get("type"), str):
            problems.append(f"activity {clean(name)} needs a type")
        problems.extend(depends_shape(name, item.get("dependsOn", [])))
    return problems


def depends_shape(name: str, depends: Any) -> list[str]:
    who = clean(name)
    if not isinstance(depends, list):
        return [f"activity {who} dependsOn must be a list"]
    if len(depends) > MAX_DEPENDS:
        return [f"activity {who} has more than {MAX_DEPENDS} dependsOn entries"]
    problems = []
    for entry in depends:
        target = entry.get("activity") if isinstance(entry, dict) else None
        if not isinstance(target, str):
            problems.append(f"activity {who} has a dependsOn entry without an activity")
            continue
        conditions = entry.get("dependencyConditions")
        if not isinstance(conditions, list) or not conditions:
            problems.append(
                f"activity {who} needs dependencyConditions on {clean(target)}"
            )
            continue
        for condition in conditions:
            if not isinstance(condition, str) or condition not in CONDITIONS:
                problems.append(
                    f"activity {who} has unknown condition {clean(condition)} "
                    f"on {clean(target)}"
                )
    return problems


def graph_problems(activities: list[dict[str, Any]]) -> list[str]:
    names = {a["name"] for a in activities}
    problems = []
    for item in activities:
        for entry in item.get("dependsOn", []):
            if entry["activity"] not in names:
                problems.append(
                    f"activity {clean(item['name'])} depends on "
                    f"{clean(entry['activity'])}, which does not exist"
                )
    if problems:
        return problems
    order = topological_order(activities)
    if len(order) < len(activities):
        stuck = sorted(names - set(order))
        shown = ", ".join(clean(n) for n in stuck)
        problems.append(
            "dependency cycle: these activities never become ready: " + shown
        )
    return problems


def topological_order(activities: list[dict[str, Any]]) -> list[str]:
    waiting = {a["name"]: len(a.get("dependsOn", [])) for a in activities}
    after: dict[str, list[str]] = {name: [] for name in waiting}
    for item in activities:
        for entry in item.get("dependsOn", []):
            after[entry["activity"]].append(item["name"])
    ready = deque(name for name, count in waiting.items() if count == 0)
    order = []
    while ready:
        name = ready.popleft()
        order.append(name)
        for later in after[name]:
            waiting[later] -= 1
            if waiting[later] == 0:
                ready.append(later)
    return order


def content_problems(
    activities: list[dict[str, Any]], declared: dict[str, str]
) -> list[str]:
    guarded = {
        entry["activity"]
        for item in activities
        for entry in item.get("dependsOn", [])
        if "Failed" in entry["dependencyConditions"]
    }
    problems = []
    for item in activities:
        name = item["name"]
        who = clean(name)
        properties = item.get("typeProperties")
        if not isinstance(properties, dict):
            properties = {}
        texts: list[tuple[str, bool]] = []
        if item["type"] == FAIL_TYPE:
            for key in ("message", "errorCode"):
                value = properties.get(key)
                if not isinstance(value, str) or not value.strip():
                    problems.append(f"Fail activity {who} needs a {key}")
            if isinstance(properties.get("message"), str):
                texts.append((properties["message"], False))
        else:
            if name not in guarded:
                problems.append(f"activity {who} has no failure path")
            if item["type"] == NOTEBOOK_TYPE:
                if not isinstance(properties.get("notebookId"), str):
                    problems.append(f"activity {who} needs a notebookId")
                given = properties.get("parameters", {})
                if not isinstance(given, dict):
                    problems.append(f"activity {who} parameters must be an object")
                else:
                    for key, spec in given.items():
                        value = param_value(spec)
                        if value is None:
                            problems.append(
                                f"activity {who} parameter {clean(key)} needs a "
                                "text, number or true or false value"
                            )
                        elif isinstance(value, str):
                            texts.append((value, True))
            if item["type"] == PROCEDURE_TYPE:
                if procedure_key(properties.get("storedProcedureName")) is None:
                    problems.append(
                        f"activity {who} needs a storedProcedureName like "
                        "[schema].[name]"
                    )
        for text, whole_ok in texts:
            problems.extend(expression_problems(who, text, whole_ok, declared))
    return problems


def leftover(text: str) -> bool:
    rest = PARAM_TEXT.sub("", text)
    return "@pipeline(" in rest or "@{" in rest


def expression_problems(
    who: str, text: str, whole_ok: bool, declared: dict[str, str]
) -> list[str]:
    if whole_ok and text == TRIGGER_EXPR:
        return []
    whole = PARAM_EXPR.fullmatch(text) if whole_ok else None
    if whole:
        names = [whole.group(1)]
    elif leftover(text):
        return [f"activity {who} has an unsupported expression: {clean(text)}"]
    else:
        names = PARAM_TEXT.findall(text)
    return [
        f"activity {who} uses undeclared parameter {clean(name)}"
        for name in dict.fromkeys(names)
        if name not in declared
    ]


def param_value(spec: Any) -> str | int | float | None:
    if isinstance(spec, dict):
        if "value" not in spec:
            return None
        spec = spec["value"]
        if isinstance(spec, dict):
            inner = spec.get("value")
            return inner if isinstance(inner, str) else None
    if isinstance(spec, float) and not math.isfinite(spec):
        return None
    if isinstance(spec, (str, int, float)):
        return spec
    return None


def resolve(spec: Any, params: dict[str, Any], trigger: str) -> Any:
    value = param_value(spec)
    if value is None:
        raise ValueError("parameter needs a text, number or true or false value")
    if not isinstance(value, str):
        return value
    if value == TRIGGER_EXPR:
        return trigger
    match = PARAM_EXPR.fullmatch(value)
    if match:
        return params[match.group(1)]
    if value.startswith("@") and not value.startswith("@{"):
        raise ValueError(f"expression {clean(value)} is not supported by the local run")
    return fill_text(value, params)


def fill_text(text: str, params: dict[str, Any]) -> str:
    if leftover(text):
        raise ValueError(f"unsupported expression: {clean(text)}")
    return PARAM_TEXT.sub(lambda m: str(params[m.group(1)]), text)


def merge_params(data: dict[str, Any], given: dict[str, Any]) -> dict[str, Any]:
    declared = data["properties"].get("parameters", {})
    kinds = declared_types(data)
    for name in given:
        if name not in declared:
            raise PipelineError(f"unknown pipeline parameter {clean(name)}")
    final = {}
    for name, spec in declared.items():
        if name in given:
            if not fits(given[name], kinds[name]):
                raise PipelineError(
                    f"pipeline parameter {clean(name)} is not of type {kinds[name]}"
                )
            final[name] = given[name]
        elif "defaultValue" in spec:
            final[name] = spec["defaultValue"]
        else:
            raise PipelineError(f"missing pipeline parameter {clean(name)}")
    return final


def short(error: Exception) -> str:
    lines = str(error).strip().splitlines()
    first = lines[0] if lines else type(error).__name__
    return clean(first, MAX_MESSAGE)


def run_local(
    pipeline: Path | dict[str, Any],
    params: dict[str, Any],
    run_notebook: Runner,
    trace: list[Record] | None = None,
    run_procedure: ProcedureRunner | None = None,
    trigger_time: datetime | None = None,
) -> PipelineRun:
    data, problems = load(pipeline)
    if data is not None:
        problems = check(data)
    if data is None or problems:
        raise PipelineError("pipeline is not valid: " + "; ".join(problems))
    activities = {a["name"]: a for a in data["properties"]["activities"]}
    known = [FAIL_TYPE, NOTEBOOK_TYPE]
    if run_procedure is not None:
        known.append(PROCEDURE_TYPE)
    for item in activities.values():
        if item["type"] not in known:
            raise PipelineError(
                f"activity {clean(item['name'])} has type {clean(item['type'])}, "
                "which the local run does not support"
            )
    moment = datetime.now(UTC) if trigger_time is None else trigger_time
    if moment.utcoffset() is None:
        raise PipelineError("trigger_time has no time zone; pass an aware datetime")
    run = PipelineRun(merge_params(data, params), [] if trace is None else trace)
    trigger = moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    status: dict[str, str] = {}
    order = topological_order(list(activities.values()))
    for name in order:
        item = activities[name]
        if not ready(item, status):
            status[name] = "Skipped"
            run.records.append(Record(name, "Skipped", 0.0, None))
            continue
        start = time.perf_counter()
        try:
            record = step(
                item, run.params, run_notebook, run_procedure, trigger=trigger
            )
        except BaseException as error:
            seconds = time.perf_counter() - start
            message = f"interrupted: {type(error).__name__}"
            run.records.append(Record(name, "Failed", seconds, None, message))
            raise
        status[name] = record.status
        run.records.append(record)
    return run


def ready(item: dict[str, Any], status: dict[str, str]) -> bool:
    for entry in item.get("dependsOn", []):
        seen = status[entry["activity"]]
        wanted = entry["dependencyConditions"]
        done = seen in ("Succeeded", "Failed")
        if seen not in wanted and not ("Completed" in wanted and done):
            return False
    return True


def step(
    item: dict[str, Any],
    params: dict[str, Any],
    run_notebook: Runner,
    run_procedure: ProcedureRunner | None = None,
    *,
    trigger: str,
) -> Record:
    name = item["name"]
    properties = item.get("typeProperties", {})
    start = time.perf_counter()
    code = ""
    try:
        if item["type"] == FAIL_TYPE:
            code = clean(properties["errorCode"], MAX_MESSAGE)
            text = fill_text(properties["message"], params)
            return Record(name, "Failed", 0.0, None, clean(text, MAX_MESSAGE), code)
        if item["type"] == PROCEDURE_TYPE:
            if run_procedure is None:
                raise PipelineError("no procedure runner")
            done, note = run_procedure(properties["storedProcedureName"])
            seconds = time.perf_counter() - start
            return Record(name, "Succeeded", seconds, done, clean(note, MAX_MESSAGE))
        given = {
            key: resolve(spec, params, trigger)
            for key, spec in properties.get("parameters", {}).items()
        }
        rows = run_notebook(properties["notebookId"], given)
    except Exception as error:
        seconds = time.perf_counter() - start
        return Record(name, "Failed", seconds, None, short(error), code)
    return Record(name, "Succeeded", time.perf_counter() - start, rows)
