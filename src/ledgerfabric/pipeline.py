import json
import re
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

CONDITIONS = ("Succeeded", "Failed", "Skipped", "Completed")
FAIL_TYPE = "Fail"
NOTEBOOK_TYPE = "TridentNotebook"
PARAM_EXPR = re.compile(r"@pipeline\(\)\.parameters\.(\w+)")
PARAM_TEXT = re.compile(r"@\{pipeline\(\)\.parameters\.(\w+)\}")
MAX_MESSAGE = 200

Runner = Callable[[str, dict[str, Any]], int]


class PipelineError(Exception):
    pass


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
    params: dict[str, str]
    records: list[Record] = field(default_factory=list)

    @property
    def failed(self) -> bool:
        return any(r.status == "Failed" for r in self.records)

    @property
    def exit_code(self) -> int:
        return 1 if self.failed else 0


def load(source: Path | dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    if isinstance(source, dict):
        return source, []
    try:
        raw = source.read_bytes()
    except OSError as error:
        return None, [f"cannot read pipeline: {error.strerror}"]
    try:
        data = json.loads(raw.decode("utf-8"))
    except UnicodeDecodeError:
        return None, ["pipeline is not valid UTF-8"]
    except RecursionError:
        return None, ["pipeline is not valid JSON: nested too deep"]
    except ValueError as error:
        return None, [f"pipeline is not valid JSON: {error}"]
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
    problems.extend(content_problems(activities))
    return problems


def read_activities(data: dict[str, Any]) -> tuple[list[Any] | None, list[str]]:
    properties = data.get("properties")
    if not isinstance(properties, dict):
        return None, ["pipeline needs a properties object"]
    activities = properties.get("activities")
    if not isinstance(activities, list) or not activities:
        return None, ["properties needs a non-empty activities list"]
    return activities, []


def parameter_problems(data: dict[str, Any]) -> list[str]:
    properties = data.get("properties")
    if not isinstance(properties, dict) or "parameters" not in properties:
        return []
    if not isinstance(properties["parameters"], dict):
        return ["properties.parameters must be an object"]
    return []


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
            problems.append(f"activity name {name} is used twice")
        seen.add(name)
        if not isinstance(item.get("type"), str):
            problems.append(f"activity {name} needs a type")
        problems.extend(depends_shape(name, item.get("dependsOn", [])))
    return problems


def depends_shape(name: str, depends: Any) -> list[str]:
    if not isinstance(depends, list):
        return [f"activity {name} dependsOn must be a list"]
    problems = []
    for entry in depends:
        target = entry.get("activity") if isinstance(entry, dict) else None
        if not isinstance(target, str):
            problems.append(
                f"activity {name} has a dependsOn entry without an activity"
            )
            continue
        conditions = entry.get("dependencyConditions")
        if not isinstance(conditions, list) or not conditions:
            problems.append(f"activity {name} needs dependencyConditions on {target}")
            continue
        for condition in conditions:
            if condition not in CONDITIONS:
                problems.append(
                    f"activity {name} has unknown condition {condition} on {target}"
                )
    return problems


def graph_problems(activities: list[dict[str, Any]]) -> list[str]:
    names = {a["name"] for a in activities}
    problems = []
    for item in activities:
        for entry in item.get("dependsOn", []):
            if entry["activity"] not in names:
                problems.append(
                    f"activity {item['name']} depends on {entry['activity']}, "
                    "which does not exist"
                )
    if problems:
        return problems
    order = topological_order(activities)
    if len(order) < len(activities):
        stuck = sorted(names - set(order))
        problems.append(
            "dependency cycle: these activities never become ready: " + ", ".join(stuck)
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


def content_problems(activities: list[dict[str, Any]]) -> list[str]:
    guarded = {
        entry["activity"]
        for item in activities
        for entry in item.get("dependsOn", [])
        if "Failed" in entry["dependencyConditions"]
    }
    problems = []
    for item in activities:
        name = item["name"]
        properties = item.get("typeProperties")
        if not isinstance(properties, dict):
            properties = {}
        if item["type"] == FAIL_TYPE:
            for key in ("message", "errorCode"):
                value = properties.get(key)
                if not isinstance(value, str) or not value.strip():
                    problems.append(f"Fail activity {name} needs a {key}")
            continue
        if name not in guarded:
            problems.append(f"activity {name} has no failure path")
        if item["type"] == NOTEBOOK_TYPE:
            if not isinstance(properties.get("notebookId"), str):
                problems.append(f"activity {name} needs a notebookId")
    return problems


def resolve(value: Any, params: dict[str, str]) -> Any:
    while isinstance(value, dict):
        value = value.get("value")
    if not isinstance(value, str):
        return value
    match = PARAM_EXPR.fullmatch(value)
    if match:
        return params[match.group(1)]
    if value.startswith("@") and not value.startswith("@{"):
        raise ValueError(f"expression {value} is not supported by the local run")
    return value


def fill_text(text: str, params: dict[str, str]) -> str:
    return PARAM_TEXT.sub(lambda m: params[m.group(1)], text)


def merge_params(data: dict[str, Any], given: dict[str, str]) -> dict[str, str]:
    declared = data["properties"].get("parameters", {})
    for name in given:
        if name not in declared:
            raise PipelineError(f"unknown pipeline parameter {name}")
    final = {}
    for name, spec in declared.items():
        if name in given:
            final[name] = given[name]
        elif isinstance(spec, dict) and "defaultValue" in spec:
            final[name] = spec["defaultValue"]
        else:
            raise PipelineError(f"missing pipeline parameter {name}")
    return final


def short(error: Exception) -> str:
    lines = str(error).strip().splitlines()
    first = lines[0] if lines else type(error).__name__
    return first[:MAX_MESSAGE]


def run_local(
    pipeline: Path | dict[str, Any], params: dict[str, str], run_notebook: Runner
) -> PipelineRun:
    data, problems = load(pipeline)
    if data is not None:
        problems = check(data)
    if data is None or problems:
        raise PipelineError("pipeline is not valid: " + "; ".join(problems))
    activities = {a["name"]: a for a in data["properties"]["activities"]}
    for item in activities.values():
        if item["type"] not in (FAIL_TYPE, NOTEBOOK_TYPE):
            raise PipelineError(
                f"activity {item['name']} has type {item['type']}, "
                "which the local run does not support"
            )
    run = PipelineRun(merge_params(data, params))
    status: dict[str, str] = {}
    order = topological_order(list(activities.values()))
    for name in order:
        item = activities[name]
        if not ready(item, status):
            status[name] = "Skipped"
            run.records.append(Record(name, "Skipped", 0.0, None))
            continue
        record = step(item, run.params, run_notebook)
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


def step(item: dict[str, Any], params: dict[str, str], run_notebook: Runner) -> Record:
    name = item["name"]
    properties = item.get("typeProperties", {})
    if item["type"] == FAIL_TYPE:
        code = properties["errorCode"]
        return Record(
            name, "Failed", 0.0, None, fill_text(properties["message"], params), code
        )
    start = time.perf_counter()
    try:
        given = {
            key: resolve(spec, params)
            for key, spec in properties.get("parameters", {}).items()
        }
        rows = run_notebook(properties["notebookId"], given)
    except Exception as error:
        return Record(name, "Failed", time.perf_counter() - start, None, short(error))
    return Record(name, "Succeeded", time.perf_counter() - start, rows)
