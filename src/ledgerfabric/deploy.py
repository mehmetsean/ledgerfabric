import json
import re
import stat
import sys
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from ledgerfabric.items import (
    GUID,
    ITEM_TYPES,
    NOTEBOOK_SOURCE,
    Entry,
    Problem,
    check_workspace,
    first_meta,
    list_dir,
    look,
    no_duplicates,
)
from ledgerfabric.pipeline import clean

ENVIRONMENTS = ("PPE", "PROD")
SECTIONS: dict[str, tuple[str, set[str]]] = {
    "find_replace": (
        "find_value",
        {"find_value", "replace_value", "is_regex", "item_type", "item_name"},
    ),
    "key_value_replace": (
        "find_key",
        {"find_key", "replace_value", "item_type", "item_name"},
    ),
}
SHELL_ONLY = {"Lakehouse": " (shell only)", "Warehouse": " (shell only, no DDL)"}
BINDING_KEYS = (("lakehouse", "default_lakehouse"), ("environment", "environmentId"))
REQUIRED = ("replace_value", "item_type", "item_name")
ZERO_GUID = "00000000-0000-0000-0000-000000000000"
HEX_ID = re.compile(r"(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])", re.IGNORECASE)
SECRET_WORDS = re.compile(r"secret|password|token", re.IGNORECASE)
SIMPLE_PATH = re.compile(r"\$(?:\.[A-Za-z_][A-Za-z0-9_]*)+")
CLOCK = re.compile(r"[0-2][0-9]:[0-5][0-9]")
MAX_FILE_BYTES = 1024 * 1024
PARAMETER_FILE = "parameter.yml"
SCHEDULE_KEYS = {"item", "jobType", "enabled", "configuration"}
CONFIG_KEYS = {"type", "times", "startDateTime", "endDateTime", "localTimeZoneId"}


class DeployError(Exception):
    pass


class UniqueLoader(yaml.SafeLoader):  # type: ignore[misc]
    def construct_mapping(self, node: Any, deep: bool = False) -> dict[Any, Any]:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            if not isinstance(key_node, yaml.ScalarNode):
                raise DeployError("a YAML key must be a single value")
            key = self.construct_object(key_node, deep=True)
            str(key)
            if key in seen:
                raise DeployError(f"duplicate key {clean(key)} in the YAML text")
            seen.add(key)
        mapping: dict[Any, Any] = super().construct_mapping(node, deep)
        return mapping


def parse_yaml(text: str) -> Any:
    try:
        return yaml.load(text, Loader=UniqueLoader)
    except yaml.YAMLError:
        raise DeployError("the YAML text is not valid") from None
    except (
        AttributeError,
        IndexError,
        KeyError,
        OverflowError,
        RecursionError,
        TypeError,
        ValueError,
    ):
        raise DeployError("the YAML text holds a key or value we cannot read") from None


def kind_of(path: Path) -> str:
    info = look(path)
    if info is None or stat.S_ISLNK(info.st_mode):
        return "other"
    if stat.S_ISDIR(info.st_mode):
        return "dir"
    return "file" if stat.S_ISREG(info.st_mode) else "other"


def read_text(path: Path) -> str | None:
    info = look(path)
    if kind_of(path) != "file" or info is None or info.st_size > MAX_FILE_BYTES:
        return None
    try:
        return path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def load_file(path: Path, parse: Any) -> Any:
    text = read_text(path)
    if text is None:
        raise DeployError(f"cannot read {clean(path.name)} as small UTF-8 text")
    try:
        return parse(text)
    except DeployError as error:
        raise DeployError(f"{clean(path.name)}: {error}") from None


def exact_child(folder: Path, name: str) -> Path | None:
    children = list_dir(folder)
    if children is None:
        raise DeployError(f"cannot list the folder that holds {clean(name)}")
    for path in children:
        if path.name == name:
            return path
    return None


def load_named(folder: Path, name: str, parse: Any) -> Any:
    path = exact_child(folder, name) if kind_of(folder) == "dir" else None
    if path is None:
        raise DeployError(f"cannot read {clean(name)} as small UTF-8 text")
    return load_file(path, parse)


def parse_json(text: str) -> Any:
    try:
        return json.loads(text, object_pairs_hook=no_duplicates)
    except (ValueError, RecursionError):
        raise DeployError("the JSON text is not valid or repeats a key") from None


def item_folder(root: Path, name: object, kind: object) -> Path | None:
    if not isinstance(name, str) or not isinstance(kind, str):
        return None
    if kind not in ITEM_TYPES or "/" in name or "\\" in name or name.startswith("."):
        return None
    folder = exact_child(root, f"{name}.{kind}")
    if folder is None or kind_of(folder) != "dir":
        return None
    return folder


def item_folders(root: Path) -> list[Path]:
    children = list_dir(root)
    if children is None:
        raise DeployError("cannot list the workspace folder")
    found = []
    for path in children:
        if kind_of(path) != "dir":
            continue
        name = path.name
        if name.startswith(".") or clean(name, len(name)) != name:
            raise DeployError(f"hidden or unprintable folder name: {clean(name)}")
        if path.suffix.removeprefix(".") in ITEM_TYPES:
            found.append(path)
    return found


def content_files(folder: Path) -> list[Path]:
    paths = sorted(folder.rglob("*"))
    return [path for path in paths if not path.name.endswith(".platform")]


def item_texts(folder: Path) -> list[tuple[str, str]]:
    out = []
    for path in content_files(folder):
        text = read_text(path)
        if text is not None:
            out.append((path.relative_to(folder).as_posix(), text))
    return out


def replace_text(text: str, find: str, replace: str) -> str:
    if not find or not replace:
        raise DeployError("search text and replacement must not be empty")
    return text.replace(find, replace)


def json_value(data: Any, key_path: str) -> Any:
    here = data
    for part in key_path.split(".")[1:]:
        if not isinstance(here, dict) or part not in here:
            raise KeyError(part)
        here = here[part]
    return here


def pipeline_value(folder: Path, key_path: str) -> Any:
    for path in content_files(folder):
        if not path.name.endswith(".json") or kind_of(path) == "dir":
            continue
        data = load_file(path, parse_json)
        try:
            return json_value(data, key_path)
        except KeyError:
            continue
    raise KeyError(key_path)


def check_private(label: str, what: str, value: str) -> list[Problem]:
    ids = GUID.findall(value) + HEX_ID.findall(value)
    if any(found.strip("0-") for found in ids):
        return [Problem(label, "real_id", f"{what} looks like it holds an id")]
    if SECRET_WORDS.search(value):
        return [Problem(label, "secret_word", f"{what} looks secret")]
    return []


def check_values(label: str, values: object) -> list[Problem]:
    if not isinstance(values, dict):
        return [Problem(label, "replace_type", "replace_value must be a mapping")]
    problems = []
    for env in ENVIRONMENTS:
        if env not in values:
            problems.append(Problem(label, "environment", f"missing {env}"))
    for env in sorted(values, key=str):
        value = values[env]
        if env not in ENVIRONMENTS:
            problems.append(
                Problem(label, "environment", f"unknown environment {clean(env, 40)}")
            )
        if not isinstance(value, str) or not value.strip():
            problems.append(
                Problem(label, "value_type", f"{clean(env, 40)} needs a text value")
            )
        else:
            problems.extend(check_private(label, "replacement", value))
    return problems


def check_target(
    label: str, name: str, entry: dict[Any, Any], root: Path
) -> list[Problem]:
    kind, item = entry.get("item_type"), entry.get("item_name")
    if not isinstance(kind, str) or kind not in ITEM_TYPES:
        return [Problem(label, "item_type", "item_type is not a known item type")]
    folder = item_folder(root, item, kind)
    if folder is None:
        return [Problem(label, "item_name", "no item folder with this name and type")]
    find = entry[SECTIONS[name][0]]
    if name == "key_value_replace":
        if not SIMPLE_PATH.fullmatch(find):
            return [Problem(label, "key_form", "find_key must look like $.a.b")]
        try:
            pipeline_value(folder, find)
        except KeyError:
            return [Problem(label, "not_found", "find_key is in no JSON file")]
        except DeployError as error:
            return [Problem(label, "parse", str(error))]
        return []
    if not any(find in text for _, text in item_texts(folder)):
        return [Problem(label, "not_found", "find_value is in no file of the item")]
    return []


def check_entry(name: str, number: int, entry: object, root: Path) -> list[Problem]:
    label = f"{name}[{number}]"
    if not isinstance(entry, dict):
        return [Problem(label, "entry_type", "entry must be a mapping")]
    find_name, allowed = SECTIONS[name]
    problems = []
    for key in (find_name, *REQUIRED):
        if key not in entry:
            problems.append(Problem(label, "missing_key", f"missing {key}"))
    for key in sorted(entry, key=str):
        if key not in allowed:
            problems.append(Problem(label, "unknown_key", f"unknown key {clean(key)}"))
    if problems:
        return problems
    find = entry[find_name]
    if not isinstance(find, str) or not find.strip():
        return [Problem(label, "text", f"{find_name} must be non-empty text")]
    regex = entry.get("is_regex", "false")
    if not isinstance(regex, str) or regex.lower() != "false":
        message = 'is_regex must be absent or the text "false" (any letter case)'
        return [Problem(label, "regex", message)]
    problems = check_private(label, find_name, find)
    problems += check_values(label, entry["replace_value"])
    return problems + check_target(label, name, entry, root)


def check_parameters(data: object, root: Path) -> list[Problem]:
    if not isinstance(data, dict):
        return [Problem(PARAMETER_FILE, "shape", "the file must hold a mapping")]
    if not data:
        return [Problem(PARAMETER_FILE, "shape", "the file has no section")]
    problems = []
    for name in sorted(data, key=str):
        entries = data[name]
        if name not in SECTIONS:
            problems.append(
                Problem(PARAMETER_FILE, "section", f"unknown section {clean(name, 40)}")
            )
        elif not isinstance(entries, list):
            problems.append(Problem(name, "section_type", "section must be a list"))
        else:
            for number, entry in enumerate(entries):
                problems.extend(check_entry(name, number, entry, root))
    return sorted(problems)


def good_time(value: object) -> bool:
    return isinstance(value, str) and bool(CLOCK.fullmatch(value)) and value < "24:00"


def check_clock(config: dict[Any, Any]) -> list[Problem]:
    times = config.get("times")
    if isinstance(times, list) and times and all(good_time(t) for t in times):
        return []
    return [Problem("configuration", "times", "times must be a list of HH:MM")]


def read_stamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def check_config(config: object) -> list[Problem]:
    if not isinstance(config, dict):
        return [Problem("configuration", "shape", "configuration must be a mapping")]
    problems = []
    for key in sorted(config, key=str):
        if key not in CONFIG_KEYS:
            problems.append(
                Problem("configuration", "unknown_key", f"unknown key {clean(key)}")
            )
    if config.get("type") != "Daily":
        problems.append(Problem("configuration", "type", "type must be Daily"))
    zone = config.get("localTimeZoneId")
    if not isinstance(zone, str) or not zone.strip():
        problems.append(Problem("configuration", "zone", "time zone is missing"))
    start = read_stamp(config.get("startDateTime"))
    end = read_stamp(config.get("endDateTime"))
    if (
        start is None
        or end is None
        or (start.tzinfo is None) != (end.tzinfo is None)
        or end <= start
    ):
        problems.append(Problem("configuration", "window", "need start before end"))
    return problems + check_clock(config)


def check_schedule(data: object, root: Path) -> list[Problem]:
    if not isinstance(data, dict):
        return [Problem("schedule", "shape", "the file must hold a mapping")]
    problems = []
    for key in sorted(data, key=str):
        if key not in SCHEDULE_KEYS:
            problems.append(Problem("schedule", "unknown_key", clean(key)))
    if item_folder(root, data.get("item"), "DataPipeline") is None:
        problems.append(Problem("schedule", "item", "no pipeline with this name"))
    if data.get("jobType") != "Pipeline":
        problems.append(Problem("schedule", "job_type", "jobType must be Pipeline"))
    if not isinstance(data.get("enabled"), bool):
        problems.append(Problem("schedule", "enabled", "enabled must be true or false"))
    return sorted(problems + check_config(data.get("configuration")))


def schedule_problems(root: Path) -> list[Problem]:
    folder = exact_child(root.resolve().parent, "deploy")
    files = []
    if folder is not None and kind_of(folder) == "dir":
        files = list_dir(folder) or []
    names = [path.name for path in files if kind_of(path) == "file"]
    problems = []
    for item in item_folders(root):
        name = f"{item.stem}.schedule.json"
        if item.suffix == ".DataPipeline" and name not in names:
            problems.append(
                Problem(f"deploy/{name}", "missing", "this pipeline needs the file")
            )
    for path in files:
        if not path.name.endswith(".schedule.json"):
            continue
        data = load_file(path, parse_json)
        found = check_schedule(data, root)
        stem = path.name.removesuffix(".schedule.json")
        if isinstance(data, dict) and data.get("item") != stem:
            found.append(
                Problem("schedule", "file_name", "item must equal the file name")
            )
        for problem in sorted(found):
            where = f"deploy/{path.name} {problem.path}"
            problems.append(replace(problem, path=where))
    return problems


def target_folder(root: Path, entry: dict[str, Any]) -> Path:
    folder = item_folder(root, entry["item_name"], entry["item_type"])
    if folder is None:
        raise DeployError("a parameter entry points to a missing item")
    return folder


def count_hits(folder: Path, find: str) -> int:
    return sum(text.count(find) for _, text in item_texts(folder))


def notebook_bindings(root: Path) -> list[str]:
    found = set()
    for folder in item_folders(root):
        if folder.suffix != ".Notebook":
            continue
        path = exact_child(folder, NOTEBOOK_SOURCE)
        info = look(path) if path is not None else None
        if path is None or info is None or kind_of(path) != "file":
            continue
        meta = first_meta(Entry(path.name, path, info.st_size))
        deps = meta.get("dependencies") if isinstance(meta, dict) else None
        for word, key in BINDING_KEYS:
            part = deps.get(word) if isinstance(deps, dict) else None
            if isinstance(part, dict) and part.get(key):
                found.add(word)
    return [word for word, _ in BINDING_KEYS if word in found]


def bindings_line(words: list[str]) -> str:
    return (
        f"bindings: fabric-cicd replaces the notebook {' and '.join(words)} ids"
        " itself, so no replace line shows them"
    )


def plan_lines(root: Path, data: dict[str, Any], environment: str) -> list[str]:
    lines = [f"environment {environment}"]
    for folder in item_folders(root):
        name, kind = folder.stem, folder.suffix.removeprefix(".")
        note = SHELL_ONLY.get(kind, "")
        lines.append(f"publish {kind} {name}{note}")
    for entry in data.get("find_replace", []):
        folder = target_folder(root, entry)
        new = entry["replace_value"][environment]
        hits = count_hits(folder, entry["find_value"])
        lines.append(
            f"replace in {folder.name}: {hits} hit(s) of {clean(entry['find_value'])}"
            f" with {clean(new)}"
        )
    for entry in data.get("key_value_replace", []):
        folder = target_folder(root, entry)
        old = pipeline_value(folder, entry["find_key"])
        new = entry["replace_value"][environment]
        lines.append(
            f"set in {folder.name}: {entry['find_key']} from {clean(old)}"
            f" to {clean(new)}"
        )
    words = notebook_bindings(root)
    if words:
        lines.append(bindings_line(words))
    lines.append("unpublish orphans: needs a live workspace, not run")
    lines.append("not run: nothing is sent to Fabric")
    return lines


def checked_plan(root: Path, data: object, environment: str) -> list[str]:
    if environment not in ENVIRONMENTS:
        raise DeployError(f"environment must be one of {', '.join(ENVIRONMENTS)}")
    problems = check_parameters(data, root)
    if problems or not isinstance(data, dict):
        raise DeployError(f"{len(problems)} problem(s) in {PARAMETER_FILE}")
    return plan_lines(root, data, environment)


@dataclass(frozen=True)
class Api:
    workspace: Callable[..., Any]
    publish: Callable[[Any], Any]
    unpublish: Callable[[Any], Any]


def real_api() -> Api:
    import fabric_cicd

    return Api(
        fabric_cicd.FabricWorkspace,
        fabric_cicd.publish_all_items,
        fabric_cicd.unpublish_all_orphan_items,
    )


def check_all(root: Path, environment: str) -> None:
    data = load_named(root, PARAMETER_FILE, parse_yaml)
    checked_plan(root, data, environment)
    problems = check_workspace(root)
    if problems:
        raise DeployError(f"{len(problems)} problem(s) in the item folders")
    problems = schedule_problems(root)
    if problems:
        raise DeployError(f"{len(problems)} problem(s) in the schedule files")


def deploy(
    api: Api,
    root: Path,
    environment: str,
    workspace_id: str,
    credential: object,
    remove_orphans: bool = False,
) -> None:
    check_all(root, environment)
    if not GUID.fullmatch(workspace_id):
        raise DeployError("workspace_id is not a GUID")
    if workspace_id == ZERO_GUID:
        raise DeployError("workspace_id is the all-zero placeholder")
    kinds = sorted({folder.suffix.removeprefix(".") for folder in item_folders(root)})
    space = api.workspace(
        repository_directory=str(root),
        item_type_in_scope=kinds,
        environment=environment,
        workspace_id=workspace_id,
        token_credential=credential,
    )
    api.publish(space)
    if remove_orphans:
        api.unpublish(space)


def print_problems(problems: list[Problem], out: Any) -> None:
    for problem in problems:
        where, message = clean(problem.path, 200), clean(problem.message, 200)
        print(f"{where} {problem.rule}: {message}", file=out)


def main(argv: list[str] | None = None, out: Any = None) -> int:
    out = out or sys.stdout
    args = argv if argv is not None else sys.argv[1:]
    if len(args) > 2:
        print("deploy plan failed: use at most a folder and an environment", file=out)
        return 1
    root = Path(args[0]) if args else Path("workspace")
    names = [args[1]] if len(args) > 1 else list(ENVIRONMENTS)
    try:
        data = load_named(root, PARAMETER_FILE, parse_yaml)
        problems = check_parameters(data, root) + check_workspace(root)
        problems += schedule_problems(root)
        if problems:
            print_problems(sorted(problems), out)
            return 1
        for name in names:
            print("\n".join(checked_plan(root, data, name)), file=out)
    except DeployError as error:
        print(f"deploy plan failed: {error}", file=out)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
