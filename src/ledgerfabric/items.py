import json
import os
import re
import stat
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PLATFORM = ".platform"
SCHEMA_PREFIX = "https://developer.microsoft.com/json-schemas/fabric/"
PLATFORM_VERSION = "2.0"
MAX_PATH = 250
MAX_FILE_BYTES = 25 * 1024 * 1024
LEGACY_FILES = ("item.metadata.json", "item.config.json")
ZERO_GUID = "00000000-0000-0000-0000-000000000000"
NOTEBOOK_SOURCE = "notebook-content.py"
MARK = re.compile(r"# (METADATA|CELL|PARAMETERS CELL) \*+")
GUID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE
)

ITEM_TYPES: dict[str, tuple[tuple[str, ...], ...]] = {
    "Lakehouse": (),
    "Environment": (("Setting/Sparkcompute.yml",),),
    "Notebook": (("notebook-content.py", "notebook-content.sql"),),
    "DataPipeline": (("pipeline-content.json",),),
    "Warehouse": (),
    "Eventhouse": (("EventhouseProperties.json",),),
    "KQLDatabase": (("DatabaseProperties.json",), ("DatabaseSchema.kql",)),
    "KQLQueryset": (("RealTimeQueryset.json",),),
}


@dataclass(frozen=True, order=True)
class Problem:
    path: str
    rule: str
    message: str


@dataclass(frozen=True)
class Entry:
    relative: str
    path: Path
    size: int


@dataclass(frozen=True)
class Seen:
    kind: str
    name: str
    logical: str
    source: Entry | None


def list_dir(folder: Path) -> list[Path] | None:
    try:
        return sorted(folder.iterdir())
    except OSError:
        return None


def relative_name(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def look(path: Path) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except (OSError, ValueError):
        return None


def walk(folder: Path, root: Path, problems: list[Problem]) -> tuple[list[Entry], bool]:
    found: list[Entry] = []
    children = list_dir(folder)
    if children is None:
        problems.append(
            Problem(relative_name(folder, root), "unreadable", "cannot list folder")
        )
        return found, False
    ok = True
    for child in children:
        name = relative_name(child, root)
        if len(name) > MAX_PATH:
            problems.append(
                Problem(name, "path_too_long", f"path is over {MAX_PATH} characters")
            )
        info = look(child)
        if info is None:
            problems.append(Problem(name, "unreadable", "cannot read file status"))
            ok = False
        elif stat.S_ISLNK(info.st_mode):
            problems.append(Problem(name, "symlink", "links are not followed"))
        elif stat.S_ISDIR(info.st_mode):
            inner, inner_ok = walk(child, root, problems)
            found.extend(inner)
            ok = ok and inner_ok
        else:
            if info.st_size > MAX_FILE_BYTES:
                problems.append(
                    Problem(
                        name, "file_too_large", f"file is over {MAX_FILE_BYTES} bytes"
                    )
                )
            found.append(Entry(name, child, info.st_size))
    return found, ok


def no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key {key!r}")
        result[key] = value
    return result


def read_json(path: Path) -> tuple[dict[str, Any] | None, str]:
    try:
        raw = path.read_bytes()
    except OSError:
        return None, "cannot read file"
    try:
        data = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=no_duplicates)
    except UnicodeDecodeError:
        return None, "file is not UTF-8"
    except RecursionError:
        return None, "invalid JSON: nested too deep"
    except ValueError as error:
        return None, f"invalid JSON: {error}"
    if not isinstance(data, dict):
        return None, "file must be a JSON object"
    return data, ""


def text_field(section: Any, key: str) -> str | None:
    value = section.get(key) if isinstance(section, dict) else None
    return value if isinstance(value, str) else None


def bad_name(value: str) -> bool:
    if not value.strip():
        return True
    return any(unicodedata.category(ch) in ("Cc", "Cf", "Cs") for ch in value)


def platform_problems(data: dict[str, Any], where: str) -> list[Problem]:
    found: list[Problem] = []

    def field(text: str) -> None:
        found.append(Problem(where, "platform_field", text))

    schema = data.get("$schema")
    if not isinstance(schema, str) or not schema.startswith(SCHEMA_PREFIX):
        field(f"$schema must be a text starting with {SCHEMA_PREFIX}")
    config = data.get("config")
    if not isinstance(config, dict):
        field("config must be an object")
    else:
        if config.get("version") != PLATFORM_VERSION:
            field(f"config.version must be {PLATFORM_VERSION!r}")
        logical = config.get("logicalId")
        if not isinstance(logical, str):
            field("config.logicalId must be a text")
        elif not GUID.fullmatch(logical):
            found.append(Problem(where, "logical_id", "logicalId is not a GUID"))
    metadata = data.get("metadata")
    if not isinstance(metadata, dict):
        field("metadata must be an object")
    else:
        if text_field(metadata, "type") is None:
            field("metadata.type must be a text")
        name = text_field(metadata, "displayName")
        if name is None or bad_name(name):
            field("metadata.displayName must be a text with visible characters")
    return found


def required_problems(kind: str, files: list[Entry], where: str) -> list[Problem]:
    names = {entry.relative.split("/", 1)[1] for entry in files}
    found = []
    for group in ITEM_TYPES[kind]:
        if not any(name in names for name in group):
            found.append(Problem(where, "missing_file", "needs " + " or ".join(group)))
    if kind == "Warehouse" and not any(n.endswith(".sql") for n in names):
        found.append(Problem(where, "missing_file", "needs at least one .sql file"))
    return found


def check_item(
    folder: Path,
    root: Path,
    ids: dict[str, list[str]],
    seen: list[Seen] | None = None,
) -> list[Problem]:
    where = relative_name(folder, root)
    if "." not in where:
        return [Problem(where, "folder_name", "folder name must be name.Type")]
    problems: list[Problem] = []
    files, readable = walk(folder, root, problems)
    if not readable:
        return problems
    for entry in files:
        if entry.relative.split("/", 1)[1] in LEGACY_FILES:
            problems.append(
                Problem(
                    entry.relative, "legacy_metadata", "not allowed next to .platform"
                )
            )
    platform = next((e for e in files if e.relative == f"{where}/{PLATFORM}"), None)
    if platform is None:
        problems.append(Problem(where, "platform_missing", "no .platform file"))
        return problems
    if platform.size > MAX_FILE_BYTES:
        return problems
    data, error = read_json(platform.path)
    if data is None:
        rule = "unreadable" if error == "cannot read file" else "platform_json"
        problems.append(Problem(platform.relative, rule, error))
        return problems
    problems.extend(platform_problems(data, platform.relative))
    metadata = data.get("metadata")
    kind = text_field(metadata, "type")
    name = text_field(metadata, "displayName")
    config = data.get("config")
    logical = text_field(config, "logicalId")
    if logical is not None and GUID.fullmatch(logical):
        ids.setdefault(logical.lower(), []).append(platform.relative)
    if kind is None or name is None:
        return problems
    if kind not in ITEM_TYPES:
        problems.append(Problem(where, "unknown_type", f"type {kind!r} is not known"))
        return problems
    if where != f"{name}.{kind}":
        problems.append(
            Problem(where, "name_mismatch", f"folder must be {name}.{kind}")
        )
    problems.extend(required_problems(kind, files, where))
    if seen is not None and logical is not None:
        path = f"{where}/{NOTEBOOK_SOURCE}"
        source = next((e for e in files if e.relative == path), None)
        seen.append(Seen(kind, name, logical, source))
    return problems


def first_meta(entry: Entry) -> dict[str, Any] | str:
    if entry.size > MAX_FILE_BYTES:
        return "file is too large to read"
    try:
        text = entry.path.read_bytes().decode("utf-8-sig")
    except (OSError, UnicodeDecodeError):
        return "cannot read the file as UTF-8"
    lines = text.splitlines()
    marks = [(n, MARK.fullmatch(line)) for n, line in enumerate(lines)]
    found = [(n, mark.group(1)) for n, mark in marks if mark]
    if not found or found[0][1] != "METADATA":
        return "the first marker is not a METADATA block"
    body: list[str] = []
    for line in lines[found[0][0] + 1 :]:
        if not line.strip() and not body:
            continue
        if line != "# META" and not line.startswith("# META "):
            break
        body.append(line[len("# META ") :])
    try:
        data = json.loads("\n".join(body), object_pairs_hook=no_duplicates)
    except (ValueError, RecursionError):
        return "the first META block is not valid JSON"
    if not isinstance(data, dict):
        return "the first META block is not a JSON object"
    return data


def binding_problems(entry: Entry, targets: list[Seen]) -> list[Problem]:
    meta = first_meta(entry)
    if isinstance(meta, str):
        return [Problem(entry.relative, "notebook_meta", meta)]
    deps = meta.get("dependencies")
    lake = deps.get("lakehouse") if isinstance(deps, dict) else None
    env = deps.get("environment") if isinstance(deps, dict) else None
    lakes = {t.logical: t.name for t in targets if t.kind == "Lakehouse"}
    envs = {t.logical for t in targets if t.kind == "Environment"}
    found = []
    lake_name = lakes.get(text_field(lake, "default_lakehouse") or "")
    if (
        lake_name is None
        or text_field(lake, "default_lakehouse_name") != lake_name
        or text_field(lake, "default_lakehouse_workspace_id") != ZERO_GUID
    ):
        found.append(
            Problem(
                entry.relative,
                "lakehouse_binding",
                "dependencies.lakehouse must name the logicalId and displayName "
                "of a lakehouse in the folder and the all-zero workspace id",
            )
        )
    if (
        text_field(env, "environmentId") not in envs
        or text_field(env, "workspaceId") != ZERO_GUID
    ):
        found.append(
            Problem(
                entry.relative,
                "environment_binding",
                "dependencies.environment must name the logicalId of an "
                "environment in the folder and the all-zero workspace id",
            )
        )
    return found


def check_workspace(root: Path) -> list[Problem]:
    top = look(root)
    if top is None or not stat.S_ISDIR(top.st_mode):
        return [Problem(".", "root", "workspace folder is not a directory")]
    children = list_dir(root)
    if children is None:
        return [Problem(".", "unreadable", "cannot list folder")]
    problems: list[Problem] = []
    ids: dict[str, list[str]] = {}
    seen: list[Seen] = []
    for child in children:
        if child.name.startswith("."):
            continue
        info = look(child)
        if info is None:
            problems.append(
                Problem(relative_name(child, root), "unreadable", "cannot read status")
            )
        elif stat.S_ISLNK(info.st_mode):
            problems.append(
                Problem(relative_name(child, root), "symlink", "links are not followed")
            )
        elif stat.S_ISDIR(info.st_mode):
            problems.extend(check_item(child, root, ids, seen))
    for item in seen:
        if item.kind == "Notebook" and item.source is not None:
            problems.extend(binding_problems(item.source, seen))
    for paths in ids.values():
        if len(paths) > 1:
            for path in paths:
                problems.append(
                    Problem(path, "duplicate_logical_id", "logicalId is used twice")
                )
    return sorted(problems)
