import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from typing import Any

from ledgerfabric.items import Problem, no_duplicates
from ledgerfabric.pipeline import PipelineError, clean, read_file

RULES = [
    "file",
    "character",
    "string",
    "outside",
    "command",
    "bracket",
    "syntax",
    "duplicate",
    "column",
    "reference",
    "mapping",
    "policy",
    "view",
    "queryset",
    "properties",
]
MAX_CHARS = 100_000
MAX_FINDINGS = 100
MAX_ENTRIES = 100
POLICY_FLAGS = ("IsEnabled", "IsTransactional", "PropagateIngestionProperties")
OTHER_BREAK = re.compile("\r(?!\n)|[\x0b\x0c\x1c-\x1e\x85\u2028\u2029]")
UNREAD = re.compile(r"[^ -~\t\r\n]")
TYPES = "bool datetime decimal dynamic guid int long real string timespan".split()
TOKEN = re.compile(
    r"""//[^\n]*|```.*?```|~~~|'(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*"|```|["'@]""",
    re.DOTALL,
)
NAME = r"([A-Za-z_]\w*)"
TEXT = r"""(```[^`]*```|'[^'\n]*'|"[^"\n]*")"""
QUOTED = r"""('[^'\n]*'|"[^"\n]*")"""
WITH = r"(?:with\s*\([^()]*\)\s*)?"
FORMS = {
    "table": (
        r"\.create-merge\s+table\s",
        rf"\.create-merge\s+table\s+{NAME}\s*\(([^()]*)\)(?:\s*with\s*\([^()]*\))?",
    ),
    "function": (
        r"\.create-or-alter\s+function\s",
        rf"\.create-or-alter\s+function\s+{WITH}{NAME}\s*\([^()]*\)\s*(\{{.*\}})",
    ),
    "mapping": (
        r"\.create-or-alter\s+table\s+\w+\s+ingestion\s",
        rf"\.create-or-alter\s+table\s+{NAME}\s+ingestion\s+(\w+)\s+mapping\s+"
        rf"{QUOTED}\s+{TEXT}",
    ),
    "policy": (
        r"\.alter\s+table\s+\w+\s+policy\s+update\s",
        rf"\.alter\s+table\s+{NAME}\s+policy\s+update\s+{TEXT}",
    ),
    "encoding": (
        r"\.alter\s+column\s+[\w.]+\s+policy\s+encoding\s",
        rf"\.alter\s+column\s+{NAME}\.{NAME}\s+policy\s+encoding\s+type\s*=\s*{TEXT}",
    ),
    "view": (
        r"\.create-or-alter\s+materialized-view\s",
        rf"\.create-or-alter\s+materialized-view\s+{WITH}{NAME}\s+on\s+table\s+"
        rf"{NAME}\s*(\{{.*\}})",
    ),
}
PAIRS = {")": "(", "]": "[", "}": "{"}
ITEM_FILES = {
    "Eventhouse": {"EventhouseProperties.json"},
    "KQLDatabase": {"DatabaseProperties.json", "DatabaseSchema.kql"},
    "KQLQueryset": {"RealTimeQueryset.json"},
}


class KqlError(Exception):
    def __init__(self, rule: str, message: str) -> None:
        super().__init__(message)
        self.rule = rule


@dataclass
class Schema:
    tables: dict[str, dict[str, str]] = field(default_factory=dict)
    functions: dict[str, tuple[list[str], list[str]]] = field(default_factory=dict)
    views: set[str] = field(default_factory=set)
    mappings: set[tuple[str, str, str]] = field(default_factory=set)
    policies: set[str] = field(default_factory=set)

    def defines(self, name: str) -> bool:
        return name in self.tables or name in self.functions or name in self.views


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def refuse(text: str, index: int, rule: str, what: str) -> KqlError:
    line = text.count("\n", 0, index) + 1
    return KqlError(rule, f"line {line}: {what} is not read")


def mask(text: str) -> tuple[str, str]:
    other = OTHER_BREAK.search(text)
    if other:
        raise refuse(text, other.start(), "character", "this line break")
    bare, masked, last = [], [], 0
    for match in TOKEN.finditer(text):
        token = match.group()
        if token in ('"', "'", "```", "~~~", "@"):
            names = {"@": "verbatim string", "~~~": "tilde string"}
            name = names.get(token, "unterminated string")
            raise refuse(text, match.start(), "string", name)
        gap = text[last : match.start()]
        last = match.end()
        if token.startswith("//"):
            bare += [gap, blank(token)]
            masked += [gap, blank(token)]
        else:
            size = 3 if token.startswith("```") else 1
            bare += [gap, token]
            masked += [gap, token[:size], blank(token[size:-size]), token[-size:]]
    shape = "".join([*masked, text[last:]])
    unread = UNREAD.search(shape)
    if unread:
        what = "this character outside strings and comments"
        raise refuse(text, unread.start(), "character", what)
    return "".join([*bare, text[last:]]), shape


def balanced(masked: str) -> bool:
    stack: list[str] = []
    for char in masked:
        if char in "([{":
            stack.append(char)
        elif char in PAIRS and (not stack or stack.pop() != PAIRS[char]):
            return False
    return not stack


def one_block(body: str) -> bool:
    depth = 0
    for char in body[:-1]:
        depth += (char == "{") - (char == "}")
        if depth == 0:
            return False
    return True


def pipe_steps(masked: str) -> list[str]:
    steps, depth, start = [], 0, 0
    for index, char in enumerate(masked):
        depth += (char in "([{") - (char in ")]}")
        if char == "|" and depth == 0:
            steps.append(masked[start:index])
            start = index + 1
    return [*steps, masked[start:]]


def load_list(literal: str, rule: str) -> list[dict[str, Any]]:
    size = 3 if literal.startswith("```") else 1
    try:
        data = json.loads(literal[size:-size], object_pairs_hook=no_duplicates)
    except (ValueError, RecursionError) as error:
        raise KqlError(rule, "the text is not valid JSON") from error
    if not isinstance(data, list) or not data:
        raise KqlError(rule, "the JSON must be a non-empty list")
    if not all(isinstance(entry, dict) for entry in data):
        raise KqlError(rule, "every JSON entry must be an object")
    return data


def new_name(schema: Schema, name: str) -> None:
    if schema.defines(name):
        raise KqlError("duplicate", f"{name} is defined twice")


def known_table(schema: Schema, name: str) -> dict[str, str]:
    if name not in schema.tables:
        raise KqlError("reference", f"table {clean(name)} is not defined above")
    return schema.tables[name]


def add_table(schema: Schema, name: str, body: str) -> None:
    new_name(schema, name)
    columns: dict[str, str] = {}
    for part in body.split(","):
        found = re.fullmatch(rf"\s*{NAME}\s*:\s*(\w+)\s*", part)
        if not found or found[2] not in TYPES or found[1] in columns:
            raise KqlError("column", f"table {name} has a bad or repeated column")
        columns[found[1]] = found[2]
    schema.tables[name] = columns


def add_function(schema: Schema, name: str, body: str) -> None:
    new_name(schema, name)
    steps = pipe_steps(body[1:-1])
    words = steps[-1].split(None, 1)
    listed = words[1].split(",") if words[:1] == ["project"] and words[1:] else []
    schema.functions[name] = (steps[0].split(), [c.strip() for c in listed])


def add_mapping(schema: Schema, table: str, kind: str, name: str, text: str) -> None:
    columns = known_table(schema, table)
    key = (table, kind, name[1:-1])
    if key in schema.mappings:
        raise KqlError("duplicate", f"a mapping of {table} is defined twice")
    if kind not in ("json", "csv"):
        raise KqlError("mapping", "only json and csv mappings are checked")
    seen: set[str] = set()
    for entry in load_list(text, "mapping"):
        column = entry.get("column", entry.get("Column"))
        if not isinstance(column, str) or column not in columns or column in seen:
            raise KqlError("mapping", f"bad or repeated column for {table}")
        seen.add(column)
        properties = entry.get("Properties")
        wanted = "Path" if kind == "json" else "Ordinal"
        value = properties.get(wanted) if isinstance(properties, dict) else None
        start = r"\$.*" if kind == "json" else "[0-9]+"
        if not isinstance(value, str) or not re.fullmatch(start, value):
            raise KqlError("mapping", f"column {column} needs a valid {wanted}")
    schema.mappings.add(key)


def add_policy(schema: Schema, table: str, text: str) -> None:
    known_table(schema, table)
    if table in schema.policies:
        raise KqlError("duplicate", f"a second update policy on {table}")
    schema.policies.add(table)
    columns = list(schema.tables[table])
    matched: set[str] = set()
    for entry in load_list(text, "policy"):
        if not entry.keys() <= {"Source", "Query", *POLICY_FLAGS}:
            raise KqlError("policy", "an unknown policy key")
        source, query = entry.get("Source"), entry.get("Query")
        if not isinstance(source, str) or not isinstance(query, str):
            raise KqlError("policy", "Source and Query must be texts")
        for key in POLICY_FLAGS:
            if not isinstance(entry.get(key, True), bool):
                raise KqlError("policy", f"{key} must be true or false")
        called = re.fullmatch(rf"{NAME}\(\)", query)
        if not called:
            raise KqlError("policy", "Query must be a function call like name()")
        known_table(schema, source)
        if called[1] not in schema.functions:
            raise KqlError("reference", f"function {called[1]} is not defined above")
        if source == table:
            raise KqlError("policy", "source and target must differ")
        first, listed = schema.functions[called[1]]
        if first != [source]:
            raise KqlError("policy", "function must start with the source table")
        if called[1] not in matched and listed != columns:
            raise KqlError("policy", f"function must end by projecting {table} columns")
        matched.add(called[1])


def add_encoding(schema: Schema, table: str, column: str, text: str) -> None:
    if column not in known_table(schema, table):
        raise KqlError("reference", f"column {column} is not in table {table}")


def add_view(schema: Schema, name: str, source: str, body: str) -> None:
    new_name(schema, name)
    known_table(schema, source)
    steps = [step.split() for step in pipe_steps(body[1:-1])]
    uses = [step[:1] == ["summarize"] for step in steps]
    if steps[0] != [source] or uses.count(True) != 1 or not uses[-1]:
        raise KqlError("view", f"view {name} must read {source} and end in summarize")
    schema.views.add(name)


ADD: dict[str, Callable[..., None]] = {
    "table": add_table,
    "function": add_function,
    "mapping": add_mapping,
    "policy": add_policy,
    "encoding": add_encoding,
    "view": add_view,
}


def check_command(schema: Schema, bare: str, masked: str) -> None:
    kind = next((k for k, form in FORMS.items() if re.match(form[0], masked)), None)
    if kind is None:
        first = clean(bare.split("\n")[0], 80)
        raise KqlError("command", f"{first} is not supported")
    if not balanced(masked):
        raise KqlError("bracket", "brackets do not match")
    found = re.fullmatch(FORMS[kind][1], masked, re.DOTALL)
    if not found:
        raise KqlError("syntax", f"the {kind} command has an unknown form")
    parts = []
    for index in range(1, len(found.groups()) + 1):
        span = slice(*found.span(index))
        body = masked[span].startswith("{")
        if body and not one_block(masked[span]):
            raise KqlError("syntax", f"the {kind} command must have one body")
        parts.append(masked[span] if body else bare[span])
    ADD[kind](schema, *parts)


def capped(problems: list[Problem], path: str) -> list[Problem]:
    if len(problems) <= MAX_FINDINGS:
        return problems
    rest = Problem(path, "file", f"more than {MAX_FINDINGS} findings")
    return [*problems[:MAX_FINDINGS], rest]


def scan(text: str, path: str = "DatabaseSchema.kql") -> tuple[list[Problem], Schema]:
    schema = Schema()
    if len(text) > MAX_CHARS:
        return [Problem(path, "file", f"over {MAX_CHARS} characters")], schema
    try:
        bare, masked = mask(text)
    except KqlError as error:
        return [Problem(path, error.rule, str(error))], schema
    problems = []
    line, counted = 1, 0
    starts = [m.end() - 1 for m in re.finditer(r"^[ \t]*\.", masked, re.MULTILINE)]
    if masked[: starts[0] if starts else len(masked)].strip():
        problems.append(Problem(path, "outside", "text before the first command"))
    for start, end in zip(starts, [*starts, len(masked)][1:], strict=False):
        end = start + len(masked[start:end].rstrip())
        line += text.count("\n", counted, start)
        counted = start
        try:
            check_command(schema, bare[start:end], masked[start:end])
        except KqlError as error:
            message = f"line {line}: {clean(error, 200)}"
            problems.append(Problem(path, error.rule, message))
    return capped(problems, path), schema


def check_script(text: str) -> list[Problem]:
    return scan(text)[0]


def query_problem(content: str, schema: Schema) -> str:
    try:
        _, masked = mask(content)
    except KqlError as error:
        return str(error)
    if re.search(r"(?:\A|[\s;])\.(?![.0-9])", masked):
        return "a query must not hold a management command"
    if not balanced(masked):
        return "brackets do not match"
    shape = TOKEN.sub(lambda m: "\0" if m[0].startswith("//") else '""', content)
    parts = re.split(r";|\n[ \t\r]*\n", shape)
    statements = [p.replace("\0", "").strip() for p in parts]
    firsts = [re.match(r"\w*", s) for s in statements if s]
    if not firsts or not all(f and schema.defines(f[0]) for f in firsts):
        return "each statement must start with a table, view or function of the script"
    return ""


def objects(value: object) -> list[dict[str, Any]]:
    if isinstance(value, list) and all(isinstance(v, dict) for v in value):
        return value
    return []


def filled(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def source_problem(source: dict[str, Any], database: str, name: str) -> str:
    kind = source.get("type")
    if kind == "Fabric":
        if source.get("databaseItemId") != database:
            return "databaseItemId is not the id of the database item"
        if source.get("databaseItemName") != name:
            return "databaseItemName is not the name of the database item"
    elif kind == "AzureDataExplorer":
        if not all(filled(source.get(k)) for k in ("clusterUri", "databaseName")):
            return "an AzureDataExplorer source needs clusterUri and databaseName"
    else:
        return "a data source type is unknown"
    return ""


def queryset_problems(
    data: dict[str, Any], schema: Schema, database: str, name: str
) -> list[str]:
    body = data.get("queryset")
    if not isinstance(body, dict):
        return ["queryset must be an object"]
    sources, tabs = objects(body.get("dataSources")), objects(body.get("tabs"))
    if not isinstance(body.get("version"), str) or not sources or not tabs:
        return ["queryset needs a version, data sources and tabs"]
    found: list[str] = []
    ids: set[str] = set()
    for source in sources:
        key = source.get("id")
        if not isinstance(key, str) or not key or key in ids:
            found.append("a data source id is empty or repeated")
        else:
            ids.add(key)
        problem = source_problem(source, database, name)
        if problem:
            found.append(problem)
    seen: set[str] = set()
    for tab in tabs:
        values = [tab.get(k) for k in ("id", "title", "content", "dataSourceId")]
        if not all(isinstance(v, str) for v in values):
            found.append("a tab needs id, title, content and dataSourceId texts")
            continue
        if tab["id"] in seen:
            found.append("a tab id is repeated")
        seen.add(tab["id"])
        if tab["dataSourceId"] not in ids:
            found.append("a tab names an unknown data source")
        problem = query_problem(tab["content"], schema)
        if problem:
            found.append(f"tab {clean(tab['title'], 80)}: {problem}")
    return found


def property_problems(data: dict[str, Any], eventhouse: str) -> list[str]:
    found = []
    if data.get("databaseType") != "ReadWrite":
        found.append("databaseType must be ReadWrite")
    if data.get("parentEventhouseItemId") != eventhouse:
        found.append("parentEventhouseItemId is not the id of the Eventhouse item")
    for key in ("oneLakeCachingPeriod", "oneLakeStandardStoragePeriod"):
        value = data.get(key, "P1D")
        if not isinstance(value, str) or not re.fullmatch("P[0-9]{1,6}D", value):
            found.append(f"{key} must look like P30D")
    return found


def read_text(root: Path, name: str) -> str:
    try:
        return read_file(root / name, name, MAX_CHARS).decode("utf-8-sig")
    except (PipelineError, UnicodeDecodeError) as error:
        raise KqlError("file", clean(str(error), 200)) from error


def read_object(root: Path, name: str) -> dict[str, Any]:
    text = read_text(root, name)
    try:
        data = json.loads(text, object_pairs_hook=no_duplicates)
    except (ValueError, RecursionError) as error:
        raise KqlError("file", "not valid JSON") from error
    if not isinstance(data, dict):
        raise KqlError("file", "must be a JSON object")
    return data


def platform(root: Path, folder: str) -> tuple[str, str]:
    data = read_object(root, f"{folder}/.platform")
    config, metadata = data.get("config"), data.get("metadata")
    key = config.get("logicalId") if isinstance(config, dict) else None
    name = metadata.get("displayName") if isinstance(metadata, dict) else None
    if not isinstance(key, str) or not isinstance(name, str):
        raise KqlError("file", "needs config.logicalId and metadata.displayName")
    return key, name


def listing(folder: Path) -> list[str]:
    try:
        with os.scandir(folder) as found:
            names = [e.name for e in islice(found, MAX_ENTRIES + 1)]
    except OSError as error:
        raise KqlError("file", "cannot list the folder") from error
    if len(names) > MAX_ENTRIES:
        raise KqlError("file", f"over {MAX_ENTRIES} entries")
    return sorted(names)


def extra_files(root: Path, folder: str, expected: set[str]) -> list[Problem]:
    if (root / folder).is_symlink():
        return [Problem(clean(folder), "file", "the folder is a link")]
    try:
        names = listing(root / folder)
    except KqlError as error:
        return [Problem(clean(folder), error.rule, str(error))]
    return [
        Problem(clean(f"{folder}/{name}"), "file", "unexpected file")
        for name in names
        if name not in {".platform", *expected}
    ]


def check_realtime(root: Path) -> list[Problem]:
    try:
        entries = listing(root)
    except KqlError as error:
        return [Problem(".", error.rule, str(error))]
    folders, problems = [], []
    for kind, expected in ITEM_FILES.items():
        found = [name for name in entries if name.endswith(f".{kind}")]
        if len(found) != 1:
            text = f"needs exactly one folder, found {len(found)}"
            problems.append(Problem(f"*.{kind}", "file", text))
        for folder in found:
            problems += extra_files(root, folder, expected)
        folders += found[:1]
    if problems:
        return capped(problems, ".")
    house, database, queryset = folders
    name = f"{house}/EventhouseProperties.json"
    try:
        read_object(root, name)
        name = f"{house}/.platform"
        house_id = platform(root, house)[0]
        name = f"{database}/.platform"
        database_id, database_name = platform(root, database)
        name = f"{database}/DatabaseSchema.kql"
        problems, schema = scan(read_text(root, name), clean(name))
        name = f"{database}/DatabaseProperties.json"
        properties = read_object(root, name)
        problems += [
            Problem(clean(name), "properties", m)
            for m in property_problems(properties, house_id)
        ]
        name = f"{queryset}/RealTimeQueryset.json"
        data = read_object(root, name)
        problems += [
            Problem(clean(name), "queryset", m)
            for m in queryset_problems(data, schema, database_id, database_name)
        ]
    except KqlError as error:
        problems.append(Problem(clean(name), error.rule, str(error)))
    return capped(problems, ".")
