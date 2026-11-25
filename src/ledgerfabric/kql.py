import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from ledgerfabric.items import Problem, no_duplicates
from ledgerfabric.pipeline import clean

RULES = [
    "file",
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
TYPES = "bool datetime decimal dynamic guid int long real string timespan".split()
TOKEN = re.compile(
    r"""//[^\n]*|```.*?```|'(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*"|```|["'@]""",
    re.DOTALL,
)
NAME = r"([A-Za-z_]\w*)"
TEXT = r"""(```[^`]*```|'[^'\n]*'|"[^"\n]*")"""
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
        rf"{TEXT}\s+{TEXT}",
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
    tables: dict[str, list[str]] = field(default_factory=dict)
    functions: dict[str, list[str]] = field(default_factory=dict)
    views: set[str] = field(default_factory=set)
    mappings: set[tuple[str, str]] = field(default_factory=set)

    def defines(self, name: str) -> bool:
        return name in self.tables or name in self.functions or name in self.views


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def mask(text: str) -> tuple[str, str]:
    bare, masked, last = [], [], 0
    for match in TOKEN.finditer(text):
        token = match.group()
        if token in ('"', "'", "```", "@"):
            line = text.count("\n", 0, match.start()) + 1
            what = "verbatim string" if token == "@" else "unterminated string"
            raise KqlError("string", f"line {line}: {what} is not read")
        gap = text[last : match.start()]
        last = match.end()
        if token.startswith("//"):
            bare += [gap, blank(token)]
            masked += [gap, blank(token)]
        else:
            size = 3 if token.startswith("```") else 1
            bare += [gap, token]
            masked += [gap, token[:size], blank(token[size:-size]), token[-size:]]
    return "".join([*bare, text[last:]]), "".join([*masked, text[last:]])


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


def known_table(schema: Schema, name: str) -> list[str]:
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
    schema.tables[name] = list(columns)


def add_function(schema: Schema, name: str, body: str) -> None:
    new_name(schema, name)
    words = body[1:-1].split("|")[-1].split(None, 1)
    listed = words[1].split(",") if words[:1] == ["project"] and words[1:] else []
    schema.functions[name] = [column.strip() for column in listed]


def add_mapping(schema: Schema, table: str, kind: str, name: str, text: str) -> None:
    columns = set(known_table(schema, table))
    if (table, name[1:-1]) in schema.mappings:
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
        key = "Path" if kind == "json" else "Ordinal"
        value = properties.get(key) if isinstance(properties, dict) else None
        start = r"\$.*" if kind == "json" else "[0-9]+"
        if not isinstance(value, str) or not re.fullmatch(start, value):
            raise KqlError("mapping", f"column {column} needs a valid {key}")
    schema.mappings.add((table, name[1:-1]))


def add_policy(schema: Schema, table: str, text: str) -> None:
    columns = known_table(schema, table)
    for entry in load_list(text, "policy"):
        source, query = entry.get("Source"), entry.get("Query")
        if not isinstance(source, str) or not isinstance(query, str):
            raise KqlError("policy", "Source and Query must be texts")
        for key in ("IsEnabled", "IsTransactional"):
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
        if schema.functions[called[1]] != columns:
            raise KqlError("policy", f"function must end by projecting {table} columns")


def add_encoding(schema: Schema, table: str, column: str, text: str) -> None:
    if column not in known_table(schema, table):
        raise KqlError("reference", f"column {column} is not in table {table}")


def add_view(schema: Schema, name: str, source: str, body: str) -> None:
    new_name(schema, name)
    known_table(schema, source)
    steps = [step.split() for step in body[1:-1].split("|")]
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
            problems.append(Problem(path, error.rule, f"line {line}: {error}"))
    return problems, schema


def check_script(text: str) -> list[Problem]:
    return scan(text)[0]
