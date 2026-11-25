import re
from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

MAX_CHARS = 2_000_000
WORD = r"[A-Za-z_][A-Za-z0-9_]*"

SIMPLE_RULES: dict[str, tuple[str, str]] = {
    "trigger": (
        r"\b(?:CREATE|ALTER)\s+(?:OR\s+ALTER\s+)?TRIGGER\b",
        "triggers are not supported",
    ),
    "synonym": (r"\bCREATE\s+SYNONYM\b", "synonyms are not supported"),
    "materialized_view": (
        r"\bCREATE\s+(?:OR\s+ALTER\s+)?MATERIALIZED\s+VIEW\b",
        "materialized views are not supported",
    ),
    "for_xml": (r"\bFOR\s+XML\b", "FOR XML is not supported"),
    "set_rowcount": (r"\bSET\s+ROWCOUNT\b", "SET ROWCOUNT is not supported"),
    "isolation_level": (
        r"\bSET\s+TRANSACTION\s+ISOLATION\s+LEVEL\b",
        "SET TRANSACTION ISOLATION LEVEL is not supported",
    ),
    "create_user": (r"\bCREATE\s+USER\b", "CREATE USER is not supported"),
    "vector_type": (r"\bVECTOR\s*\(", "the vector type is not supported"),
}
CONSTRAINT = re.compile(
    r"\bPRIMARY\s+KEY\b|\bFOREIGN\s+KEY\b|\bUNIQUE\s*(?:(?:NON)?CLUSTERED\s*)?(?=\()"
)
NOT_ENFORCED = re.compile(r"\bNOT\s+ENFORCED\b")
CTE = re.compile(rf"\b({WORD})\s*(?:\([^()]*\))?\s*AS\s*\(", re.IGNORECASE)
TOKEN = re.compile(
    r"--[^\n]*|/\*|'(?:[^']|'')*'|\[([^\]]*)\]|\"([^\"]*)\"",
)


class TsqlError(Exception):
    pass


@dataclass(frozen=True, order=True)
class Finding:
    line: int
    rule: str
    message: str


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def strip_comments_and_strings(text: str) -> str:
    out: list[str] = []
    pos = 0
    while pos < len(text):
        match = TOKEN.search(text, pos)
        if match is None:
            out.append(text[pos:])
            break
        out.append(text[pos : match.start()])
        token = match.group(0)
        if token == "/*":
            end = block_end(text, match.end())
            out.append(blank(text[match.start() : end]))
            pos = end
            continue
        if token.startswith("--"):
            out.append(" " * len(token))
        elif token.startswith("'"):
            out.append(blank(token))
        else:
            name = match.group(1) if match.group(1) is not None else match.group(2)
            out.append("q_" + re.sub(r"[^\w\n]", "_", name))
        pos = match.end()
    return "".join(out)


def block_end(text: str, pos: int) -> int:
    depth = 1
    while depth and pos < len(text):
        pair = text[pos : pos + 2]
        if pair == "/*":
            depth += 1
            pos += 2
        elif pair == "*/":
            depth -= 1
            pos += 2
        else:
            pos += 1
    return pos


def line_of(text: str, index: int) -> int:
    return text.count("\n", 0, index) + 1


def body_after(text: str, start: int) -> str:
    depth = 1
    pos = start
    while pos < len(text) and depth:
        if text[pos] == "(":
            depth += 1
        elif text[pos] == ")":
            depth -= 1
        pos += 1
    return text[start:pos]


def clause_after(text: str, start: int) -> str:
    depth = 0
    pos = start
    while pos < len(text):
        char = text[pos]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                break
        elif char in ",;" and depth == 0:
            break
        pos += 1
    return text[start:pos]


def recursive_findings(clean: str) -> list[Finding]:
    found = []
    for match in CTE.finditer(clean):
        name = match.group(1)
        body = body_after(clean, match.end())
        if re.search(rf"\b(?:FROM|JOIN)\s+{re.escape(name)}\b", body, re.IGNORECASE):
            found.append(
                Finding(
                    line_of(clean, match.start()),
                    "recursive_query",
                    "recursive queries are not supported",
                )
            )
    return found


def constraint_findings(clean: str) -> list[Finding]:
    found = []
    for match in CONSTRAINT.finditer(clean.upper()):
        clause = clause_after(clean.upper(), match.end())
        if not NOT_ENFORCED.search(clause):
            found.append(
                Finding(
                    line_of(clean, match.start()),
                    "enforced_constraint",
                    "primary key, unique and foreign key need NOT ENFORCED",
                )
            )
    return found


def lint(text: str) -> list[Finding]:
    if len(text) > MAX_CHARS:
        raise TsqlError(f"text is over {MAX_CHARS} characters")
    clean = strip_comments_and_strings(text)
    found = []
    for rule, (pattern, message) in SIMPLE_RULES.items():
        for match in re.finditer(pattern, clean, re.IGNORECASE):
            found.append(Finding(line_of(clean, match.start()), rule, message))
    found.extend(recursive_findings(clean))
    found.extend(constraint_findings(clean))
    return sorted(found)


def parse(text: str) -> list[exp.Expr]:
    if len(text) > MAX_CHARS:
        raise TsqlError(f"text is over {MAX_CHARS} characters")
    try:
        trees = sqlglot.parse(text, read="tsql")
    except SqlglotError as error:
        first = str(error).strip().splitlines()[0][:200]
        raise TsqlError(f"cannot parse: {first}") from error
    return [tree for tree in trees if tree is not None]


def strip_catalog(tree: exp.Expr) -> exp.Expr:
    for table in tree.find_all(exp.Table):
        table.set("catalog", None)
        table.set("db", None)
    return tree


def to_duckdb(text: str) -> str:
    trees = parse(text)
    if len(trees) != 1 or not isinstance(trees[0], exp.Select | exp.Union):
        raise TsqlError("the twin must be one SELECT statement")
    return strip_catalog(trees[0]).sql(dialect="duckdb")
