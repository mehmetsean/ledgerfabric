import re
from bisect import bisect_left
from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, SqlglotError

from ledgerfabric.pipeline import clean

MAX_CHARS = 200_000
MARK = "qid_"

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
    "vector_type": (
        rf"\b(?:{MARK})?VECTOR\s*\(",
        "the vector type is not supported",
    ),
}
RECURSIVE = ("recursive_query", "recursive queries are not supported")
ENFORCED = (
    "enforced_constraint",
    "primary key, unique and foreign key need NOT ENFORCED",
)
RULE_NAMES = sorted([*SIMPLE_RULES, RECURSIVE[0], ENFORCED[0]])

QUOTED = re.compile(r"--[^\n]*|/\*|'(?:[^']|'')*'|\[([^\]\[]*)\]|\"([^\"]*)\"")
PIECE = re.compile(r"[(),;]|[A-Za-z_@#][\w@#$]*")
KEY_PIECE = re.compile(
    r"(?P<open>\()|(?P<close>\))|(?P<end>[,;])"
    r"|(?P<off>\bNOT\s+ENFORCED\b)"
    r"|(?P<key>\bPRIMARY\s+KEY\b|\bFOREIGN\s+KEY\b"
    r"|\bUNIQUE\b(?!\s+(?:(?:NON)?CLUSTERED\s+)?INDEX\b)"
    r"|\bREFERENCES\s+(?!(?:ON|TO)\b)\w)",
    re.IGNORECASE,
)
TABLE_NEXT = ("FROM", "JOIN", "APPLY", "USING")
FROM_END = (
    "SELECT",
    "WHERE",
    "GROUP",
    "ORDER",
    "HAVING",
    "UNION",
    "EXCEPT",
    "OPTION",
)


class TsqlError(Exception):
    pass


@dataclass(frozen=True, order=True)
class Finding:
    line: int
    rule: str
    message: str


@dataclass
class Frame:
    owner: str
    name: str | None
    in_from: bool = False


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def strip_comments_and_strings(text: str) -> str:
    out: list[str] = []
    pos = 0
    while pos < len(text):
        match = QUOTED.search(text, pos)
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
        if token.startswith(("--", "'")):
            out.append(blank(token))
        else:
            name = match.group(1) if match.group(1) is not None else match.group(2)
            out.append(f" {MARK}" + re.sub(r"[^\w\n]", "_", name) + " ")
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


def plain(word: str) -> str:
    return word.upper().removeprefix(MARK.upper())


def cte_name(before: str, last: str, closed: str) -> str | None:
    if last != "AS":
        return None
    name = closed if before == ")" else before
    return name if re.fullmatch(r"[\w@#$]+", name) else None


def recursive_spots(bare: str) -> list[int]:
    found = []
    frames = [Frame("", None)]
    names: dict[str, int] = {}
    before, last, closed = "", "", ""
    expect = False
    for match in PIECE.finditer(bare):
        word = plain(match.group(0))
        top = frames[-1]
        if word == "(":
            name = cte_name(before, last, closed)
            frames.append(Frame(last, name))
            if name is not None:
                names[name] = names.get(name, 0) + 1
            expect = False
        elif word == ")":
            if len(frames) > 1:
                gone = frames.pop()
                closed = gone.owner
                if gone.name is not None:
                    names[gone.name] -= 1
            expect = False
        elif word == ";":
            frames = [Frame("", None)]
            names = {}
            expect = False
        elif word == ",":
            expect = top.in_from
        else:
            dotted = bare[match.end() : match.end() + 1] == "."
            if expect and names.get(word, 0) > 0 and not dotted:
                found.append(match.start())
            expect = word in TABLE_NEXT
            if word == "FROM":
                top.in_from = True
            elif word in FROM_END:
                top.in_from = False
        before, last = last, word
    return found


def constraint_spots(bare: str) -> list[int]:
    found = []
    waiting: list[tuple[int, int]] = []
    depth = 0
    for match in KEY_PIECE.finditer(bare):
        kind = match.lastgroup
        if kind == "open":
            depth += 1
            continue
        if kind == "key":
            waiting.append((depth, match.start()))
            continue
        if kind == "close":
            depth = max(depth - 1, 0)
            limit = depth + 1
        elif kind == "off":
            while waiting and waiting[-1][0] == depth:
                waiting.pop()
            continue
        else:
            limit = depth if match.group(0) == "," else 0
            depth = depth if match.group(0) == "," else 0
        while waiting and waiting[-1][0] >= limit:
            found.append(waiting.pop()[1])
    return found + [pos for _, pos in waiting]


def lint(text: str) -> list[Finding]:
    if len(text) > MAX_CHARS:
        raise TsqlError(f"text is over {MAX_CHARS} characters")
    bare = strip_comments_and_strings(text)
    breaks = [match.start() for match in re.finditer("\n", bare)]
    spots = [(pos, *RECURSIVE) for pos in recursive_spots(bare)]
    spots += [(pos, *ENFORCED) for pos in constraint_spots(bare)]
    for rule, (pattern, message) in SIMPLE_RULES.items():
        for match in re.finditer(pattern, bare, re.IGNORECASE):
            spots.append((match.start(), rule, message))
    found = {Finding(bisect_left(breaks, pos) + 1, *rest) for pos, *rest in spots}
    return sorted(found)


def parse(text: str) -> list[exp.Expr]:
    if len(text) > MAX_CHARS:
        raise TsqlError(f"text is over {MAX_CHARS} characters")
    try:
        trees = sqlglot.parse(text, read="tsql")
    except RecursionError as error:
        raise TsqlError("cannot parse: nested too deep") from error
    except SqlglotError as error:
        # sqlglot 30.40 wraps parser recursion in a ParseError.
        if isinstance(error.__cause__, RecursionError):
            raise TsqlError("cannot parse: nested too deep") from error
        first = (str(error).strip().splitlines() or [""])[0]
        raise TsqlError(f"cannot parse: {clean(first, 200)}") from error
    return [tree for tree in trees if tree is not None]


def strip_catalog(tree: exp.Expr) -> exp.Expr:
    schemas: dict[str, str] = {}
    for table in tree.find_all(exp.Table):
        schema = table.db.lower()
        if schemas.setdefault(table.name.lower(), schema) != schema:
            raise TsqlError(f"table {clean(table.name, 60)} is used with two schemas")
        table.set("catalog", None)
        table.set("db", None)
    return tree


def to_duckdb(text: str) -> str:
    trees = parse(text)
    if len(trees) != 1 or not isinstance(trees[0], exp.Select | exp.Union):
        raise TsqlError("the twin must be one SELECT statement")
    if trees[0].find(exp.Into) is not None:
        raise TsqlError("the twin must not use SELECT INTO")
    tree = strip_catalog(trees[0])
    try:
        return tree.sql(dialect="duckdb", unsupported_level=ErrorLevel.RAISE)
    except SqlglotError as error:
        first = (str(error).strip().splitlines() or [""])[0]
        raise TsqlError(f"cannot translate: {clean(first, 200)}") from error
