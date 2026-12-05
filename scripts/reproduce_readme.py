import csv
import inspect
import math
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric import __version__, quality, tsql
from ledgerfabric.batches import split_batches
from ledgerfabric.env import JDK_MAJOR, PINS, PYTHON_MINOR
from ledgerfabric.local import LAYERS
from ledgerfabric.monitor import CleanParser, show
from ledgerfabric.pipeline import PipelineError, clean, parse_json, read_file

ROOT = Path(__file__).resolve().parent.parent
README = "README.md"
LIMITS = "docs/limits.md"
BENCH = "docs/benchmark.md"
RECORD = "benchmarks/measured.json"
FORMAT = "ledgerfabric-bench-1"
SEED = 42
MONTHS = 12
LIMIT = 1_000_000_000
MIN_SECONDS = 1
MAX_MONTHS = 120
PLANNED_MONTHS = (36, 120)
MAX_PROBLEMS = 40
METHODS = ("merge", "baseline")
WAYS = ("pipeline", "direct")
KEYS_AND_DATES = {
    "journal_lines": ("line_id", "posting_date"),
    "ar_invoices": ("invoice_id", "invoice_date"),
    "ar_receipts": ("receipt_id", "receipt_date"),
    "ap_invoices": ("invoice_id", "invoice_date"),
    "ap_payments": ("payment_id", "payment_date"),
}
WORDS = (
    "zero one two three four five six seven eight nine ten eleven twelve thirteen "
    "fourteen fifteen sixteen seventeen eighteen nineteen twenty"
).split()
MORE_WORDS = (
    "thirty forty fifty sixty seventy eighty ninety hundred thousand million "
    "half once twice single dozen"
).split()
LETTER = r"[^\W\d_]"
NUMBER = re.compile(
    rf"\d+|(?<!{LETTER})(?:{'|'.join(WORDS + MORE_WORDS)})(?!{LETTER})",
    re.IGNORECASE,
)
ADR_PATH = re.compile(r"(?<![\w/.])(?:docs/)?adr/\d{4}-[a-z0-9-]+\.md")
Record = dict[str, Any]
GitResult = tuple[int, str] | None
Git = Callable[[list[str]], GitResult]
HASH_CHANGE = "351a62b"
LAKEHOUSE = "src/ledgerfabric/lakehouse.py"
Rule = tuple[Callable[[Any], bool], str]
SHORTEST_NOTE = (
    "The check refuses a recorded merge or full reload time below "
    f"{MIN_SECONDS} second."
)
TIMING_NOTE = (
    f"timing values are checked only for consistency with {RECORD} "
    "(rates against seconds, last batch not above sequence); nothing reruns them"
)

EXEMPT: dict[str, dict[str, str]] = {
    README: {
        "one finance ledger flow": "article, not a count",
        "1. Install:": "list marker",
        "2. Run the checks:": "list marker",
        "3. Run the whole flow": "list marker",
        "4. Print the deploy plan": "list marker",
        "5. Run the planted failure": "list marker",
        "6. Print the plan of the proof script": "list marker",
        "7. Build the wheel and the folders": "list marker",
        "(it passes when the run exits with 1)": "exit code, tests/test_demo.py",
        "exits with 0 when no step failed, 1 when a step failed and 2 when": (
            "exit codes, tests/test_monitor.py"
        ),
        "exits 1 if a number differs": "exit code, tests/test_reproduce.py",
        "published as a shell only by fabric-cicd 1.4.0": (
            "version pin, tests/test_docs.py; shell list, tests/test_deploy.py"
        ),
        "`result: unverified: known limit`, exit code 3": (
            "exit code, tests/test_proof_run.py"
        ),
    },
    LIMITS: {
        "only inside one batch": "rule wording, not a count",
        "Two loads with the same sequence number": "rule wording, not a count",
        "such as `12.5` or `12.5x`": "example values",
        "reads `2025` as `2025-01-01`": (
            "example, tests/test_lakehouse.py::test_a_partial_date_is_read_as"
            "_the_first_day"
        ),
        "offline validator of fabric-cicd 1.4.0": (
            "version pin, tests/test_docs.py; validator test, tests/test_deploy.py"
        ),
    },
    BENCH: {
        "exits 1 if they differ": "exit code, tests/test_benchmark.py",
        "A ratio above 1 means": "meaning of a ratio",
    },
}


class RecordError(Exception):
    pass


@dataclass(frozen=True)
class DataNumbers:
    months: int
    csv_rows: int
    replays: int
    amendments: int
    bronze_rows: int
    silver_rows: int
    trial_rows: int
    ar_open: int
    ap_open: int
    debits: int
    credits: int
    periods: int
    balanced: int


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def open_count(invoices: list[dict[str, str]], paid: list[dict[str, str]]) -> int:
    totals: dict[str, int] = defaultdict(int)
    for row in paid:
        totals[row["invoice_id"]] += int(row["amount_cents"])
    return sum(int(r["amount_cents"]) > totals[r["invoice_id"]] for r in invoices)


def data_numbers(folder: Path, seed: int) -> DataNumbers:
    tables = {name: read_rows(folder / f"{name}.csv") for name in KEYS_AND_DATES}
    months = {
        row[date][:7]
        for name, (_, date) in KEYS_AND_DATES.items()
        for row in tables[name]
    }
    silver = sum(
        len({row[key] for row in tables[name]})
        for name, (key, _) in KEYS_AND_DATES.items()
    )
    rows = sum(len(found) for found in tables.values())
    sums: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    pairs = set()
    for row in tables["journal_lines"]:
        pairs.add((row["period"], row["account_id"]))
        sums[row["period"]][0] += int(row["debit_cents"])
        sums[row["period"]][1] += int(row["credit_cents"])
    _, answer = split_batches(folder, seed)
    replays = len(answer["replays"])
    amendments = len(answer["amendments"])
    return DataNumbers(
        months=len(months),
        csv_rows=rows,
        replays=replays,
        amendments=amendments,
        bronze_rows=rows + replays + amendments,
        silver_rows=silver,
        trial_rows=len(pairs),
        ar_open=open_count(tables["ar_invoices"], tables["ar_receipts"]),
        ap_open=open_count(tables["ap_invoices"], tables["ap_payments"]),
        debits=sum(debit for debit, _ in sums.values()),
        credits=sum(credit for _, credit in sums.values()),
        periods=len(sums),
        balanced=sum(debit == credit for debit, credit in sums.values()),
    )


def synthetic_numbers(seed: int, months: int) -> DataNumbers:
    with tempfile.TemporaryDirectory() as folder:
        source = Path(folder) / "source"
        write_dataset(generate(Params(seed=seed, months=months)), source)
        return data_numbers(source, seed)


def need(ok: bool, message: str) -> None:
    if not ok:
        raise RecordError(f"{RECORD}: {message}")


def is_count(value: Any) -> bool:
    return type(value) is int and 0 < value <= LIMIT


def is_amount(value: Any) -> bool:
    return type(value) in (int, float) and 0 < value <= LIMIT


def is_duration(value: Any) -> bool:
    return is_amount(value) and value >= MIN_SECONDS


def text_like(pattern: str) -> Rule:
    def fits(value: Any) -> bool:
        return isinstance(value, str) and re.fullmatch(pattern, value) is not None

    return fits, "has the wrong form"


COUNT = (is_count, f"must be a whole number from 1 to {LIMIT}")
AMOUNT = (is_amount, f"must be a number above 0 and at most {LIMIT}")
SECONDS = (is_duration, f"must be a number from {MIN_SECONDS} to {LIMIT}")
MONTH = (
    lambda v: is_count(v) and v <= MAX_MONTHS,
    f"must be a whole number from 1 to {MAX_MONTHS}",
)
LOADS = (
    lambda v: isinstance(v, list) and len(v) == 3 and all(map(is_amount, v)),
    "must list three numbers above 0",
)
FLAG = (lambda v: type(v) is bool, "must be true or false")
COMMIT = text_like(r"[0-9a-f]{7,40}")
WAY = {"last_batch_s": AMOUNT, "sequence_s": AMOUNT}
TIMING = {
    "last_batch_s": SECONDS,
    "sequence_s": SECONDS,
    "input_rows_per_s": COUNT,
    "delta_files": COUNT,
}
LOAD = {"load_start": LOADS, "load_end": LOADS}
SIZE = {
    "months": MONTH,
    "batches": COUNT,
    "load_end": LOADS,
    "merge": TIMING,
    "baseline": TIMING,
}
OVERHEAD = {
    "commit": COMMIT,
    "months": MONTH,
    "seed": COUNT,
    "runs": COUNT,
    **LOAD,
    "pipeline": WAY,
    "direct": WAY,
    "interpreter_ms": AMOUNT,
}
SHAPE = {
    "format": text_like(re.escape(FORMAT)),
    "date": text_like(r"[0-9]{4}-[0-9]{2}-[0-9]{2}"),
    "machine": text_like(r"[A-Za-z0-9 ,._()\[\]-]{1,200}"),
    "commit": COMMIT,
    "seed": COUNT,
    "runs": COUNT,
    "other_work": FLAG,
    "sizes": [SIZE],
    "overhead": OVERHEAD,
}


def check_shape(value: Any, shape: Any, where: str) -> None:
    if isinstance(shape, dict):
        need(
            isinstance(value, dict) and sorted(value) == sorted(shape),
            f"{where} must be an object with the keys {', '.join(shape)}",
        )
        for key, inner in shape.items():
            check_shape(value[key], inner, f"{where}.{key}")
    elif isinstance(shape, list):
        need(isinstance(value, list) and len(value) > 0, f"{where} must be a list")
        for index, item in enumerate(value):
            check_shape(item, shape[0], f"{where}.{index}")
    else:
        fits, message = shape
        need(fits(value), f"{where} {message}")


def parse_record(value: Any) -> Record:
    check_shape(value, SHAPE, "record")
    found: Record = value
    months = [item["months"] for item in found["sizes"]]
    need(months == sorted(set(months)), "sizes must have rising, distinct months")
    return found


def load_record(path: Path) -> Record:
    try:
        value = parse_json(read_file(path, RECORD), RECORD)
    except PipelineError as error:
        raise RecordError(str(error)) from error
    return parse_record(value)


def record_problems(record: Record, data: dict[int, DataNumbers]) -> list[str]:
    problems = []
    for item in record["sizes"]:
        found = data[item["months"]]
        where = f"{RECORD}: {item['months']} months"
        if item["batches"] != found.months:
            problems.append(
                f"{where}: batches is {item['batches']}, the data has {found.months}"
            )
        for method in METHODS:
            seconds = item[method]["sequence_s"]
            rate = found.bronze_rows / seconds
            slack = 0.5 + rate * 0.006 / seconds
            if abs(item[method]["input_rows_per_s"] - rate) > slack:
                problems.append(
                    f"{where}: {method} input_rows_per_s is "
                    f"{item[method]['input_rows_per_s']}, {found.bronze_rows} rows "
                    f"in {seconds:.2f} s give {rate:.0f}"
                )
    timed = [(m, item[m]) for item in record["sizes"] for m in METHODS]
    timed += [(way, record["overhead"][way]) for way in WAYS]
    for name, found_times in timed:
        if found_times["last_batch_s"] > found_times["sequence_s"]:
            problems.append(f"{RECORD}: {name} last batch is above the sequence")
    return problems


def test_value(root: Path, name: str, pattern: str) -> int:
    text = (root / name).read_text(encoding="utf-8")
    match = re.search(pattern, text, re.MULTILINE)
    if match is None:
        raise RecordError(f"{name} has no line like {pattern}")
    return int(match.group(1))


def number_word(value: int) -> str:
    return WORDS[value] if value < len(WORDS) else str(value)


def plant_defaults() -> tuple[int, int]:
    found = inspect.signature(split_batches).parameters
    return found["replays"].default, found["amends"].default


def table(head: str, rows: list[tuple[str, object]]) -> str:
    lines = [f"| {head} |", "| --- | --- |"]
    lines += [f"| {label} | {value} |" for label, value in rows]
    return "\n".join(lines)


def data_table(data: DataNumbers) -> str:
    return table(
        "synthetic data | value",
        [
            ("monthly batches", data.months),
            (
                f"input CSV rows in {number_word(len(KEYS_AND_DATES))} tables",
                data.csv_rows,
            ),
            ("planted replayed rows", data.replays),
            ("planted amended rows", data.amendments),
            ("bronze rows", data.bronze_rows),
            ("silver rows", data.silver_rows),
            ("`gold_trial_balance` rows", data.trial_rows),
            ("`gold_ar_open_items` rows", data.ar_open),
            ("`gold_ap_open_items` rows", data.ap_open),
            ("trial balance debits in cents", data.debits),
            ("trial balance credits in cents", data.credits),
            (
                "periods where debits equal credits",
                f"{data.balanced} of {data.periods}",
            ),
        ],
    )


def compare(first: float, second: float) -> str:
    if first == second:
        return "equal to"
    return "slower than" if first > second else "faster than"


def machine_note(record: Record) -> str:
    if record["other_work"]:
        return "This was not a quiet machine: other work ran on it during the runs."
    return "The record notes no other work on the machine during the runs."


def scope_note(record: Record) -> str:
    start = "One machine, one recorded run of each command"
    if record["other_work"]:
        return (
            f"{start}, and the machine was not quiet. The times and their ratios "
            "can differ on a quiet machine."
        )
    return f"{start}. The times and their ratios can differ in another run."


def readme_limit(record: Record) -> str:
    busy = " while other work ran on it" if record["other_work"] else ""
    return (
        f"The timing record was made on one machine{busy}, so it says little about "
        "other machines and nothing about Microsoft Fabric."
    )


def timing_sentence(record: Record) -> str:
    parts = []
    for item in record["sizes"]:
        merge, full = item["merge"], item["baseline"]
        whole = compare(merge["sequence_s"], full["sequence_s"])
        last = compare(merge["last_batch_s"], full["last_batch_s"])
        parts.append(
            f"at {item['months']} months the merge was {whole} the full reload over "
            f"the whole sequence and {last} the full reload on the last batch"
        )
    busy = ", made while other work ran on the machine" if record["other_work"] else ""
    return f"In the recorded run{busy}, {'; '.join(parts)}."


def run_git(args: list[str]) -> GitResult:
    try:
        done = subprocess.run(
            ["git", *args],
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.returncode, done.stdout


def merge_changed_since(commit: str, git: Git | None = None) -> bool | None:
    call = git or run_git
    shallow = call(["rev-parse", "--is-shallow-repository"])
    if shallow is None or shallow[0] != 0 or shallow[1].strip() != "false":
        return None
    ancestor = call(["merge-base", "--is-ancestor", commit, HASH_CHANGE])
    later = call(["log", "--oneline", f"{commit}..HEAD", "--", LAKEHOUSE])
    if ancestor is None or later is None:
        return None
    if ancestor[0] not in (0, 1) or later[0] != 0:
        return None
    return ancestor[0] == 0 and later[1].strip() != ""


def record_note(record: Record, changed: bool | None) -> str:
    commit = record["commit"]
    if changed is False:
        return f"These times come from the code of commit {commit}."
    return (
        f"These times come from the code of commit {commit}, before the row hash "
        "and the merge sequence rule changed, and were not measured again: "
        f"`git log --oneline {commit}..HEAD -- {LAKEHOUSE}` lists the later changes."
    )


def git_note(commit: str, changed: bool | None) -> list[str]:
    if changed is not None:
        return []
    return [
        f"not checked: git cannot tell if commit {clean(commit)} comes before the "
        "row hash change, so the pages must keep the note that these times predate it"
    ]


def order_count(root: Path) -> int:
    return test_value(root, "tests/test_properties.py", r"^COUNT = (\d+)$")


def readme_claims(
    root: Path, record: Record, data: DataNumbers, changed: bool | None
) -> list[str]:
    items = len(list((root / "workspace").glob("*/.platform")))
    tables = len(list(root.glob("workspace/*.Warehouse/dw/Tables/*.sql")))
    checks = len(quality.CHECK_NAMES)
    rules = len(tsql.RULE_NAMES)
    fixture = test_value(root, "tests/conftest.py", r"Params\(seed=42, months=(\d+)\)")
    orders = order_count(root)
    python = ".".join(str(part) for part in PYTHON_MINOR)
    stack = f"Python {python}, JDK {JDK_MAJOR}"
    pins = f"pyspark {PINS['pyspark']}, delta-spark {PINS['delta-spark']}"
    replays, amends = plant_defaults()
    return [
        f"Status: version {__version__}.",
        f"{number_word(items).capitalize()} items in `workspace/`",
        f"DDL for {tables} tables",
        f"{number_word(checks)} data quality checks",
        f"({stack}, {pins}, including a Delta MERGE)",
        f"On a local machine ({stack}, Spark in local mode)",
        f"On synthetic data (seed {SEED}, {fixture} months)",
        f"of the {number_word(len(LAYERS))} batch notebooks",
        f"runs in the tests ({fixture} months)",
        f"by hand with `.venv/bin/python benchmarks/run.py --months {MONTHS} "
        "--equality-only`",
        "which exits 1 if silver or gold differ or a compared table is empty.",
        f"JDK {JDK_MAJOR} must be on the PATH",
        f"It prints at most {MAX_PROBLEMS} mismatch lines and then a count of the "
        "rest.",
        f"To check merge against full reload on {MONTHS} months of synthetic data: "
        f"`.venv/bin/python benchmarks/run.py --months {MONTHS} --equality-only`",
        f"Synthetic data, seed {SEED}, {MONTHS} months",
        data_table(data),
        f"{replays} replayed rows and {amends} amended row per batch after the first",
        table(
            "in the repo | count",
            [
                ("items in `workspace/`", items),
                ("Warehouse tables", tables),
                ("data quality checks", checks),
                ("T-SQL lint rules", rules),
                ("load orders in the order test", math.factorial(orders)),
            ],
        ),
        timing_sentence(record),
        record_note(record, changed),
        readme_limit(record),
        SHORTEST_NOTE,
    ]


def limits_claims(root: Path) -> list[str]:
    orders = order_count(root)
    row = duckdb.connect().execute("select 7 / 2").fetchone()
    duck = row[0] if row else None
    return [
        f"The local Delta version is {PINS['delta-spark']},",
        f"`7 / 2` is {7 // 2} in T-SQL and {duck} in DuckDB",
        f"text scan with {len(tsql.RULE_NAMES)} rules",
        f"all {math.factorial(orders)} orders of {orders} batches",
    ]


def load_values(values: list[float]) -> str:
    return " ".join(f"{value:.2f}" for value in values)


def size_block(item: dict[str, Any], data: DataNumbers) -> str:
    months = item["months"]
    lines = [
        f"### {months} months",
        "",
        f"Command: `.venv/bin/python benchmarks/run.py --months {months}`. "
        f"{item['batches']} batches, {data.bronze_rows} input rows with the planted "
        "rows. Load average (1, 5 and 15 minutes), read by hand when the end of the "
        f"run was seen: {load_values(item['load_end'])}.",
        "",
        "| method | last batch s | whole sequence s | input rows per s | delta files |",
        "| --- | --- | --- | --- | --- |",
    ]
    for method in METHODS:
        run = item[method]
        lines.append(
            f"| {method} | {run['last_batch_s']:.2f} | {run['sequence_s']:.2f} "
            f"| {run['input_rows_per_s']} | {run['delta_files']} |"
        )
    whole, last = (
        item["merge"][key] / item["baseline"][key]
        for key in ("sequence_s", "last_batch_s")
    )
    lines += [
        "",
        f"Merge time divided by full reload time: {whole:.2f} over the whole "
        f"sequence, {last:.2f} on the last batch.",
    ]
    return "\n".join(lines)


def runs_text(runs: int) -> str:
    if runs == 1:
        return (
            "one warm up and 1 timed run, with the direct way first in it, "
            "so the difference can be noise"
        )
    return f"one warm up and {runs} timed runs, the median of the timed runs"


def overhead_block(item: dict[str, Any]) -> str:
    lines = [
        "Command: `.venv/bin/python benchmarks/overhead.py "
        f"--months {item['months']} "
        f"--runs {item['runs']}`. Measured with the library, notebook and twin code "
        f"of commit {item['commit']}, seed {item['seed']}: "
        f"{runs_text(item['runs'])}. Load average (1, 5 and 15 minutes) at the "
        f"start {load_values(item['load_start'])}, at the end "
        f"{load_values(item['load_end'])}.",
        "",
        "| way | last batch s | whole sequence s |",
        "| --- | --- | --- |",
    ]
    for name in WAYS:
        timed = item[name]
        lines.append(
            f"| {name} | {timed['last_batch_s']:.2f} | {timed['sequence_s']:.2f} |"
        )
    pipeline, direct = (item[name]["sequence_s"] for name in WAYS)
    lines += [
        "",
        "Pipeline time divided by direct time over the whole sequence: "
        f"{pipeline / direct:.2f} (difference {pipeline - direct:.2f} s). The "
        "interpreter alone, with steps that do nothing: "
        f"{item['interpreter_ms']:.2f} ms per pipeline run.",
    ]
    return "\n".join(lines)


def benchmark_claims(
    record: Record, data: dict[int, DataNumbers], changed: bool | None
) -> list[str]:
    replays, amends = plant_defaults()
    claims = [
        f"Measured on {record['date']} with the code of commit {record['commit']}: "
        f"seed {record['seed']}, one warm up and {record['runs']} timed runs per "
        "method, the median of the timed runs.",
        f"Machine: {record['machine']}.",
        machine_note(record),
        record_note(record, changed),
        scope_note(record),
        f"{replays} planted replays and {amends} planted amendment per batch after "
        "the first",
        SHORTEST_NOTE,
    ]
    sizes = record["sizes"]
    claims += [size_block(item, data[item["months"]]) for item in sizes]
    claims.append(overhead_block(record["overhead"]))
    ran = [item["months"] for item in sizes]
    missing = [str(months) for months in PLANNED_MONTHS if months not in ran]
    if missing:
        noun = "inputs have" if len(missing) > 1 else "input has"
        claims.append(f"The {' and '.join(missing)} month {noun} no result.")
    return claims


def check_text(root: Path, name: str, text: str, claims: list[str]) -> list[str]:
    problems = []
    phrases = [*claims, *EXEMPT[name]]
    rest = text
    for phrase in sorted(phrases, key=len, reverse=True):
        found = rest.count(phrase)
        if found != 1:
            problems.append(
                f"{name}: expected once, found {found} times: {clean(phrase, 600)}"
            )
        rest = rest.replace(phrase, " | ")
    folders = [root, root / Path(name).parent]
    rest = ADR_PATH.sub(
        lambda m: " " if any((f / m.group()).is_file() for f in folders) else m.group(),
        rest,
    )
    for line in rest.split("\n"):
        for match in NUMBER.finditer(line):
            problems.append(
                f"{name}: unchecked number {clean(match.group())} in: "
                f"{clean(line.strip(), 160)}"
            )
    return problems


Claims = tuple[dict[str, list[str]], list[str], list[str]]


def all_claims(root: Path, git: Git | None = None) -> Claims:
    record = load_record(root / RECORD)
    months = [item["months"] for item in record["sizes"]]
    data = {m: synthetic_numbers(record["seed"], m) for m in months}
    first = synthetic_numbers(SEED, MONTHS)
    changed = merge_changed_since(record["commit"], git)
    claims = {
        README: readme_claims(root, record, first, changed),
        LIMITS: limits_claims(root),
        BENCH: benchmark_claims(record, data, changed),
    }
    notes = git_note(record["commit"], changed)
    return claims, record_problems(record, data), notes


def check(root: Path, git: Git | None = None) -> tuple[int, list[str], list[str]]:
    claims, problems, notes = all_claims(root, git)
    for name, found in claims.items():
        text = (root / name).read_text(encoding="utf-8")
        problems += check_text(root, name, text, found)
    return sum(len(found) for found in claims.values()), problems, notes


def main(argv: list[str], root: Path = ROOT, git: Git | None = None) -> int:
    parser = CleanParser(
        description="Rebuild the numbers of README, limits and benchmark pages"
    )
    parser.add_argument("--check", action="store_true", help="compare with the pages")
    args = parser.parse_args(argv)
    try:
        if not args.check:
            claims, _, notes = all_claims(root, git)
            blocks = [f"== {n}\n" + "\n\n".join(c) for n, c in claims.items()]
            show([*blocks, *notes, TIMING_NOTE])
            return 0
        total, problems, notes = check(root, git)
    except (RecordError, OSError, UnicodeDecodeError) as error:
        print(f"error: {clean(error, 400)}", file=sys.stderr)
        return 1
    if problems:
        shown = [f"mismatch: {line}" for line in problems[:MAX_PROBLEMS]]
        if len(problems) > MAX_PROBLEMS:
            shown.append(f"and {len(problems) - MAX_PROBLEMS} more")
        show([*shown, *notes, TIMING_NOTE])
        return 1
    pages = f"{README}, {LIMITS} and {BENCH}"
    show([f"ok: {total} statements match {pages}", *notes, TIMING_NOTE])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
