import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import reproduce_readme as rr
from hypothesis import given, settings
from hypothesis import strategies as st
from synthbiz.generate import Params, generate
from synthbiz.io import write_dataset

from ledgerfabric.batches import split_batches

ROOT = Path(__file__).resolve().parent.parent
PAGES = [rr.README, rr.LIMITS, rr.BENCH]

HAND = {
    "journal_lines": [
        "line_id,posting_date,period,account_id,debit_cents,credit_cents,memo",
        "L1,2025-01-05,2025-01,100,500,0,a",
        "L2,2025-01-05,2025-01,200,0,500,b",
        "L3,2025-02-01,2025-02,100,300,0,c",
        "L4,2025-02-01,2025-02,200,0,200,d",
    ],
    "ar_invoices": [
        "invoice_id,invoice_date,amount_cents",
        "A1,2025-01-02,100",
        "A2,2025-01-02,100",
        "A3,2025-01-02,100",
        "A4,2025-01-02,100",
    ],
    "ar_receipts": [
        "receipt_id,receipt_date,invoice_id,amount_cents",
        "R1,2025-01-09,A1,100",
        "R2,2025-01-09,A2,40",
        "R3,2025-01-09,A2,40",
        "R4,2025-01-09,A3,150",
        "R5,2025-03-01,Z9,5",
    ],
    "ap_invoices": [
        "invoice_id,invoice_date,amount_cents",
        "B1,2025-01-03,100",
        "B1,2025-01-03,100",
    ],
    "ap_payments": [
        "payment_id,payment_date,invoice_id,amount_cents",
        "P1,2025-01-10,B1,100",
    ],
}


def test_data_numbers_on_hand_made_files(tmp_path: Path) -> None:
    for name, lines in HAND.items():
        (tmp_path / f"{name}.csv").write_text("\n".join(lines) + "\n", "utf-8")
    assert rr.data_numbers(tmp_path, 1) == rr.DataNumbers(
        months=3,
        csv_rows=16,
        replays=4,
        amendments=2,
        bronze_rows=22,
        silver_rows=15,
        trial_rows=4,
        ar_open=2,
        ap_open=0,
        debits=800,
        credits=700,
        periods=2,
        balanced=1,
    )


def test_the_planted_counts_come_from_the_answer_key(tmp_path: Path) -> None:
    for name, lines in HAND.items():
        kept = lines[:2] if name == "ar_invoices" else lines[:1]
        if name == "ap_payments":
            kept = [lines[0], "P1,2025-02-10,B1,100"]
        (tmp_path / f"{name}.csv").write_text("\n".join(kept) + "\n", "utf-8")
    data = rr.data_numbers(tmp_path, 1)
    assert (data.months, data.csv_rows) == (2, 2)
    assert (data.replays, data.amendments, data.bronze_rows) == (1, 0, 3)


def test_the_planted_counts_of_the_synthetic_data(tmp_path: Path) -> None:
    write_dataset(generate(Params(seed=42, months=12)), tmp_path)
    batches, _ = split_batches(tmp_path, 42)
    data = rr.data_numbers(tmp_path, 42)
    assert data.months == len(batches) == 12
    assert (data.replays, data.amendments) == (22, 11)
    held = sum(len(rows) for b in batches for rows in b.rows.values())
    assert data.bronze_rows == held


TIMED = {
    "last_batch_s": 2.0,
    "sequence_s": 10.0,
    "input_rows_per_s": 10,
    "delta_files": 4,
}
WAY = {"last_batch_s": 1.0, "sequence_s": 3.0}
GOOD: dict[str, Any] = {
    "format": "ledgerfabric-bench-1",
    "date": "2000-01-01",
    "machine": "a machine",
    "commit": "abcdef1",
    "seed": 42,
    "runs": 3,
    "other_work": True,
    "sizes": [
        {
            "months": 12,
            "batches": 12,
            "load_end": [1.0, 2.0, 3.0],
            "merge": TIMED,
            "baseline": TIMED,
        }
    ],
    "overhead": {
        "commit": "abcdef1",
        "months": 3,
        "seed": 42,
        "runs": 3,
        "load_start": [1.0, 2.0, 3.0],
        "load_end": [1.0, 2.0, 3.0],
        "pipeline": WAY,
        "direct": WAY,
        "interpreter_ms": 0.5,
    },
}


def changed(path: str, value: object) -> dict[str, Any]:
    record: dict[str, Any] = json.loads(json.dumps(GOOD))
    *parents, last = [int(p) if p.isdigit() else p for p in path.split(".")]
    target: Any = record
    for part in parents:
        target = target[part]
    target[last] = value
    return record


def test_a_good_record_is_read() -> None:
    assert rr.parse_record(GOOD) == GOOD


KEYS = "format, date, machine, commit, seed, runs, other_work, sizes, overhead"
POSITIVE = "must be a number above 0 and at most 1000000000"
SECONDS = "must be a number from 1 to 1000000000"
WHOLE = "must be a whole number from 1 to"


@pytest.mark.parametrize(
    ("path", "value", "message"),
    [
        ("format", "x", "record.format has the wrong form"),
        ("date", "today", "record.date has the wrong form"),
        ("machine", "a\nb", "record.machine has the wrong form"),
        ("machine", 5, "record.machine has the wrong form"),
        ("commit", "xyz", "record.commit has the wrong form"),
        ("seed", True, f"record.seed {WHOLE} 1000000000"),
        ("runs", 0, f"record.runs {WHOLE} 1000000000"),
        ("sizes", [], "record.sizes must be a list"),
        ("sizes", {}, "record.sizes must be a list"),
        ("sizes", GOOD["sizes"] * 2, "sizes must have rising, distinct months"),
        ("sizes.0.months", 121, f"record.sizes.0.months {WHOLE} 120"),
        ("sizes.0.batches", 1.5, f"record.sizes.0.batches {WHOLE} 1000000000"),
        ("sizes.0.load_end", [1.0], "load_end must list three numbers above 0"),
        ("overhead.load_start.1", -1, "load_start must list three numbers above 0"),
        ("overhead.load_end", [], "load_end must list three numbers above 0"),
        ("other_work", 1, "record.other_work must be true or false"),
        ("other_work", "yes", "record.other_work must be true or false"),
        ("sizes.0.merge", None, "record.sizes.0.merge must be an object"),
        ("sizes.0.merge.sequence_s", float("nan"), f"sequence_s {SECONDS}"),
        ("sizes.0.baseline.last_batch_s", float("inf"), f"last_batch_s {SECONDS}"),
        ("sizes.0.merge.input_rows_per_s", 10**400, f"input_rows_per_s {WHOLE}"),
        ("sizes.0.merge.delta_files", "4", f"delta_files {WHOLE}"),
        ("overhead", 1, "record.overhead must be an object"),
        ("overhead.commit", "", "record.overhead.commit has the wrong form"),
        ("overhead.pipeline", {}, "record.overhead.pipeline must be an object"),
        ("overhead.interpreter_ms", 10**400, f"interpreter_ms {POSITIVE}"),
    ],
)
def test_a_wrong_value_is_refused(path: str, value: object, message: str) -> None:
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.parse_record(changed(path, value))


@pytest.mark.parametrize("record", [[], {**GOOD, "extra": 1}])
def test_a_record_with_other_keys_is_refused(record: object) -> None:
    message = f"record must be an object with the keys {KEYS}"
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.parse_record(record)


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        (b"{", "benchmarks/measured.json is not valid JSON"),
        (b"\xff", "benchmarks/measured.json is not valid UTF-8"),
        (b'{"seed": 1, "seed": 2}', "benchmarks/measured.json is not valid JSON"),
        (b"[" * 100_000, "benchmarks/measured.json is not valid JSON"),
        (b" " * 1_000_001, "benchmarks/measured.json is larger than"),
        (b'{"seed": ' + b"9" * 5000 + b"}", "benchmarks/measured.json is not valid"),
    ],
)
def test_a_broken_record_file_is_refused(
    tmp_path: Path, raw: bytes, message: str
) -> None:
    path = tmp_path / "measured.json"
    path.write_bytes(raw)
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.load_record(path)


def test_a_missing_record_file_is_refused(tmp_path: Path) -> None:
    message = "cannot read benchmarks/measured.json"
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.load_record(tmp_path / "measured.json")


values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | st.text(),
    lambda inner: st.lists(inner) | st.dictionaries(st.text(), inner),
    max_leaves=10,
)
PATHS = [
    "format",
    "date",
    "machine",
    "sizes",
    "sizes.0",
    "sizes.0.load_end",
    "other_work",
    "sizes.0.merge",
    "sizes.0.merge.sequence_s",
    "overhead",
    "overhead.pipeline.last_batch_s",
]


@settings(max_examples=200, deadline=None)
@given(st.sampled_from(PATHS), values)
def test_any_value_in_any_place_gives_a_record_or_its_error(
    path: str, value: object
) -> None:
    try:
        rr.parse_record(changed(path, value))
    except rr.RecordError:
        pass


def numbers(months: int, bronze: int) -> rr.DataNumbers:
    return rr.DataNumbers(months, 1, 1, 1, bronze, 1, 1, 1, 1, 1, 1, 1, 1)


def test_a_record_that_fits_the_data_has_no_problem() -> None:
    record = rr.parse_record(GOOD)
    assert rr.record_problems(record, {12: numbers(12, 100)}) == []


@pytest.mark.parametrize(
    ("record", "data", "message"),
    [
        (GOOD, numbers(11, 100), "batches is 12, the data has 11"),
        (GOOD, numbers(12, 200), "merge input_rows_per_s is 10, 200 rows in 10.00 s"),
        (
            changed("sizes.0.baseline.last_batch_s", 11.0),
            numbers(12, 100),
            "baseline last batch is above the sequence",
        ),
        (
            changed("overhead.direct.last_batch_s", 4.0),
            numbers(12, 100),
            "direct last batch is above the sequence",
        ),
    ],
)
def test_a_record_that_does_not_fit_is_reported(
    record: dict[str, Any], data: rr.DataNumbers, message: str
) -> None:
    found = rr.record_problems(rr.parse_record(record), {12: data})
    assert any(message in line for line in found), found


@pytest.mark.parametrize(
    ("rows", "rate", "fits"),
    [
        (100, 10, True),
        (105, 10, True),
        (105, 11, True),
        (106, 10, False),
        (106, 11, True),
        (100, 11, False),
    ],
)
def test_the_rate_may_differ_only_by_rounding(rows: int, rate: int, fits: bool) -> None:
    record = changed("sizes.0.merge.input_rows_per_s", rate)
    record["sizes"][0]["baseline"] = {**TIMED, "input_rows_per_s": round(rows / 10)}
    found = rr.record_problems(rr.parse_record(record), {12: numbers(12, rows)})
    merge = [line for line in found if "merge input_rows_per_s" in line]
    assert (merge == []) is fits


def test_a_last_batch_equal_to_the_sequence_is_accepted() -> None:
    record = rr.parse_record(changed("overhead.direct.last_batch_s", 3.0))
    assert rr.record_problems(record, {12: numbers(12, 100)}) == []


@pytest.mark.parametrize(
    ("path", "value"),
    [
        ("sizes.0.months", 120),
        ("seed", 1_000_000_000),
        ("overhead.interpreter_ms", 1_000_000_000),
        ("machine", "a" * 200),
        ("commit", "a" * 40),
    ],
)
def test_a_value_at_its_limit_is_accepted(path: str, value: object) -> None:
    record = changed(path, value)
    assert rr.parse_record(record) == record


@pytest.mark.parametrize(
    ("path", "value", "message"),
    [
        ("seed", 1_000_000_001, f"record.seed {WHOLE} 1000000000"),
        ("overhead.interpreter_ms", 1_000_000_001, f"interpreter_ms {POSITIVE}"),
        ("machine", "a" * 201, "record.machine has the wrong form"),
        ("commit", "a" * 41, "record.commit has the wrong form"),
        ("commit", "a" * 6, "record.commit has the wrong form"),
    ],
)
def test_a_value_past_its_limit_is_refused(
    path: str, value: object, message: str
) -> None:
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.parse_record(changed(path, value))


SIZE_TIMES = [
    f"sizes.0.{method}.{key}"
    for method in ("merge", "baseline")
    for key in ("last_batch_s", "sequence_s")
]


@pytest.mark.parametrize("path", SIZE_TIMES)
@pytest.mark.parametrize("value", [0.99, 0.001, 0, True, "2"])
def test_a_size_timing_below_one_second_is_refused(path: str, value: object) -> None:
    message = f"record.{path} {SECONDS}"
    with pytest.raises(rr.RecordError, match=re.escape(message)):
        rr.parse_record(changed(path, value))


@pytest.mark.parametrize("path", SIZE_TIMES)
@pytest.mark.parametrize("value", [1, 1.0, 1_000_000_000])
def test_a_size_timing_at_its_limit_is_accepted(path: str, value: object) -> None:
    record = changed(path, value)
    assert rr.parse_record(record) == record


def test_an_overhead_timing_may_be_below_one_second() -> None:
    record = changed("overhead.direct.last_batch_s", 0.5)
    assert rr.parse_record(record) == record


def test_a_far_wrong_rate_is_found_at_the_shortest_sequence() -> None:
    fast = {**TIMED, "last_batch_s": 1.0, "sequence_s": 1.0, "input_rows_per_s": 102}
    record = rr.parse_record(changed("sizes.0.merge", fast))
    found = rr.record_problems(record, {12: numbers(12, 100)})
    assert any("merge input_rows_per_s is 102" in line for line in found), found


def test_the_benchmark_page_states_the_shortest_timing_and_the_cap() -> None:
    sentence = "The check refuses a recorded merge or full reload time below 1 second."
    cap = f"It prints at most {rr.MAX_PROBLEMS} mismatch lines"
    claims = rr.benchmark_claims(rr.parse_record(GOOD), {12: numbers(12, 100)}, True)
    assert sentence in claims
    assert any(cap in claim for claim in claims)
    bench = (ROOT / rr.BENCH).read_text(encoding="utf-8")
    assert bench.count(sentence) == 1
    assert bench.count(cap) == 1


@pytest.mark.parametrize(
    ("runs", "words"),
    [
        (1, "one warm up and 1 timed run, with the direct way first in it"),
        (3, "one warm up and 3 timed runs, the median of the timed runs"),
    ],
)
def test_the_run_words_follow_the_run_count(runs: int, words: str) -> None:
    assert words in rr.runs_text(runs)


@pytest.mark.parametrize(
    ("first", "second", "words"),
    [(2.0, 1.0, "slower than"), (1.0, 2.0, "faster than"), (1.0, 1.0, "equal to")],
)
def test_the_timing_words_follow_the_numbers(
    first: float, second: float, words: str
) -> None:
    assert rr.compare(first, second) == words


@pytest.fixture(scope="module")
def pages() -> dict[str, tuple[str, list[str]]]:
    claims, problems, _ = rr.all_claims(ROOT)
    assert problems == []
    return {
        name: ((ROOT / name).read_text(encoding="utf-8"), claims[name])
        for name in PAGES
    }


def problems_of(name: str, text: str, claims: list[str]) -> list[str]:
    return rr.check_text(ROOT, name, text, claims)


def test_the_committed_pages_pass_the_check(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert rr.main(["--check"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("ok: ")
    assert f"match {rr.README}, {rr.LIMITS} and {rr.BENCH}" in out
    assert "(rates against seconds, last batch not above sequence)" in out


@pytest.mark.parametrize("name", PAGES)
def test_a_change_of_any_digit_is_found(
    name: str, pages: dict[str, tuple[str, list[str]]]
) -> None:
    text, claims = pages[name]
    spots = [i for i, ch in enumerate(text) if ch.isdigit()]
    assert len(spots) >= 20
    for i in spots:
        other = str((int(text[i]) + 1) % 10)
        edited = text[:i] + other + text[i + 1 :]
        assert problems_of(name, edited, claims), text[max(0, i - 40) : i + 20]


def test_a_change_of_any_number_word_is_found(
    pages: dict[str, tuple[str, list[str]]],
) -> None:
    found = 0
    for name, (text, claims) in pages.items():
        for word in [*rr.WORDS, *rr.MORE_WORDS]:
            for match in re.finditer(rf"(?i)\b{word}\b", text):
                found += 1
                other = "twenty" if word == "nineteen" else "nineteen"
                edited = text[: match.start()] + other + text[match.end() :]
                assert problems_of(name, edited, claims), (name, match.start())
    assert found >= 8


@pytest.mark.parametrize(
    "extra",
    [
        "It has 99 users.",
        "It runs 3x as fast.",
        "Version v7 is out.",
        "Half of it works.",
        "A dozen teams.",
        "See docs/adr/9999-missing.md for more.",
        "It is DDL for 7 tables.",
    ],
)
@pytest.mark.parametrize("name", PAGES)
def test_a_new_number_is_found(
    name: str, extra: str, pages: dict[str, tuple[str, list[str]]]
) -> None:
    text, claims = pages[name]
    found = problems_of(name, f"{text}\n{extra}\n", claims)
    assert found
    assert all(line.startswith(f"{name}: ") for line in found)


def test_a_missing_statement_is_named(
    pages: dict[str, tuple[str, list[str]]],
) -> None:
    text, claims = pages[rr.README]
    edited = text.replace("DDL for 7 tables", "DDL for the tables")
    found = problems_of(rr.README, edited, claims)
    assert found == [f"{rr.README}: expected once, found 0 times: DDL for 7 tables"]


NO_RESULT = "no result."


@pytest.mark.parametrize(
    ("months", "sentence"),
    [
        ([12], "The 36 and 120 month inputs have no result."),
        ([12, 36], "The 120 month input has no result."),
        ([12, 36, 120], None),
    ],
)
def test_the_months_not_run_follow_the_record(
    months: list[int], sentence: str | None
) -> None:
    sizes = [{**GOOD["sizes"][0], "months": m} for m in months]
    record = rr.parse_record({**GOOD, "sizes": sizes})
    data = {m: numbers(m, 100) for m in months}
    claims = rr.benchmark_claims(record, data, True)
    found = [c for c in claims if c.endswith(NO_RESULT)]
    assert found == ([sentence] if sentence else [])


@pytest.mark.parametrize(
    ("other_work", "machine", "scope", "limit", "run"),
    [
        (
            True,
            "This was not a quiet machine: other work ran on it during the runs.",
            "and the machine was not quiet.",
            "made on one machine while other work ran on it, so",
            "In the recorded run, made while other work ran on the machine, at",
        ),
        (
            False,
            "The record notes no other work on the machine during the runs.",
            "can differ in another run.",
            "made on one machine, so",
            "In the recorded run, at",
        ),
    ],
)
def test_the_words_about_other_work_follow_the_record(
    other_work: bool, machine: str, scope: str, limit: str, run: str
) -> None:
    record = rr.parse_record(changed("other_work", other_work))
    assert rr.machine_note(record) == machine
    assert scope in rr.scope_note(record)
    assert limit in rr.readme_limit(record)
    assert rr.timing_sentence(record).startswith(run)
    claims = rr.benchmark_claims(record, {12: numbers(12, 100)}, True)
    assert machine in claims
    assert rr.scope_note(record) in claims


def test_the_last_batch_words_name_the_full_reload() -> None:
    slow = {**TIMED, "last_batch_s": 3.0, "sequence_s": 11.0}
    record = rr.parse_record(changed("sizes.0.merge", slow))
    assert rr.timing_sentence(record).endswith(
        "slower than the full reload over the whole sequence and slower than "
        "the full reload on the last batch."
    )


def test_a_cleared_note_makes_the_check_fail(
    copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = copied / rr.RECORD
    record = json.loads(path.read_text(encoding="utf-8"))
    record["other_work"] = False
    path.write_text(json.dumps(record), encoding="utf-8")
    code, out, _ = run_check(copied, capsys)
    assert code == 1
    assert "mismatch: README.md" in out
    assert "mismatch: docs/benchmark.md" in out


@pytest.mark.parametrize(
    "form",
    [
        "hundreds",
        "thousands",
        "billion",
        "tenfold",
        "doubled",
        "third",
        "quarter",
        "dozens",
        "both",
        "couple",
        "\u00bd",
    ],
)
def test_the_forms_named_in_the_limits_are_not_seen(form: str) -> None:
    assert rr.NUMBER.search(f"It is {form} here") is None
    assert form.isascii() is False or form in (ROOT / rr.LIMITS).read_text("utf-8")


@pytest.mark.parametrize("word", [*rr.WORDS, *rr.MORE_WORDS, "7", "v7"])
def test_every_listed_form_is_seen(word: str) -> None:
    assert rr.NUMBER.search(f"It is {word.capitalize()} here")


@pytest.mark.parametrize("word", [*rr.WORDS, *rr.MORE_WORDS])
@pytest.mark.parametrize("form", ["{}_months", "batch_{}", "a_{}_b", "{}2", "2{}"])
def test_a_number_word_next_to_an_underscore_or_digit_is_seen(
    word: str, form: str
) -> None:
    found = rr.NUMBER.findall(f"It is {form.format(word)} here")
    assert word in found


@pytest.mark.parametrize(
    "text",
    ["someone", "often", "ozone_layer", "batch_often", "height", "\u00e9one"],
)
def test_a_number_word_inside_a_longer_word_is_not_seen(text: str) -> None:
    assert rr.NUMBER.search(f"It is {text} here") is None


@pytest.mark.parametrize(
    ("name", "path", "seen"),
    [
        (rr.LIMITS, "adr/0001-item-layout-checker.md", False),
        (rr.LIMITS, "docs/adr/0001-item-layout-checker.md", False),
        (rr.README, "docs/adr/0001-item-layout-checker.md", False),
        (rr.README, "adr/0001-item-layout-checker.md", True),
        (rr.LIMITS, "adr/9999-item-layout-checker.md", True),
    ],
)
def test_a_decision_record_path_is_read_from_the_page_folder(
    name: str, path: str, seen: bool
) -> None:
    found = problems_of(name, f"See {path} here.", [])
    numbers = [line for line in found if "unchecked number" in line]
    assert bool(numbers) is seen, found


def test_every_exempt_phrase_gives_a_reason() -> None:
    assert sorted(rr.EXEMPT) == sorted(PAGES)
    for found in rr.EXEMPT.values():
        assert found
        assert all(reason.strip() for reason in found.values())


@pytest.fixture
def copied(tmp_path: Path) -> Path:
    for folder in ["docs", "workspace"]:
        shutil.copytree(ROOT / folder, tmp_path / folder)
    names = [
        rr.README,
        rr.LIMITS,
        rr.RECORD,
        "tests/conftest.py",
        "tests/test_properties.py",
    ]
    for name in names:
        (tmp_path / name).parent.mkdir(exist_ok=True)
        shutil.copy(ROOT / name, tmp_path / name)
    return tmp_path


def run_check(root: Path, capsys: pytest.CaptureFixture[str]) -> tuple[int, str, str]:
    code = rr.main(["--check"], root)
    found = capsys.readouterr()
    return code, found.out, found.err


def test_a_new_table_file_makes_the_check_fail(
    copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run_check(copied, capsys)[0] == 0
    tables = next(copied.glob("workspace/*.Warehouse/dw/Tables"))
    (tables / "extra.sql").write_text("x", encoding="utf-8")
    code, out, _ = run_check(copied, capsys)
    assert code == 1
    assert "mismatch: README.md: expected once, found 0 times: DDL for 8 tables" in out


def test_a_changed_timing_makes_the_check_fail(
    copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = copied / rr.RECORD
    record = json.loads(path.read_text(encoding="utf-8"))
    record["sizes"][0]["merge"]["delta_files"] += 1
    path.write_text(json.dumps(record), encoding="utf-8")
    code, out, _ = run_check(copied, capsys)
    assert code == 1
    assert "mismatch: docs/benchmark.md: expected once, found 0 times" in out
    assert "mismatch: README.md" not in out


def leaves(value: Any, where: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    if isinstance(value, dict):
        return [p for k, v in value.items() for p in leaves(v, (*where, k))]
    if isinstance(value, list):
        return [p for i, v in enumerate(value) for p in leaves(v, (*where, i))]
    return [where]


def other_value(value: Any) -> Any:
    if isinstance(value, bool):
        return not value
    if isinstance(value, str):
        return value[:-1] + ("1" if value[-1] != "1" else "2")
    return value + 1


def test_a_change_of_any_recorded_value_makes_the_check_fail(copied: Path) -> None:
    path = copied / rr.RECORD
    text = path.read_text(encoding="utf-8")
    found = leaves(json.loads(text))
    assert len(found) >= 30
    for where in found:
        record = json.loads(text)
        target = record
        for part in where[:-1]:
            target = target[part]
        target[where[-1]] = other_value(target[where[-1]])
        path.write_text(json.dumps(record), encoding="utf-8")
        try:
            _, problems, _ = rr.check(copied)
        except rr.RecordError:
            continue
        assert problems, where


def test_a_long_list_of_mismatches_is_cut_with_a_count(
    copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = copied / rr.README
    path.write_text("1 " * 100, encoding="utf-8")
    code, out, _ = run_check(copied, capsys)
    assert code == 1
    assert out.count("mismatch: ") == rr.MAX_PROBLEMS
    assert re.search(r"^and \d+ more$", out, re.MULTILINE)


@pytest.mark.parametrize("name", [rr.README, rr.LIMITS, rr.RECORD, "tests/conftest.py"])
def test_a_missing_input_is_one_error_line(
    name: str, copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (copied / name).unlink()
    code, out, err = run_check(copied, capsys)
    assert code == 1
    assert err.startswith("error: ")
    assert len(err.splitlines()) == 1


def test_a_missing_fixture_line_is_named(
    copied: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (copied / "tests" / "test_properties.py").write_text("", encoding="utf-8")
    code, _, err = run_check(copied, capsys)
    assert code == 1
    assert "tests/test_properties.py has no line like" in err


def test_without_check_the_numbers_are_printed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert rr.main([]) == 0
    out = capsys.readouterr().out
    assert "== README.md" in out
    assert "== docs/limits.md" in out
    assert "== docs/benchmark.md" in out
    assert "| bronze rows | " in out
    assert rr.TIMING_NOTE in out


def test_make_all_runs_the_number_check() -> None:
    make = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "\nall: lint types dashes numbers test\n" in make
    assert "python scripts/reproduce_readme.py --check\n" in make


def fake_git(ancestor: tuple[int, str] | None, later: tuple[int, str] | None) -> rr.Git:
    def call(args: list[str]) -> rr.GitResult:
        if args[0] == "rev-parse":
            return (0, "false\n")
        if args[0] == "merge-base":
            assert args == ["merge-base", "--is-ancestor", "abc1234", rr.HASH_CHANGE]
            return ancestor
        assert args == ["log", "--oneline", "abc1234..HEAD", "--", rr.LAKEHOUSE]
        return later

    return call


@pytest.mark.parametrize(
    ("ancestor", "later", "changed"),
    [
        ((0, ""), (0, "351a62b Make the row hash unambiguous\n"), True),
        ((1, ""), (0, "351a62b Make the row hash unambiguous\n"), False),
        ((0, ""), (0, ""), False),
        ((0, ""), (0, "  \n"), False),
        ((128, ""), (0, "x\n"), None),
        ((0, ""), (128, ""), None),
        (None, (0, "x\n"), None),
        ((0, ""), None, None),
    ],
)
def test_the_merge_change_is_read_from_git(
    ancestor: tuple[int, str] | None,
    later: tuple[int, str] | None,
    changed: bool | None,
) -> None:
    assert rr.merge_changed_since("abc1234", fake_git(ancestor, later)) is changed


def test_the_record_note_follows_the_merge_change() -> None:
    record = {"commit": "abc1234"}
    short = "These times come from the code of commit abc1234."
    assert rr.record_note(record, False) == short
    long = rr.record_note(record, True)
    assert long.startswith("These times come from the code of commit abc1234, before")
    assert "`git log --oneline abc1234..HEAD -- src/ledgerfabric/lakehouse.py`" in long
    assert rr.record_note(record, None) == long
    assert rr.git_note("abc1234", True) == []
    assert rr.git_note("abc1234", False) == []
    assert rr.git_note("abc1234", None) == [
        "not checked: git cannot tell if commit abc1234 comes before the row hash "
        "change, so the pages must keep the note that these times predate it"
    ]


def test_without_git_the_check_says_what_it_did_not_compare(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert rr.main(["--check"], ROOT, lambda args: None) == 0
    out = capsys.readouterr().out
    assert "not checked: git cannot tell if commit 794db32" in out


def test_a_record_after_the_change_needs_the_short_note(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert rr.main(["--check"], ROOT, fake_after) == 1
    out = capsys.readouterr().out
    short = "These times come from the code of commit 794db32."
    assert f"mismatch: README.md: expected once, found 0 times: {short}" in out
    assert f"mismatch: docs/benchmark.md: expected once, found 0 times: {short}" in out


def fake_after(args: list[str]) -> rr.GitResult:
    if args[0] == "rev-parse":
        return (0, "false\n")
    return (1, "") if args[0] == "merge-base" else (0, "")


def fake_shallow(answer: rr.GitResult) -> rr.Git:
    def call(args: list[str]) -> rr.GitResult:
        if args[0] == "rev-parse":
            assert args == ["rev-parse", "--is-shallow-repository"]
            return answer
        return (1, "") if args[0] == "merge-base" else (0, "")

    return call


@pytest.mark.parametrize(
    "answer", [(0, "true\n"), (0, ""), (0, "maybe\n"), (128, "false\n"), None]
)
def test_a_cut_or_unknown_history_gives_no_answer(answer: rr.GitResult) -> None:
    assert rr.merge_changed_since("abc1234", fake_shallow(answer)) is None


@pytest.mark.parametrize("git", [fake_shallow((0, "true\n")), lambda args: None])
def test_the_committed_pages_pass_without_full_history(
    git: rr.Git, capsys: pytest.CaptureFixture[str]
) -> None:
    assert rr.main(["--check"], ROOT, git) == 0
    out = capsys.readouterr().out
    assert "mismatch" not in out
    assert "not checked: git cannot tell if commit 794db32" in out


def test_the_real_history_puts_the_record_before_the_change() -> None:
    shallow = rr.run_git(["rev-parse", "--is-shallow-repository"])
    assert shallow is not None and shallow[0] == 0
    found = rr.merge_changed_since("794db32")
    if shallow[1].strip() == "true":
        assert found is None
    else:
        assert found is True
        assert rr.git_note("794db32", found) == []


def test_run_git_gives_none_when_git_cannot_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise FileNotFoundError("git")

    monkeypatch.setattr(subprocess, "run", broken)
    assert rr.run_git(["status"]) is None


@pytest.mark.parametrize(
    "path",
    [
        "xdocs/adr/0001-item-layout-checker.md",
        "other/docs/adr/0001-item-layout-checker.md",
        "../adr/0001-item-layout-checker.md",
        "madr/0001-item-layout-checker.md",
    ],
)
def test_a_decision_record_path_needs_a_clean_left_edge(path: str) -> None:
    found = problems_of(rr.LIMITS, f"See {path} here.", [])
    assert [line for line in found if "unchecked number" in line], path
