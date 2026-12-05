import csv
import json
import re
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from ledgerfabric.batches import (
    AMEND_SUFFIX,
    KEYS,
    TABLE_DATES,
    BatchError,
    pick_batch,
    split_batches,
    write_answer_key,
    write_batch_files,
)
from ledgerfabric.lakehouse import load_spec
from ledgerfabric.pipeline import clean

ROOT = Path(__file__).resolve().parent.parent

HEADERS = {
    "journal_lines": "line_id,posting_date,memo",
    "ar_invoices": "invoice_id,invoice_date",
    "ar_receipts": "receipt_id,receipt_date",
    "ap_invoices": "invoice_id,invoice_date",
    "ap_payments": "payment_id,payment_date",
}


def tiny_source(folder: Path) -> Path:
    body = {
        "journal_lines": [
            "L1,2025-01-05,rent",
            "L2,2025-01-09,fee",
            "L3,2025-02-02,pay",
        ],
        "ar_invoices": ["A1,2025-01-10", "A2,2025-03-01"],
        "ar_receipts": [],
        "ap_invoices": ["P1,2025-02-11"],
        "ap_payments": ["Q1,2025-03-04"],
    }
    for table, header in HEADERS.items():
        text = "\n".join([header, *body[table]]) + "\n"
        (folder / f"{table}.csv").write_text(text, encoding="utf-8")
    return folder


def test_split_by_month(tmp_path: Path):
    batches, _ = split_batches(tiny_source(tmp_path), seed=1, replays=0, amends=0)
    assert [b.batch_id for b in batches] == [
        "batch_001_2025-01",
        "batch_002_2025-02",
        "batch_003_2025-03",
    ]
    sizes = [{t: len(r) for t, r in b.rows.items()} for b in batches]
    assert sizes[0] == {
        "journal_lines": 2,
        "ar_invoices": 1,
        "ar_receipts": 0,
        "ap_invoices": 0,
        "ap_payments": 0,
    }
    assert sizes[1]["journal_lines"] == 1 and sizes[1]["ap_invoices"] == 1
    assert sizes[2]["ar_invoices"] == 1 and sizes[2]["ap_payments"] == 1


def test_planted_rows_in_tiny_source(tmp_path: Path):
    batches, answer = split_batches(tiny_source(tmp_path), seed=1, replays=1, amends=1)
    assert len(answer["amendments"]) == 2
    assert len(answer["replays"]) == 2
    amended = {a["key"] for a in answer["amendments"]}
    assert amended <= {"L1", "L2", "L3"}
    for plant in answer["amendments"]:
        later = batches[plant["batch"] - 1].rows["journal_lines"]
        row = next(
            r
            for r in later
            if r["line_id"] == plant["key"] and r["memo"].endswith(AMEND_SUFFIX)
        )
        assert row["memo"] == plant["old"] + AMEND_SUFFIX
        assert plant["original_batch"] < plant["batch"]
    for plant in answer["replays"]:
        assert plant["key"] not in amended or plant["table"] != "journal_lines"
        assert plant["original_batch"] < plant["batch"]


def test_seed_is_deterministic(source_dir: Path):
    first = split_batches(source_dir, seed=42)
    second = split_batches(source_dir, seed=42)
    other = split_batches(source_dir, seed=43)
    assert first[1] == second[1]
    assert first[1] != other[1]
    assert len(first[1]["replays"]) > 0 and len(first[1]["amendments"]) > 0


def test_replays_repeat_the_original_row(source_dir: Path):
    batches, answer = split_batches(source_dir, seed=42)
    for plant in answer["replays"]:
        table, key = plant["table"], plant["key"]
        early = batches[plant["original_batch"] - 1].rows[table]
        late = batches[plant["batch"] - 1].rows[table]
        original = next(r for r in early if r[KEYS[table]] == key)
        assert original in late


def test_files_and_answer_key(source_dir: Path, tmp_path: Path):
    batches, answer = split_batches(source_dir, seed=42)
    write_batch_files(batches[0], tmp_path)
    for table in TABLE_DATES:
        path = tmp_path / batches[0].batch_id / f"{table}.csv"
        with path.open(encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f))
        assert rows == batches[0].rows[table]
    write_answer_key(answer, tmp_path / "key.json")
    assert json.loads((tmp_path / "key.json").read_text(encoding="utf-8")) == answer


def test_keys_match_spec():
    specs = load_spec(ROOT / "config" / "tables.json")
    assert {n: s.key for n, s in specs.items()} == KEYS


def write_tables(folder: Path, override: dict[str, str]) -> None:
    for table, header in HEADERS.items():
        text = override.get(table, header + "\n")
        (folder / f"{table}.csv").write_text(text, encoding="utf-8")


def test_empty_source_gives_no_batches(tmp_path: Path):
    write_tables(tmp_path, {})
    assert split_batches(tmp_path, seed=1) == (
        [],
        {"seed": 1, "replays": [], "amendments": []},
    )


@pytest.mark.parametrize(
    "table, text, message",
    [
        (
            "ar_invoices",
            "invoice_id\nA1\n",
            "ar_invoices.csv has no column invoice_date",
        ),
        (
            "ar_invoices",
            "invoice_date\n2025-01-01\n",
            "ar_invoices.csv has no column invoice_id",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1\n",
            "ar_invoices.csv line 2 has fewer fields than the header",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1,\n",
            "ar_invoices.csv line 2 is missing a value",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\n,2025-01-01\n",
            "ar_invoices.csv line 2 is missing a value",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1,../../x\n",
            "ar_invoices.csv line 2 has an invalid date",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1,2025\n",
            "ar_invoices.csv line 2 has an invalid date",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1,2025-13-99\n",
            "ar_invoices.csv line 2 has an invalid date",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date\nA1,2025-01-01\nA2,2025-01-02,extra\n",
            "ar_invoices.csv line 3 has more fields than the header",
        ),
        (
            "journal_lines",
            "line_id,posting_date\nL1,2025-01-01\n",
            "journal_lines.csv has no column memo",
        ),
        ("ar_invoices", "", "ar_invoices.csv has no column invoice_id"),
        (
            "ar_invoices",
            'invoice_id,invoice_date\n"A1"x,2025-01-01\n',
            "ar_invoices.csv is not valid csv: ',' expected after '\"'",
        ),
        (
            "ar_invoices",
            'invoice_id,invoice_date\nA1,"2025-01-01\n',
            "ar_invoices.csv is not valid csv: unexpected end of data",
        ),
        (
            "ar_invoices",
            "invoice_id,invoice_date,invoice_date\nA1,x,2025-01-01\n",
            "ar_invoices.csv names a column twice",
        ),
    ],
)
def test_bad_csv_shapes(tmp_path: Path, table: str, text: str, message: str):
    write_tables(tmp_path, {table: text})
    with pytest.raises(BatchError, match=re.escape(message)):
        split_batches(tmp_path, seed=1)


def test_missing_file(tmp_path: Path):
    write_tables(tmp_path, {})
    (tmp_path / "ap_payments.csv").unlink()
    with pytest.raises(
        BatchError,
        match=re.escape("cannot read ap_payments.csv: No such file or directory"),
    ):
        split_batches(tmp_path, seed=1)


def test_non_utf8_file(tmp_path: Path):
    write_tables(tmp_path, {})
    (tmp_path / "ap_payments.csv").write_bytes(b"\xff\xfe")
    with pytest.raises(
        BatchError,
        match=re.escape(
            "ap_payments.csv is not valid UTF-8: 'utf-8' codec can't decode "
            "byte 0xff in position 0: invalid start byte"
        ),
    ):
        split_batches(tmp_path, seed=1)


def test_csv_error(tmp_path: Path):
    big = "x" * 200000
    write_tables(
        tmp_path, {"ap_payments": f"payment_id,payment_date\n{big},2025-01-01\n"}
    )
    message = "ap_payments.csv is not valid csv: field larger than field limit (131072)"
    with pytest.raises(BatchError, match=re.escape(message)):
        split_batches(tmp_path, seed=1)


@settings(
    max_examples=40,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(text=st.text(alphabet='ab,\n"2025-01 \x00', max_size=60))
def test_property_loader_never_crashes(tmp_path: Path, text: str):
    write_tables(tmp_path, {"ap_payments": text})
    try:
        batches, _ = split_batches(tmp_path, seed=1)
    except BatchError:
        return
    assert all(b.batch_id.startswith("batch_") for b in batches)


BAD_ID = " is not batch_<1 to 7 digits> with an optional _YYYY-MM, or batch_<YYYYMMDD>"
BAD_TIME = " is not YYYY-MM-DDTHH:MM with seconds optional and Z or an offset"


@pytest.mark.parametrize(
    ("batch_id", "expected"),
    [
        ("batch_001_2025-01", ("batch_001_2025-01", 1)),
        ("batch_7", ("batch_7", 7)),
        ("batch_9999999", ("batch_9999999", 9999999)),
        ("batch_001_2025-12", ("batch_001_2025-12", 1)),
        ("batch_20270102", ("batch_20270102", 20270102)),
        ("batch_10000101", ("batch_10000101", 10000101)),
    ],
)
def test_pick_batch_takes_a_given_batch_id(
    batch_id: str, expected: tuple[str, int]
) -> None:
    assert pick_batch(batch_id, "2027-03-04T06:00:00Z") == expected
    assert pick_batch(batch_id) == expected


@pytest.mark.parametrize(
    ("batch_id", "shown"),
    [
        ("batch_1234567890", "batch_1234567890"),
        ("batch_123456789", "batch_123456789"),
        ("batch_020270102", "batch_020270102"),
        ("batch_001_2025-13", "batch_001_2025-13"),
        ("batch_001_2025-00", "batch_001_2025-00"),
        ("batch_20271301", "batch_20271301"),
        ("batch_09990601", "batch_09990601"),
        ("batch_00000005", "batch_00000005"),
        ("batch_20270102_2027-01", "batch_20270102_2027-01"),
        ("batch_", "batch_"),
        ("batch_001_2025-1", "batch_001_2025-1"),
        ("batch_001_2025-01_x", "batch_001_2025-01_x"),
        ("batch_001\n", "batch_001\\x0a"),
        ("batch_\u0661", "batch_\u0661"),
        ("../batch_001", "../batch_001"),
        ("batch_001'; DROP", "batch_001'; DROP"),
        ("Batch_001", "Batch_001"),
        ("b" * 100, "b" * 80 + "..."),
    ],
)
def test_pick_batch_refuses_other_batch_ids(batch_id: str, shown: str) -> None:
    with pytest.raises(BatchError, match=re.escape(f"batch_id {shown}{BAD_ID}")):
        pick_batch(batch_id, "2027-03-04T06:00:00Z")


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        ("2027-01-02T06:00:00Z", ("batch_20270102", 20270102)),
        ("2027-01-02T06:00Z", ("batch_20270102", 20270102)),
        ("2027-12-31T23:59:59.9999999Z", ("batch_20271231", 20271231)),
        ("2028-02-29T00:00:00+05:00", ("batch_20280228", 20280228)),
        ("2027-01-02T22:00:00-05:00", ("batch_20270103", 20270103)),
        ("2027-01-02T23:59:59-00:01", ("batch_20270103", 20270103)),
        ("2027-01-02T23:00:00+23:59", ("batch_20270101", 20270101)),
        ("2027-01-02T23:00:00-23:59", ("batch_20270103", 20270103)),
        ("1000-01-01T00:00:00Z", ("batch_10000101", 10000101)),
    ],
)
def test_pick_batch_takes_the_utc_day_of_the_trigger_time(
    trigger: str, expected: tuple[str, int]
) -> None:
    assert pick_batch("", trigger) == expected


@pytest.mark.parametrize(
    "trigger",
    [
        "",
        "2027-01-02",
        "2027-01-02T06:00:00",
        "2027-01-02 06:00:00Z",
        "2027-02-30T00:00:00Z",
        "2027-01-02T24:00:00Z",
        "2027-01-02T06:00:00+24:00",
        "2027-01-02T06:00:00+00:60",
        "2027-01-02T06:00:00-05:99",
        "2027-01-02T23:30:00+23:60",
        "2027-01-02T06:00:00-23:60",
        "2027-01-02T06:00:00.1234567890Z",
        "2027-1-02T06:00Z",
        "2027-01-02T06:00:00Z\n",
        "\u0662027-01-02T06:00:00Z",
        "0001-01-01T00:00:00+01:00",
        "9999-12-31T23:00:00-05:00",
        "2027-01-02T06:00:00Z" + " " * 61,
        "x" * 200,
    ],
)
def test_pick_batch_refuses_a_trigger_time_in_another_form(trigger: str) -> None:
    shown = clean(trigger, 80)
    message = f"no batch_id and the trigger time {shown}{BAD_TIME}"
    with pytest.raises(BatchError, match=re.escape(message)):
        pick_batch("", trigger)


def test_pick_batch_refuses_a_trigger_before_the_year_1000() -> None:
    message = "the trigger time 0999-06-01T12:00:00Z is before the year 1000"
    with pytest.raises(BatchError, match=re.escape(message)):
        pick_batch("", "0999-06-01T12:00:00Z")


def test_hand_named_sequences_stay_below_every_dated_one() -> None:
    hand = pick_batch("batch_9999999")[1]
    dated = pick_batch("", "1000-01-01T00:00:00Z")[1]
    assert hand < 10_000_000 <= dated


@given(st.text(max_size=40), st.text(max_size=40))
def test_pick_batch_returns_a_valid_id_or_refuses(batch_id: str, trigger: str) -> None:
    try:
        found, sequence = pick_batch(batch_id, trigger)
    except BatchError:
        return
    assert re.fullmatch(r"batch_([0-9]{1,7}(_[0-9]{4}-[0-9]{2})?|[0-9]{8})", found)
    if "-" in found:
        assert 1 <= int(found[-2:]) <= 12
    assert found == batch_id or not batch_id
    assert sequence == int(found.split("_")[1])
