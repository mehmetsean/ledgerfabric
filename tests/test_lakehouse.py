import hashlib
import json
import re
from datetime import date
from pathlib import Path

import pytest
from baseline import full_reload
from delta.tables import DeltaTable
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession

from flow_tools import SPECS, row_digest
from ledgerfabric.lakehouse import (
    ROW_HASH,
    BadValueError,
    Drift,
    MergeCounts,
    SchemaDriftError,
    SpecError,
    TableSpec,
    add_hash,
    build_gold,
    cast_strings,
    check_schema,
    diff_schema,
    load_spec,
    merge_silver,
    rows_to_frame,
)

SPEC = TableSpec("id", {"id": "string", "v": "bigint"})


def batch(spark: SparkSession, rows: list[tuple[str, str]]):
    return rows_to_frame(spark, [{"id": i, "v": v} for i, v in rows], ["id", "v"])


def merge(spark: SparkSession, tables: str, rows: list[tuple[str, str]], seq: int):
    return merge_silver(spark, tables, "t", SPEC, batch(spark, rows), seq)


def silver(spark: SparkSession, tables: str) -> dict[str, tuple[int, int]]:
    frame = spark.read.format("delta").load(f"{tables}/silver_t")
    return {r["id"]: (r["v"], r["_batch_seq"]) for r in frame.collect()}


def test_merge_counts_by_hand(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    first = merge(spark, tables, [("a", "1"), ("b", "2"), ("c", "3")], 1)
    assert first == MergeCounts(3, 3, 0, 0)
    second = merge(spark, tables, [("b", "2"), ("c", "30"), ("d", "4")], 2)
    assert second == MergeCounts(3, 1, 2, 0)
    assert silver(spark, tables) == {
        "a": (1, 1),
        "b": (2, 2),
        "c": (30, 2),
        "d": (4, 2),
    }
    old = merge(spark, tables, [("a", "100"), ("d", "40")], 1)
    assert old == MergeCounts(2, 0, 0, 2)
    newer = merge(spark, tables, [("a", "100")], 2)
    assert newer == MergeCounts(1, 0, 1, 0)
    assert silver(spark, tables)["a"] == (100, 2)
    same = merge(spark, tables, [("b", "2")], 9)
    assert same == MergeCounts(1, 0, 1, 0)
    assert silver(spark, tables)["b"] == (2, 9)
    replay = merge(spark, tables, [("b", "2")], 9)
    assert replay == MergeCounts(1, 0, 0, 1)


def test_merge_one_row_per_key_inside_a_batch(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    counts = merge(spark, tables, [("e", "5"), ("e", "5"), ("f", "6")], 1)
    assert counts == MergeCounts(2, 2, 0, 0)
    assert len(silver(spark, tables)) == 2


def test_empty_batches(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    assert merge(spark, tables, [], 1) == MergeCounts(0, 0, 0, 0)
    assert merge(spark, tables, [("a", "1")], 2) == MergeCounts(1, 1, 0, 0)
    assert merge(spark, tables, [], 3) == MergeCounts(0, 0, 0, 0)
    assert silver(spark, tables) == {"a": (1, 2)}


@pytest.mark.parametrize("amount", ["12.5", "12.5x"])
def test_merge_rejects_a_malformed_amount(
    spark: SparkSession, tmp_path: Path, amount: str
):
    tables = tmp_path / "Tables"
    with pytest.raises(PySparkException, match=re.escape("CAST_INVALID_INPUT")):
        merge(spark, str(tables), [("a", amount)], 1)
    assert not tables.exists()


def test_an_empty_field_replaces_a_good_value_with_null(
    spark: SparkSession, tmp_path: Path
):
    spec = TableSpec("id", {"id": "string", "n": "bigint"})
    for sequence, row in ((1, {"id": "a", "n": "5"}), (2, {"id": "a"})):
        frame = rows_to_frame(spark, [row], ["id", "n"])
        merge_silver(spark, str(tmp_path), "t", spec, frame, sequence)
    stored = spark.read.format("delta").load(f"{tmp_path}/silver_t").collect()
    assert [(r["id"], r["n"]) for r in stored] == [("a", None)]


def test_a_partial_date_is_read_as_the_first_day(spark: SparkSession):
    spec = TableSpec("id", {"id": "string", "d": "date"})
    rows = [
        {"id": "a", "d": "2025"},
        {"id": "b", "d": "2025-03"},
        {"id": "c", "d": "2025-01-01Tjunk"},
        {"id": "d", "d": "2025-01-01 junk"},
    ]
    typed = cast_strings(rows_to_frame(spark, rows, ["id", "d"]), spec)
    found = sorted((r["id"], r["d"]) for r in typed.collect())
    assert found == [
        ("a", date(2025, 1, 1)),
        ("b", date(2025, 3, 1)),
        ("c", date(2025, 1, 1)),
        ("d", date(2025, 1, 1)),
    ]


DATED = TableSpec("id", {"id": "string", "d": "date"})


def files(root: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize(
    "day",
    [
        "2025",
        "2025-03",
        "2025-01-01Tjunk",
        "2025-01-01 junk",
        "2025-01-01\n",
        "2025-1-01",
    ],
)
def test_merge_refuses_a_date_in_another_form(
    spark: SparkSession, tmp_path: Path, day: str
):
    good = rows_to_frame(spark, [{"id": "a", "d": "2025-01-31"}], ["id", "d"])
    merge_silver(spark, str(tmp_path), "t", DATED, good, 1)
    before = files(tmp_path)
    frame = rows_to_frame(
        spark, [{"id": "a", "d": "2025-01-31"}, {"id": "b", "d": day}], ["id", "d"]
    )
    message = "t: 1 rows: the date d is not in the form YYYY-MM-DD"
    with pytest.raises(BadValueError, match=f"^{re.escape(message)}$"):
        merge_silver(spark, str(tmp_path), "t", DATED, frame, 2)
    assert files(tmp_path) == before


def raw(spark: SparkSession, rows: list[tuple[str | None, str]]) -> DataFrame:
    return spark.createDataFrame(rows, "id string, v string")


@pytest.mark.parametrize("key", [None, "", "  ", " b", "b\t", "\u00a0b", "b\n"])
def test_merge_refuses_a_null_or_blank_key_and_a_replay_changes_nothing(
    spark: SparkSession, tmp_path: Path, key: str | None
):
    tables = tmp_path / "Tables"
    message = "t: 1 rows: the key id is empty or has white space at an end"
    with pytest.raises(BadValueError, match=f"^{re.escape(message)}$"):
        merge_silver(spark, str(tables), "t", SPEC, raw(spark, [(key, "1")]), 1)
    assert not tables.exists()
    merge(spark, str(tables), [("a", "1")], 1)
    before = files(tables)
    for sequence in (2, 2):
        rows = [("a", "1"), (key, "5")]
        with pytest.raises(BadValueError, match=f"^{re.escape(message)}$"):
            merge_silver(spark, str(tables), "t", SPEC, raw(spark, rows), sequence)
        assert files(tables) == before
    assert silver(spark, str(tables)) == {"a": (1, 1)}


def test_the_full_reload_refuses_a_blank_key_before_it_writes(
    spark: SparkSession, tmp_path: Path
):
    tables = tmp_path / "Tables"
    rows = [("a", "1", 1), (" ", "2", 1)]
    bronze = spark.createDataFrame(rows, "id string, v string, _batch_seq int")
    bronze.write.format("delta").save(str(tables / "bronze_t"))
    before = files(tables)
    message = "t: 1 rows: the key id is empty or has white space at an end"
    with pytest.raises(BadValueError, match=f"^{re.escape(message)}$"):
        full_reload(spark, str(tables), {"t": SPEC}, 9)
    assert files(tables) == before


def test_the_full_reload_checks_every_table_before_the_first_write(
    spark: SparkSession, tmp_path: Path
):
    tables = tmp_path / "Tables"
    columns = "id string, d string, _batch_seq int"
    for name, day in [("a", "2025-01-31"), ("b", "2025-01-01T")]:
        bronze = spark.createDataFrame([("k", day, 1)], columns)
        bronze.write.format("delta").save(str(tables / f"bronze_{name}"))
    before = files(tables)
    message = "b: 1 rows: the date d is not in the form YYYY-MM-DD"
    with pytest.raises(BadValueError, match=f"^{re.escape(message)}$"):
        full_reload(spark, str(tables), {"a": DATED, "b": DATED}, 9)
    assert files(tables) == before


def test_merge_reports_drift_before_writing(spark: SparkSession, tmp_path: Path):
    tables = tmp_path / "Tables"
    frame = rows_to_frame(spark, [{"id": "a", "w": "1"}], ["id", "w"])
    drift = [Drift("added", "w", "string"), Drift("dropped", "v", "bigint")]
    with pytest.raises(SchemaDriftError, match=re.escape(f"t: {drift}")):
        merge_silver(spark, str(tables), "t", SPEC, frame, 1)
    assert not tables.exists()


def test_check_schema_by_hand(spark: SparkSession):
    frame = spark.createDataFrame([("a", 1, 2.5)], ["id", "v", "x"])
    expected = {"id": "string", "v": "bigint", "y": "date"}
    assert check_schema(frame, expected) == [
        Drift("added", "x", "double"),
        Drift("dropped", "y", "date"),
    ]
    same = spark.createDataFrame([("a",)], ["id"])
    assert check_schema(same, {"id": "string"}) == []
    typed = spark.createDataFrame([("a", 1)], ["id", "v"])
    assert check_schema(typed, {"id": "string", "v": "string"}) == [
        Drift("retyped", "v", "string to bigint")
    ]
    meta = spark.createDataFrame([("a", 1)], ["id", "_batch_id"])
    assert check_schema(meta, {"id": "string"}) == []


TYPES = st.sampled_from(["string", "int", "bigint", "date", "double"])
NAMES = st.text(alphabet="abcdefgh", min_size=1, max_size=3)
SCHEMAS = st.dictionaries(NAMES, TYPES, min_size=1, max_size=5)


@settings(max_examples=15, deadline=None)
@given(expected=SCHEMAS, data=st.data())
def test_property_schema_change_is_reported(
    spark: SparkSession, expected: dict[str, str], data: st.DataObject
):
    def frame_of(schema: dict[str, str]):
        return spark.createDataFrame(
            [], ", ".join(f"{n} {t}" for n, t in schema.items())
        )

    assert check_schema(frame_of(expected), expected) == []
    column = data.draw(st.sampled_from(sorted(expected)))
    dropped = {n: t for n, t in expected.items() if n != column}
    if dropped:
        assert check_schema(frame_of(dropped), expected) == [
            Drift("dropped", column, expected[column])
        ]
    added = {**expected, "zz": "string"}
    assert check_schema(frame_of(added), expected) == [Drift("added", "zz", "string")]
    other = data.draw(TYPES.filter(lambda t: t != expected[column]))
    changed = {**expected, column: other}
    detail = f"{expected[column]} to {other}"
    assert check_schema(frame_of(changed), expected) == [
        Drift("retyped", column, detail)
    ]


def test_diff_schema_orders_output():
    actual = {"b": "int", "a": "int", "k": "string"}
    expected = {"k": "bigint", "z": "int", "y": "int"}
    assert diff_schema(actual, expected) == [
        Drift("added", "a", "int"),
        Drift("added", "b", "int"),
        Drift("dropped", "y", "int"),
        Drift("dropped", "z", "int"),
        Drift("retyped", "k", "bigint to string"),
    ]


def test_gold_by_hand(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    specs = load_spec(Path(__file__).resolve().parent.parent / "config" / "tables.json")
    jl = [
        ("L1", "2025-01-05", "2025-01", "1000", "500", "0"),
        ("L2", "2025-01-05", "2025-01", "4000", "0", "500"),
        ("L3", "2025-01-09", "2025-01", "1000", "200", "0"),
        ("L4", "2025-01-09", "2025-01", "2000", "0", "200"),
        ("L5", "2025-02-01", "2025-02", "1000", "70", "0"),
        ("L6", "2025-02-01", "2025-02", "4000", "0", "70"),
    ]
    rows = {
        "journal_lines": [
            dict(
                zip(
                    [
                        "line_id",
                        "posting_date",
                        "period",
                        "account_id",
                        "debit_cents",
                        "credit_cents",
                    ],
                    r,
                    strict=True,
                )
            )
            for r in jl
        ],
        "ar_invoices": [
            {"invoice_id": "A1", "customer_id": "C1", "amount_cents": "1000"},
            {"invoice_id": "A2", "customer_id": "C1", "amount_cents": "400"},
        ],
        "ar_receipts": [
            {"receipt_id": "R1", "invoice_id": "A1", "amount_cents": "250"},
            {"receipt_id": "R2", "invoice_id": "A1", "amount_cents": "250"},
            {"receipt_id": "R3", "invoice_id": "A2", "amount_cents": "400"},
        ],
        "ap_invoices": [{"invoice_id": "P1", "vendor_id": "V1", "amount_cents": "90"}],
        "ap_payments": [],
    }
    for name, spec in specs.items():
        frame = rows_to_frame(spark, rows[name], list(spec.columns))
        merge_silver(spark, tables, name, spec, frame, 1)
    counts = build_gold(spark, tables)
    assert counts == {
        "gold_trial_balance": 5,
        "gold_ar_open_items": 1,
        "gold_ap_open_items": 1,
    }

    def read(name: str):
        return spark.read.format("delta").load(f"{tables}/{name}")

    trial = {
        (r["period"], r["account_id"]): r for r in read("gold_trial_balance").collect()
    }
    assert (
        trial[("2025-01", "1000")]["debit_cents"],
        trial[("2025-01", "1000")]["balance_cents"],
    ) == (700, 700)
    assert trial[("2025-01", "4000")]["balance_cents"] == -500
    assert trial[("2025-02", "1000")]["debit_cents"] == 70
    ar = read("gold_ar_open_items").collect()
    assert [(r["invoice_id"], r["paid_cents"], r["open_cents"]) for r in ar] == [
        ("A1", 500, 500)
    ]
    ap = read("gold_ap_open_items").collect()
    assert [(r["invoice_id"], r["paid_cents"], r["open_cents"]) for r in ap] == [
        ("P1", 0, 90)
    ]


def spec_text(tmp_path: Path, text: str | bytes) -> Path:
    path = tmp_path / "spec.json"
    if isinstance(text, bytes):
        path.write_bytes(text)
    else:
        path.write_text(text, encoding="utf-8")
    return path


def test_load_spec_reads_repo_file():
    specs = load_spec(Path(__file__).resolve().parent.parent / "config" / "tables.json")
    assert sorted(specs) == [
        "ap_invoices",
        "ap_payments",
        "ar_invoices",
        "ar_receipts",
        "journal_lines",
    ]
    assert specs["ar_receipts"].columns["amount_cents"] == "bigint"


@pytest.mark.parametrize(
    "text, message",
    [
        (
            "{",
            (
                "spec is not valid JSON: Expecting property name enclosed "
                "in double quotes: "
                "line 1 column 2 (char 1)"
            ),
        ),
        ("[]", "spec must be an object with at least one table"),
        ("{}", "spec must be an object with at least one table"),
        ('{"t": 1, "t": 2}', "spec is not valid JSON: duplicate key 't'"),
        ("[" * 20000, "spec is not valid JSON: nested too deep"),
        ('{"t": 1}', "table t must be an object"),
        ('{"t": {"columns": {"a": "int"}}}', "table t needs a string key"),
        ('{"t": {"key": "a"}}', "table t needs a columns object"),
        ('{"t": {"key": "a", "columns": {}}}', "table t needs a columns object"),
        (
            '{"t": {"key": "a", "columns": {"a": 1}}}',
            "table t has a column type that is not a string",
        ),
        (
            '{"t": {"key": "b", "columns": {"a": "int"}}}',
            "table t key b is not a column",
        ),
    ],
)
def test_load_spec_errors(tmp_path: Path, text: str, message: str):
    with pytest.raises(SpecError, match=re.escape(message)):
        load_spec(spec_text(tmp_path, text))


def test_load_spec_rejects_non_utf8(tmp_path: Path):
    with pytest.raises(
        SpecError,
        match=re.escape(
            "spec is not valid UTF-8: 'utf-8' codec can't decode byte 0xff "
            "in position 0: invalid start byte"
        ),
    ):
        load_spec(spec_text(tmp_path, b"\xff\xfe"))


@settings(
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    value=st.recursive(
        st.none() | st.booleans() | st.integers() | st.text(max_size=5),
        lambda inner: (
            st.lists(inner, max_size=3)
            | st.dictionaries(st.text(max_size=5), inner, max_size=3)
        ),
        max_leaves=10,
    )
)
def test_property_load_spec_never_crashes(tmp_path: Path, value: object):
    path = spec_text(tmp_path, json.dumps(value))
    try:
        result = load_spec(path)
    except SpecError:
        return
    assert all(isinstance(s, TableSpec) and s.key in s.columns for s in result.values())


def test_load_spec_missing_file(tmp_path: Path):
    with pytest.raises(
        SpecError, match=re.escape("cannot read spec: No such file or directory")
    ):
        load_spec(tmp_path / "none.json")


def digest(value: str) -> str:
    return row_digest(SPEC, {"id": "a", "v": value})


def test_hash_breaks_ties_only_inside_one_batch(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    counts = merge(spark, tables, [("a", "1"), ("a", "2")], 1)
    assert counts == MergeCounts(1, 1, 0, 0)
    winner = max(["1", "2"], key=digest)
    assert silver(spark, tables) == {"a": (int(winner), 1)}


def test_same_sequence_across_loads_keeps_the_first_row(
    spark: SparkSession, tmp_path: Path
):
    tables = str(tmp_path / "Tables")
    merge(spark, tables, [("a", "1")], 3)
    counts = merge(spark, tables, [("a", "2")], 3)
    assert counts == MergeCounts(1, 0, 0, 1)
    assert silver(spark, tables) == {"a": (1, 3)}


def version(spark: SparkSession, tables: str) -> int:
    frame = DeltaTable.forPath(spark, f"{tables}/silver_t").history(1)
    return int(frame.collect()[0]["version"])


def test_versions_around_unchanged_and_empty_merges(
    spark: SparkSession, tmp_path: Path
):
    tables = str(tmp_path / "Tables")
    merge(spark, tables, [("a", "1")], 1)
    start = version(spark, tables)
    assert merge(spark, tables, [], 2) == MergeCounts(0, 0, 0, 0)
    assert version(spark, tables) == start
    assert merge(spark, tables, [("a", "1")], 1) == MergeCounts(1, 0, 0, 1)
    assert merge(spark, tables, [("a", "1")], 2) == MergeCounts(1, 0, 1, 0)
    assert silver(spark, tables) == {"a": (1, 2)}


def test_an_equal_row_at_a_higher_sequence_advances_the_sequence(
    spark: SparkSession, tmp_path: Path
):
    tables = str(tmp_path / "Tables")
    merge(spark, tables, [("a", "1")], 1)
    assert merge(spark, tables, [("a", "1")], 3) == MergeCounts(1, 0, 1, 0)
    assert silver(spark, tables) == {"a": (1, 3)}
    assert merge(spark, tables, [("a", "2")], 2) == MergeCounts(1, 0, 0, 1)
    assert silver(spark, tables) == {"a": (1, 3)}


TEXT = TableSpec("id", {"id": "string", "x": "string", "y": "string"})


def text_frame(spark: SparkSession, x: str | None, y: str | None) -> DataFrame:
    cells = {"id": "k", "x": x, "y": y}
    row = {name: value for name, value in cells.items() if value is not None}
    return rows_to_frame(spark, [row], ["id", "x", "y"])


def text_hash(spark: SparkSession, x: str | None, y: str | None) -> str:
    frame = text_frame(spark, x, y)
    return str(add_hash(frame, TEXT).collect()[0][ROW_HASH])


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def test_the_row_hash_by_hand(spark: SparkSession):
    assert text_hash(spark, "p\x1fq", "r") == sha("1:k3:p\x1fq1:r")
    assert text_hash(spark, None, "") == sha("1:k-0:")
    assert text_hash(spark, "ü", None) == sha("1:k1:ü-")
    cells = {"id": "k", "x": "p\x1fq", "y": "r"}
    assert row_digest(TEXT, cells) == sha("1:k3:p\x1fq1:r")


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (("p\x1fq", "r"), ("p", "q\x1fr")),
        ((None, "r"), ("\x00", "r")),
        ((None, "r"), ("", "r")),
        (("-", "r"), (None, "r")),
    ],
)
def test_a_separator_or_null_gives_another_hash(
    spark: SparkSession,
    tmp_path: Path,
    first: tuple[str | None, str | None],
    second: tuple[str | None, str | None],
):
    assert text_hash(spark, *first) != text_hash(spark, *second)
    tables = str(tmp_path / "Tables")
    for sequence, (x, y) in enumerate([first, second], start=1):
        frame = text_frame(spark, x, y)
        counts = merge_silver(spark, tables, "t", TEXT, frame, sequence)
    assert counts == MergeCounts(1, 0, 1, 0)
    stored = spark.read.format("delta").load(f"{tables}/silver_t").collect()
    assert [(r["x"], r["y"]) for r in stored] == [second]


def test_higher_sequence_wins_even_with_a_lower_hash(
    spark: SparkSession, tmp_path: Path
):
    tables = str(tmp_path / "Tables")
    low, high = sorted(["1", "2"], key=digest)
    merge(spark, tables, [("a", high)], 1)
    assert merge(spark, tables, [("a", low)], 2) == MergeCounts(1, 0, 1, 0)
    assert silver(spark, tables) == {"a": (int(low), 2)}


def test_gold_open_items_edge_cases(spark: SparkSession, tmp_path: Path):
    tables = str(tmp_path / "Tables")
    rows: dict[str, list[dict[str, str]]] = {name: [] for name in SPECS}
    rows["ar_invoices"] = [
        {"invoice_id": "A1", "customer_id": "C1", "amount_cents": "100"},
        {"invoice_id": "A2", "customer_id": "C1", "amount_cents": "100"},
        {"invoice_id": "A3", "customer_id": "C1"},
    ]
    rows["ar_receipts"] = [
        {"receipt_id": "R1", "invoice_id": "A1", "amount_cents": "150"},
        {"receipt_id": "R2", "invoice_id": "NONE", "amount_cents": "40"},
        {"receipt_id": "R3", "invoice_id": "A2"},
    ]
    line = {"period": "2025-01", "account_id": "X", "credit_cents": "0"}
    rows["journal_lines"] = [
        {**line, "line_id": "L1", "debit_cents": "5"},
        {**line, "line_id": "L2"},
    ]
    for name, spec in SPECS.items():
        frame = rows_to_frame(spark, rows[name], list(spec.columns))
        merge_silver(spark, tables, name, spec, frame, 1)
    build_gold(spark, tables)
    ar = spark.read.format("delta").load(f"{tables}/gold_ar_open_items").collect()
    assert [(r["invoice_id"], r["open_cents"]) for r in ar] == [("A2", 100)]
    trial = spark.read.format("delta").load(f"{tables}/gold_trial_balance").collect()
    assert [(r["debit_cents"], r["balance_cents"]) for r in trial] == [(5, 5)]


@pytest.mark.parametrize(
    "text",
    ['{"t": 1, "t": 2}', "[" * 100000],
)
def test_load_spec_refuses_repeated_keys_and_deep_nesting(
    tmp_path: Path, text: str
) -> None:
    path = tmp_path / "spec.json"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(SpecError, match=re.escape("spec is not valid JSON: ")):
        load_spec(path)
