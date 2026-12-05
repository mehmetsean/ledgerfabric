import re
import shutil
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pyspark.sql import DataFrame, SparkSession

from flow_tools import ROOT, SPECS
from ledgerfabric import lakehouse
from ledgerfabric.batches import Batch, BatchError, write_batch_files
from ledgerfabric.lakehouse import BatchFileError, csv_frame, read_batch_file
from ledgerfabric.quality import require_clean, run_checks
from ledgerfabric.shim import run_notebook

Split = tuple[list[Batch], dict[str, object]]
COLUMNS = ["a", "b", "c"]
OTHER = "Spark reads other values than the file holds, check quotes and line ends"
MEMOS = [
    'Order "A", rush',
    "first line\nsecond, line",
    'a "quoted"\n"second" line, end',
    "ends in a backslash \\",
    '"',
    " spaces around ",
]


def load(spark: SparkSession, root: Path, batch_id: str, name: str) -> None:
    folder = ROOT / "workspace" / f"{name}.Notebook"
    run_notebook(folder, root, spark, {"batch_id": batch_id})


def new_lake(root: Path) -> Path:
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    return root


def files(root: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_quotes_commas_and_newlines_reach_silver_unchanged(
    spark: SparkSession, split: Split, tmp_path: Path
) -> None:
    first = split[0][0]
    lines = [dict(row) for row in first.rows["journal_lines"]]
    for row, memo in zip(lines, MEMOS, strict=False):
        row["memo"] = memo
    rows = first.rows | {"journal_lines": lines}
    batch = Batch(first.sequence, first.batch_id, first.columns, rows)
    root = new_lake(tmp_path / "lake")
    write_batch_files(batch, root / "Files" / "batches")
    for name in ("nb_bronze_load", "nb_silver_merge", "nb_gold_build"):
        load(spark, root, batch.batch_id, name)
    for layer in ("bronze", "silver"):
        path = str(root / "Tables" / f"{layer}_journal_lines")
        found = {
            r["line_id"]: r for r in spark.read.format("delta").load(path).collect()
        }
        assert len(found) == len(lines)
        for row in lines[: len(MEMOS)]:
            stored = found[row["line_id"]]
            for column in SPECS["journal_lines"].columns:
                value = "" if stored[column] is None else str(stored[column])
                assert value == row[column], (layer, column)
    require_clean(run_checks(spark, str(root / "Tables"), SPECS))


GOOD = (
    "payment_id,vendor_id,invoice_id,payment_date,amount_cents,method,je_id,"
    "created_by,approved_by"
)
ROW = "P9,V1,I1,2025-02-03,5,wire,J1,u1,u2"
KEY_MESSAGE = "the key payment_id is empty or has white space at an end"


@pytest.mark.parametrize(
    "raw, message",
    [
        (
            f"{GOOD}\n{ROW},extra\n",
            "line 2 has 10 fields, the header has 9",
        ),
        (
            f"{GOOD}\n{ROW},\n",
            "line 2 has 10 fields, the header has 9",
        ),
        (
            f"{GOOD}\n{ROW}\nP8,V1,I1\n",
            "line 3 has 3 fields, the header has 9",
        ),
        (f"{GOOD}\n   \n", "line 2 has 1 fields, the header has 9"),
        (
            f'{GOOD}\n"P9"x,V1,I1,2025-02-03,5,wire,J1,u1,u2\n',
            "is not valid csv: ',' expected after '\"'",
        ),
        (
            f'{GOOD}\nP9,V1,I1,2025-02-03,5,wire,J1,u1,"u2\n',
            "is not valid csv: unexpected end of data",
        ),
        (f'{GOOD}\r\n{ROW[:-2]}"u\r\n2"\r\n', OTHER),
        (f"{GOOD}\n{ROW}\r\n{ROW}\n", OTHER),
        (
            f"{GOOD},more\n{ROW},x\n",
            "columns differ from the table spec, missing: none, unexpected: more",
        ),
        (
            f"{GOOD.removesuffix(',approved_by')}\n{ROW.removesuffix(',u2')}\n",
            "columns differ from the table spec, missing: approved_by, "
            "unexpected: none",
        ),
        (
            f"{GOOD.replace('method', 'Method')}\n{ROW}\n",
            "columns differ from the table spec, missing: method, unexpected: Method",
        ),
        (
            f"{GOOD},method\n{ROW},x\n",
            "the header names a column twice",
        ),
        ("", "is not one file with content"),
        (
            f"{GOOD}\n{ROW}\n{ROW.replace('P9', '')}\n",
            f"line 3: {KEY_MESSAGE}",
        ),
        (f"{GOOD}\n{ROW.replace('P9', '  ')}\n", f"line 2: {KEY_MESSAGE}"),
        (f"{GOOD}\n{ROW.replace('P9', ' P9')}\n", f"line 2: {KEY_MESSAGE}"),
        (f"{GOOD}\n{ROW.replace('P9', '"P9\n"')}\n", f"line 3: {KEY_MESSAGE}"),
        (
            f"{GOOD}\n{'x' * 131073},V1,I1,2025-02-03,5,wire,J1,u1,u2\n",
            "is not valid csv: field larger than field limit (131072)",
        ),
    ],
)
def test_a_bad_file_fails_the_step_and_appends_nothing(
    spark: SparkSession, split: Split, tmp_path: Path, raw: str, message: str
) -> None:
    root = new_lake(tmp_path / "lake")
    first, second = split[0][:2]
    for batch in (first, second):
        write_batch_files(batch, root / "Files" / "batches")
    load(spark, root, first.batch_id, "nb_bronze_load")
    before = files(root / "Tables")
    assert before
    path = root / "Files" / "batches" / second.batch_id / "ap_payments.csv"
    path.write_bytes(raw.encode())
    label = f"{second.batch_id}/ap_payments.csv"
    with pytest.raises(BatchFileError, match=f"^{re.escape(f'{label}: {message}')}$"):
        load(spark, root, second.batch_id, "nb_bronze_load")
    assert files(root / "Tables") == before


def source(tmp_path: Path, raw: bytes) -> str:
    path = tmp_path / "b" / "t.csv"
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(raw)
    return str(path)


def read(spark: SparkSession, path: str) -> list[tuple[str | None, ...]]:
    return sorted(
        (tuple(row) for row in read_batch_file(spark, path, COLUMNS, "a").collect()),
        key=repr,
    )


@pytest.mark.parametrize(
    "raw",
    [
        b"a,b,c\n1,2,3\n",
        b"\xef\xbb\xbfa,b,c\r\n1,2,3\r\n",
        b"a,b,c\n\n1,2,3\n\n",
        b"a,b,c\n1,2,3",
    ],
)
def test_marks_blank_lines_and_both_line_ends_are_read(
    spark: SparkSession, tmp_path: Path, raw: bytes
) -> None:
    assert read(spark, source(tmp_path, raw)) == [("1", "2", "3")]


def test_columns_in_another_order_are_read_by_name(
    spark: SparkSession, tmp_path: Path
) -> None:
    frame = read_batch_file(spark, source(tmp_path, b"c,a,b\n3,1,\n"), COLUMNS, "a")
    assert [row.asDict() for row in frame.collect()] == [
        {"c": "3", "a": "1", "b": None}
    ]


def test_a_file_that_is_not_utf8_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = source(tmp_path, b"a,b,c\n1,\xff,3\n")
    message = (
        "b/t.csv: is not valid UTF-8: 'utf-8' codec can't decode byte 0xff in "
        "position 8: invalid start byte"
    )
    with pytest.raises(BatchFileError, match=f"^{re.escape(message)}$"):
        read_batch_file(spark, path, COLUMNS, "a")


def test_a_folder_with_two_files_is_refused(
    spark: SparkSession, tmp_path: Path
) -> None:
    folder = tmp_path / "b" / "t.csv"
    folder.mkdir(parents=True)
    for name in ("one.csv", "two.csv"):
        (folder / name).write_bytes(b"a,b,c\n1,2,3\n")
    with pytest.raises(BatchFileError, match="^b/t.csv: is not one file with content$"):
        read_batch_file(spark, str(folder), COLUMNS, "a")


def test_hidden_characters_in_a_header_are_escaped(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = source(tmp_path, "a,b,c,\u202e\n".encode())
    message = (
        "b/t.csv: columns differ from the table spec, missing: none, "
        "unexpected: \\u202e"
    )
    with pytest.raises(BatchFileError, match=f"^{re.escape(message)}$"):
        read_batch_file(spark, path, COLUMNS, "a")


def test_spark_turns_crlf_inside_a_value_into_a_line_feed(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = source(tmp_path, b'a,b,c\r\n1,"x\r\ny",3\r\n')
    assert [tuple(row) for row in csv_frame(spark, path).collect()] == [
        ("1", "x\ny", "3")
    ]
    with pytest.raises(BatchFileError, match=f"^{re.escape(f'b/t.csv: {OTHER}')}$"):
        read_batch_file(spark, path, COLUMNS, "a")


def test_other_column_names_from_spark_are_refused(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def renamed(session: SparkSession, path: str) -> DataFrame:
        return csv_frame(session, path).withColumnRenamed("c", "d")

    monkeypatch.setattr(lakehouse, "csv_frame", renamed)
    path = source(tmp_path, b"a,b,c\n")
    with pytest.raises(BatchFileError, match=f"^{re.escape(f'b/t.csv: {OTHER}')}$"):
        read_batch_file(spark, path, COLUMNS, "a")


@pytest.mark.parametrize("line", [b"4,5", b"4,5,6,7"])
def test_the_spark_reader_alone_refuses_short_and_long_rows(
    spark: SparkSession, tmp_path: Path, line: bytes
) -> None:
    path = source(tmp_path, b"a,b,c\n1,2,3\n" + line + b"\n")
    with pytest.raises(Exception, match="MALFORMED_RECORD"):
        csv_frame(spark, path).collect()


@settings(
    max_examples=25,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    rows=st.lists(
        st.tuples(*[st.text(alphabet='a",\n\r \\#\t', max_size=6)] * 3),
        min_size=1,
        max_size=4,
    )
)
def test_property_a_written_file_is_read_unchanged_or_refused(
    spark: SparkSession, tmp_path: Path, rows: list[tuple[str, str, str]]
) -> None:
    written = [dict(zip(COLUMNS, row, strict=True)) for row in rows]
    batch = Batch(1, "b", {"t": COLUMNS}, {"t": written})
    folder = tmp_path / "files"
    shutil.rmtree(folder, ignore_errors=True)
    write_batch_files(batch, folder)
    path = str(folder / "b" / "t.csv")
    expected = sorted((tuple(v or None for v in row) for row in rows), key=repr)
    try:
        found = read(spark, path)
    except BatchFileError as error:
        if str(error).endswith(": the key a is empty or has white space at an end"):
            assert any(row[0] != row[0].strip() or not row[0] for row in rows)
            return
        assert str(error) == f"b/t.csv: {OTHER}"
        assert any("\r" in value for row in rows for value in row)
        return
    assert found == expected


def bronze_counts(spark: SparkSession, root: Path) -> dict[tuple[str, str, int], int]:
    found: dict[tuple[str, str, int], int] = {}
    for table in ("journal_lines", "ar_invoices", "ar_receipts", "ap_invoices"):
        frame = spark.read.format("delta").load(
            str(root / "Tables" / f"bronze_{table}")
        )
        for row in frame.groupBy("_batch_id", "_batch_seq").count().collect():
            found[(table, row[0], row[1])] = row[2]
    return found


def test_a_rerun_of_a_batch_replaces_its_bronze_rows(
    spark: SparkSession, split: Split, tmp_path: Path
) -> None:
    root = new_lake(tmp_path / "lake")
    first, second = split[0][:2]
    for batch in (first, second):
        write_batch_files(batch, root / "Files" / "batches")
    want = {
        (table, batch.batch_id, batch.sequence): len(batch.rows[table])
        for batch in (first, second)
        for table in ("journal_lines", "ar_invoices", "ar_receipts", "ap_invoices")
    }
    want = {key: count for key, count in want.items() if count}
    assert {key[1] for key in want if key[0] == "journal_lines"} == {
        first.batch_id,
        second.batch_id,
    }
    load(spark, root, first.batch_id, "nb_bronze_load")
    load(spark, root, second.batch_id, "nb_bronze_load")
    assert bronze_counts(spark, root) == want
    load(spark, root, first.batch_id, "nb_bronze_load")
    load(spark, root, first.batch_id, "nb_bronze_load")
    assert bronze_counts(spark, root) == want


def test_a_scheduled_run_loads_the_batch_of_the_trigger_day(
    spark: SparkSession, split: Split, tmp_path: Path
) -> None:
    root = new_lake(tmp_path / "lake")
    first = split[0][0]
    day = Batch(20250201, "batch_20250201", first.columns, first.rows)
    write_batch_files(day, root / "Files" / "batches")
    folder = ROOT / "workspace" / "nb_bronze_load.Notebook"
    params = {"batch_id": "", "trigger_time": "2025-02-01T06:00:00Z"}
    run_notebook(folder, root, spark, params)
    found = bronze_counts(spark, root)
    rows = len(first.rows["journal_lines"])
    assert found[("journal_lines", "batch_20250201", 20250201)] == rows
    assert {key[1] for key in found} == {"batch_20250201"}


def test_write_bronze_refuses_a_bad_batch_id_before_it_writes(
    spark: SparkSession, tmp_path: Path
) -> None:
    frame = spark.createDataFrame([("a", "x'")], "k string, _batch_id string")
    path = tmp_path / "Tables" / "bronze_x"
    message = "batch_id x' is not batch_<1 to 9 digits> with an optional _YYYY-MM"
    with pytest.raises(BatchError, match=re.escape(message)):
        lakehouse.write_bronze(frame, str(path), "x'")
    assert not path.exists()
