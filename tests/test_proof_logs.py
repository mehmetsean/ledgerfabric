import re
import shutil
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from flow_tools import ROOT
from ledgerfabric.batches import Batch, write_batch_files
from ledgerfabric.proof_counts import expected_counts, table_rows
from ledgerfabric.proof_http import ProofError
from ledgerfabric.shim import run_notebook
from proof_tools import LH, WS, FakeFabric, make_context

Split = tuple[list[Batch], dict[str, object]]


def log_files(table: Path) -> list[bytes | None]:
    found = sorted((table / "_delta_log").glob("*.json"))
    names = [path.name for path in found]
    assert names == [f"{n:020d}.json" for n in range(len(found))]
    return [path.read_bytes() for path in found]


def served(tables: Path, names: list[str]) -> dict[str, int | None]:
    fake = FakeFabric()
    fake.logs = {name: log_files(tables / name) for name in names}
    ctx, _ = make_context(fake)
    return {name: table_rows(ctx, WS, LH, name) for name in names}


def spark_count(spark: SparkSession, path: Path) -> int:
    return spark.read.format("delta").load(str(path)).count()


def test_the_real_logs_of_a_proof_batch_give_the_expected_counts(
    spark: SparkSession, split: Split, tmp_path: Path
) -> None:
    root = tmp_path / "lake"
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    first = split[0][0]
    write_batch_files(first, root / "Files" / "batches")
    for name in ("nb_bronze_load", "nb_silver_merge"):
        folder = ROOT / "workspace" / f"{name}.Notebook"
        run_notebook(folder, root, spark, {"batch_id": first.batch_id})
    expected = expected_counts(root / "Files", first.batch_id)
    names = [name for name, want in expected.items() if want is not None]
    assert len(names) == 10
    found = served(root / "Tables", names)
    for name in names:
        assert found[name] == spark_count(spark, root / "Tables" / name), name
        assert found[name] == expected[name], name
    assert (expected["bronze_journal_lines"] or 0) > 0


def test_deletion_vectors_in_a_real_log(spark: SparkSession, tmp_path: Path) -> None:
    path = tmp_path / "Tables" / "dv"
    spark.sql(
        f"CREATE TABLE delta.`{path}` (id BIGINT) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.range(100).write.format("delta").mode("append").save(str(path))
    DeltaTable.forPath(spark, str(path)).delete("id < 10")
    DeltaTable.forPath(spark, str(path)).delete("id >= 95")
    text = b"".join(part or b"" for part in log_files(path))
    assert b'"deletionVector"' in text
    assert served(tmp_path / "Tables", ["dv"]) == {"dv": 85}
    assert spark_count(spark, path) == 85


def test_a_real_log_with_a_checkpoint(spark: SparkSession, tmp_path: Path) -> None:
    path = tmp_path / "Tables" / "many"
    for n in range(12):
        spark.range(n + 1).write.format("delta").mode("append").save(str(path))
    assert (path / "_delta_log" / "_last_checkpoint").is_file()
    assert served(tmp_path / "Tables", ["many"]) == {"many": 78}
    assert spark_count(spark, path) == 78
    fake = FakeFabric()
    log = log_files(path)
    fake.logs = {"many": [None, *log[1:]]}
    fake.checkpoints["many"] = (path / "_delta_log" / "_last_checkpoint").read_bytes()
    ctx, _ = make_context(fake)
    message = "the log of many starts after a checkpoint; not read"
    with pytest.raises(ProofError, match=re.escape(message)):
        table_rows(ctx, WS, LH, "many")


def test_the_real_logs_of_a_bronze_rerun_with_replace_where(
    spark: SparkSession, split: Split, tmp_path: Path
) -> None:
    root = tmp_path / "lake"
    (root / "Files" / "schema").mkdir(parents=True)
    shutil.copy(ROOT / "config" / "tables.json", root / "Files" / "schema")
    first = split[0][0]
    write_batch_files(first, root / "Files" / "batches")
    folder = ROOT / "workspace" / "nb_bronze_load.Notebook"
    for _ in range(2):
        run_notebook(folder, root, spark, {"batch_id": first.batch_id})
    expected = expected_counts(root / "Files", first.batch_id)
    names = [name for name in expected if name.startswith("bronze_")]
    assert len(names) == 5
    filled = [name for name in names if expected[name]]
    assert "bronze_journal_lines" in filled
    for name in filled:
        log = log_files(root / "Tables" / name)
        assert len(log) == 2, name
        assert b'"remove"' in (log[1] or b""), name
    found = served(root / "Tables", names)
    for name in names:
        assert found[name] == spark_count(spark, root / "Tables" / name), name
        assert found[name] == expected[name], name
    assert (expected["bronze_journal_lines"] or 0) > 0
