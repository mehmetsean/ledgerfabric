import itertools
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pyspark.sql import SparkSession

from flow_tools import SPECS, load_batch, snapshot
from ledgerfabric.batches import Batch, split_batches
from ledgerfabric.lakehouse import build_gold

COUNT = 3
EXAMPLES = 3


@pytest.fixture(scope="module")
def batches(source_dir: Path) -> list[Batch]:
    return split_batches(source_dir, seed=42)[0][:COUNT]


@pytest.fixture(scope="module")
def folders(tmp_path_factory: pytest.TempPathFactory) -> itertools.count:
    return itertools.count()


def fresh(tmp_path_factory: pytest.TempPathFactory, n: int) -> str:
    return str(tmp_path_factory.mktemp(f"prop{n}") / "Tables")


def load_all(
    spark: SparkSession, tables: str, batches: list[Batch], order: list[int]
) -> None:
    for index in order:
        load_batch(spark, tables, batches[index], SPECS)
    build_gold(spark, tables)


@pytest.fixture(scope="module")
def reference(
    spark: SparkSession, batches: list[Batch], tmp_path_factory: pytest.TempPathFactory
) -> dict[str, list[tuple[object, ...]]]:
    tables = fresh(tmp_path_factory, 0)
    load_all(spark, tables, batches, list(range(COUNT)))
    return snapshot(spark, tables)


def test_reference_is_not_empty(reference: dict[str, list[tuple[object, ...]]]):
    assert all(len(rows) > 0 for rows in reference.values())


@settings(max_examples=EXAMPLES, deadline=None, derandomize=True)
@given(replayed=st.integers(min_value=0, max_value=COUNT - 1))
def test_property_replay_changes_nothing(
    spark: SparkSession,
    batches: list[Batch],
    reference: dict[str, list[tuple[object, ...]]],
    folders: itertools.count,
    tmp_path_factory: pytest.TempPathFactory,
    replayed: int,
):
    tables = fresh(tmp_path_factory, next(folders) + 1)
    load_all(spark, tables, batches, list(range(COUNT)))
    counts = load_batch(spark, tables, batches[replayed], SPECS)
    build_gold(spark, tables)
    assert all(c.inserted == 0 and c.updated == 0 for c in counts.values())
    assert snapshot(spark, tables) == reference


@settings(max_examples=EXAMPLES, deadline=None, derandomize=True)
@given(order=st.permutations(range(COUNT)))
def test_property_order_does_not_matter(
    spark: SparkSession,
    batches: list[Batch],
    reference: dict[str, list[tuple[object, ...]]],
    folders: itertools.count,
    tmp_path_factory: pytest.TempPathFactory,
    order: list[int],
):
    tables = fresh(tmp_path_factory, next(folders) + 1)
    load_all(spark, tables, batches, order)
    assert snapshot(spark, tables) == reference
