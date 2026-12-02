import re
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import overhead
import pytest
from pyspark.sql import SparkSession

from ledgerfabric.batches import Batch
from ledgerfabric.local import notebook_folders
from ledgerfabric.pipeline import PipelineRun, Record
from path_tools import KINDS, unusable

SPARK = cast(SparkSession, object())
STEPS = ["nb_bronze_load", "nb_silver_merge", "nb_gold_build", "twin", "nb_quality"]


class FakeContext:
    def setLogLevel(self, level: str) -> None:
        pass


class FakeSpark:
    sparkContext = FakeContext()

    def __init__(self, work: Path | None = None) -> None:
        self.work = work
        self.stopped: list[int] = []

    def stop(self) -> None:
        if self.work is not None:
            self.stopped.append(len(list(self.work.iterdir())))


def batches() -> list[Batch]:
    return [Batch(n, f"batch_{n:03d}_2025-01", {}, {}) for n in (1, 2)]


def expected_calls() -> list[tuple[str, str]]:
    return [(step, b.batch_id) for b in batches() for step in STEPS]


def test_the_direct_way_calls_each_step_once_per_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, str]] = []

    def notebook(folder: Path, root: Path, spark: object, params: Any) -> None:
        calls.append((folder.name.removesuffix(".Notebook"), params["batch_id"]))

    def twin(*args: object) -> None:
        calls.append(("twin", calls[-1][1]))

    monkeypatch.setattr(overhead, "write_batch_files", lambda *a: None)
    monkeypatch.setattr(overhead, "run_notebook", notebook)
    monkeypatch.setattr(overhead, "twin_from_lake", twin)
    assert len(overhead.run_direct(SPARK, tmp_path, batches())) == 2
    assert calls == expected_calls()


def fake_runners(
    monkeypatch: pytest.MonkeyPatch, calls: list[tuple[str, str]], broken: str
) -> None:
    names = {
        logical: folder.name.removesuffix(".Notebook")
        for logical, folder in notebook_folders(overhead.WORKSPACE).items()
    }

    def make_runner(*args: object) -> Callable[[str, dict[str, Any]], int]:
        def run(notebook_id: str, params: dict[str, Any]) -> int:
            calls.append((names[notebook_id], params["batch_id"]))
            if names[notebook_id] == broken:
                raise ValueError("planted")
            return 0

        return run

    def make_procedure(*args: object) -> Callable[[str], tuple[int, str]]:
        def run(called: str) -> tuple[int, str]:
            assert called == "[dw].[usp_load_ledger]"
            calls.append(("twin", calls[-1][1]))
            return 0, ""

        return run

    monkeypatch.setattr(overhead, "write_batch_files", lambda *a: None)
    monkeypatch.setattr(overhead, "make_runner", make_runner)
    monkeypatch.setattr(overhead, "make_procedure_runner", make_procedure)


def test_the_pipeline_way_runs_the_same_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, str]] = []
    fake_runners(monkeypatch, calls, "")
    assert len(overhead.run_pipeline(SPARK, tmp_path, batches())) == 2
    assert calls == expected_calls()


def test_a_failed_pipeline_run_is_not_timed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_runners(monkeypatch, [], "nb_silver_merge")
    message = "the pipeline run of batch_001_2025-01 failed"
    with pytest.raises(overhead.RunFailed, match=re.escape(message)):
        overhead.run_pipeline(SPARK, tmp_path, batches())


def test_the_interpreter_alone_runs_every_step_with_nothing_in_it() -> None:
    done = overhead.empty_run()
    ran = {r.activity for r in done.records if r.status == "Succeeded"}
    assert ran == {
        "nb_bronze_load",
        "nb_silver_merge",
        "nb_gold_build",
        "wh_load_ledger",
        "nb_quality",
    }
    assert not done.failed
    assert overhead.interpreter_ms(3) > 0


def test_a_failed_empty_run_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    failed = PipelineRun({}, [Record("a", "Failed", 0.0, None)])
    monkeypatch.setattr(overhead, "empty_run", lambda: failed)
    message = "the pipeline run with empty steps failed"
    with pytest.raises(overhead.RunFailed, match=re.escape(message)):
        overhead.interpreter_ms(1)


def timed(
    monkeypatch: pytest.MonkeyPatch, equal: bool
) -> tuple[list[str], list[tuple[str, str]]]:
    order: list[str] = []
    compared: list[tuple[str, str]] = []

    def step(way: str) -> Callable[..., list[float]]:
        def run(spark: object, root: Path, found: list[Batch]) -> list[float]:
            order.append(root.name)
            first = 100.0 if root.name.endswith("_0") else 1.0
            slow = 2.0 if way == "pipeline" else 1.0
            return [first, first * slow]

        return run

    def frames(spark: object, left: str, right: str, specs: object) -> bool:
        compared.append((Path(left).parent.name, Path(right).parent.name))
        return equal

    monkeypatch.setattr(overhead, "run_pipeline", step("pipeline"))
    monkeypatch.setattr(overhead, "run_direct", step("direct"))
    monkeypatch.setattr(overhead, "frames_equal", frames)
    return order, compared


def test_measure_drops_the_warm_up_and_swaps_the_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    order, compared = timed(monkeypatch, True)
    results = overhead.measure(SPARK, tmp_path, batches(), 2)
    assert results == {
        "pipeline": [[1.0, 2.0], [1.0, 2.0]],
        "direct": [[1.0, 1.0], [1.0, 1.0]],
    }
    assert order == [
        "pipeline_0",
        "direct_0",
        "direct_1",
        "pipeline_1",
        "pipeline_2",
        "direct_2",
    ]
    assert compared == [(f"pipeline_{n}", f"direct_{n}") for n in range(3)]
    assert (tmp_path / "direct_2" / "Files" / "schema" / "tables.json").is_file()


def test_table_lines_take_the_median_of_the_runs() -> None:
    results = {"pipeline": [[1.0, 9.0], [2.0, 3.0], [1.0, 5.0]]}
    assert overhead.table_lines(results)[2] == "| pipeline | 5.00 | 6.00 |"


def fake_main(monkeypatch: pytest.MonkeyPatch, work: Path) -> FakeSpark:
    spark = FakeSpark(work)
    monkeypatch.setattr(overhead, "get_spark", lambda warehouse: spark)
    monkeypatch.setattr(overhead, "machine_line", lambda spark: "a machine")
    monkeypatch.setattr(overhead, "interpreter_ms", lambda: 1.25)
    return spark


def test_main_prints_the_table(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    spark = fake_main(monkeypatch, tmp_path)
    timed(monkeypatch, True)
    arguments = ["--months", "2", "--runs", "1", "--work", str(tmp_path)]
    assert overhead.main(arguments) == 0
    out = capsys.readouterr().out
    assert "machine: a machine\nmonths 2, batches 2, seed 42, timed runs 1\n" in out
    assert "| pipeline | 2.00 | 3.00 |\n| direct | 1.00 | 2.00 |\n" in out
    assert "empty steps: 1.25 ms per run (median of 100)" in out
    assert spark.stopped == [1]
    assert list(tmp_path.iterdir()) == []


def test_main_exits_1_when_the_tables_differ(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    spark = fake_main(monkeypatch, tmp_path)
    timed(monkeypatch, False)
    assert overhead.main(["--months", "1", "--work", str(tmp_path)]) == 1
    found = capsys.readouterr()
    message = "silver or gold is empty or differs between pipeline and direct calls"
    assert message in found.err
    assert "|" not in found.out
    assert spark.stopped == [1]
    assert list(tmp_path.iterdir()) == []


def test_spark_is_stopped_when_a_run_breaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spark = fake_main(monkeypatch, tmp_path)

    def broken(*args: object) -> None:
        raise ValueError("planted")

    monkeypatch.setattr(overhead, "measure", broken)
    with pytest.raises(ValueError, match="planted"):
        overhead.main(["--months", "1", "--work", str(tmp_path)])
    assert spark.stopped == [1]
    assert list(tmp_path.iterdir()) == []


def test_a_missing_work_folder_is_refused_before_any_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit):
        overhead.main(["--work", str(tmp_path / "none")])
    assert "--work must be a folder that exists" in capsys.readouterr().err


@pytest.mark.parametrize("kind", KINDS)
def test_an_unusable_work_path_is_one_error_before_spark(
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def no_start(*args: object) -> None:
        raise AssertionError("work started")

    monkeypatch.setattr(overhead, "get_spark", no_start)
    monkeypatch.setattr(overhead, "generate", no_start)
    with unusable(tmp_path, kind) as work:
        with pytest.raises(SystemExit) as stop:
            overhead.main(["--months", "1", "--work", str(work)])
    assert stop.value.code == 2
    err = capsys.readouterr().err
    wanted = "can be written" if kind == "read only" else "exists"
    assert f"error: --work must be a folder that {wanted}" in err.splitlines()[-1]
    assert "Traceback" not in err


@pytest.mark.parametrize(
    ("option", "value", "message"),
    [
        ("--months", "0", "must be from 1 to 24"),
        ("--months", "25", "must be from 1 to 24"),
        ("--seed", "-1", "must be from 0 to 1000000"),
        ("--seed", "1000001", "must be from 0 to 1000000"),
        ("--runs", "0", "must be from 1 to 20"),
        ("--runs", "21", "must be from 1 to 20"),
        ("--runs", "x", "must be a number"),
    ],
)
def test_options_are_range_checked(
    option: str, value: str, message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit):
        overhead.main([option, value])
    assert message in capsys.readouterr().err
