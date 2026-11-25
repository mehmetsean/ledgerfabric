import copy
import json
import random
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from ledgerfabric.pipeline import (
    PipelineError,
    check,
    run_local,
    short,
    topological_order,
    validate,
)

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = ROOT / "workspace" / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"


def depend(name: str, condition: str = "Succeeded") -> dict[str, Any]:
    return {"activity": name, "dependencyConditions": [condition]}


def task(name: str, after: str | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [depend(after)] if after else [],
        "typeProperties": {
            "notebookId": "id-" + name,
            "parameters": {
                "batch_id": {
                    "value": {
                        "value": "@pipeline().parameters.batch_id",
                        "type": "Expression",
                    },
                    "type": "string",
                },
            },
        },
    }
    return item


def fail(name: str, after: str) -> dict[str, Any]:
    return {
        "name": name,
        "type": "Fail",
        "dependsOn": [depend(after, "Failed")],
        "typeProperties": {
            "message": "broke @{pipeline().parameters.batch_id}",
            "errorCode": "E1",
        },
    }


def good() -> dict[str, Any]:
    activities = [task("a"), task("b", "a"), fail("fa", "a"), fail("fb", "b")]
    parameters = {"batch_id": {"type": "string", "defaultValue": "b1"}}
    return {"properties": {"parameters": parameters, "activities": activities}}


def acts(data: dict[str, Any]) -> list[dict[str, Any]]:
    return data["properties"]["activities"]


def test_good_pipeline_has_no_problems():
    assert validate(good()) == []


def test_repo_pipeline_is_valid_and_ordered():
    assert validate(PIPELINE) == []
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    names = [a["name"] for a in acts(data)]
    assert names == [
        "nb_bronze_load",
        "nb_silver_merge",
        "nb_gold_build",
        "fail_bronze",
        "fail_silver",
        "fail_gold",
    ]
    assert list(data["properties"]["parameters"]) == ["batch_id", "environment"]
    order = topological_order(acts(data))
    assert order.index("nb_bronze_load") < order.index("nb_silver_merge")
    assert order.index("nb_silver_merge") < order.index("nb_gold_build")


def test_missing_file(tmp_path: Path):
    assert validate(tmp_path / "none.json") == [
        "cannot read pipeline: No such file or directory"
    ]


def test_bad_utf8(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_bytes(b"\xff\xfe\x00")
    assert validate(path) == ["pipeline is not valid UTF-8"]


def test_bad_json(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_text("{", encoding="utf-8")
    [problem] = validate(path)
    assert problem.startswith("pipeline is not valid JSON: Expecting property name")


def test_nested_too_deep(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_text("[" * 100000, encoding="utf-8")
    assert validate(path) == ["pipeline is not valid JSON: nested too deep"]


def test_not_an_object(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_text("[]", encoding="utf-8")
    assert validate(path) == ["pipeline must be a JSON object"]


def test_file_input_is_accepted(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_text(json.dumps(good()), encoding="utf-8")
    assert validate(path) == []


@pytest.mark.parametrize("data", [{}, {"properties": []}])
def test_properties_missing(data: dict[str, Any]):
    assert validate(data) == ["pipeline needs a properties object"]


@pytest.mark.parametrize("value", [None, [], "x"])
def test_activities_missing(value: Any):
    assert validate({"properties": {"activities": value}}) == [
        "properties needs a non-empty activities list"
    ]


def test_parameters_not_an_object():
    data = good()
    data["properties"]["parameters"] = []
    assert validate(data) == ["properties.parameters must be an object"]


def test_activity_not_an_object():
    data = good()
    acts(data).append("x")
    assert validate(data) == ["activity 4 must be an object"]


@pytest.mark.parametrize("name", [None, 5, "  "])
def test_activity_without_name(name: Any):
    data = good()
    acts(data)[0]["name"] = name
    assert validate(data) == ["activity 0 needs a name"]


def test_activity_without_type():
    data = good()
    del acts(data)[0]["type"]
    assert validate(data) == ["activity a needs a type"]


def test_duplicate_names():
    data = good()
    acts(data)[1]["name"] = "a"
    assert validate(data) == ["activity name a is used twice"]


def test_depends_on_not_a_list():
    data = good()
    acts(data)[1]["dependsOn"] = {}
    assert validate(data) == ["activity b dependsOn must be a list"]


@pytest.mark.parametrize("entry", ["a", {}, {"activity": 3}])
def test_depends_entry_without_activity(entry: Any):
    data = good()
    acts(data)[1]["dependsOn"] = [entry]
    assert validate(data) == ["activity b has a dependsOn entry without an activity"]


@pytest.mark.parametrize("conditions", [None, [], "Succeeded"])
def test_depends_without_conditions(conditions: Any):
    data = good()
    acts(data)[1]["dependsOn"] = [{"activity": "a", "dependencyConditions": conditions}]
    assert validate(data) == ["activity b needs dependencyConditions on a"]


def test_unknown_condition():
    data = good()
    acts(data)[1]["dependsOn"] = [depend("a", "Done")]
    assert validate(data) == ["activity b has unknown condition Done on a"]


def test_every_condition_is_accepted():
    for condition in ("Succeeded", "Failed", "Skipped", "Completed"):
        data = good()
        acts(data).append(task("c"))
        acts(data)[-1]["dependsOn"] = [depend("a", condition)]
        acts(data).append(fail("fc", "c"))
        assert validate(data) == []


def test_unknown_target():
    data = good()
    acts(data)[1]["dependsOn"] = [depend("zzz")]
    assert validate(data) == ["activity b depends on zzz, which does not exist"]


def test_cycle():
    data = good()
    acts(data)[0]["dependsOn"] = [depend("b")]
    assert validate(data) == [
        "dependency cycle: these activities never become ready: a, b, fa, fb"
    ]


def test_self_dependency():
    data = good()
    acts(data)[0]["dependsOn"] = [depend("a")]
    [problem] = validate(data)
    assert problem.startswith(
        "dependency cycle: these activities never become ready: a"
    )


@pytest.mark.parametrize("key", ["message", "errorCode"])
@pytest.mark.parametrize("value", [None, "", " ", 4])
def test_fail_needs_message_and_code(key: str, value: Any):
    data = good()
    acts(data)[2]["typeProperties"][key] = value
    assert validate(data) == [f"Fail activity fa needs a {key}"]


def test_fail_without_type_properties():
    data = good()
    del acts(data)[2]["typeProperties"]
    assert validate(data) == [
        "Fail activity fa needs a message",
        "Fail activity fa needs a errorCode",
    ]


def test_task_without_failure_path():
    data = good()
    acts(data).pop()
    assert validate(data) == ["activity b has no failure path"]


def test_failure_path_needs_the_failed_condition():
    data = good()
    acts(data)[3]["dependsOn"] = [depend("b", "Completed")]
    assert validate(data) == ["activity b has no failure path"]


def test_notebook_needs_an_id():
    data = good()
    del acts(data)[0]["typeProperties"]["notebookId"]
    assert validate(data) == ["activity a needs a notebookId"]


def test_task_without_type_properties():
    data = good()
    del acts(data)[0]["typeProperties"]
    assert validate(data) == ["activity a needs a notebookId"]


def test_other_task_types_need_only_a_failure_path():
    data = good()
    acts(data)[0]["type"] = "Wait"
    assert validate(data) == []


def test_problems_are_collected_together():
    data = good()
    acts(data)[2]["typeProperties"]["errorCode"] = ""
    acts(data).pop()
    assert validate(data) == [
        "activity b has no failure path",
        "Fail activity fa needs a errorCode",
    ]


def chain(size: int, extra: list[tuple[int, int]], seed: int) -> dict[str, Any]:
    names = [f"t{i}" for i in range(size)]
    activities = []
    for i, name in enumerate(names):
        item = task(name, names[i - 1] if i else None)
        for early, late in extra:
            if late == i and early != i - 1:
                item["dependsOn"].append(depend(names[early]))
        activities.append(item)
        activities.append(fail("f" + name, name))
    random.Random(seed).shuffle(activities)
    return {"properties": {"activities": activities}}


@settings(max_examples=40, deadline=None)
@given(
    size=st.integers(min_value=2, max_value=8),
    pairs=st.lists(st.tuples(st.integers(0, 7), st.integers(0, 7)), max_size=10),
    seed=st.integers(0, 1000),
    pick=st.tuples(st.integers(0, 7), st.integers(0, 7)),
)
def test_random_acyclic_graphs_pass_and_a_back_edge_fails(size, pairs, seed, pick):
    extra = [(a, b) for a, b in pairs if a < b < size]
    data = chain(size, extra, seed)
    assert validate(data) == []
    early, late = sorted(pick)
    if late >= size or early == late:
        early, late = 0, size - 1
    for item in acts(data):
        if item["name"] == f"t{early}":
            item["dependsOn"].append(depend(f"t{late}"))
    problems = validate(data)
    assert len(problems) == 1
    assert problems[0].startswith(
        "dependency cycle: these activities never become ready"
    )


class Fake:
    def __init__(self, broken: set[str] | None = None) -> None:
        self.broken = broken or set()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, notebook_id: str, params: dict[str, Any]) -> int:
        self.calls.append((notebook_id, params))
        if notebook_id in self.broken:
            raise RuntimeError("boom\nsecond line")
        return 7


def statuses(run: Any) -> dict[str, str]:
    return {r.activity: r.status for r in run.records}


def test_run_success_skips_the_failure_branches():
    fake = Fake()
    run = run_local(good(), {}, fake)
    assert statuses(run) == {
        "a": "Succeeded",
        "b": "Succeeded",
        "fa": "Skipped",
        "fb": "Skipped",
    }
    assert fake.calls == [("id-a", {"batch_id": "b1"}), ("id-b", {"batch_id": "b1"})]
    assert [r.rows for r in run.records] == [7, 7, None, None]
    assert run.params == {"batch_id": "b1"}
    assert not run.failed
    assert run.exit_code == 0


def test_run_failure_takes_the_failed_branch():
    run = run_local(good(), {"batch_id": "x9"}, Fake({"id-a"}))
    assert statuses(run) == {
        "a": "Failed",
        "b": "Skipped",
        "fa": "Failed",
        "fb": "Skipped",
    }
    failed = run.records[0]
    assert failed.message == "boom"
    assert failed.rows is None
    branch = run.records[2]
    assert branch.message == "broke x9"
    assert branch.error_code == "E1"
    assert run.failed
    assert run.exit_code == 1


def test_run_failure_in_the_second_step():
    run = run_local(good(), {}, Fake({"id-b"}))
    assert statuses(run) == {
        "a": "Succeeded",
        "b": "Failed",
        "fa": "Skipped",
        "fb": "Failed",
    }


def test_completed_and_skipped_conditions():
    data = good()
    acts(data).append(task("c"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Completed")]
    acts(data).append(task("d"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Skipped")]
    acts(data).extend([fail("fc", "c"), fail("fd", "d")])
    run = run_local(data, {}, Fake({"id-b"}))
    seen = statuses(run)
    assert seen["c"] == "Succeeded"
    assert seen["d"] == "Skipped"
    run = run_local(data, {}, Fake({"id-a"}))
    assert statuses(run)["c"] == "Skipped"
    assert statuses(run)["d"] == "Succeeded"
    run = run_local(data, {}, Fake())
    assert statuses(run)["c"] == "Succeeded"
    assert statuses(run)["d"] == "Skipped"


def test_skipped_branch_runs_when_the_dependency_is_skipped():
    data = good()
    acts(data).append(task("e"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Skipped")]
    acts(data).append(fail("fe", "e"))
    run = run_local(data, {}, Fake({"id-a"}))
    assert statuses(run)["e"] == "Succeeded"


def test_literal_notebook_parameter():
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": "fixed"}
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"batch_id": "fixed"})


def test_unsupported_expression_fails_the_step():
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": "@utcnow()"}
    run = run_local(data, {}, Fake())
    assert run.records[0].status == "Failed"
    assert (
        run.records[0].message
        == "expression @utcnow() is not supported by the local run"
    )


def test_run_from_a_file(tmp_path: Path):
    path = tmp_path / "p.json"
    path.write_text(json.dumps(good()), encoding="utf-8")
    assert run_local(path, {}, Fake()).exit_code == 0


def test_run_refuses_an_invalid_pipeline():
    data = good()
    acts(data).pop()
    with pytest.raises(
        PipelineError, match="pipeline is not valid: activity b has no failure path"
    ):
        run_local(data, {}, Fake())


def test_run_refuses_an_unreadable_file(tmp_path: Path):
    with pytest.raises(
        PipelineError, match="pipeline is not valid: cannot read pipeline"
    ):
        run_local(tmp_path / "none.json", {}, Fake())


def test_run_refuses_an_unsupported_type():
    data = good()
    acts(data)[0]["type"] = "Wait"
    with pytest.raises(
        PipelineError,
        match="activity a has type Wait, which the local run does not support",
    ):
        run_local(data, {}, Fake())


def test_run_refuses_an_unknown_parameter():
    with pytest.raises(PipelineError, match="unknown pipeline parameter nope"):
        run_local(good(), {"nope": "1"}, Fake())


def test_run_needs_parameters_without_a_default():
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"type": "string"}
    with pytest.raises(PipelineError, match="missing pipeline parameter batch_id"):
        run_local(data, {}, Fake())
    assert run_local(data, {"batch_id": "z"}, Fake()).params == {"batch_id": "z"}


def test_run_without_a_parameters_block():
    data = good()
    del data["properties"]["parameters"]
    data["properties"]["activities"][0]["typeProperties"]["parameters"] = {}
    for item in acts(data):
        if item["type"] == "Fail":
            item["typeProperties"]["message"] = "broke"
    assert run_local(data, {}, Fake()).params == {}


def test_input_is_not_changed():
    data = good()
    before = copy.deepcopy(data)
    run_local(data, {}, Fake())
    assert data == before
    assert check(data) == []


def test_short_message_cases():
    assert short(RuntimeError("")) == "RuntimeError"
    assert len(short(RuntimeError("x" * 500))) == 200


def test_number_parameter_is_passed_as_is():
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"limit": 5}
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"limit": 5})
