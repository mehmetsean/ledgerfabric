import copy
import json
import os
import random
import re
import time
import types
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from ledgerfabric import pipeline
from ledgerfabric.pipeline import (
    CONDITIONS,
    MAX_ACTIVITIES,
    MAX_BYTES,
    MAX_DEPENDS,
    TRIGGER_EXPR,
    PipelineError,
    PipelineRun,
    check,
    clean,
    procedure_key,
    run_local,
    short,
    step,
    topological_order,
    validate,
)

Data = dict[str, Any]
ROOT = Path(__file__).resolve().parent.parent
PIPELINE = ROOT / "workspace" / "pl_ledger_daily.DataPipeline" / "pipeline-content.json"


def depend(name: str, condition: str = "Succeeded") -> Data:
    return {"activity": name, "dependencyConditions": [condition]}


def task(name: str, after: str | None = None) -> Data:
    expression = {"value": "@pipeline().parameters.batch_id", "type": "Expression"}
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [depend(after)] if after else [],
        "typeProperties": {
            "notebookId": "id-" + name,
            "parameters": {"batch_id": {"value": expression, "type": "string"}},
        },
    }


def fail(name: str, after: str) -> Data:
    return {
        "name": name,
        "type": "Fail",
        "dependsOn": [depend(after, "Failed")],
        "typeProperties": {
            "message": "broke @{pipeline().parameters.batch_id}",
            "errorCode": "E1",
        },
    }


def good() -> Data:
    activities = [task("a"), task("b", "a"), fail("fa", "a"), fail("fb", "b")]
    parameters = {"batch_id": {"type": "string", "defaultValue": "b1"}}
    return {"properties": {"parameters": parameters, "activities": activities}}


def acts(data: Data) -> list[Data]:
    found: list[Data] = data["properties"]["activities"]
    return found


class Fake:
    def __init__(self, broken: set[str] | None = None) -> None:
        self.broken = broken or set()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, notebook_id: str, params: dict[str, Any]) -> int:
        self.calls.append((notebook_id, params))
        if notebook_id in self.broken:
            raise RuntimeError("boom\nsecond line")
        return 7


def statuses(run: PipelineRun) -> dict[str, str]:
    return {r.activity: r.status for r in run.records}


def refuse(message: str) -> Any:
    return pytest.raises(PipelineError, match=re.escape(message))


def test_good_pipeline_has_no_problems() -> None:
    assert validate(good()) == []


def test_repo_pipeline_is_valid_and_ordered() -> None:
    assert validate(PIPELINE) == []
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    names = [a["name"] for a in acts(data)]
    assert names == [
        "nb_bronze_load",
        "nb_silver_merge",
        "nb_gold_build",
        "wh_load_ledger",
        "nb_quality",
        "fail_bronze",
        "fail_silver",
        "fail_gold",
        "fail_warehouse",
        "fail_quality",
    ]
    assert list(data["properties"]["parameters"]) == ["batch_id", "environment"]
    order = topological_order(acts(data))
    assert order.index("nb_bronze_load") < order.index("nb_silver_merge")
    assert order.index("nb_silver_merge") < order.index("nb_gold_build")
    assert order.index("nb_gold_build") < order.index("wh_load_ledger")
    assert order.index("wh_load_ledger") < order.index("nb_quality")


def test_missing_file(tmp_path: Path) -> None:
    assert validate(tmp_path / "none.json") == [
        "cannot read pipeline: No such file or directory"
    ]


def test_invalid_path() -> None:
    assert validate(Path("a\0b")) == ["cannot read pipeline: invalid path"]


def test_symlink_is_refused(tmp_path: Path) -> None:
    target = tmp_path / "real.json"
    target.write_text(json.dumps(good()), encoding="utf-8")
    link = tmp_path / "link.json"
    link.symlink_to(target)
    assert validate(link) == ["pipeline is not a regular file"]


def test_folder_is_refused(tmp_path: Path) -> None:
    assert validate(tmp_path) == ["pipeline is not a regular file"]


def test_fifo_is_refused_without_blocking(tmp_path: Path) -> None:
    fifo = tmp_path / "fifo.json"
    os.mkfifo(fifo)
    assert validate(fifo) == ["pipeline is not a regular file"]


def test_oversized_file_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "big.json"
    path.write_bytes(b" " * (MAX_BYTES + 1))
    assert validate(path) == [f"pipeline is larger than {MAX_BYTES} bytes"]
    path.write_bytes(b" " * MAX_BYTES)
    assert validate(path) == [
        "pipeline is not valid JSON: Expecting value: "
        "line 1 column 1000001 (char 1000000)"
    ]


def test_read_error_is_clean(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "p.json"
    path.write_text("{}", encoding="utf-8")

    def broken(fd: int) -> os.stat_result:
        raise OSError(5, "Input/output error")

    fake_os = types.SimpleNamespace(**vars(os))
    fake_os.fstat = broken
    monkeypatch.setattr(pipeline, "os", fake_os)
    assert validate(path) == ["cannot read pipeline: Input/output error"]


def test_bad_utf8(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_bytes(b"\xff\xfe\x00")
    assert validate(path) == ["pipeline is not valid UTF-8"]


def test_bad_json(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text("{", encoding="utf-8")
    assert validate(path) == [
        "pipeline is not valid JSON: "
        "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
    ]


def test_duplicate_keys_are_refused(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text('{"properties": {}, "properties": {}}', encoding="utf-8")
    assert validate(path) == ["pipeline is not valid JSON: duplicate key 'properties'"]


def test_nested_too_deep(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text("[" * 100000, encoding="utf-8")
    assert validate(path) == ["pipeline is not valid JSON: nested too deep"]


def test_not_an_object(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text("[]", encoding="utf-8")
    assert validate(path) == ["pipeline must be a JSON object"]


def test_file_input_is_accepted(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text(json.dumps(good()), encoding="utf-8")
    assert validate(path) == []


def test_clean_escapes_and_truncates() -> None:
    value = "\x1b[31m" + "\u202e" + "x" * 500
    shown = clean(value)
    assert shown == "\\x1b[31m\\u202e" + "x" * 74 + "..."
    assert "\x1b" not in shown
    assert "\u202e" not in shown
    assert clean("plain") == "plain"
    assert clean("a\u2028b") == "a\\u2028b"
    assert clean("x" * 10, 10) == "x" * 10


def test_hostile_text_is_escaped_in_every_problem() -> None:
    evil = "\x1b[31m\u202e" + "y" * 300
    data = good()
    acts(data)[1]["name"] = evil
    acts(data)[3]["dependsOn"] = [depend(evil, "Failed")]
    acts(data)[0]["dependsOn"] = [depend("zz" + evil)]
    for problem in validate(data):
        assert "\x1b" not in problem
        assert "\u202e" not in problem
        assert len(problem) < 400
    assert validate(data) != []


def test_hostile_text_is_escaped_in_run_errors() -> None:
    evil = "\x1b[31m\u202e"
    with refuse("unknown pipeline parameter \\x1b[31m\\u202e"):
        run_local(good(), {evil: "1"}, Fake())
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": "@" + evil}
    run = run_local(data, {}, Fake())
    assert run.records[0].message == (
        "expression @\\x1b[31m\\u202e is not supported by the local run"
    )


@pytest.mark.parametrize("data", [{}, {"properties": []}])
def test_properties_missing(data: Data) -> None:
    assert validate(data) == ["pipeline needs a properties object"]


@pytest.mark.parametrize("value", [None, [], "x"])
def test_activities_missing(value: Any) -> None:
    assert validate({"properties": {"activities": value}}) == [
        "properties needs a non-empty activities list"
    ]


def test_too_many_activities() -> None:
    items = [task("t" + str(i)) for i in range(MAX_ACTIVITIES + 1)]
    assert validate({"properties": {"activities": items}}) == [
        f"pipeline has more than {MAX_ACTIVITIES} activities"
    ]


def test_parameters_not_an_object() -> None:
    data = good()
    data["properties"]["parameters"] = []
    assert validate(data) == [
        "properties.parameters must be an object",
        "activity a uses undeclared parameter batch_id",
        "activity b uses undeclared parameter batch_id",
        "activity fa uses undeclared parameter batch_id",
        "activity fb uses undeclared parameter batch_id",
    ]


def test_parameter_spec_not_an_object() -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = "x"
    assert validate(data) == ["parameter batch_id must be an object"]


@pytest.mark.parametrize("kind", ["text", 5, ["string"]])
def test_parameter_unknown_type(kind: Any) -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"type": kind}
    assert validate(data) == [f"parameter batch_id has unknown type {kind}"]


@pytest.mark.parametrize(
    "kind, value",
    [
        ("string", 5),
        ("string", None),
        ("int", "5"),
        ("int", True),
        ("int", 1.5),
        ("float", "1"),
        ("float", False),
        ("float", float("nan")),
        ("float", float("inf")),
        ("bool", 1),
        ("array", {}),
        ("object", []),
    ],
)
def test_parameter_default_must_fit_the_type(kind: str, value: Any) -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"type": kind, "defaultValue": value}
    assert validate(data) == [f"parameter batch_id defaultValue is not of type {kind}"]


@pytest.mark.parametrize(
    "kind, value",
    [
        ("string", "x"),
        ("int", 5),
        ("float", 1.5),
        ("float", 2),
        ("bool", True),
        ("array", [1]),
        ("object", {"a": 1}),
    ],
)
def test_parameter_default_of_the_right_type_passes(kind: str, value: Any) -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"type": kind, "defaultValue": value}
    assert validate(data) == []


def test_parameter_type_defaults_to_string() -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"defaultValue": 5}
    assert validate(data) == ["parameter batch_id defaultValue is not of type string"]


def test_activity_not_an_object() -> None:
    data = good()
    acts(data).append("x")  # type: ignore[arg-type]
    assert validate(data) == ["activity 4 must be an object"]


@pytest.mark.parametrize("name", [None, 5, "  "])
def test_activity_without_name(name: Any) -> None:
    data = good()
    acts(data)[0]["name"] = name
    assert validate(data) == ["activity 0 needs a name"]


def test_activity_without_type() -> None:
    data = good()
    del acts(data)[0]["type"]
    assert validate(data) == ["activity a needs a type"]


def test_duplicate_names() -> None:
    data = good()
    acts(data)[1]["name"] = "a"
    assert validate(data) == ["activity name a is used twice"]


def test_depends_on_not_a_list() -> None:
    data = good()
    acts(data)[1]["dependsOn"] = {}
    assert validate(data) == ["activity b dependsOn must be a list"]


def test_too_many_depends_entries() -> None:
    data = good()
    acts(data)[1]["dependsOn"] = [depend("a")] * (MAX_DEPENDS + 1)
    assert validate(data) == [
        f"activity b has more than {MAX_DEPENDS} dependsOn entries"
    ]


@pytest.mark.parametrize("entry", ["a", {}, {"activity": 3}])
def test_depends_entry_without_activity(entry: Any) -> None:
    data = good()
    acts(data)[1]["dependsOn"] = [entry]
    assert validate(data) == ["activity b has a dependsOn entry without an activity"]


@pytest.mark.parametrize("conditions", [None, [], "Succeeded"])
def test_depends_without_conditions(conditions: Any) -> None:
    data = good()
    acts(data)[1]["dependsOn"] = [{"activity": "a", "dependencyConditions": conditions}]
    assert validate(data) == ["activity b needs dependencyConditions on a"]


def test_unknown_condition() -> None:
    data = good()
    acts(data)[1]["dependsOn"] = [depend("a", "Done")]
    assert validate(data) == ["activity b has unknown condition Done on a"]


@pytest.mark.parametrize("position", [0, 1, 2])
@pytest.mark.parametrize("bad", ["Done", 7, None, ["Failed"], {"a": 1}])
def test_a_bad_condition_in_any_position(position: int, bad: Any) -> None:
    conditions: list[Any] = ["Succeeded", "Skipped", "Completed"]
    conditions[position] = bad
    data = good()
    acts(data)[1]["dependsOn"] = [{"activity": "a", "dependencyConditions": conditions}]
    assert validate(data) == [f"activity b has unknown condition {bad} on a"]


def test_several_conditions_in_one_entry() -> None:
    data = good()
    both = {"activity": "a", "dependencyConditions": ["Succeeded", "Failed"]}
    acts(data)[1]["dependsOn"] = [both]
    acts(data).pop(2)
    assert validate(data) == []
    two_bad = {"activity": "a", "dependencyConditions": ["x", "Succeeded", "y"]}
    acts(data)[1]["dependsOn"] = [two_bad]
    assert validate(data) == [
        "activity b has unknown condition x on a",
        "activity b has unknown condition y on a",
    ]


def test_every_condition_is_accepted() -> None:
    for condition in CONDITIONS:
        data = good()
        acts(data).append(task("c"))
        acts(data)[-1]["dependsOn"] = [depend("a", condition)]
        acts(data).append(fail("fc", "c"))
        assert validate(data) == []


def test_unknown_target() -> None:
    data = good()
    acts(data)[1]["dependsOn"] = [depend("zzz")]
    assert validate(data) == ["activity b depends on zzz, which does not exist"]


def test_cycle() -> None:
    data = good()
    acts(data)[0]["dependsOn"] = [depend("b")]
    assert validate(data) == [
        "dependency cycle: these activities never become ready: a, b, fa, fb"
    ]


def test_self_dependency() -> None:
    data = good()
    acts(data)[0]["dependsOn"] = [depend("a")]
    assert validate(data) == [
        "dependency cycle: these activities never become ready: a, b, fa, fb"
    ]


@pytest.mark.parametrize("key", ["message", "errorCode"])
@pytest.mark.parametrize("value", [None, "", " ", 4])
def test_fail_needs_message_and_code(key: str, value: Any) -> None:
    data = good()
    acts(data)[2]["typeProperties"][key] = value
    assert validate(data) == [f"Fail activity fa needs a {key}"]


def test_fail_without_type_properties() -> None:
    data = good()
    del acts(data)[2]["typeProperties"]
    assert validate(data) == [
        "Fail activity fa needs a message",
        "Fail activity fa needs a errorCode",
    ]


def test_task_without_failure_path() -> None:
    data = good()
    acts(data).pop()
    assert validate(data) == ["activity b has no failure path"]


def test_failure_path_needs_the_failed_condition() -> None:
    data = good()
    acts(data)[3]["dependsOn"] = [depend("b", "Completed")]
    assert validate(data) == ["activity b has no failure path"]


def test_notebook_needs_an_id() -> None:
    data = good()
    del acts(data)[0]["typeProperties"]["notebookId"]
    assert validate(data) == ["activity a needs a notebookId"]


def test_task_without_type_properties() -> None:
    data = good()
    del acts(data)[0]["typeProperties"]
    assert validate(data) == ["activity a needs a notebookId"]


def test_notebook_parameters_must_be_an_object() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = []
    assert validate(data) == ["activity a parameters must be an object"]


@pytest.mark.parametrize(
    "spec",
    [
        None,
        [],
        {"type": "string"},
        {"value": None},
        {"value": []},
        {"value": {"type": "Expression"}},
        {"value": {"value": None, "type": "Expression"}},
        {"value": {"value": 5}},
        {"value": {"value": {"value": "x"}}},
        float("nan"),
        {"value": float("inf")},
    ],
)
def test_a_malformed_notebook_parameter_is_refused(spec: Any) -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": spec}
    assert validate(data) == [
        "activity a parameter batch_id needs a text, number or true or false value"
    ]
    fake = Fake()
    with refuse("needs a text, number or true or false value"):
        run_local(data, {}, fake)
    assert fake.calls == []


@pytest.mark.parametrize(
    ("spec", "passed"),
    [
        ("x", "x"),
        (5, 5),
        (True, True),
        ({"value": 2.5, "type": "float"}, 2.5),
        ({"value": {"value": "x", "type": "Expression"}}, "x"),
    ],
)
def test_a_plain_notebook_parameter_is_passed(spec: Any, passed: Any) -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": spec}
    assert validate(data) == []
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"batch_id": passed})


def test_step_refuses_a_malformed_parameter() -> None:
    item = task("a")
    item["typeProperties"]["parameters"] = {"batch_id": {"type": "string"}}
    record = step(item, {"batch_id": "b1"}, Fake(), None, trigger="")
    assert record.status == "Failed"
    assert record.message == ("parameter needs a text, number or true or false value")


def test_other_task_types_need_only_a_failure_path() -> None:
    data = good()
    acts(data)[0]["type"] = "Wait"
    assert validate(data) == []


def test_undeclared_parameter_in_a_fail_message() -> None:
    data = good()
    acts(data)[2]["typeProperties"]["message"] = "x @{pipeline().parameters.nope}"
    assert validate(data) == ["activity fa uses undeclared parameter nope"]


def test_undeclared_parameter_in_a_notebook_expression() -> None:
    data = good()
    spec = acts(data)[0]["typeProperties"]["parameters"]["batch_id"]
    spec["value"]["value"] = "@pipeline().parameters.nope"
    assert validate(data) == ["activity a uses undeclared parameter nope"]


def test_undeclared_parameter_without_a_parameters_block() -> None:
    data = good()
    del data["properties"]["parameters"]
    assert validate(data) == [
        "activity a uses undeclared parameter batch_id",
        "activity b uses undeclared parameter batch_id",
        "activity fa uses undeclared parameter batch_id",
        "activity fb uses undeclared parameter batch_id",
    ]


def test_each_undeclared_name_is_reported_once_per_activity() -> None:
    data = good()
    text = "@{pipeline().parameters.n} @{pipeline().parameters.n}"
    acts(data)[2]["typeProperties"]["message"] = text
    assert validate(data) == ["activity fa uses undeclared parameter n"]


def test_problems_are_collected_together() -> None:
    data = good()
    acts(data)[2]["typeProperties"]["errorCode"] = ""
    acts(data).pop()
    assert validate(data) == [
        "activity b has no failure path",
        "Fail activity fa needs a errorCode",
    ]


def chain(size: int, extra: list[tuple[int, int]], seed: int) -> Data:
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
    return {
        "properties": {
            "parameters": {"batch_id": {"type": "string", "defaultValue": "x"}},
            "activities": activities,
        }
    }


@settings(max_examples=40, deadline=None)
@given(
    size=st.integers(min_value=2, max_value=8),
    pairs=st.lists(st.tuples(st.integers(0, 7), st.integers(0, 7)), max_size=10),
    seed=st.integers(0, 1000),
    pick=st.tuples(st.integers(0, 7), st.integers(0, 7)),
)
def test_random_acyclic_graphs_pass_and_a_back_edge_fails(
    size: int, pairs: list[tuple[int, int]], seed: int, pick: tuple[int, int]
) -> None:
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
    assert problems[0].startswith("dependency cycle: these activities never")


NAMES = ["a", "b", "c", "d"]
MESSAGES = [
    "boom",
    "boom @{pipeline().parameters.p}",
    "@{pipeline().parameters.q}",
    "x @pipeline().parameters.p",
    "@{pipeline().parameters.p.y}",
    "",
    "  ",
]


GOOD_CALLED = ("[dw].[p]", "dw.p")


@st.composite
def small_activity(draw: st.DrawFn) -> Data:
    kinds = ["TridentNotebook", "Fail", "Wait", "SqlServerStoredProcedure"]
    kind = draw(st.sampled_from(kinds))
    entries = draw(
        st.lists(
            st.fixed_dictionaries(
                {
                    "activity": st.sampled_from(NAMES + ["zz"]),
                    "dependencyConditions": st.lists(
                        st.sampled_from([*CONDITIONS, "Bad"]), max_size=3
                    ),
                }
            ),
            max_size=3,
        )
    )
    item: Data = {"name": draw(st.sampled_from(NAMES)), "type": kind}
    item["dependsOn"] = entries
    if kind == "Fail":
        item["typeProperties"] = {
            "message": draw(st.sampled_from(MESSAGES)),
            "errorCode": draw(st.sampled_from(["E", ""])),
        }
    elif kind == "SqlServerStoredProcedure":
        called = draw(st.sampled_from(["[dw].[p]", "dw.p", "p", "", "[dw].[p] "]))
        item["typeProperties"] = {"storedProcedureName": called}
    elif draw(st.booleans()):
        item["typeProperties"] = {"notebookId": "n"}
    return item


def reference_ok(items: list[Data]) -> bool:
    names = [i["name"] for i in items]
    if len(set(names)) != len(names):
        return False
    reach: dict[str, set[str]] = {n: set() for n in names}
    for item in items:
        for entry in item["dependsOn"]:
            wanted = entry["dependencyConditions"]
            if entry["activity"] not in names or not wanted:
                return False
            if any(c not in CONDITIONS for c in wanted):
                return False
            reach[item["name"]].add(entry["activity"])
    moved = True
    while moved:
        moved = False
        for name in names:
            for other in list(reach[name]):
                if not reach[other] <= reach[name]:
                    reach[name] |= reach[other]
                    moved = True
    if any(name in reach[name] for name in names):
        return False
    for item in items:
        props = item.get("typeProperties", {})
        if item["type"] == "Fail":
            if not props.get("message", "").strip() or not props.get("errorCode"):
                return False
            if ".parameters.q" in props["message"]:
                return False
            rest = props["message"].replace("@{pipeline().parameters.p}", "")
            if "@pipeline(" in rest or "@{" in rest:
                return False
            continue
        guarded = any(
            entry["activity"] == item["name"]
            and "Failed" in entry["dependencyConditions"]
            for other in items
            for entry in other["dependsOn"]
        )
        if not guarded:
            return False
        if item["type"] == "TridentNotebook" and "notebookId" not in props:
            return False
        called = props.get("storedProcedureName")
        if item["type"] == "SqlServerStoredProcedure" and called not in GOOD_CALLED:
            return False
    return True


@settings(max_examples=150, deadline=None)
@given(st.lists(small_activity(), min_size=1, max_size=5))
def test_validator_agrees_with_a_naive_reference(items: list[Data]) -> None:
    data = {
        "properties": {
            "parameters": {"p": {"type": "string"}},
            "activities": items,
        }
    }
    assert (validate(data) == []) == reference_ok(items)


leaf = (
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False)
    | st.text(max_size=12)
)
anything = st.recursive(
    leaf,
    lambda inner: (
        st.lists(inner, max_size=4)
        | st.dictionaries(st.text(max_size=8), inner, max_size=4)
    ),
    max_leaves=25,
)
keys = st.sampled_from(
    ["name", "type", "dependsOn", "typeProperties", "activity", "dependencyConditions"]
)
shaped = st.dictionaries(keys, anything, max_size=5)
shaped_pipeline = st.builds(
    lambda params, items: {"properties": {"parameters": params, "activities": items}},
    anything,
    st.lists(shaped | anything, max_size=5),
)


@settings(max_examples=200, deadline=None)
@given(st.one_of(shaped_pipeline, anything.map(lambda v: {"properties": v})))
def test_validate_and_run_never_raise_on_random_shapes(data: Data) -> None:
    problems = validate(data)
    assert all(isinstance(p, str) for p in problems)
    try:
        run_local(data, {}, Fake())
    except PipelineError:
        pass


@pytest.fixture(scope="module")
def scratch(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("random_files")


@settings(
    max_examples=100,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(st.one_of(st.text(max_size=200), st.binary(max_size=200)))
def test_validate_and_run_never_raise_on_arbitrary_files(
    scratch: Path, content: str | bytes
) -> None:
    path = scratch / "p.json"
    if isinstance(content, str):
        path.write_text(content, encoding="utf-8")
    else:
        path.write_bytes(content)
    problems = validate(path)
    assert all(isinstance(p, str) for p in problems)
    try:
        run_local(path, {}, Fake())
    except PipelineError:
        pass


def test_large_capped_graph_with_duplicate_entries_is_fast() -> None:
    items: list[Data] = []
    half = MAX_ACTIVITIES // 2
    for i in range(half):
        item = task(f"t{i}", f"t{i - 1}" if i else None)
        if i:
            item["dependsOn"] = [depend(f"t{i - 1}")] * (MAX_DEPENDS // 2)
        items.append(item)
        items.append(fail(f"f{i}", f"t{i}"))
    data = {
        "properties": {
            "parameters": {"batch_id": {"type": "string", "defaultValue": "x"}},
            "activities": items,
        }
    }
    start = time.perf_counter()
    assert validate(data) == []
    run = run_local(data, {}, Fake())
    assert time.perf_counter() - start < 5
    assert len(run.records) == MAX_ACTIVITIES
    assert run.exit_code == 0
    back = copy.deepcopy(data)
    acts(back)[0]["dependsOn"] = [depend(f"t{half - 1}")] * MAX_DEPENDS
    start = time.perf_counter()
    [problem] = validate(back)
    assert time.perf_counter() - start < 5
    assert problem.startswith("dependency cycle")


def test_run_success_skips_the_failure_branches() -> None:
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


def test_run_failure_takes_the_failed_branch() -> None:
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


def test_run_failure_in_the_second_step() -> None:
    run = run_local(good(), {}, Fake({"id-b"}))
    assert statuses(run) == {
        "a": "Succeeded",
        "b": "Failed",
        "fa": "Skipped",
        "fb": "Failed",
    }


def test_completed_and_skipped_conditions() -> None:
    data = good()
    acts(data).append(task("c"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Completed")]
    acts(data).append(task("d"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Skipped")]
    acts(data).extend([fail("fc", "c"), fail("fd", "d")])
    run = run_local(data, {}, Fake({"id-b"}))
    assert statuses(run)["c"] == "Succeeded"
    assert statuses(run)["d"] == "Skipped"
    run = run_local(data, {}, Fake({"id-a"}))
    assert statuses(run)["c"] == "Skipped"
    assert statuses(run)["d"] == "Succeeded"
    run = run_local(data, {}, Fake())
    assert statuses(run)["c"] == "Succeeded"
    assert statuses(run)["d"] == "Skipped"


def test_skipped_branch_runs_when_the_dependency_is_skipped() -> None:
    data = good()
    acts(data).append(task("e"))
    acts(data)[-1]["dependsOn"] = [depend("b", "Skipped")]
    acts(data).append(fail("fe", "e"))
    run = run_local(data, {}, Fake({"id-a"}))
    assert statuses(run)["e"] == "Succeeded"


def test_literal_notebook_parameter() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": "fixed"}
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"batch_id": "fixed"})


def test_text_form_in_a_notebook_parameter() -> None:
    data = good()
    text = "run @{pipeline().parameters.batch_id}"
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": text}
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"batch_id": "run b1"})


def test_unsupported_expression_fails_the_step() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"batch_id": "@utcnow()"}
    run = run_local(data, {}, Fake())
    assert run.records[0].status == "Failed"
    assert (
        run.records[0].message
        == "expression @utcnow() is not supported by the local run"
    )


def test_a_failing_fail_message_keeps_the_trace() -> None:
    item = fail("fa", "a")
    item["typeProperties"]["message"] = "x @{pipeline().parameters.nope}"
    record = step(item, {}, Fake(), trigger="")
    assert record.status == "Failed"
    assert record.error_code == "E1"
    assert record.message == "'nope'"


def test_a_message_naming_an_undeclared_parameter_is_refused_before_running() -> None:
    data = good()
    acts(data)[2]["typeProperties"]["message"] = "@{pipeline().parameters.nope}"
    with refuse("pipeline is not valid: activity fa uses undeclared parameter nope"):
        run_local(data, {}, Fake())


def test_run_from_a_file(tmp_path: Path) -> None:
    path = tmp_path / "p.json"
    path.write_text(json.dumps(good()), encoding="utf-8")
    assert run_local(path, {}, Fake()).exit_code == 0


def test_run_refuses_an_invalid_pipeline() -> None:
    data = good()
    acts(data).pop()
    with refuse("pipeline is not valid: activity b has no failure path"):
        run_local(data, {}, Fake())


def test_run_refuses_an_unreadable_file(tmp_path: Path) -> None:
    with refuse(
        "pipeline is not valid: cannot read pipeline: No such file or directory"
    ):
        run_local(tmp_path / "none.json", {}, Fake())


def test_run_refuses_an_unsupported_type() -> None:
    data = good()
    acts(data)[0]["type"] = "Wait"
    with refuse("activity a has type Wait, which the local run does not support"):
        run_local(data, {}, Fake())


def procedure(name: str, after: str) -> Data:
    return {
        "name": name,
        "type": "SqlServerStoredProcedure",
        "dependsOn": [depend(after)],
        "typeProperties": {"storedProcedureName": "[dw].[load]"},
    }


def with_procedure() -> Data:
    data = good()
    acts(data).extend([procedure("p", "b"), fail("fp", "p")])
    return data


class FakeProcedure:
    def __init__(self, broken: bool = False) -> None:
        self.broken = broken
        self.calls: list[str] = []

    def __call__(self, called: str) -> tuple[int, str]:
        self.calls.append(called)
        if self.broken:
            raise RuntimeError("proc broke\nsecond line")
        return 5, "twin note"


def test_pipeline_with_a_procedure_activity_is_valid() -> None:
    assert validate(with_procedure()) == []


BAD_PROCEDURE_NAMES = [
    None,
    "",
    "  ",
    5,
    True,
    ["dw", "load"],
    "load",
    "[load]",
    "a.b.c",
    "[dw].[load]\n",
    " [dw].[load]",
    "[dw].load]",
    "[dw.[load]",
    "[[dw]].[load]",
    "[dw].[lo ad]",
    "[..].[load]",
    "dw/x.load",
    "dw.",
    ".load",
    "[dw].[l\u00f6ad]",
    "@pipeline().parameters.p",
    "[dw].[@{pipeline().parameters.p}]",
]


@pytest.mark.parametrize("value", BAD_PROCEDURE_NAMES)
def test_procedure_activity_needs_a_two_part_name(value: Any) -> None:
    data = with_procedure()
    acts(data)[4]["typeProperties"]["storedProcedureName"] = value
    assert validate(data) == [
        "activity p needs a storedProcedureName like [schema].[name]"
    ]


def test_procedure_activity_without_type_properties_is_a_problem() -> None:
    data = with_procedure()
    del acts(data)[4]["typeProperties"]
    assert validate(data) == [
        "activity p needs a storedProcedureName like [schema].[name]"
    ]


@pytest.mark.parametrize(
    "called, expected",
    [
        ("[dw].[load]", ("dw", "load")),
        ("dw.load", ("dw", "load")),
        ("[dw].load", ("dw", "load")),
        ("dw.[Load_2]", ("dw", "Load_2")),
    ],
)
def test_procedure_key_reads_bracketed_and_plain_names(
    called: str, expected: tuple[str, str]
) -> None:
    assert procedure_key(called) == expected
    data = with_procedure()
    acts(data)[4]["typeProperties"]["storedProcedureName"] = called
    assert validate(data) == []


def test_procedure_note_is_cleaned_and_cut() -> None:
    def noisy(called: str) -> tuple[int, str]:
        return 1, "a\x1b[31m" + "b" * 300

    run = run_local(with_procedure(), {}, Fake(), run_procedure=noisy)
    record = next(r for r in run.records if r.activity == "p")
    assert record.message == "a\\x1b[31m" + "b" * 194 + "..."


def test_procedure_activity_needs_a_failure_path() -> None:
    data = with_procedure()
    del acts(data)[-1]
    assert validate(data) == ["activity p has no failure path"]


def test_run_refuses_a_procedure_without_a_procedure_runner() -> None:
    with refuse("activity p has type SqlServerStoredProcedure, which the local run"):
        run_local(with_procedure(), {}, Fake())


def test_procedure_activity_runs_and_records_rows_and_note() -> None:
    proc = FakeProcedure()
    run = run_local(with_procedure(), {}, Fake(), run_procedure=proc)
    record = next(r for r in run.records if r.activity == "p")
    assert (record.status, record.rows, record.message) == ("Succeeded", 5, "twin note")
    assert proc.calls == ["[dw].[load]"]
    assert statuses(run)["fp"] == "Skipped"
    assert run.exit_code == 0


def test_procedure_failure_takes_its_failure_branch() -> None:
    run = run_local(with_procedure(), {}, Fake(), run_procedure=FakeProcedure(True))
    assert statuses(run)["p"] == "Failed"
    assert statuses(run)["fp"] == "Failed"
    record = next(r for r in run.records if r.activity == "p")
    assert record.message == "proc broke"
    assert run.exit_code == 1


def test_procedure_step_without_a_runner_fails_the_step() -> None:
    item = acts(with_procedure())[4]
    record = step(item, {}, Fake(), trigger="")
    assert (record.status, record.message) == ("Failed", "no procedure runner")


def test_run_refuses_an_unknown_parameter() -> None:
    with refuse("unknown pipeline parameter nope"):
        run_local(good(), {"nope": "1"}, Fake())


def test_run_refuses_a_parameter_of_the_wrong_type() -> None:
    with refuse("pipeline parameter batch_id is not of type string"):
        run_local(good(), {"batch_id": 5}, Fake())
    data = good()
    data["properties"]["parameters"]["n"] = {"type": "int", "defaultValue": 1}
    with refuse("pipeline parameter n is not of type int"):
        run_local(data, {"n": True}, Fake())
    data["properties"]["parameters"]["x"] = {"type": "float", "defaultValue": 1.5}
    with refuse("pipeline parameter x is not of type float"):
        run_local(data, {"x": float("nan")}, Fake())
    assert run_local(data, {"n": 3}, Fake()).params == {
        "batch_id": "b1",
        "n": 3,
        "x": 1.5,
    }


def test_run_needs_parameters_without_a_default() -> None:
    data = good()
    data["properties"]["parameters"]["batch_id"] = {"type": "string"}
    with refuse("missing pipeline parameter batch_id"):
        run_local(data, {}, Fake())
    assert run_local(data, {"batch_id": "z"}, Fake()).params == {"batch_id": "z"}


def test_run_without_a_parameters_block() -> None:
    data = good()
    del data["properties"]["parameters"]
    for item in acts(data):
        if item["type"] == "TridentNotebook":
            item["typeProperties"]["parameters"] = {}
        if item["type"] == "Fail":
            item["typeProperties"]["message"] = "broke"
    assert run_local(data, {}, Fake()).params == {}


def test_input_is_not_changed() -> None:
    data = good()
    before = copy.deepcopy(data)
    run_local(data, {}, Fake())
    assert data == before
    assert check(data) == []


def test_short_message_cases() -> None:
    assert short(RuntimeError("")) == "RuntimeError"
    assert len(short(RuntimeError("x" * 500))) == 203


def test_number_parameter_is_passed_as_is() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"] = {"limit": 5}
    fake = Fake()
    run_local(data, {}, fake)
    assert fake.calls[0] == ("id-a", {"limit": 5})


NESTED = [
    "@pipeline().parameters.p.y",
    "@pipeline().parameters.p.y.z",
    "@pipeline().parameters.p['y']",
    "@pipeline().parameters['p']",
    "@{pipeline().parameters.p.y}",
    "@{pipeline().parameters.p['y']}",
    "x @pipeline().parameters.p",
    "x @pipeline().parameters.p y",
    "@{pipeline().parameters.p} and @{pipeline().parameters.p.y}",
    "@{pipeline()}",
    "@{other}",
]


def with_parameter(data: Data) -> Data:
    data["properties"]["parameters"]["p"] = {"type": "string", "defaultValue": "v"}
    return data


@pytest.mark.parametrize("text", NESTED)
def test_unsupported_expression_in_a_fail_message(text: str) -> None:
    data = with_parameter(good())
    acts(data)[2]["typeProperties"]["message"] = text
    assert validate(data) == [f"activity fa has an unsupported expression: {text}"]
    with refuse(
        f"pipeline is not valid: activity fa has an unsupported expression: {text}"
    ):
        run_local(data, {}, Fake())


@pytest.mark.parametrize("text", NESTED)
def test_unsupported_expression_in_a_notebook_parameter(text: str) -> None:
    data = with_parameter(good())
    acts(data)[0]["typeProperties"]["parameters"] = {"p": text}
    assert validate(data) == [f"activity a has an unsupported expression: {text}"]
    spec = {"value": {"value": text, "type": "Expression"}, "type": "string"}
    acts(data)[0]["typeProperties"]["parameters"] = {"p": spec}
    assert validate(data) == [f"activity a has an unsupported expression: {text}"]


def test_whole_expression_form_is_not_allowed_in_a_fail_message() -> None:
    data = with_parameter(good())
    text = "@pipeline().parameters.p"
    acts(data)[2]["typeProperties"]["message"] = text
    assert validate(data) == [f"activity fa has an unsupported expression: {text}"]


def test_supported_forms_pass_and_fill() -> None:
    data = with_parameter(good())
    acts(data)[2]["typeProperties"]["message"] = "a @{pipeline().parameters.p} b"
    acts(data)[0]["typeProperties"]["parameters"] = {
        "whole": "@pipeline().parameters.p",
        "text": "x @{pipeline().parameters.p} @{pipeline().parameters.batch_id}",
    }
    assert validate(data) == []
    fake = Fake()
    run_local(data, {"p": "@{not a template}"}, fake)
    assert fake.calls[0] == (
        "id-a",
        {"whole": "@{not a template}", "text": "x @{not a template} b1"},
    )


def test_fill_text_refuses_leftovers_when_called_directly() -> None:
    item = fail("fa", "a")
    item["typeProperties"]["message"] = "x @pipeline().parameters.p"
    record = step(item, {"p": "1"}, Fake(), trigger="")
    assert record.status == "Failed"
    assert record.message == "unsupported expression: x @pipeline().parameters.p"
    assert record.error_code == "E1"
    item = task("a")
    item["typeProperties"]["parameters"] = {"p": "@{pipeline().parameters.p.y}"}
    record = step(item, {"p": "1"}, Fake(), trigger="")
    assert record.message == "unsupported expression: @{pipeline().parameters.p.y}"


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, GeneratorExit])
def test_base_exception_keeps_the_partial_trace(error: type[BaseException]) -> None:
    class Stop:
        def __call__(self, notebook_id: str, params: dict[str, Any]) -> int:
            if notebook_id == "id-b":
                raise error()
            return 3

    trace: list[Any] = []
    with pytest.raises(error):
        run_local(good(), {}, Stop(), trace)
    assert [(r.activity, r.status) for r in trace] == [
        ("a", "Succeeded"),
        ("b", "Failed"),
    ]
    assert trace[1].message == f"interrupted: {error.__name__}"
    assert trace[0].rows == 3


def test_a_given_trace_is_the_run_record_list() -> None:
    trace: list[Any] = []
    run = run_local(good(), {}, Fake(), trace)
    assert run.records is trace
    assert len(trace) == 4


TRIGGERED = {"value": {"value": TRIGGER_EXPR, "type": "Expression"}, "type": "string"}


def test_the_repo_pipeline_passes_the_trigger_time_and_an_empty_default() -> None:
    data = json.loads(PIPELINE.read_text(encoding="utf-8"))
    assert data["properties"]["parameters"]["batch_id"] == {
        "type": "string",
        "defaultValue": "",
    }
    notebooks = [a for a in acts(data) if a["type"] == "TridentNotebook"]
    assert len(notebooks) == 4
    for item in notebooks:
        given = item["typeProperties"]["parameters"]
        assert given["trigger_time"] == TRIGGERED
        assert given["batch_id"]["value"]["value"] == "@pipeline().parameters.batch_id"


def test_the_trigger_time_is_passed_in_utc() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"]["trigger_time"] = TRIGGERED
    assert validate(data) == []
    fake = Fake()
    east = timezone(timedelta(hours=5))
    run_local(data, {}, fake, trigger_time=datetime(2027, 1, 2, 3, 4, 5, tzinfo=east))
    assert fake.calls[0] == (
        "id-a",
        {"batch_id": "b1", "trigger_time": "2027-01-01T22:04:05Z"},
    )
    assert fake.calls[1] == ("id-b", {"batch_id": "b1"})


def test_a_naive_trigger_time_is_refused() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"]["trigger_time"] = TRIGGERED
    fake = Fake()
    message = "trigger_time has no time zone; pass an aware datetime"
    with pytest.raises(PipelineError, match=f"^{re.escape(message)}$"):
        run_local(data, {}, fake, trigger_time=datetime(2027, 1, 2, 3, 4, 5))
    assert fake.calls == []


def test_the_trigger_time_defaults_to_now() -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"]["trigger_time"] = TRIGGERED
    fake = Fake()
    before = datetime.now(UTC).replace(microsecond=0)
    run_local(data, {}, fake)
    after = datetime.now(UTC)
    shown = fake.calls[0][1]["trigger_time"]
    assert re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", shown
    )
    moment = datetime.strptime(shown, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    assert before <= moment <= after


@pytest.mark.parametrize(
    "text",
    [
        "@pipeline().TriggerTime.x",
        "@pipeline().triggertime",
        "x @pipeline().TriggerTime",
        "@{pipeline().TriggerTime}",
    ],
)
def test_other_trigger_time_forms_are_refused(text: str) -> None:
    data = good()
    acts(data)[0]["typeProperties"]["parameters"]["trigger_time"] = text
    assert validate(data) == [f"activity a has an unsupported expression: {text}"]


def test_the_trigger_time_is_refused_in_a_fail_message() -> None:
    data = good()
    acts(data)[2]["typeProperties"]["message"] = TRIGGER_EXPR
    text = TRIGGER_EXPR
    assert validate(data) == [f"activity fa has an unsupported expression: {text}"]
