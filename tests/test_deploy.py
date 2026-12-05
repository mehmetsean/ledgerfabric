import copy
import inspect
import io
import json
import re
import runpy
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest
from fabric_cicd._parameter._utils import validate_parameter_file
from hypothesis import given, settings
from hypothesis import strategies as st

from ledgerfabric import deploy
from ledgerfabric.deploy import (
    Api,
    DeployError,
    check_parameters,
    check_schedule,
    checked_plan,
    item_folders,
    load_file,
    main,
    parse_json,
    parse_yaml,
    plan_lines,
    real_api,
    replace_text,
)
from ledgerfabric.deploy import (
    deploy as run_deploy,
)
from ledgerfabric.items import GUID, Problem, check_workspace

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"
SCHEDULE = ROOT / "deploy" / "pl_ledger_daily.schedule.json"
ZERO = "00000000-0000-0000-0000-000000000000"
GUID_TEXT = "5b2f0c9e-3a41-4d7b-9c1e-6f8a2d4b7e10"
PIPE = "pl_ledger_daily.DataPipeline"
BAD_JSON = "the JSON text is not valid or repeats a key"
KEY = "$.properties.parameters.environment.defaultValue"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    target = tmp_path / "ws"
    shutil.copytree(WORKSPACE, target)
    shutil.copytree(ROOT / "deploy", tmp_path / "deploy")
    return target


def good() -> dict[str, Any]:
    data = load_file(WORKSPACE / "parameter.yml", parse_yaml)
    assert isinstance(data, dict)
    return data


def found(problems: list[Problem]) -> list[tuple[str, str]]:
    return [(p.path, p.rule) for p in problems]


def test_shipped_parameter_file_is_clean_and_has_both_sections() -> None:
    data = good()
    assert list(data) == ["find_replace", "key_value_replace"]
    assert len(data["find_replace"]) == 1
    assert len(data["key_value_replace"]) == 1
    assert check_parameters(data, WORKSPACE) == []


def test_shipped_parameter_file_holds_no_real_id_or_secret() -> None:
    text = (WORKSPACE / "parameter.yml").read_text(encoding="utf-8")
    assert re.findall(GUID.pattern, text) == [ZERO]
    assert deploy.SECRET_WORDS.search(text) is None


def test_workspace_checker_accepts_the_parameter_file() -> None:
    assert check_workspace(WORKSPACE) == []


def test_not_a_mapping_and_unknown_section(root: Path) -> None:
    assert found(check_parameters([], root)) == [("parameter.yml", "shape")]
    assert found(check_parameters(None, root)) == [("parameter.yml", "shape")]
    data = good()
    data["spark_pool"] = []
    assert found(check_parameters(data, root)) == [("parameter.yml", "section")]


def test_section_and_entry_must_have_the_right_type(root: Path) -> None:
    data = good()
    data["find_replace"] = {}
    assert found(check_parameters(data, root)) == [("find_replace", "section_type")]
    data = good()
    data["find_replace"] = ["text"]
    assert found(check_parameters(data, root)) == [("find_replace[0]", "entry_type")]


def test_missing_and_unknown_keys(root: Path) -> None:
    data = good()
    del data["find_replace"][0]["find_value"]
    del data["find_replace"][0]["item_name"]
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "missing_key", "missing find_value"),
        Problem("find_replace[0]", "missing_key", "missing item_name"),
    ]
    data = good()
    data["key_value_replace"][0]["find_value"] = "x"
    assert check_parameters(data, root) == [
        Problem("key_value_replace[0]", "unknown_key", "unknown key find_value")
    ]
    data = good()
    data["key_value_replace"][0][5] = "x"
    assert found(check_parameters(data, root)) == [
        ("key_value_replace[0]", "unknown_key")
    ]


def test_find_text_must_be_text(root: Path) -> None:
    for bad in ["", "  ", 7, None]:
        data = good()
        data["find_replace"][0]["find_value"] = bad
        assert found(check_parameters(data, root)) == [("find_replace[0]", "text")]


def test_regex_flag(root: Path) -> None:
    data = good()
    data["find_replace"][0]["is_regex"] = "false"
    assert check_parameters(data, root) == []
    data["find_replace"][0]["is_regex"] = "False"
    assert check_parameters(data, root) == []
    for bad in ["true", "no", False, True, None, 0]:
        data["find_replace"][0]["is_regex"] = bad
        assert found(check_parameters(data, root)) == [("find_replace[0]", "regex")]
    message = check_parameters(data, root)[0].message
    assert message == 'is_regex must be absent or the text "false" (any letter case)'


def test_replace_value_environments(root: Path) -> None:
    data = good()
    data["find_replace"][0]["replace_value"] = "x"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "replace_type")]
    data = good()
    del data["find_replace"][0]["replace_value"]["PROD"]
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "environment", "missing PROD")
    ]
    data = good()
    data["find_replace"][0]["replace_value"]["DEV"] = "x"
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "environment", "unknown environment DEV")
    ]
    data = good()
    data["find_replace"][0]["replace_value"][3] = "x"
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "environment", "unknown environment 3")
    ]


def test_replace_values_must_be_text_without_ids_or_secrets(root: Path) -> None:
    cases = [
        (7, "value_type"),
        ("  ", "value_type"),
        (GUID_TEXT, "real_id"),
        (GUID_TEXT.upper(), "real_id"),
        (f"https://example.test/groups/{GUID_TEXT}/items", "real_id"),
        (f"  {GUID_TEXT}  ", "real_id"),
        (f"{ZERO} and {GUID_TEXT}", "real_id"),
        (GUID_TEXT.replace("-", ""), "real_id"),
        (f"abfss://{GUID_TEXT.replace('-', '').upper()}@x.test", "real_id"),
        ("my Password", "secret_word"),
        ("a-token-1", "secret_word"),
        ("client_secret", "secret_word"),
    ]
    for value, rule in cases:
        data = good()
        data["find_replace"][0]["replace_value"]["PPE"] = value
        assert found(check_parameters(data, root)) == [("find_replace[0]", rule)], value
    data = good()
    data["find_replace"][0]["replace_value"]["PPE"] = ZERO
    assert check_parameters(data, root) == []
    data["find_replace"][0]["replace_value"]["PPE"] = f"https://example.test/{ZERO}"
    assert check_parameters(data, root) == []
    for fine in ["0" * 32, "a" * 31, "a" * 33, "a" * 40]:
        data["find_replace"][0]["replace_value"]["PPE"] = fine
        assert check_parameters(data, root) == [], fine
    data["find_replace"][0]["replace_value"]["PPE"] = "ppe " + GUID_TEXT[:8]
    assert check_parameters(data, root) == []


def test_item_type_and_name_must_exist(root: Path) -> None:
    for bad in ["Report", None, 3]:
        data = good()
        data["find_replace"][0]["item_type"] = bad
        assert found(check_parameters(data, root)) == [("find_replace[0]", "item_type")]
    for bad in ["nope", "../x", "a/b", "a\\b", ".hidden", None, 3, "pl_ledger_daily "]:
        data = good()
        data["find_replace"][0]["item_name"] = bad
        assert found(check_parameters(data, root)) == [("find_replace[0]", "item_name")]
    data = good()
    data["find_replace"][0]["item_type"] = "Notebook"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "item_name")]


def test_item_name_must_not_be_a_link(root: Path, tmp_path: Path) -> None:
    other = tmp_path / "other.DataPipeline"
    shutil.copytree(root / PIPE, other)
    shutil.rmtree(root / PIPE)
    (root / PIPE).symlink_to(other, target_is_directory=True)
    assert found(check_parameters(good(), root)) == [
        ("find_replace[0]", "item_name"),
        ("key_value_replace[0]", "item_name"),
    ]


def test_search_text_must_be_in_the_item(root: Path) -> None:
    data = good()
    data["find_replace"][0]["find_value"] = "text that is in no file"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "not_found")]
    data = good()
    data["find_replace"][0]["item_name"] = "eh_ledger"
    data["find_replace"][0]["item_type"] = "Eventhouse"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "not_found")]


def test_search_skips_the_platform_file(root: Path) -> None:
    platform = root / PIPE / ".platform"
    assert "pl_ledger_daily" in platform.read_text(encoding="utf-8")
    data = good()
    data["find_replace"][0]["find_value"] = "pl_ledger_daily"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "not_found")]
    data = good()
    data["key_value_replace"][0]["find_key"] = "$.metadata.displayName"
    assert found(check_parameters(data, root)) == [
        ("key_value_replace[0]", "not_found")
    ]


def test_hits_in_the_platform_file_are_not_counted(root: Path) -> None:
    assert hits(root) == 5
    platform = root / PIPE / ".platform"
    platform.write_text(platform.read_text(encoding="utf-8") + ZERO, encoding="utf-8")
    (root / PIPE / "copy.platform").write_text(ZERO, encoding="utf-8")
    assert hits(root) == 5


def test_item_name_letter_case_must_match(root: Path) -> None:
    data = good()
    data["find_replace"][0]["item_name"] = "PL_LEDGER_DAILY"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "item_name")]
    data = good()
    data["key_value_replace"][0]["item_type"] = "datapipeline"
    assert found(check_parameters(data, root)) == [
        ("key_value_replace[0]", "item_type")
    ]


def test_find_key_form_and_presence(root: Path) -> None:
    for bad in ["properties.x", "$", "$..a", "$.a[0]", "$.a b", "$.1a", "$.a."]:
        data = good()
        data["key_value_replace"][0]["find_key"] = bad
        assert found(check_parameters(data, root)) == [
            ("key_value_replace[0]", "key_form")
        ], bad
    for bad in [
        "$.properties.nope",
        "$.properties.parameters.environment.defaultValue.x",
    ]:
        data = good()
        data["key_value_replace"][0]["find_key"] = bad
        assert found(check_parameters(data, root)) == [
            ("key_value_replace[0]", "not_found")
        ], bad


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (b"{not json", "the JSON text is not valid or repeats a key"),
        (b"\xef\xbb\xbf{}", "the JSON text is not valid or repeats a key"),
        (b"[" * 100000, "the JSON text is not valid or repeats a key"),
        (b'{"a": 1, "a": 2}', "the JSON text is not valid or repeats a key"),
        (b"\xff", "cannot read"),
        (b" " * (1024 * 1024 + 1), "cannot read"),
    ],
)
def test_find_key_reports_a_json_file_that_did_not_parse(
    root: Path, content: bytes, message: str
) -> None:
    (root / PIPE / "pipeline-content.json").write_bytes(content)
    data = good()
    del data["find_replace"]
    problems = check_parameters(data, root)
    assert found(problems) == [("key_value_replace[0]", "parse")]
    assert "pipeline-content.json" in problems[0].message
    assert message in problems[0].message


def test_find_key_skips_a_folder_with_a_json_name(root: Path) -> None:
    (root / PIPE / "a.json").mkdir()
    assert check_parameters(good(), root) == []


def test_problem_text_is_exact(root: Path) -> None:
    data = good()
    data["find_replace"][0]["replace_value"]["PPE"] = GUID_TEXT
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "real_id", "replacement looks like it holds an id")
    ]
    data["find_replace"][0]["replace_value"]["PPE"] = "token"
    assert check_parameters(data, root) == [
        Problem("find_replace[0]", "secret_word", "replacement looks secret")
    ]


def test_two_problems_are_both_reported_and_sorted(root: Path) -> None:
    data = good()
    data["key_value_replace"][0]["replace_value"]["PPE"] = 1
    data["find_replace"][0]["replace_value"]["PROD"] = 2
    assert found(check_parameters(data, root)) == [
        ("find_replace[0]", "value_type"),
        ("key_value_replace[0]", "value_type"),
    ]


def test_search_text_must_hold_no_id_or_secret(root: Path) -> None:
    cases = [
        ("find_replace", "find_value", f"x {GUID_TEXT} y", "real_id"),
        ("find_replace", "find_value", "the password", "secret_word"),
        ("key_value_replace", "find_key", "$.a.token", "secret_word"),
    ]
    for section, key, value, rule in cases:
        data = good()
        data[section][0][key] = value
        label = f"{section}[0]"
        assert (label, rule) in found(check_parameters(data, root)), value


def test_empty_mapping_is_reported(root: Path) -> None:
    assert check_parameters({}, root) == [
        Problem("parameter.yml", "shape", "the file has no section")
    ]


@pytest.mark.parametrize("environment", ["PPE", "PROD"])
def test_fabric_cicd_validator_accepts_the_shipped_file(environment: str) -> None:
    assert validate_parameter_file(str(WORKSPACE), environment=environment) is True


@pytest.mark.parametrize("kind", ["empty mapping", "boolean regex"])
def test_fabric_cicd_validator_and_ours_both_refuse(root: Path, kind: str) -> None:
    path = root / "parameter.yml"
    text = path.read_text(encoding="utf-8")
    if kind == "empty mapping":
        text = "{}\n"
    else:
        old = '    item_type: "DataPipeline"\n'
        text = text.replace(old, "    is_regex: false\n" + old, 1)
    path.write_text(text, encoding="utf-8")
    assert validate_parameter_file(str(root), environment="PPE") is False
    assert check_parameters(parse_yaml(text), root) != []


def test_second_entry_is_numbered_and_checked(root: Path) -> None:
    data = good()
    data["find_replace"].append(copy.deepcopy(data["find_replace"][0]))
    data["find_replace"][1]["find_value"] = ""
    assert found(check_parameters(data, root)) == [("find_replace[1]", "text")]


def test_replace_text_hand_examples() -> None:
    assert replace_text("a-b-a", "a", "x") == "x-b-x"
    assert replace_text("none", "a", "x") == "none"
    assert replace_text("", "a", "x") == ""
    assert replace_text("aaa", "a", "aa") == "aaaaaa"
    assert replace_text("aaa", "a", "aa") != replace_text(
        replace_text("aaa", "a", "aa"), "a", "aa"
    )


def test_replace_text_can_run_twice_when_the_result_forms_the_search_text() -> None:
    once = replace_text("aab", "ab", "b")
    assert once == "ab"
    assert replace_text(once, "ab", "b") == "b"


def test_an_empty_replacement_is_refused_because_it_is_not_idempotent() -> None:
    once = "aabb".replace("ab", "")
    assert once == "ab"
    assert once.replace("ab", "") == ""
    expected = "search text and replacement must not be empty"
    for find, replace in [("ab", ""), ("", "x")]:
        with pytest.raises(DeployError, match=re.escape(expected)):
            replace_text("aabb", find, replace)


@settings(max_examples=60, deadline=None)
@given(
    text=st.text(alphabet="ab-0 ", max_size=40),
    find=st.text(alphabet="ab-", min_size=1, max_size=4),
    replace=st.text(alphabet="xyz.$", min_size=1, max_size=4),
)
def test_property_6_model_is_idempotent_without_shared_characters(
    text: str, find: str, replace: str
) -> None:
    once = replace_text(text, find, replace)
    assert replace_text(once, find, replace) == once
    assert find not in once


@settings(max_examples=60, deadline=None)
@given(text=st.text(alphabet="ab-0 ", max_size=40))
def test_property_6_with_the_shipped_pair(text: str) -> None:
    once = replace_text(text + ZERO, ZERO, "$workspace.$id")
    assert once.endswith("$workspace.$id")
    assert replace_text(once, ZERO, "$workspace.$id") == once


def test_parse_yaml_errors_are_clean() -> None:
    with pytest.raises(DeployError, match=re.escape("the YAML text is not valid")):
        parse_yaml("a: [1")
    with pytest.raises(
        DeployError, match=re.escape("duplicate key a in the YAML text")
    ):
        parse_yaml("a: 1\nb: 2\na: 3\n")
    with pytest.raises(
        DeployError, match=re.escape("duplicate key a in the YAML text")
    ):
        parse_yaml("top:\n  a: 1\n  a: 2\n")
    unreadable = "the YAML text holds a key or value we cannot read"
    single = "a YAML key must be a single value"
    for text in ["? [1]\n: 2\n", "? {a: 1}\n: 2\n", "top:\n  ? [1]\n  : 2\n"]:
        with pytest.raises(DeployError, match=re.escape(single)):
            parse_yaml(text)
    with pytest.raises(DeployError, match=re.escape("the YAML text is not valid")):
        parse_yaml("a: &a {x: 1}\nb: {<<: *a}\n")
    for text in [
        "[" * 5000,
        "a: 2027-13-45",
        "a: !!int x",
        "a: !!bool foo",
        "a: !!timestamp x",
        "a: !!float ''",
        "? 0x" + "f" * 5000 + "\n: 1\n",
    ]:
        with pytest.raises(DeployError, match=re.escape(unreadable)):
            parse_yaml(text)
    assert parse_yaml("") is None
    assert parse_yaml("a: 1\nb: 2\n") == {"a": 1, "b": 2}


@settings(max_examples=80, deadline=None)
@given(text=st.text(max_size=60))
def test_parse_yaml_never_raises_anything_else(text: str) -> None:
    try:
        parse_yaml(text)
    except DeployError:
        pass


@settings(max_examples=150, deadline=None)
@given(
    tag=st.sampled_from(["int", "float", "bool", "timestamp", "null", "binary", "map"]),
    value=st.text(alphabet="0123456789abfoxT:-+._ '", max_size=12),
)
def test_parse_yaml_tagged_values_never_raise_anything_else(
    tag: str, value: str
) -> None:
    try:
        parse_yaml(f"a: !!{tag} {value}")
    except DeployError:
        pass


def test_alias_bomb_in_a_key_is_refused_before_it_is_expanded() -> None:
    lines = ["a0: &a0 [x, x, x, x, x, x, x, x, x]"]
    for level in range(1, 10):
        inner = ", ".join([f"*a{level - 1}"] * 9)
        lines.append(f"a{level}: &a{level} [{inner}]")
    text = "\n".join([*lines, "? *a9", ": 1"])
    assert len(text) < 700
    expected = "a YAML key must be a single value"
    with pytest.raises(DeployError, match=re.escape(expected)):
        parse_yaml(text)


def test_parse_json_errors_are_clean() -> None:
    with pytest.raises(DeployError, match=re.escape(BAD_JSON)):
        parse_json("{")
    with pytest.raises(DeployError, match=re.escape(BAD_JSON)):
        parse_json("[" * 100000)
    assert parse_json('{"a": 1}') == {"a": 1}
    for text in ['{"a": 1, "a": 2}', '{"b": {"a": 1, "a": 2}}', "\ufeff{}"]:
        with pytest.raises(DeployError, match=re.escape(BAD_JSON)):
            parse_json(text)


def exact_target(folder: Path) -> Path:
    target = folder / "target.yml"
    target.write_text("a: 1\n", encoding="utf-8")
    return target


def test_load_file_errors_are_clean(tmp_path: Path) -> None:
    expected = "cannot read {} as small UTF-8 text"
    with pytest.raises(DeployError, match=re.escape(expected.format("none.yml"))):
        load_file(tmp_path / "none.yml", parse_yaml)
    bad = tmp_path / "bad.yml"
    bad.write_bytes(b"\xff\xfe\x00")
    with pytest.raises(DeployError, match=re.escape(expected.format("bad.yml"))):
        load_file(bad, parse_yaml)
    big = tmp_path / "big.yml"
    big.write_text("a: " + "x" * deploy.MAX_FILE_BYTES, encoding="utf-8")
    with pytest.raises(DeployError, match=re.escape(expected.format("big.yml"))):
        load_file(big, parse_yaml)
    over = tmp_path / "over.yml"
    over.write_text("a: " + "x" * (deploy.MAX_FILE_BYTES - 2), encoding="utf-8")
    with pytest.raises(DeployError, match=re.escape(expected.format("over.yml"))):
        load_file(over, parse_yaml)
    link = tmp_path / "link.yml"
    link.symlink_to(exact_target(tmp_path))
    with pytest.raises(DeployError, match=re.escape(expected.format("link.yml"))):
        load_file(link, parse_yaml)
    folder = tmp_path / "dir.yml"
    folder.mkdir()
    with pytest.raises(DeployError, match=re.escape(expected.format("dir.yml"))):
        load_file(folder, parse_yaml)
    exact = tmp_path / "exact.yml"
    exact.write_text("a: " + "x" * (deploy.MAX_FILE_BYTES - 3), encoding="utf-8")
    assert load_file(exact, parse_yaml) == {"a": "x" * (deploy.MAX_FILE_BYTES - 3)}


def hits(root: Path) -> int:
    line = next(x for x in checked_plan(root, good(), "PPE") if x.startswith("replace"))
    return int(line.split(": ")[1].split(" ")[0])


def test_plan_lines_for_both_environments_match_hand_derived_text() -> None:
    zero_hits = (
        (WORKSPACE / PIPE / "pipeline-content.json")
        .read_text(encoding="utf-8")
        .count(ZERO)
    )
    assert zero_hits == 5
    for env in ["PPE", "PROD"]:
        assert checked_plan(WORKSPACE, good(), env) == [
            f"environment {env}",
            "publish Eventhouse eh_ledger",
            "publish Environment env_ledgerfabric",
            "publish KQLDatabase kdb_events",
            "publish Lakehouse ledger (shell only)",
            "publish Notebook nb_bronze_load",
            "publish Notebook nb_gold_build",
            "publish Notebook nb_maintenance",
            "publish Notebook nb_quality",
            "publish Notebook nb_silver_merge",
            "publish Notebook nb_stream_events",
            "publish DataPipeline pl_ledger_daily",
            "publish KQLQueryset qs_events",
            "publish Warehouse wh_ledger (shell only, no DDL)",
            f"replace in {PIPE}: 5 hit(s) of {ZERO} with $workspace.$id",
            f"set in {PIPE}: {KEY} from DEV to {env}",
            "bindings: fabric-cicd replaces the notebook lakehouse and"
            " environment ids itself, so no replace line shows them",
            "unpublish orphans: needs a live workspace, not run",
            "not run: nothing is sent to Fabric",
        ]


def test_the_plan_marks_every_shipped_kind_fabric_cicd_publishes_as_a_shell() -> None:
    from fabric_cicd import constants

    shipped = {folder.suffix.removeprefix(".") for folder in item_folders(WORKSPACE)}
    assert shipped & set(constants.SHELL_ONLY_PUBLISH) == {"Lakehouse", "Warehouse"}
    assert deploy.SHELL_ONLY == {
        "Lakehouse": " (shell only)",
        "Warehouse": " (shell only, no DDL)",
    }
    assert "Notebook" not in constants.SHELL_ONLY_PUBLISH


def test_plan_counts_hits_in_the_files(root: Path) -> None:
    before = hits(root)
    (root / PIPE / "extra.txt").write_text(ZERO + ZERO, encoding="utf-8")
    assert hits(root) == before + 2


def test_plan_uses_the_value_of_the_chosen_environment(root: Path) -> None:
    data = good()
    data["key_value_replace"][0]["replace_value"]["PROD"] = "LIVE"
    assert checked_plan(root, data, "PROD")[-4].endswith("from DEV to LIVE")
    assert checked_plan(root, data, "PPE")[-4].endswith("from DEV to PPE")


def test_plan_ignores_non_item_folders_and_files(root: Path) -> None:
    before = checked_plan(root, good(), "PPE")
    (root / "notes.txt").write_text("x", encoding="utf-8")
    (root / "folder.Report").mkdir()
    (root / "plain").mkdir()
    assert checked_plan(root, good(), "PPE") == before


def bindings_lines(root: Path) -> list[str]:
    plan = checked_plan(root, good(), "PPE")
    return [line for line in plan if line.startswith("bindings:")]


def set_meta(folder: Path, deps: object) -> None:
    meta = json.dumps({"dependencies": deps}, indent=2).splitlines()
    head = "\n".join(
        ["# METADATA ********************", ""] + [f"# META {line}" for line in meta]
    )
    (folder / "notebook-content.py").write_text(head + "\n", encoding="utf-8")


def notebooks(root: Path) -> list[Path]:
    return sorted(root.glob("*.Notebook"))


def test_plan_names_both_bindings_for_the_shipped_notebooks() -> None:
    assert bindings_lines(WORKSPACE) == [
        "bindings: fabric-cicd replaces the notebook lakehouse and"
        " environment ids itself, so no replace line shows them"
    ]


def test_plan_has_no_bindings_line_without_notebooks(root: Path) -> None:
    for folder in notebooks(root):
        shutil.rmtree(folder)
    plan = checked_plan(root, good(), "PPE")
    assert not any(line.startswith("bindings") for line in plan)
    assert plan[-2:] == [
        "unpublish orphans: needs a live workspace, not run",
        "not run: nothing is sent to Fabric",
    ]


def test_plan_has_no_bindings_line_for_notebooks_without_bindings(
    root: Path,
) -> None:
    for folder in notebooks(root):
        set_meta(folder, {})
    assert bindings_lines(root) == []
    assert [p.rule for p in check_workspace(root)].count("lakehouse_binding") == 6


def test_plan_names_only_the_bindings_the_notebooks_hold(root: Path) -> None:
    lake = {"default_lakehouse": GUID_TEXT}
    env = {"environmentId": GUID_TEXT}
    for folder in notebooks(root):
        set_meta(folder, {"lakehouse": lake, "environment": "x"})
    assert bindings_lines(root) == [
        "bindings: fabric-cicd replaces the notebook lakehouse ids itself,"
        " so no replace line shows them"
    ]
    for folder in notebooks(root):
        set_meta(folder, {"lakehouse": {"default_lakehouse": ""}, "environment": env})
    assert bindings_lines(root) == [
        "bindings: fabric-cicd replaces the notebook environment ids itself,"
        " so no replace line shows them"
    ]


def test_plan_skips_notebook_sources_it_cannot_read(root: Path) -> None:
    first, second, third, *rest = notebooks(root)
    (first / "notebook-content.py").unlink()
    (first / "notebook-content.sql").write_text("SELECT 1\n", encoding="utf-8")
    (second / "notebook-content.py").unlink()
    (second / "notebook-content.py").mkdir()
    (third / "notebook-content.py").write_text(
        "# METADATA\n# META [\n", encoding="utf-8"
    )
    for folder in rest:
        set_meta(folder, [])
    assert bindings_lines(root) == []


def test_plan_refuses_bad_input(root: Path) -> None:
    with pytest.raises(
        DeployError, match=re.escape("environment must be one of PPE, PROD")
    ):
        checked_plan(root, good(), "DEV")
    data = good()
    data["find_replace"][0]["find_value"] = ""
    with pytest.raises(DeployError, match=re.escape("1 problem(s) in parameter.yml")):
        checked_plan(root, data, "PPE")
    with pytest.raises(DeployError, match=re.escape("1 problem(s) in parameter.yml")):
        checked_plan(root, [], "PPE")


def test_plan_lines_refuse_an_entry_without_an_item(root: Path) -> None:
    data = good()
    data["find_replace"][0]["item_name"] = "nope"
    with pytest.raises(
        DeployError, match=re.escape("a parameter entry points to a missing item")
    ):
        plan_lines(root, data, "PPE")


def test_check_schedule_accepts_the_shipped_file() -> None:
    data = load_file(SCHEDULE, parse_json)
    assert data["enabled"] is False
    assert check_schedule(data, WORKSPACE) == []


def schedule() -> dict[str, Any]:
    data = load_file(SCHEDULE, parse_json)
    assert isinstance(data, dict)
    return data


def test_check_schedule_rules() -> None:
    cases: list[tuple[str, Any, str, str]] = [
        ("item", "nope", "schedule", "item"),
        ("item", 4, "schedule", "item"),
        ("jobType", "Notebook", "schedule", "job_type"),
        ("enabled", "yes", "schedule", "enabled"),
        ("enabled", 1, "schedule", "enabled"),
        ("extra", 1, "schedule", "unknown_key"),
        ("configuration", [], "configuration", "shape"),
    ]
    for key, value, path, rule in cases:
        data = schedule()
        data[key] = value
        assert found(check_schedule(data, WORKSPACE)) == [(path, rule)], key
    assert found(check_schedule([], WORKSPACE)) == [("schedule", "shape")]


def test_check_schedule_configuration_rules() -> None:
    cases: list[tuple[str, Any, str]] = [
        ("type", "Weekly", "type"),
        ("localTimeZoneId", "", "zone"),
        ("localTimeZoneId", 5, "zone"),
        ("startDateTime", "2028-01-01T00:00:00", "window"),
        ("startDateTime", "2027-12-31T00:00:00", "window"),
        ("startDateTime", "soon", "window"),
        ("endDateTime", 5, "window"),
        ("startDateTime", "2027-01-01T00:00:00+00:00", "window"),
        ("endDateTime", "2027-12-31T00:00:00Z", "window"),
        ("times", [], "times"),
        ("times", "06:00", "times"),
        ("times", [6], "times"),
        ("times", ["6:00"], "times"),
        ("times", ["24:00"], "times"),
        ("times", ["06:60"], "times"),
        ("extra", 1, "unknown_key"),
    ]
    for key, value, rule in cases:
        data = schedule()
        data["configuration"][key] = value
        assert found(check_schedule(data, WORKSPACE)) == [("configuration", rule)], key
    data = schedule()
    data["configuration"]["times"] = ["00:00", "23:59"]
    data["configuration"]["startDateTime"] = "2027-01-01T00:00:00Z"
    data["configuration"]["endDateTime"] = "2027-12-31T00:00:00+00:00"
    assert check_schedule(data, WORKSPACE) == []


class Log:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def api(self) -> Api:
        def workspace(**kwargs: Any) -> str:
            self.calls.append(("workspace", kwargs))
            return "space"

        def publish(space: Any) -> None:
            self.calls.append(("publish", space))

        def unpublish(space: Any) -> None:
            self.calls.append(("unpublish", space))

        return Api(workspace, publish, unpublish)


def test_deploy_publishes_with_the_expected_arguments() -> None:
    log = Log()
    run_deploy(log.api(), WORKSPACE, "PPE", GUID_TEXT, "credential")
    assert log.calls == [
        (
            "workspace",
            {
                "repository_directory": str(WORKSPACE),
                "item_type_in_scope": [
                    "DataPipeline",
                    "Environment",
                    "Eventhouse",
                    "KQLDatabase",
                    "KQLQueryset",
                    "Lakehouse",
                    "Notebook",
                    "Warehouse",
                ],
                "environment": "PPE",
                "workspace_id": GUID_TEXT,
                "token_credential": "credential",
            },
        ),
        ("publish", "space"),
    ]


def test_deploy_removes_orphans_only_when_asked_and_after_publish() -> None:
    log = Log()
    run_deploy(log.api(), WORKSPACE, "PROD", GUID_TEXT, None, remove_orphans=True)
    assert [name for name, _ in log.calls] == ["workspace", "publish", "unpublish"]
    assert log.calls[0][1]["environment"] == "PROD"
    assert log.calls[2] == ("unpublish", "space")


def test_deploy_stops_before_any_call_on_bad_input(root: Path) -> None:
    log = Log()
    with pytest.raises(DeployError, match=re.escape("environment must be one of")):
        run_deploy(log.api(), root, "DEV", GUID_TEXT, None)
    with pytest.raises(DeployError, match=re.escape("workspace_id is not a GUID")):
        run_deploy(log.api(), root, "PPE", "my-workspace", None)
    with pytest.raises(DeployError, match=re.escape("workspace_id is not a GUID")):
        run_deploy(log.api(), root, "PPE", GUID_TEXT + "x", None)
    with pytest.raises(
        DeployError, match=re.escape("workspace_id is the all-zero placeholder")
    ):
        run_deploy(log.api(), root, "PPE", ZERO, None)
    (root / "parameter.yml").write_text("find_replace: 5\n", encoding="utf-8")
    with pytest.raises(DeployError, match=re.escape("1 problem(s) in parameter.yml")):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    (root / "parameter.yml").unlink()
    with pytest.raises(
        DeployError, match=re.escape("cannot read parameter.yml as small UTF-8 text")
    ):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    assert log.calls == []


def test_deploy_stops_on_item_folder_problems(root: Path) -> None:
    (root / "nb_gold_build.Notebook" / ".platform").unlink()
    log = Log()
    with pytest.raises(
        DeployError, match=re.escape("1 problem(s) in the item folders")
    ):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    assert log.calls == []


def test_deploy_and_main_report_a_missing_or_renamed_schedule(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = root.parent / "deploy"
    (folder / "pl_ledger_daily.schedule.json").rename(folder / "old.schedule.json")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "deploy/old.schedule.json schedule file_name: item must equal the file name",
        "deploy/pl_ledger_daily.schedule.json missing: this pipeline needs the file",
    ]
    log = Log()
    expected = "2 problem(s) in the schedule files"
    with pytest.raises(DeployError, match=re.escape(expected)):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    shutil.rmtree(folder)
    assert main([str(root)]) == 1
    assert "schedule.json missing:" in capsys.readouterr().out
    assert log.calls == []


def test_a_schedule_cannot_point_at_another_pipeline(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = root.parent / "deploy"
    shutil.copy(folder / "pl_ledger_daily.schedule.json", folder / "pl_b.schedule.json")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out == (
        "deploy/pl_b.schedule.json schedule file_name: item must equal the file name\n"
    )


def test_a_schedule_that_is_not_a_mapping_names_the_file(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (root.parent / "deploy" / "b.schedule.json").write_text("[]", encoding="utf-8")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out == (
        "deploy/b.schedule.json schedule shape: the file must hold a mapping\n"
    )


def test_other_files_in_the_deploy_folder_are_not_read(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = root.parent / "deploy"
    (folder / "notes.txt").write_text("not json {", encoding="utf-8")
    (folder / "b.schedule.json.bak").write_text("[]", encoding="utf-8")
    assert main([str(root), "PPE"]) == 0
    assert "deploy/" not in capsys.readouterr().out


def test_a_schedule_with_a_repeated_key_is_refused(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = root.parent / "deploy" / "pl_ledger_daily.schedule.json"
    text = path.read_text(encoding="utf-8")
    old = '"enabled": false,'
    path.write_text(text.replace(old, old + ' "enabled": true,'), encoding="utf-8")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out == (
        "deploy plan failed: pl_ledger_daily.schedule.json:"
        " the JSON text is not valid or repeats a key\n"
    )


def test_schedule_file_and_item_letter_case_must_match(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = root.parent / "deploy"
    path = folder / "pl_ledger_daily.schedule.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    data["item"] = "PL_LEDGER_DAILY"
    path.rename(folder / "PL_LEDGER_DAILY.schedule.json")
    upper = folder / "PL_LEDGER_DAILY.schedule.json"
    upper.write_text(json.dumps(data), encoding="utf-8")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "deploy/PL_LEDGER_DAILY.schedule.json schedule item:"
        " no pipeline with this name",
        "deploy/pl_ledger_daily.schedule.json missing: this pipeline needs the file",
    ]


def test_deploy_folder_and_parameter_file_letter_case_must_match(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (root.parent / "deploy").rename(root.parent / "Deploy")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out == (
        "deploy/pl_ledger_daily.schedule.json missing: this pipeline needs the file\n"
    )
    (root / "parameter.yml").rename(root / "Parameter.yml")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out == (
        "deploy plan failed: cannot read parameter.yml as small UTF-8 text\n"
    )
    log = Log()
    expected = "cannot read parameter.yml as small UTF-8 text"
    with pytest.raises(DeployError, match=re.escape(expected)):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    assert log.calls == []


@pytest.mark.parametrize(
    "name",
    [".hidden.Notebook", ".cache", "x\npublish Notebook y.Notebook", "a\u2028b"],
)
def test_hidden_or_unprintable_folders_stop_plan_and_deploy(
    root: Path, name: str, capsys: pytest.CaptureFixture[str]
) -> None:
    (root / name).mkdir()
    expected = "hidden or unprintable folder name: "
    with pytest.raises(DeployError, match=re.escape(expected)):
        checked_plan(root, good(), "PPE")
    log = Log()
    with pytest.raises(DeployError, match=re.escape(expected)):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    assert log.calls == []
    assert main([str(root)]) == 1
    out = capsys.readouterr().out
    assert len(out.split("\n")) == 2
    assert out.startswith(f"deploy plan failed: {expected}")


def test_printed_problems_cannot_forge_lines(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (root.parent / "deploy" / "a\nb.schedule.json").write_text("[]", encoding="utf-8")
    assert main([str(root)]) == 1
    assert capsys.readouterr().out.count("\n") == 1


def test_main_refuses_extra_arguments(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([str(WORKSPACE), "PPE", "--execute"]) == 1
    assert capsys.readouterr().out == (
        "deploy plan failed: use at most a folder and an environment\n"
    )


def test_deploy_checks_the_schedule_content(root: Path) -> None:
    path = root.parent / "deploy" / "pl_ledger_daily.schedule.json"
    data = schedule()
    data["jobType"] = "Notebook"
    path.write_text(json.dumps(data), encoding="utf-8")
    log = Log()
    expected = "1 problem(s) in the schedule files"
    with pytest.raises(DeployError, match=re.escape(expected)):
        run_deploy(log.api(), root, "PPE", GUID_TEXT, None)
    assert log.calls == []


def test_real_api_matches_the_wrapper_calls() -> None:
    import fabric_cicd

    api = real_api()
    assert api.workspace is fabric_cicd.FabricWorkspace
    assert api.publish is fabric_cicd.publish_all_items
    assert api.unpublish is fabric_cicd.unpublish_all_orphan_items
    log = Log()
    run_deploy(log.api(), WORKSPACE, "PPE", GUID_TEXT, "credential", True)
    (_, kwargs), (_, published), (_, removed) = log.calls
    signature = inspect.signature(api.workspace)
    signature.bind(**kwargs)
    assert set(kwargs) <= set(signature.parameters)
    inspect.signature(api.publish).bind(published)
    inspect.signature(api.unpublish).bind(removed)


def test_main_prints_the_plan_for_both_environments(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main([str(WORKSPACE)]) == 0
    text = capsys.readouterr().out
    assert text.count("environment PPE") == 1
    assert text.count("environment PROD") == 1
    assert text.index("environment PPE") < text.index("environment PROD")
    assert text.count("not run: nothing is sent to Fabric") == 2
    assert main([str(WORKSPACE), "PROD"]) == 0
    only = capsys.readouterr().out
    assert "environment PPE" not in only
    assert "from DEV to PROD" in only


def test_main_reports_problems_and_errors(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (root / "parameter.yml").write_text(
        "find_replace:\n  - find_value: x\n", encoding="utf-8"
    )
    assert main([str(root)]) == 1
    out = capsys.readouterr().out
    assert "find_replace[0] missing_key: missing replace_value" in out
    assert main([str(root / "none")]) == 1
    assert "deploy plan failed: cannot read parameter.yml" in capsys.readouterr().out
    assert main([str(WORKSPACE), "DEV"]) == 1
    assert "deploy plan failed: environment must be one of" in capsys.readouterr().out


def test_main_checks_schedule_files_next_to_the_workspace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    shutil.copytree(WORKSPACE, tmp_path / "ws")
    shutil.copytree(ROOT / "deploy", tmp_path / "deploy")
    (tmp_path / "deploy" / "a.schedule.json").write_text(
        json.dumps({"item": "nope"}), encoding="utf-8"
    )
    assert main([str(tmp_path / "ws")]) == 1
    assert "schedule item: no pipeline with this name" in capsys.readouterr().out
    (tmp_path / "deploy" / "a.schedule.json").write_text("{", encoding="utf-8")
    assert main([str(tmp_path / "ws")]) == 1
    assert capsys.readouterr().out == (
        f"deploy plan failed: a.schedule.json: {BAD_JSON}\n"
    )


def test_main_defaults_to_workspace_and_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(ROOT)
    assert main([]) == 0
    assert "environment PPE" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", ["deploy", "workspace", "PPE"])
    assert main() == 0
    assert "environment PROD" not in capsys.readouterr().out


def test_module_runs_as_a_script(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["deploy", str(WORKSPACE), "PROD"])
    with pytest.raises(SystemExit) as stop:
        runpy.run_path(deploy.__file__, run_name="__main__")
    assert stop.value.code == 0
    assert "environment PROD" in capsys.readouterr().out


def test_plan_skips_large_files_inside_an_item(root: Path) -> None:
    before = hits(root)
    big = ZERO + "x" * deploy.MAX_FILE_BYTES
    (root / PIPE / "big.txt").write_text(big, encoding="utf-8")
    assert hits(root) == before


def test_plan_skips_folders_and_binary_files_inside_an_item(root: Path) -> None:
    before = hits(root)
    (root / PIPE / "sub").mkdir()
    (root / PIPE / "blob.bin").write_bytes(b"\xff" + ZERO.encode())
    assert hits(root) == before


def test_hidden_item_folders_are_refused(root: Path) -> None:
    shutil.copytree(root / PIPE, root / ".hidden.DataPipeline")
    data = good()
    data["find_replace"][0]["item_name"] = ".hidden"
    assert found(check_parameters(data, root)) == [("find_replace[0]", "item_name")]


def test_deploy_doc_lists_every_rule_and_the_real_plan() -> None:
    doc = (ROOT / "docs" / "deploy.md").read_text(encoding="utf-8")
    source = (ROOT / "src" / "ledgerfabric" / "deploy.py").read_text(encoding="utf-8")
    rules = set(re.findall(r'Problem\(\s*[^,]+,\s*"(\w+)"', source))
    assert len(rules) >= 17
    assert [rule for rule in sorted(rules) if f"`{rule}`" not in doc] == []
    block = doc.split("```\n")[1]
    assert block.splitlines() == checked_plan(WORKSPACE, good(), "PPE")
    assert "\nplan:\n" in (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "make plan" in doc


def test_plan_reports_an_unlistable_folder(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(deploy, "list_dir", lambda folder: None)
    expected = f"cannot list the folder that holds {PIPE}"
    with pytest.raises(DeployError, match=re.escape(expected)):
        checked_plan(root, good(), "PPE")
    with pytest.raises(
        DeployError, match=re.escape("cannot list the workspace folder")
    ):
        plan_lines(root, good(), "PPE")
    out = io.StringIO()
    assert main([str(root)], out) == 1
    expected = "deploy plan failed: cannot list the folder that holds parameter.yml\n"
    assert out.getvalue() == expected


@settings(max_examples=15, deadline=None)
@given(
    folder_mode=st.sampled_from([0o000, 0o111, 0o444, 0o555, 0o755]),
    file_mode=st.sampled_from([0o000, 0o222, 0o444, 0o644]),
    root_mode=st.sampled_from([0o000, 0o555, 0o755]),
)
def test_checks_never_raise_on_odd_permissions(
    folder_mode: int, file_mode: int, root_mode: int
) -> None:
    with tempfile.TemporaryDirectory() as name:
        base = Path(name) / "ws"
        shutil.copytree(WORKSPACE, base)
        files = [p for p in (base / PIPE).rglob("*") if p.is_file()]
        for path in files:
            path.chmod(file_mode)
        (base / PIPE).chmod(folder_mode)
        base.chmod(root_mode)
        try:
            check_parameters(good(), base)
            checked_plan(base, good(), "PPE")
        except DeployError:
            pass
        finally:
            base.chmod(0o755)
            (base / PIPE).chmod(0o755)
