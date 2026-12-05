import json
import os
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from item_tools import (
    ENV_ID,
    FILES,
    LAKE,
    LAKE_ID,
    ZERO,
    meta,
    notebook_text,
    platform,
    write_item,
    write_platform,
)
from ledgerfabric import items
from ledgerfabric.items import (
    ITEM_TYPES,
    MAX_FILE_BYTES,
    MAX_PATH,
    Problem,
    check_workspace,
)

ROOT = Path(__file__).resolve().parent.parent


def rules(root: Path) -> list[tuple[str, str]]:
    return [(p.path, p.rule) for p in check_workspace(root)]


def test_valid_workspace_has_no_problems(tmp_path: Path):
    for index, kind in enumerate(sorted(FILES)):
        write_item(tmp_path, f"item{index}", kind)
    assert check_workspace(tmp_path) == []


def test_item_types_match_required_files():
    assert set(ITEM_TYPES) == set(FILES)


def test_repo_workspace_is_clean():
    folders = sorted(p.name for p in (ROOT / "workspace").iterdir())
    assert folders == [
        "eh_ledger.Eventhouse",
        "env_ledgerfabric.Environment",
        "kdb_events.KQLDatabase",
        "ledger.Lakehouse",
        "nb_bronze_load.Notebook",
        "nb_gold_build.Notebook",
        "nb_maintenance.Notebook",
        "nb_quality.Notebook",
        "nb_silver_merge.Notebook",
        "nb_stream_events.Notebook",
        "parameter.yml",
        "pl_ledger_daily.DataPipeline",
        "qs_events.KQLQueryset",
        "wh_ledger.Warehouse",
    ]
    assert check_workspace(ROOT / "workspace") == []


def test_missing_root(tmp_path: Path):
    assert rules(tmp_path / "none") == [(".", "root")]


def test_root_is_a_file(tmp_path: Path):
    target = tmp_path / "file"
    target.write_text("x", encoding="utf-8")
    assert rules(target) == [(".", "root")]


def test_problem_text_names_the_rule(tmp_path: Path):
    problems = check_workspace(tmp_path / "none")
    assert problems == [Problem(".", "root", "workspace folder is not a directory")]


def test_files_at_root_are_ignored(tmp_path: Path):
    (tmp_path / "README.md").write_text("x", encoding="utf-8")
    (tmp_path / "parameter.yml").write_text("x", encoding="utf-8")
    assert check_workspace(tmp_path) == []


def test_stray_folder_without_type(tmp_path: Path):
    (tmp_path / "docs").mkdir()
    assert rules(tmp_path) == [("docs", "folder_name")]


def test_hidden_folder_is_ignored(tmp_path: Path):
    (tmp_path / ".git").mkdir()
    assert check_workspace(tmp_path) == []


def test_unknown_type_in_folder_name(tmp_path: Path):
    folder = tmp_path / "a.Report"
    folder.mkdir()
    write_platform(folder, platform("a", "Report"))
    assert rules(tmp_path) == [("a.Report", "unknown_type")]


def test_type_is_case_sensitive(tmp_path: Path):
    folder = tmp_path / "a.notebook"
    folder.mkdir()
    write_platform(folder, platform("a", "notebook"))
    assert rules(tmp_path) == [("a.notebook", "unknown_type")]


def test_missing_platform(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / ".platform").unlink()
    assert rules(tmp_path) == [("a.Lakehouse", "platform_missing")]


@pytest.mark.parametrize(
    "text, message",
    [
        ("{", "invalid JSON"),
        ("[]", "must be a JSON object"),
        ('{"a": 1, "a": 2}', "duplicate key"),
        ("", "invalid JSON"),
    ],
)
def test_platform_json_errors(tmp_path: Path, text: str, message: str):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / ".platform").write_text(text, encoding="utf-8")
    problems = check_workspace(tmp_path)
    assert [p.rule for p in problems] == ["platform_json"]
    assert message in problems[0].message


def test_platform_not_utf8(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / ".platform").write_bytes(b"\xff\xfe\x00")
    problems = check_workspace(tmp_path)
    assert [p.rule for p in problems] == ["platform_json"]
    assert "not UTF-8" in problems[0].message


def test_platform_huge_number(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / ".platform").write_text("1" * 5000, encoding="utf-8")
    assert rules(tmp_path) == [("a.Lakehouse/.platform", "platform_json")]


def test_platform_deep_nesting(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / ".platform").write_text("[" * 100000, encoding="utf-8")
    assert rules(tmp_path) == [("a.Lakehouse/.platform", "platform_json")]


def bad_platform(**changes: object) -> dict[str, object]:
    data = platform("a", "Lakehouse")
    for key, value in changes.items():
        data[key] = value
    return data


@pytest.mark.parametrize(
    "data, text",
    [
        ({}, "$schema"),
        (bad_platform(**{"$schema": 5}), "$schema"),
        (bad_platform(**{"$schema": "https://example.com/x.json"}), "$schema"),
        (bad_platform(config=None), "config"),
        (bad_platform(config={"version": "1.0", "logicalId": "x"}), "config.version"),
        (bad_platform(config={"version": "2.0"}), "config.logicalId"),
        (bad_platform(metadata=[]), "metadata"),
        (bad_platform(metadata={"type": "Lakehouse"}), "metadata.displayName"),
        (
            bad_platform(metadata={"type": "Lakehouse", "displayName": "  "}),
            "metadata.displayName",
        ),
        (
            bad_platform(metadata={"type": "Lakehouse", "displayName": "a\x00"}),
            "metadata.displayName",
        ),
        (bad_platform(metadata={"displayName": "a"}), "metadata.type"),
        (
            bad_platform(metadata={"type": 3, "displayName": "a"}),
            "metadata.type",
        ),
    ],
)
def test_platform_field_errors(tmp_path: Path, data: object, text: str):
    folder = write_item(tmp_path, "a", "Lakehouse")
    write_platform(folder, data)
    problems = check_workspace(tmp_path)
    assert "platform_field" in [p.rule for p in problems]
    assert any(text in p.message for p in problems if p.rule == "platform_field")


@pytest.mark.parametrize(
    "logical_id",
    [
        "",
        "not-a-guid",
        "1234",
        "36bb920e-683c-4d9a-9941-ce8290b5a66f0",
        "{36bb920e-683c-4d9a-9941-ce8290b5a66f}",
    ],
)
def test_bad_logical_id(tmp_path: Path, logical_id: str):
    write_item(tmp_path, "a", "Lakehouse", logical_id)
    assert rules(tmp_path) == [("a.Lakehouse/.platform", "logical_id")]


def test_uppercase_logical_id_is_a_guid(tmp_path: Path):
    write_item(tmp_path, "a", "Lakehouse", str(uuid.uuid4()).upper())
    assert check_workspace(tmp_path) == []


def test_duplicate_logical_id_any_case(tmp_path: Path):
    shared = str(uuid.uuid4())
    write_item(tmp_path, "a", "Lakehouse", shared)
    write_item(tmp_path, "b", "Lakehouse", shared.upper())
    assert rules(tmp_path) == [
        ("a.Lakehouse/.platform", "duplicate_logical_id"),
        ("b.Lakehouse/.platform", "duplicate_logical_id"),
    ]


def test_folder_must_equal_display_name_and_type(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    folder.rename(tmp_path / "b.Lakehouse")
    assert rules(tmp_path) == [("b.Lakehouse", "name_mismatch")]


def test_folder_type_must_equal_metadata_type(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    folder.rename(tmp_path / "a.Notebook")
    found = rules(tmp_path)
    assert ("a.Notebook", "name_mismatch") in found


def test_legacy_metadata_files(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    (folder / "item.metadata.json").write_text("{}", encoding="utf-8")
    (folder / "item.config.json").write_text("{}", encoding="utf-8")
    assert rules(tmp_path) == [
        ("a.Lakehouse/item.config.json", "legacy_metadata"),
        ("a.Lakehouse/item.metadata.json", "legacy_metadata"),
    ]


@pytest.mark.parametrize("kind", [k for k in sorted(FILES) if FILES[k]])
def test_each_required_file_is_reported(tmp_path: Path, kind: str):
    for index, relative in enumerate(FILES[kind]):
        root = tmp_path / f"w{index}"
        root.mkdir()
        folder = write_item(root, "a", kind)
        (folder / relative).unlink()
        found = rules(root)
        assert found == [(f"a.{kind}", "missing_file")]


def test_notebook_sql_source_is_accepted(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Notebook")
    (folder / "notebook-content.py").rename(folder / "notebook-content.sql")
    assert check_workspace(tmp_path) == []


def test_warehouse_needs_a_sql_file(tmp_path: Path):
    folder = write_item(tmp_path, "w", "Warehouse")
    (folder / "dbo" / "Tables" / "t.sql").rename(folder / "dbo" / "Tables" / "t.txt")
    problems = check_workspace(tmp_path)
    assert [(p.path, p.rule) for p in problems] == [("w.Warehouse", "missing_file")]
    assert ".sql" in problems[0].message


def test_path_length_limit(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    prefix = "a.Lakehouse/"
    ok = "x" * (MAX_PATH - len(prefix))
    (folder / ok).write_text("x", encoding="utf-8")
    assert check_workspace(tmp_path) == []
    (folder / (ok + "y")).write_text("x", encoding="utf-8")
    assert rules(tmp_path) == [(prefix + ok + "y", "path_too_long")]


def test_path_length_counts_characters(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    deep = folder / ("\u00e9" * 90) / ("\u00e9" * 90)
    deep.mkdir(parents=True)
    (deep / ("\u00e9" * 56)).write_text("x", encoding="utf-8")
    assert check_workspace(tmp_path) == []
    (deep / ("\u00e9" * 57)).write_text("x", encoding="utf-8")
    assert [r for _, r in rules(tmp_path)] == ["path_too_long"]


def test_file_size_limit(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    big = folder / "big.bin"
    with big.open("wb") as handle:
        handle.truncate(MAX_FILE_BYTES)
    assert check_workspace(tmp_path) == []
    with big.open("ab") as handle:
        handle.write(b"x")
    assert rules(tmp_path) == [("a.Lakehouse/big.bin", "file_too_large")]


def test_oversize_platform_is_not_parsed(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    with (folder / ".platform").open("wb") as handle:
        handle.truncate(MAX_FILE_BYTES + 1)
    assert rules(tmp_path) == [("a.Lakehouse/.platform", "file_too_large")]


def test_symlinks_are_reported_not_followed(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "f.txt").write_text("x", encoding="utf-8")
    root = tmp_path / "w"
    root.mkdir()
    folder = write_item(root, "a", "Lakehouse")
    (folder / "link").symlink_to(outside)
    (root / "b.Lakehouse").symlink_to(folder)
    assert rules(root) == [
        ("a.Lakehouse/link", "symlink"),
        ("b.Lakehouse", "symlink"),
    ]


@pytest.mark.parametrize("mode", [0o000, 0o200, 0o300])
def test_unreadable_item_folder_never_raises(tmp_path: Path, mode: int):
    folder = write_item(tmp_path, "a", "Notebook")
    os.chmod(folder, mode)
    try:
        found = rules(tmp_path)
    finally:
        os.chmod(folder, 0o755)
    assert ("a.Notebook", "unreadable") in found


def test_unreadable_platform_never_raises(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Lakehouse")
    os.chmod(folder / ".platform", 0o000)
    try:
        found = rules(tmp_path)
    finally:
        os.chmod(folder / ".platform", 0o644)
    assert found == [("a.Lakehouse/.platform", "unreadable")]


@pytest.mark.parametrize("mode", [0o400, 0o600])
def test_listable_but_not_searchable_folder(tmp_path: Path, mode: int):
    folder = write_item(tmp_path, "a", "Notebook")
    os.chmod(folder, mode)
    try:
        found = rules(tmp_path)
    finally:
        os.chmod(folder, 0o755)
    assert ("a.Notebook/.platform", "unreadable") in found


def test_stat_value_error_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    write_item(tmp_path, "a", "Lakehouse")
    real = os.lstat

    def lstat(path: object, **kwargs: object) -> os.stat_result:
        if str(path).endswith(".platform"):
            raise ValueError("embedded null byte")
        return real(path)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "lstat", lstat)
    assert rules(tmp_path) == [("a.Lakehouse/.platform", "unreadable")]


def test_unreadable_root_never_raises(tmp_path: Path):
    root = tmp_path / "w"
    root.mkdir()
    os.chmod(root, 0o000)
    try:
        found = rules(root)
    finally:
        os.chmod(root, 0o755)
    assert found == [(".", "unreadable")]


def test_output_is_sorted(tmp_path: Path):
    write_item(tmp_path, "b", "Lakehouse", "x")
    write_item(tmp_path, "a", "Lakehouse", "y")
    problems = check_workspace(tmp_path)
    assert problems == sorted(problems, key=lambda p: (p.path, p.rule, p.message))
    assert len(problems) == 2


NAMES = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyz0123456789_", min_size=1, max_size=12
)
KINDS = st.sampled_from(sorted(FILES))
ITEMS = st.lists(
    st.tuples(NAMES, KINDS), min_size=2, max_size=6, unique_by=lambda t: t[0]
)
FRESH = settings(
    max_examples=40,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)


def fresh_root(base: Path) -> Path:
    root = base / uuid.uuid4().hex
    root.mkdir()
    return root


@FRESH
@given(items=ITEMS)
def test_property_valid_workspaces_pass(tmp_path: Path, items: list[tuple[str, str]]):
    root = fresh_root(tmp_path)
    for name, kind in items:
        write_item(root, name, kind)
    assert check_workspace(root) == []


@FRESH
@given(items=ITEMS, pick=st.integers(min_value=0), new_name=NAMES)
def test_property_rename_without_display_name_is_reported(
    tmp_path: Path, items: list[tuple[str, str]], pick: int, new_name: str
):
    root = fresh_root(tmp_path)
    for name, kind in items:
        write_item(root, name, kind)
    name, kind = items[pick % len(items)]
    target = f"{new_name}_renamed.{kind}"
    (root / f"{name}.{kind}").rename(root / target)
    problems = check_workspace(root)
    assert (target, "name_mismatch") in [(p.path, p.rule) for p in problems]


@FRESH
@given(items=ITEMS, pick=st.integers(min_value=0))
def test_property_duplicate_logical_id_is_reported(
    tmp_path: Path, items: list[tuple[str, str]], pick: int
):
    root = fresh_root(tmp_path)
    for name, kind in items:
        write_item(root, name, kind)
    first, second = items[pick % len(items)], items[(pick + 1) % len(items)]
    source = root / f"{first[0]}.{first[1]}" / ".platform"
    target = root / f"{second[0]}.{second[1]}" / ".platform"
    data = json.loads(source.read_text(encoding="utf-8"))
    other = json.loads(target.read_text(encoding="utf-8"))
    other["config"]["logicalId"] = data["config"]["logicalId"]
    target.write_text(json.dumps(other), encoding="utf-8")
    found = {p.path for p in check_workspace(root) if p.rule == "duplicate_logical_id"}
    expected = {
        f"{first[0]}.{first[1]}/.platform",
        f"{second[0]}.{second[1]}/.platform",
    }
    assert found == expected


def test_unreadable_child_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    write_item(tmp_path, "a", "Lakehouse", str(uuid.uuid4()))
    real = items.look
    monkeypatch.setattr(
        items, "look", lambda path: None if path.name == "a.Lakehouse" else real(path)
    )
    assert ("a.Lakehouse", "unreadable") in [
        (p.path, p.rule) for p in check_workspace(tmp_path)
    ]


LAKE_MESSAGE = (
    "dependencies.lakehouse must name the logicalId and displayName "
    "of a lakehouse in the folder and the all-zero workspace id"
)
ENV_MESSAGE = (
    "dependencies.environment must name the logicalId of an "
    "environment in the folder and the all-zero workspace id"
)
SOURCE = "a.Notebook/notebook-content.py"


def bound(tmp_path: Path, text: str) -> list[Problem]:
    folder = write_item(tmp_path, "a", "Notebook")
    (folder / "notebook-content.py").write_text(text, encoding="utf-8")
    return check_workspace(tmp_path)


def test_a_bound_notebook_passes(tmp_path: Path):
    assert bound(tmp_path, notebook_text()) == []


def test_a_notebook_without_dependencies_fails_both_bindings(tmp_path: Path):
    block = '# META {\n# META   "kernel_info": {"name": "synapse_pyspark"}\n# META }'
    assert bound(tmp_path, notebook_text(block)) == [
        Problem(SOURCE, "environment_binding", ENV_MESSAGE),
        Problem(SOURCE, "lakehouse_binding", LAKE_MESSAGE),
    ]


OTHER = "9f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f"


@pytest.mark.parametrize(
    ("block", "rule"),
    [
        (meta(lake_id=OTHER), "lakehouse_binding"),
        (meta(lake_id=LAKE_ID.upper()), "lakehouse_binding"),
        (meta(name="ledger"), "lakehouse_binding"),
        (meta(lake_id=ENV_ID), "lakehouse_binding"),
        (meta().replace(ZERO, OTHER, 1), "lakehouse_binding"),
        (meta(env_id=OTHER), "environment_binding"),
        (meta(env_id=LAKE_ID), "environment_binding"),
        (meta(env_id=ENV_ID.upper()), "environment_binding"),
        (meta()[::-1].replace(ZERO[::-1], OTHER[::-1], 1)[::-1], "environment_binding"),
    ],
)
def test_each_wrong_binding_value_is_reported(tmp_path: Path, block: str, rule: str):
    found = [(p.path, p.rule) for p in bound(tmp_path, notebook_text(block))]
    assert found == [(SOURCE, rule)]


def test_a_missing_lakehouse_or_environment_item_fails_the_binding(tmp_path: Path):
    write_item(tmp_path, "a", "Notebook")
    (tmp_path / f"{LAKE}.Lakehouse" / ".platform").unlink()
    (tmp_path / f"{LAKE}.Lakehouse").rmdir()
    found = rules(tmp_path)
    assert found == [(SOURCE, "lakehouse_binding")]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (
            "# CELL ********************\n\nx = 1\n",
            "the first marker is not a METADATA block",
        ),
        ("x = 1\n", "the first marker is not a METADATA block"),
        (
            '# METADATA ********************\n\n# META {\n# META   "a": \n# META }\n',
            "the first META block is not valid JSON",
        ),
        (
            '# METADATA ********************\n\n# META {"a": 1, "a": 2}\n',
            "the first META block is not valid JSON",
        ),
        (
            "# METADATA ********************\n\n# META [1]\n",
            "the first META block is not a JSON object",
        ),
        (
            "# METADATA ********************\n\nx = 1\n",
            "the first META block is not valid JSON",
        ),
        (
            "# METADATA ********************\n\n# META "
            + "[" * 100000
            + "]" * 100000
            + "\n",
            "the first META block is not valid JSON",
        ),
    ],
)
def test_a_broken_first_meta_block_is_one_problem(
    tmp_path: Path, text: str, message: str
):
    assert bound(tmp_path, text) == [Problem(SOURCE, "notebook_meta", message)]


def test_only_the_first_meta_block_is_read(tmp_path: Path):
    text = (
        "# METADATA ********************\n\n# META {}\n\n"
        "# CELL ********************\n\nx = 1\n\n"
        "# METADATA ********************\n\n" + meta() + "\n"
    )
    assert [p.rule for p in bound(tmp_path, text)] == [
        "environment_binding",
        "lakehouse_binding",
    ]


def test_a_notebook_source_that_is_not_utf8_is_one_problem(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Notebook")
    (folder / "notebook-content.py").write_bytes(b"\xff\xfe")
    assert check_workspace(tmp_path) == [
        Problem(SOURCE, "notebook_meta", "cannot read the file as UTF-8")
    ]


def test_a_large_notebook_source_is_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    folder = write_item(tmp_path, "a", "Notebook")
    limit = max(p.stat().st_size for p in tmp_path.glob("*/.platform"))
    assert (folder / "notebook-content.py").stat().st_size > limit
    monkeypatch.setattr(items, "MAX_FILE_BYTES", limit)
    found = check_workspace(tmp_path)
    assert Problem(SOURCE, "notebook_meta", "file is too large to read") in found
    assert (SOURCE, "file_too_large") in [(p.path, p.rule) for p in found]


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
def test_an_unreadable_notebook_source_is_one_problem(tmp_path: Path):
    folder = write_item(tmp_path, "a", "Notebook")
    source = folder / "notebook-content.py"
    source.chmod(0)
    try:
        found = check_workspace(tmp_path)
    finally:
        source.chmod(0o644)
    assert found == [Problem(SOURCE, "notebook_meta", "cannot read the file as UTF-8")]


def test_every_shipped_notebook_fails_without_its_binding(tmp_path: Path):
    root = tmp_path / "workspace"
    shutil.copytree(ROOT / "workspace", root)
    notebooks = sorted(root.glob("*.Notebook"))
    assert len(notebooks) == 6
    for folder in notebooks:
        source = folder / "notebook-content.py"
        text = source.read_text(encoding="utf-8")
        source.write_text(text.replace('"dependencies"', '"other"'), encoding="utf-8")
    found = {(p.path, p.rule) for p in check_workspace(root)}
    expected = {
        (f"{folder.name}/notebook-content.py", rule)
        for folder in notebooks
        for rule in ("environment_binding", "lakehouse_binding")
    }
    assert found == expected


def test_fabric_cicd_replaces_the_shipped_binding_ids(tmp_path: Path) -> None:
    from fabric_cicd import FabricWorkspace

    lake_guid = "aaaaaaaa-1111-2222-3333-444444444444"
    env_guid = "bbbbbbbb-1111-2222-3333-444444444444"
    space = "cccccccc-1111-2222-3333-444444444444"
    lake_logical = json.loads(
        (ROOT / "workspace" / "ledger.Lakehouse" / ".platform").read_text("utf-8")
    )["config"]["logicalId"]
    env_logical = json.loads(
        (ROOT / "workspace" / "env_ledgerfabric.Environment" / ".platform").read_text(
            "utf-8"
        )
    )["config"]["logicalId"]
    holder = SimpleNamespace(
        workspace_id=space,
        repository_items={
            "Lakehouse": {
                "ledger": SimpleNamespace(logical_id=lake_logical, guid=lake_guid)
            },
            "Environment": {
                "env_ledgerfabric": SimpleNamespace(
                    logical_id=env_logical, guid=env_guid
                )
            },
        },
    )
    source = ROOT / "workspace" / "nb_bronze_load.Notebook" / "notebook-content.py"
    text = source.read_text(encoding="utf-8")
    text = FabricWorkspace._replace_logical_ids(holder, text)
    text = FabricWorkspace._replace_workspace_ids(
        holder, text, SimpleNamespace(type="Notebook")
    )
    copy = tmp_path / "notebook-content.py"
    copy.write_text(text, encoding="utf-8")
    data = items.first_meta(items.Entry("copy", copy, copy.stat().st_size))
    assert isinstance(data, dict)
    assert data["dependencies"] == {
        "lakehouse": {
            "default_lakehouse": lake_guid,
            "default_lakehouse_name": "ledger",
            "default_lakehouse_workspace_id": space,
        },
        "environment": {"environmentId": env_guid, "workspaceId": space},
    }


def test_a_marker_with_fewer_stars_is_read(tmp_path: Path):
    text = notebook_text().replace("# METADATA ********************", "# METADATA ***")
    assert bound(tmp_path, text) == []
