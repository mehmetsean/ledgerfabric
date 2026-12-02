import json
import os
import uuid
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from item_tools import FILES, platform, write_item, write_platform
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
