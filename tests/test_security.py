import copy
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlglot import exp

from ledgerfabric.pipeline import MAX_BYTES
from ledgerfabric.security import (
    MAX_ASSIGNMENTS,
    MAX_MEMBERS,
    MAX_ROLES,
    MAX_RULES,
    SecurityError,
    load_access_roles,
    load_role_assignments,
)
from ledgerfabric.tsql import lint, parse

ROOT = Path(__file__).resolve().parent.parent
SECURITY = ROOT / "security"
ASSIGNMENTS = SECURITY / "role_assignments.json"
ROLES = SECURITY / "data_access_roles.json"
RLS = SECURITY / "rls"
ZERO = "00000000-0000-0000-0000-000000000000"
FIRST = "11111111-1111-1111-1111-111111111111"
LOADERS: dict[str, Callable[[Path], list[dict[str, Any]]]] = {
    "role assignments": load_role_assignments,
    "data access roles": load_access_roles,
}
Change = Callable[[Any], Any]


def refuse(message: str) -> Any:
    return pytest.raises(SecurityError, match=f"^{re.escape(message)}$")


def guid(number: int) -> str:
    return f"00000000-0000-0000-0000-{number:012d}"


def saved(tmp_path: Path, data: Any) -> Path:
    path = tmp_path / "file.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def assignment(number: int = 1, role: str = "Viewer", kind: str = "Group") -> Any:
    return {"principal": {"id": guid(number), "type": kind}, "role": role}


def access_role(name: str = "Readers") -> Any:
    data = json.loads(ROLES.read_text(encoding="utf-8"))
    role = copy.deepcopy(data["value"][0])
    role["name"] = name
    return role


def test_the_shipped_role_assignments_load() -> None:
    found = load_role_assignments(ASSIGNMENTS)
    assert [(a["principal"]["type"], a["role"]) for a in found] == [
        ("Group", "Admin"),
        ("ServicePrincipal", "Contributor"),
        ("Group", "Viewer"),
    ]
    ids = [a["principal"]["id"] for a in found]
    assert ids == [FIRST, FIRST.replace("1", "2"), FIRST.replace("1", "3")]


def test_the_shipped_access_role_reads_the_three_gold_tables_only() -> None:
    [role] = load_access_roles(ROLES)
    assert role["name"] == "LedgerGoldReaders"
    path, action = role["decisionRules"][0]["permission"]
    assert path["attributeValueIncludedIn"] == [
        "/Tables/gold_trial_balance",
        "/Tables/gold_ap_open_items",
        "/Tables/gold_ar_open_items",
    ]
    assert action["attributeValueIncludedIn"] == ["Read"]
    assert role["members"]["microsoftEntraMembers"] == [
        {"tenantId": ZERO, "objectId": FIRST.replace("1", "3")}
    ]


@pytest.mark.parametrize("role", ["Admin", "Member", "Contributor", "Viewer"])
@pytest.mark.parametrize("kind", ["User", "Group", "ServicePrincipal"])
def test_every_role_and_type_is_accepted(tmp_path: Path, role: str, kind: str) -> None:
    data = {"roleAssignments": [assignment(1, role, kind)]}
    assert load_role_assignments(saved(tmp_path, data)) == data["roleAssignments"]


TOP = "role assignments must be an object with exactly the keys roleAssignments"
LIST = f"roleAssignments must be a list of 1 to {MAX_ASSIGNMENTS} entries"
ENTRY = "assignment 1 must be an object with exactly the keys principal, role"
WHO = "assignment 1 principal must be an object with exactly the keys id, type"
KIND = "assignment 1 principal type must be one of Group, ServicePrincipal, User"
ROLE = "assignment 1 role must be one of Admin, Member, Contributor, Viewer"
SHAPE = "role 1 must be an object with exactly the keys decisionRules, members, name"


@pytest.mark.parametrize(
    "data, message",
    [
        ([], TOP),
        ({}, TOP),
        ({"roleAssignments": [assignment()], "x": 1}, TOP),
        ({"roleAssignments": {}}, LIST),
        ({"roleAssignments": []}, LIST),
        ({"roleAssignments": [assignment(), 5]}, ENTRY.replace("1", "2")),
        ({"roleAssignments": [{"role": "Admin"}]}, ENTRY),
        ({"roleAssignments": [{**assignment(), "id": "x"}]}, ENTRY),
        ({"roleAssignments": [{"principal": [], "role": "Admin"}]}, WHO),
        ({"roleAssignments": [{"principal": {"id": ZERO}, "role": "Admin"}]}, WHO),
    ],
)
def test_bad_assignment_shape(tmp_path: Path, data: Any, message: str) -> None:
    with refuse(message):
        load_role_assignments(saved(tmp_path, data))


@pytest.mark.parametrize(
    "field, value, message",
    [
        ("id", "abc", "assignment 1 principal id is not a GUID"),
        ("id", 5, "assignment 1 principal id is not a GUID"),
        ("id", f"{ZERO}\n", "assignment 1 principal id is not a GUID"),
        ("type", "group", KIND),
        ("type", "EntireTenant", KIND),
        ("type", [], KIND),
        ("role", "Owner", ROLE),
        ("role", "admin", ROLE),
        ("role", None, ROLE),
    ],
)
def test_bad_assignment_value(
    tmp_path: Path, field: str, value: Any, message: str
) -> None:
    entry = assignment()
    (entry if field == "role" else entry["principal"])[field] = value
    with refuse(message):
        load_role_assignments(saved(tmp_path, {"roleAssignments": [entry]}))


def test_one_principal_twice_is_refused_in_any_letter_case(tmp_path: Path) -> None:
    first = assignment()
    first["principal"]["id"] = "abcdefab-0000-0000-0000-000000000000"
    second = copy.deepcopy(first)
    second["principal"]["id"] = second["principal"]["id"].upper()
    data = {"roleAssignments": [first, second]}
    with refuse("assignment 2 repeats a principal id"):
        load_role_assignments(saved(tmp_path, data))


def test_assignment_count_limit(tmp_path: Path) -> None:
    data = {"roleAssignments": [assignment(n) for n in range(MAX_ASSIGNMENTS)]}
    assert MAX_ASSIGNMENTS == 1000
    assert len(load_role_assignments(saved(tmp_path, data))) == MAX_ASSIGNMENTS
    data["roleAssignments"].append(assignment(MAX_ASSIGNMENTS))
    with refuse(LIST):
        load_role_assignments(saved(tmp_path, data))


def change_role(change: Change) -> Any:
    role = access_role()
    change(role)
    return {"value": [role]}


def rule(role: Any) -> Any:
    return role["decisionRules"][0]


def paths(role: Any) -> Any:
    return rule(role)["permission"][0]


def member(role: Any) -> Any:
    return role["members"]["microsoftEntraMembers"][0]


NAME = "role 1 name must be 1 to 128 ASCII letters or digits and start with a letter"
RULES = "role 1 decisionRules must be a list of 1 to 500 entries"
PERMIT = "role 1 rule 1 effect must be Permit"
PAIR = "role 1 rule 1 permission must be a Path entry and an Action entry"
PATHS = "role 1 rule 1 paths must be different texts like /Tables/name"
MEMBERS = f"role 1 members must be a list of 1 to {MAX_MEMBERS} entries"


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda r: r.pop("members"), SHAPE),
        (lambda r: r.update(kind="Policy"), SHAPE),
        (lambda r: r.update(name=""), NAME),
        (lambda r: r.update(name=5), NAME),
        (lambda r: r.update(name="1a"), NAME),
        (lambda r: r.update(name="a_b"), NAME),
        (lambda r: r.update(name="abc\n"), NAME),
        (lambda r: r.update(name="café"), NAME),
        (lambda r: r.update(name="a" * 129), NAME),
        (lambda r: r.update(decisionRules=[]), RULES),
        (lambda r: r.update(decisionRules={}), RULES),
        (
            lambda r: r.update(decisionRules=[5]),
            "role 1 rule 1 must be an object with exactly the keys effect, permission",
        ),
        (
            lambda r: rule(r).update(constraints={}),
            "role 1 rule 1 must be an object with exactly the keys effect, permission",
        ),
        (lambda r: rule(r).update(effect="Deny"), PERMIT),
        (lambda r: rule(r).update(permission={}), PAIR),
        (lambda r: rule(r)["permission"].pop(), PAIR),
        (lambda r: rule(r)["permission"].reverse(), PAIR),
        (
            lambda r: rule(r).update(permission=[paths(r), 5]),
            PAIR,
        ),
        (lambda r: paths(r).update(attributeValueIncludedIn=[]), PATHS),
        (lambda r: paths(r).update(attributeValueIncludedIn="/Tables/a"), PATHS),
        (lambda r: paths(r).update(attributeValueIncludedIn=["*"]), PATHS),
        (lambda r: paths(r).update(attributeValueIncludedIn=["Tables/a"]), PATHS),
        (lambda r: paths(r).update(attributeValueIncludedIn=["/Tables/a/.."]), PATHS),
        (lambda r: paths(r).update(attributeValueIncludedIn=["/Tables/a", 5]), PATHS),
        (
            lambda r: paths(r).update(
                attributeValueIncludedIn=["/Tables/a", "/tables/a"]
            ),
            PATHS,
        ),
        (
            lambda r: paths(r).update(
                attributeValueIncludedIn=["/Tables/a", "/Tables/A"]
            ),
            PATHS,
        ),
        (
            lambda r: rule(r)["permission"][1].update(
                attributeValueIncludedIn=["Read", "Write"]
            ),
            "role 1 rule 1 action must be Read and nothing else",
        ),
        (
            lambda r: r.update(members={"fabricItemMembers": []}),
            "role 1 members must be an object with exactly the keys "
            "microsoftEntraMembers",
        ),
        (lambda r: r["members"].update(microsoftEntraMembers=[]), MEMBERS),
        (
            lambda r: r["members"].update(microsoftEntraMembers=[{}]),
            "role 1 member 1 must be an object with exactly the keys objectId, "
            "tenantId",
        ),
        (
            lambda r: member(r).update(tenantId="x"),
            "role 1 member 1 tenantId is not a GUID",
        ),
        (
            lambda r: member(r).update(objectId=None),
            "role 1 member 1 objectId is not a GUID",
        ),
    ],
)
def test_bad_access_role(tmp_path: Path, change: Change, message: str) -> None:
    with refuse(message):
        load_access_roles(saved(tmp_path, change_role(change)))


@pytest.mark.parametrize(
    "data, message",
    [
        ([], "data access roles must be an object with exactly the keys value"),
        ({"value": {}}, f"value must be a list of 1 to {MAX_ROLES} entries"),
        ({"value": []}, f"value must be a list of 1 to {MAX_ROLES} entries"),
        ({"value": [5]}, SHAPE),
    ],
)
def test_bad_access_file_shape(tmp_path: Path, data: Any, message: str) -> None:
    with refuse(message):
        load_access_roles(saved(tmp_path, data))


def test_role_names_are_unique_in_any_letter_case(tmp_path: Path) -> None:
    data = {"value": [access_role("Readers"), access_role("READERS")]}
    with refuse("role 2 repeats a role name"):
        load_access_roles(saved(tmp_path, data))


def test_rule_count_limit(tmp_path: Path) -> None:
    assert MAX_RULES == 500
    role = access_role()
    role["decisionRules"] *= MAX_RULES
    assert load_access_roles(saved(tmp_path, {"value": [role]}))
    role["decisionRules"].append(rule(role))
    with refuse(RULES):
        load_access_roles(saved(tmp_path, {"value": [role]}))


def test_access_limits(tmp_path: Path) -> None:
    assert (MAX_ROLES, MAX_MEMBERS) == (250, 500)
    assert len(load_access_roles(saved(tmp_path, {"value": [access_role("a" * 128)]})))
    many = {"value": [access_role(f"r{n}") for n in range(MAX_ROLES)]}
    assert len(load_access_roles(saved(tmp_path, many))) == MAX_ROLES
    many["value"].append(access_role("one"))
    with refuse(f"value must be a list of 1 to {MAX_ROLES} entries"):
        load_access_roles(saved(tmp_path, many))
    role = access_role()
    role["members"]["microsoftEntraMembers"] *= MAX_MEMBERS
    assert load_access_roles(saved(tmp_path, {"value": [role]}))
    role["members"]["microsoftEntraMembers"].append(member(role))
    with refuse(MEMBERS):
        load_access_roles(saved(tmp_path, {"value": [role]}))


SYNTAX = "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"


@pytest.mark.parametrize("label", LOADERS)
@pytest.mark.parametrize(
    "raw, message",
    [
        (b"\xff", "is not valid UTF-8"),
        (b"{", f"is not valid JSON: {SYNTAX}"),
        (b'{"a": 1, "a": 2}', "is not valid JSON: duplicate key 'a'"),
        (b"[" * 100_000, "is not valid JSON: nested too deep"),
        (b" " * (MAX_BYTES + 1), f"is larger than {MAX_BYTES} bytes"),
    ],
    ids=["utf8", "syntax", "duplicate", "deep", "large"],
)
def test_bad_file_content(tmp_path: Path, label: str, raw: bytes, message: str) -> None:
    path = tmp_path / "file.json"
    path.write_bytes(raw)
    with refuse(f"{label} {message}"):
        LOADERS[label](path)


@pytest.mark.parametrize("label", LOADERS)
def test_links_folders_and_missing_files_are_refused(
    tmp_path: Path, label: str
) -> None:
    (tmp_path / "link.json").symlink_to(ASSIGNMENTS)
    for path in (tmp_path / "link.json", tmp_path):
        with refuse(f"{label} is not a regular file"):
            LOADERS[label](path)
    with refuse(f"cannot read {label}: No such file or directory"):
        LOADERS[label](tmp_path / "none.json")


def test_a_hostile_key_is_escaped(tmp_path: Path) -> None:
    path = tmp_path / "file.json"
    path.write_text('{"\\u001b": 1, "\\u001b": 2}', encoding="utf-8")
    with refuse("role assignments is not valid JSON: duplicate key '\\x1b'") as got:
        load_role_assignments(path)
    assert "\x1b" not in str(got.value)


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=8),
    lambda inner: (
        st.lists(inner, max_size=3)
        | st.dictionaries(st.text(max_size=8), inner, max_size=3)
    ),
    max_leaves=8,
)


@settings(max_examples=150, deadline=None)
@given(st.sampled_from(list(LOADERS)), json_values, st.integers(0, 3))
def test_property_the_loaders_raise_only_their_own_error(
    tmp_path_factory: pytest.TempPathFactory, label: str, value: Any, level: int
) -> None:
    entry = assignment() if label == "role assignments" else access_role()
    key = "roleAssignments" if label == "role assignments" else "value"
    data = value
    if level == 1:
        data = {key: value}
    if level == 2:
        data = {key: [value]}
    if level == 3:
        field = sorted(entry)[0]
        data = {key: [{**entry, field: value}]}
    path = saved(tmp_path_factory.mktemp("random"), data)
    try:
        found = LOADERS[label](path)
    except SecurityError:
        return
    assert data == {key: found}


def sql(name: str) -> str:
    return (RLS / name).read_text(encoding="utf-8")


def test_the_security_sql_files_are_the_expected_ones() -> None:
    assert sorted(p.name for p in RLS.iterdir()) == [
        "01_schema.sql",
        "02_account_access.sql",
        "03_fn_account_filter.sql",
        "04_policy.sql",
    ]


def test_every_security_sql_file_passes_the_lint() -> None:
    files = sorted(RLS.glob("*.sql"))
    assert len(files) == 4
    for path in files:
        assert lint(path.read_text(encoding="utf-8")) == [], path.name


@pytest.mark.parametrize(
    "name", ["01_schema.sql", "02_account_access.sql", "03_fn_account_filter.sql"]
)
def test_three_files_parse_as_one_create_statement(name: str) -> None:
    [tree] = parse(sql(name))
    assert isinstance(tree, exp.Create)


def test_the_parser_keeps_the_policy_as_unread_text() -> None:
    [tree] = parse(sql("04_policy.sql"))
    assert isinstance(tree, exp.Command)


def squeeze(text: str) -> str:
    return " ".join(text.split())


def test_the_schema_and_the_mapping_table_say_what_is_documented() -> None:
    assert squeeze(sql("01_schema.sql")) == "CREATE SCHEMA rls;"
    assert squeeze(sql("02_account_access.sql")) == (
        "CREATE TABLE rls.account_access ( user_name VARCHAR(256) NOT NULL, "
        "account_id VARCHAR(50) NOT NULL );"
    )


def test_the_predicate_and_the_policy_say_what_is_documented() -> None:
    assert squeeze(sql("03_fn_account_filter.sql")) == (
        "CREATE FUNCTION rls.fn_account_filter(@account_id AS VARCHAR(50)) "
        "RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS allowed "
        "FROM rls.account_access AS a WHERE a.user_name = USER_NAME() "
        "AND (a.account_id = @account_id OR a.account_id = '*');"
    )
    assert squeeze(sql("04_policy.sql")) == (
        "CREATE SECURITY POLICY rls.account_policy "
        "ADD FILTER PREDICATE rls.fn_account_filter(account_id) "
        "ON dw.fct_gl_line WITH (STATE = ON, SCHEMABINDING = ON);"
    )


def test_the_filtered_column_has_the_parameter_type() -> None:
    tables = ROOT / "workspace" / "wh_ledger.Warehouse" / "dw" / "Tables"
    ddl = (tables / "fct_gl_line.sql").read_text(encoding="utf-8")
    assert "    account_id VARCHAR(50) NOT NULL,\n" in ddl
    assert "account_id VARCHAR(50) NOT NULL" in sql("02_account_access.sql")


def test_the_example_role_reads_a_table_the_row_filter_does_not_cover() -> None:
    [role] = load_access_roles(ROLES)
    [member] = role["members"]["microsoftEntraMembers"]
    assert member["objectId"] == "33333333-3333-3333-3333-333333333333"
    paths = role["decisionRules"][0]["permission"][0]["attributeValueIncludedIn"]
    assert "/Tables/gold_trial_balance" in paths
    policy = squeeze(sql("04_policy.sql"))
    assert "ON dw.fct_gl_line" in policy
    assert "gold_trial_balance" not in policy


def test_no_file_denies_select_on_the_mapping() -> None:
    files = sorted(RLS.glob("*.sql"))
    assert files
    for path in files:
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"\b(DENY|GRANT|REVOKE)\b", text, re.IGNORECASE)


def test_the_security_sql_is_not_inside_the_warehouse_item() -> None:
    item = ROOT / "workspace" / "wh_ledger.Warehouse"
    files = list(item.rglob("*.sql"))
    assert files
    for path in files:
        assert "SECURITY POLICY" not in path.read_text(encoding="utf-8").upper()
