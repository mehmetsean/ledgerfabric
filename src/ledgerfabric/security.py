import re
from pathlib import Path
from typing import Any

from ledgerfabric.items import GUID
from ledgerfabric.pipeline import PipelineError, parse_json, read_file

WORKSPACE_ROLES = ("Admin", "Member", "Contributor", "Viewer")
PRINCIPAL_TYPES = ("Group", "ServicePrincipal", "User")
ROLE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9]{0,127}")
TABLE_PATH = re.compile(r"/Tables/[A-Za-z0-9_]+")
MAX_ASSIGNMENTS = 1000
MAX_ROLES = 250
MAX_RULES = 500
MAX_MEMBERS = 500


class SecurityError(Exception):
    pass


def read_json(path: Path, label: str) -> Any:
    try:
        return parse_json(read_file(path, label), label)
    except PipelineError as error:
        raise SecurityError(str(error)) from error


def need(ok: bool, message: str) -> None:
    if not ok:
        raise SecurityError(message)


def fields(value: Any, names: tuple[str, ...], where: str) -> list[Any]:
    need(
        isinstance(value, dict) and sorted(value) == sorted(names),
        f"{where} must be an object with exactly the keys {', '.join(sorted(names))}",
    )
    return [value[name] for name in names]


def entries(value: Any, limit: int, where: str) -> list[Any]:
    if not isinstance(value, list) or not 1 <= len(value) <= limit:
        raise SecurityError(f"{where} must be a list of 1 to {limit} entries")
    return value


def need_guid(value: Any, where: str) -> str:
    if not isinstance(value, str) or not GUID.fullmatch(value):
        raise SecurityError(f"{where} is not a GUID")
    return value.lower()


def load_role_assignments(path: Path) -> list[dict[str, Any]]:
    label = "role assignments"
    [listed] = fields(read_json(path, label), ("roleAssignments",), label)
    found = entries(listed, MAX_ASSIGNMENTS, "roleAssignments")
    seen: set[str] = set()
    for number, entry in enumerate(found, start=1):
        where = f"assignment {number}"
        principal, role = fields(entry, ("principal", "role"), where)
        identity, kind = fields(principal, ("id", "type"), f"{where} principal")
        key = need_guid(identity, f"{where} principal id")
        need(
            kind in PRINCIPAL_TYPES,
            f"{where} principal type must be one of {', '.join(PRINCIPAL_TYPES)}",
        )
        need(
            role in WORKSPACE_ROLES,
            f"{where} role must be one of {', '.join(WORKSPACE_ROLES)}",
        )
        need(key not in seen, f"{where} repeats a principal id")
        seen.add(key)
    return found


def load_access_roles(path: Path) -> list[dict[str, Any]]:
    label = "data access roles"
    [listed] = fields(read_json(path, label), ("value",), label)
    found = entries(listed, MAX_ROLES, "value")
    seen: set[str] = set()
    for number, role in enumerate(found, start=1):
        where = f"role {number}"
        name, rules, members = fields(role, ("name", "decisionRules", "members"), where)
        need(
            isinstance(name, str) and ROLE_NAME.fullmatch(name) is not None,
            f"{where} name must be 1 to 128 ASCII letters or digits and start "
            "with a letter",
        )
        need(name.lower() not in seen, f"{where} repeats a role name")
        seen.add(name.lower())
        listed_rules = entries(rules, MAX_RULES, f"{where} decisionRules")
        for index, rule in enumerate(listed_rules, start=1):
            check_rule(rule, f"{where} rule {index}")
        check_members(members, where)
    return found


def check_rule(rule: Any, where: str) -> None:
    effect, permission = fields(rule, ("effect", "permission"), where)
    need(effect == "Permit", f"{where} effect must be Permit")
    pair = f"{where} permission must be a Path entry and an Action entry"
    if not isinstance(permission, list) or len(permission) != 2:
        raise SecurityError(pair)
    values = []
    for scope, wanted in zip(permission, ("Path", "Action"), strict=True):
        need(isinstance(scope, dict) and scope.get("attributeName") == wanted, pair)
        _, included = fields(
            scope, ("attributeName", "attributeValueIncludedIn"), f"{where} {wanted}"
        )
        values.append(included)
    paths, actions = values
    good = (
        isinstance(paths, list)
        and len(paths) > 0
        and all(isinstance(p, str) and TABLE_PATH.fullmatch(p) for p in paths)
    )
    need(
        good and len({p.lower() for p in paths}) == len(paths),
        f"{where} paths must be different texts like /Tables/name",
    )
    need(actions == ["Read"], f"{where} action must be Read and nothing else")


def check_members(members: Any, where: str) -> None:
    [listed] = fields(members, ("microsoftEntraMembers",), f"{where} members")
    found = entries(listed, MAX_MEMBERS, f"{where} members")
    for number, member in enumerate(found, start=1):
        who = f"{where} member {number}"
        object_id, tenant_id = fields(member, ("objectId", "tenantId"), who)
        need_guid(object_id, f"{who} objectId")
        need_guid(tenant_id, f"{who} tenantId")
