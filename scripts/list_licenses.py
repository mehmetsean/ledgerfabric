import re
from importlib.metadata import PackageNotFoundError, metadata, requires

NAMES = [
    "pyspark",
    "delta-spark",
    "sqlglot",
    "duckdb",
    "py4j",
    "pytest",
    "pytest-cov",
    "hypothesis",
    "ruff",
    "mypy",
]
MARK = "License :: OSI Approved :: "
NAME = re.compile(r"[A-Za-z0-9._-]+")


def license_of(name: str) -> str:
    info = metadata(name)
    found = info.get("License-Expression") or info.get("License")
    if found:
        return str(found)
    for line in info.get_all("Classifier") or []:
        if line.startswith(MARK):
            return f"{line.removeprefix(MARK)} (classifier)"
    return "unknown"


def plain(name: str) -> str:
    return name.lower().replace("_", "-")


def needed_by(roots: list[str]) -> list[str]:
    seen: set[str] = set()
    todo = list(roots)
    while todo:
        name = plain(todo.pop())
        if name in seen:
            continue
        try:
            lines = requires(name) or []
        except PackageNotFoundError:
            continue
        seen.add(name)
        for line in lines:
            match = NAME.match(line)
            if match and "extra ==" not in line:
                todo.append(match.group())
    return sorted(seen - {plain(name) for name in roots})


def main() -> None:
    for name in [*NAMES, *needed_by(NAMES)]:
        print(name, license_of(name))


if __name__ == "__main__":
    main()
