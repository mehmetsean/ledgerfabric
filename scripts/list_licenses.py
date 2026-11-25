from importlib.metadata import metadata

NAMES = [
    "pyspark",
    "delta-spark",
    "sqlglot",
    "duckdb",
    "pyyaml",
    "fabric-cicd",
    "pytest",
    "pytest-cov",
    "hypothesis",
    "ruff",
    "mypy",
]
MARK = "License :: OSI Approved :: "


def license_of(name: str) -> str:
    info = metadata(name)
    found = info.get("License-Expression") or info.get("License")
    if found:
        return str(found)
    for line in info.get_all("Classifier") or []:
        if line.startswith(MARK):
            return f"{line.removeprefix(MARK)} (classifier)"
    return "unknown"


def main() -> None:
    for name in NAMES:
        print(name, license_of(name))


if __name__ == "__main__":
    main()
