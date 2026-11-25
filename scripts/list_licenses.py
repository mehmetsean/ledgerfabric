from importlib.metadata import metadata

NAMES = [
    "pyspark",
    "delta-spark",
    "pytest",
    "pytest-cov",
    "hypothesis",
    "ruff",
    "mypy",
]

for name in NAMES:
    info = metadata(name)
    print(name, info.get("License-Expression") or info.get("License") or "unknown")
