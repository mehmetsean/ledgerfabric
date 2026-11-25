import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from ledgerfabric.env import (
    JDK_MAJOR,
    PINS,
    PYTHON_MINOR,
    installed_versions,
    jdk_major,
    parse_jdk_major,
)

ROOT = Path(__file__).resolve().parent.parent


def read(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def test_installed_versions_match_pins():
    assert installed_versions() == PINS


def test_pyproject_pins_match_code():
    deps = tomllib.loads(read("pyproject.toml"))["project"]["dependencies"]
    for name, pin in PINS.items():
        assert f"{name}=={pin}" in deps


def test_python_minor():
    assert sys.version_info[:2] == PYTHON_MINOR


def test_jdk_major_version():
    assert jdk_major() == JDK_MAJOR


@pytest.mark.parametrize(
    "text, expected",
    [
        ('openjdk version "21.0.13.0.3"\nother', 21),
        ('openjdk version "17"', 17),
        ('java version "1.8.0_402"\nother', 8),
        ('java version "1.8"', 8),
        ('openjdk version "17-ea" 2027-03-16', 17),
        ('java version "9"', 9),
        ('java version "1.21"', 1),
        ('openjdk version "21"\nopenjdk version "17"', 21),
        ('openjdk version "21-internal"', 21),
        ('Picked up JAVA_TOOL_OPTIONS: -Xmx1g\nopenjdk version "21.0.1"', 21),
    ],
)
def test_parse_jdk_major(text, expected):
    assert parse_jdk_major(text) == expected


@pytest.mark.parametrize("text", ["", "no version here", "Picked up OPTIONS"])
def test_parse_jdk_major_rejects_bad_output(text):
    with pytest.raises(ValueError, match=re.escape("no java version found in output")):
        parse_jdk_major(text)


def test_jdk_major_without_java(monkeypatch):
    monkeypatch.setenv("PATH", "")
    with pytest.raises(RuntimeError, match=re.escape("java was not found on PATH")):
        jdk_major()


def test_jdk_major_when_java_fails(monkeypatch):
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, "java")

    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(RuntimeError, match=re.escape("java -version failed")):
        jdk_major()


def test_synthbiz_commit_matches_data_md():
    deps = tomllib.loads(read("pyproject.toml"))["project"]["optional-dependencies"]
    pins = [d for d in deps["dev"] if d.startswith("synthbiz")]
    assert len(pins) == 1
    pin = pins[0]
    from_pyproject = re.search(r"@([0-9a-f]{40})$", pin)
    from_data = re.search(r"commit ([0-9a-f]{40})", read("DATA.md"))
    assert from_pyproject and from_data
    assert from_pyproject.group(1) == from_data.group(1)


def test_license_fields():
    data = tomllib.loads(read("pyproject.toml"))
    assert data["project"]["license"] == "LicenseRef-Proprietary"
    assert data["project"]["license-files"] == ["LICENSE"]
    assert read("LICENSE").startswith(
        "Copyright (c) 2026 Mehmet Tuzunkan. All rights reserved."
    )


def test_pyproject_requires_python_matches_code():
    spec = tomllib.loads(read("pyproject.toml"))["project"]["requires-python"]
    assert spec == ">={}.{}".format(*PYTHON_MINOR)


def test_delta_merge_on_pinned_stack(spark: SparkSession, tmp_path: Path):
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a")], ["id", "v"]).write.format("delta").save(path)
    new = spark.createDataFrame([(1, "b"), (2, "c")], ["id", "v"])
    table = DeltaTable.forPath(spark, path)
    table.alias("t").merge(
        new.alias("n"), "t.id = n.id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    rows = sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())
    assert rows == [(1, "b"), (2, "c")]
    assert spark.version == PINS["pyspark"]
