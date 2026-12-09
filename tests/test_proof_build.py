import base64
import builtins
import hashlib
import io
import re
import runpy
import shutil
import sys
import tomllib
import zipfile
from pathlib import Path
from typing import Any

import pytest
import yaml

from ledgerfabric import __version__
from ledgerfabric.items import check_workspace
from ledgerfabric.proof_build import (
    ENVIRONMENT,
    LIBRARIES,
    STACK,
    WHEEL,
    BuildError,
    fabric_wheel,
    main,
    synthbiz_writer,
    wheel_problem,
)

ROOT = Path(__file__).resolve().parent.parent
BATCH = "batch_001_2025-01"
TABLES = ["ap_invoices", "ap_payments", "ar_invoices", "ar_receipts", "journal_lines"]


INFO = f"ledgerfabric-{__version__}.dist-info"
REQUIRES = [
    "Requires-Dist: delta-spark==4.1.0",
    "Requires-Dist: duckdb==2.0.1",
    "Requires-Dist: py4j==0.10.9.9",
    "Requires-Dist: pyspark==4.1.0",
    "Requires-Dist: sqlglot==30.38.0",
    'Requires-Dist: fabric-cicd==1.4.0; extra == "deploy"',
]
HEAD = ["Metadata-Version: 2.4", "Name: ledgerfabric", f"Version: {__version__}"]


def hashed(data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode()
    return f"sha256={digest.rstrip('=')},{len(data)}"


def make_wheel(path: Path, requires: list[str] = REQUIRES) -> None:
    body = "README text\nRequires-Dist: pyspark==4.1.0 in the text\n"
    meta = ("\n".join([*HEAD, *requires]) + "\n\n" + body).encode()
    code = b"VALUE = 1\n"
    record = (
        f"ledgerfabric/x.py,{hashed(code)}\n"
        f"{INFO}/METADATA,{hashed(meta)}\n"
        f"{INFO}/RECORD,,\n"
    ).encode()
    with zipfile.ZipFile(path, "w") as wheel:
        wheel.writestr("ledgerfabric/x.py", code)
        wheel.writestr(f"{INFO}/METADATA", meta)
        wheel.writestr(f"{INFO}/RECORD", record)


def wheel_dir(tmp_path: Path) -> Path:
    folder = tmp_path / "wheels"
    folder.mkdir()
    make_wheel(folder / WHEEL)
    return folder


def run(tmp_path: Path, *extra: str, write: Any = synthbiz_writer) -> tuple[int, str]:
    out = tmp_path / "out"
    out.mkdir(exist_ok=True)
    argv = ["--wheel-dir", str(wheel_dir(tmp_path)), "--out", str(out)]
    argv += ["--workspace", str(ROOT / "workspace")]
    argv += ["--schema", str(ROOT / "config" / "tables.json"), *extra]
    shown = io.StringIO()
    code = main(argv, write, shown)
    return code, shown.getvalue()


def test_the_build_writes_the_workspace_copy_and_the_files(tmp_path: Path) -> None:
    code, text = run(tmp_path)
    out = tmp_path / "out"
    assert code == 0
    assert text.splitlines() == [
        f"wrote {out / 'proof-workspace'} with {WHEEL}",
        f"wrote {out / 'proof-files'} with batch {BATCH}",
    ]
    space = out / "proof-workspace"
    assert check_workspace(space) == []
    assert wheel_problem(space) is None
    with zipfile.ZipFile(space / ENVIRONMENT / LIBRARIES / WHEEL) as wheel:
        meta = wheel.read(f"{INFO}/METADATA").decode()
    assert "Requires-Dist: sqlglot==30.38.0" in meta.splitlines()
    assert "Requires-Dist: pyspark==4.1.0" not in meta.split("\n\n")[0]
    assert not (ROOT / "workspace" / ENVIRONMENT / "Libraries").exists()
    assert (out / "deploy" / "pl_ledger_daily.schedule.json").is_file()
    files = out / "proof-files"
    names = sorted(p.relative_to(files).as_posix() for p in files.rglob("*.*"))
    assert names == [f"batches/{BATCH}/{t}.csv" for t in TABLES] + [
        "schema/tables.json"
    ]
    schema = (files / "schema" / "tables.json").read_bytes()
    assert schema == (ROOT / "config" / "tables.json").read_bytes()
    lines = (files / "batches" / BATCH / "journal_lines.csv").read_text("utf-8")
    assert lines.startswith("line_id,je_id,line_no,")
    assert len(lines.splitlines()) > 1
    assert sorted(p.name for p in out.iterdir()) == [
        "deploy",
        "proof-files",
        "proof-workspace",
    ]


@pytest.mark.parametrize("name", ["proof-files", "proof-workspace", "deploy"])
def test_the_build_never_writes_over_an_existing_folder(
    tmp_path: Path, name: str
) -> None:
    (tmp_path / "out" / name).mkdir(parents=True)
    code, text = run(tmp_path)
    assert code == 1
    assert text == f"proof build failed: {name} exists already; move it away first\n"
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == [name]


def test_the_build_needs_the_wheel_of_this_version(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir()
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    (wheels / "ledgerfabric-9.9.9-py3-none-any.whl").write_bytes(b"x")
    argv = ["--wheel-dir", str(wheels), "--out", str(out)]
    argv += ["--workspace", str(ROOT / "workspace")]
    shown = io.StringIO()
    assert main(argv, synthbiz_writer, shown) == 1
    assert shown.getvalue() == (
        f"proof build failed: {WHEEL} is not a plain file in the wheel folder\n"
    )
    assert list(out.iterdir()) == []


def test_the_build_refuses_a_broken_workspace(tmp_path: Path) -> None:
    broken = tmp_path / "ws"
    (broken / "a.Notebook").mkdir(parents=True)
    code, text = run(tmp_path, "--workspace", str(broken))
    assert code == 1
    assert (
        text == "proof build failed: the workspace folder has problems; run make plan\n"
    )


@pytest.mark.parametrize("kind", ["inner", "folder", "missing"])
def test_the_build_refuses_links_in_the_deploy_folder(
    tmp_path: Path, kind: str
) -> None:
    source = tmp_path / "src"
    shutil.copytree(ROOT / "workspace", source / "workspace")
    deploy = source / "deploy"
    if kind == "folder":
        shutil.copytree(ROOT / "deploy", tmp_path / "real")
        deploy.symlink_to(tmp_path / "real")
    else:
        shutil.copytree(ROOT / "deploy", deploy)
    if kind == "inner":
        (deploy / "x.json").symlink_to(
            ROOT / "deploy" / "pl_ledger_daily.schedule.json"
        )
    if kind == "missing":
        shutil.rmtree(deploy)
    code, text = run(tmp_path, "--workspace", str(source / "workspace"))
    assert code == 1
    assert text == "proof build failed: deploy is not a plain folder without links\n"
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == []


@pytest.mark.parametrize("kind", ["missing", "file", "link"])
def test_the_build_needs_an_out_folder(tmp_path: Path, kind: str) -> None:
    target = tmp_path / "no"
    if kind == "file":
        target.write_text("x", encoding="utf-8")
    if kind == "link":
        (tmp_path / "real").mkdir()
        target.symlink_to(tmp_path / "real")
    argv = ["--wheel-dir", str(wheel_dir(tmp_path)), "--out", str(target)]
    shown = io.StringIO()
    assert main(argv, synthbiz_writer, shown) == 1
    assert shown.getvalue() == "proof build failed: --out is not a folder\n"
    if kind == "link":
        assert list((tmp_path / "real").iterdir()) == []


def test_the_build_survives_a_closed_output(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir()
    argv = ["--wheel-dir", str(wheel_dir(tmp_path)), "--out", str(out)]
    argv += ["--workspace", str(ROOT / "workspace")]
    argv += ["--schema", str(ROOT / "config" / "tables.json")]
    closed = io.StringIO()
    closed.close()
    assert main(argv, synthbiz_writer, closed) == 0
    assert (out / "proof-workspace" / ENVIRONMENT / LIBRARIES / WHEEL).is_file()


def test_the_module_entry_reads_sys_argv(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    argv = ["proof_build", "--wheel-dir", str(tmp_path), "--out", str(tmp_path / "no")]
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.delitem(sys.modules, "ledgerfabric.proof_build")
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("ledgerfabric.proof_build", run_name="__main__")
    assert stop.value.code == 1
    assert capsys.readouterr().out == "proof build failed: --out is not a folder\n"


def test_a_missing_schema_file_is_one_line(tmp_path: Path) -> None:
    code, text = run(tmp_path, "--schema", str(tmp_path / "none.json"))
    assert code == 1
    assert text == "proof build failed: none.json is not a plain file\n"


def test_a_missing_synthbiz_is_one_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = builtins.__import__

    def refuse(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.startswith("synthbiz"):
            raise ImportError(name)
        return real(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", refuse)
    message = "synthbiz is missing: install the dev extra"
    with pytest.raises(BuildError, match=re.escape(message)):
        synthbiz_writer(tmp_path / "x")
    code, text = run(tmp_path)
    assert code == 1
    assert text == "proof build failed: synthbiz is missing: install the dev extra\n"


def test_a_write_error_is_named_by_type(tmp_path: Path) -> None:
    def broken(folder: Path) -> None:
        raise PermissionError(13, "denied", str(folder))

    code, text = run(tmp_path, write=broken)
    assert code == 1
    assert text == "proof build failed: PermissionError\n"


def test_a_batch_error_is_one_line(tmp_path: Path) -> None:
    def empty(folder: Path) -> None:
        folder.mkdir()

    code, text = run(tmp_path, write=empty)
    assert code == 1
    assert text.startswith("proof build failed: cannot read ")


def test_a_copy_that_fails_the_check_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import ledgerfabric.proof_build as build

    calls: list[Path] = []

    def check(root: Path) -> list[object]:
        calls.append(root)
        return [] if len(calls) == 1 else ["problem"]

    monkeypatch.setattr(build, "check_workspace", check)
    code, text = run(tmp_path)
    assert code == 1
    assert text == "proof build failed: the copied workspace folder has problems\n"
    assert len(calls) == 2


def test_make_proof_files_builds_the_wheel_then_the_folders() -> None:
    text = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert (
        "proof-files:\n"
        "\tuv build --wheel --out-dir out/proof-wheel\n"
        '\t. "$(VENV)/bin/activate" && python -m ledgerfabric.proof_build'
        " --wheel-dir out/proof-wheel --out out\n"
    ) in text


def test_the_gitignore_keeps_wheels_out() -> None:
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "*.whl" in lines
    assert "/out/" in lines


def test_the_fabric_wheel_drops_only_the_spark_stack(tmp_path: Path) -> None:
    source, target = tmp_path / "in.whl", tmp_path / "out.whl"
    make_wheel(source)
    fabric_wheel(source, target)
    with zipfile.ZipFile(source) as old, zipfile.ZipFile(target) as new:
        assert new.namelist() == old.namelist()
        assert new.read("ledgerfabric/x.py") == old.read("ledgerfabric/x.py")
        meta = new.read(f"{INFO}/METADATA")
        record = new.read(f"{INFO}/RECORD").decode()
    assert meta.decode() == (
        "Metadata-Version: 2.4\nName: ledgerfabric\n"
        f"Version: {__version__}\n"
        "Requires-Dist: duckdb==2.0.1\n"
        "Requires-Dist: sqlglot==30.38.0\n"
        'Requires-Dist: fabric-cicd==1.4.0; extra == "deploy"\n'
        "\nREADME text\nRequires-Dist: pyspark==4.1.0 in the text\n"
    )
    assert record.splitlines() == [
        f"ledgerfabric/x.py,{hashed(b'VALUE = 1' + bytes([10]))}",
        f"{INFO}/METADATA,{hashed(meta)}",
        f"{INFO}/RECORD,,",
    ]


@pytest.mark.parametrize(
    ("requires", "message"),
    [
        (REQUIRES[1:], f"{WHEEL} does not require delta-spark"),
        ([], f"{WHEEL} does not require delta-spark, py4j, pyspark"),
        (
            [
                "Requires-Dist: Delta_Spark==4.1.0",
                "Requires-Dist: PY4J",
                "Requires-Dist: pyspark",
            ],
            "",
        ),
    ],
)
def test_the_fabric_wheel_needs_all_three_requirements(
    tmp_path: Path, requires: list[str], message: str
) -> None:
    source, target = tmp_path / "in.whl", tmp_path / "out.whl"
    make_wheel(source, requires)
    if not message:
        fabric_wheel(source, target)
        with zipfile.ZipFile(target) as new:
            text = new.read(f"{INFO}/METADATA").decode()
            assert text.count("Requires-Dist") == 1
        return
    with pytest.raises(BuildError, match=re.escape(message)):
        fabric_wheel(source, target)
    assert not target.exists()


def test_a_broken_wheel_is_one_clean_error(tmp_path: Path) -> None:
    source, target = tmp_path / "in.whl", tmp_path / "out.whl"
    source.write_bytes(b"PK not a zip")
    with pytest.raises(BuildError, match=re.escape(f"{WHEEL} is not a readable wheel")):
        fabric_wheel(source, target)
    with zipfile.ZipFile(source, "w") as wheel:
        wheel.writestr("x.py", b"")
    message = f"{WHEEL} has no {INFO}/METADATA or {INFO}/RECORD"
    with pytest.raises(BuildError, match=re.escape(message)):
        fabric_wheel(source, target)
    with zipfile.ZipFile(source, "w") as wheel:
        wheel.writestr(f"{INFO}/METADATA", bytes([255]))
        wheel.writestr(f"{INFO}/RECORD", b"")
    with pytest.raises(BuildError, match=re.escape(f"{WHEEL} metadata is not UTF-8")):
        fabric_wheel(source, target)


def test_a_wheel_that_is_not_a_zip_stops_the_build(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir()
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    (wheels / WHEEL).write_bytes(b"PK fake")
    argv = ["--wheel-dir", str(wheels), "--out", str(out)]
    argv += ["--workspace", str(ROOT / "workspace")]
    shown = io.StringIO()
    assert main(argv, synthbiz_writer, shown) == 1
    assert shown.getvalue() == f"proof build failed: {WHEEL} is not a readable wheel\n"


def test_the_environment_asks_for_runtime_2_and_names_no_pool() -> None:
    folder = ROOT / "workspace" / ENVIRONMENT / "Setting"
    data = yaml.safe_load((folder / "Sparkcompute.yml").read_text(encoding="utf-8"))
    assert data["runtime_version"] == "2.0"
    assert "instance_pool_id" not in data
    assert data["spark_conf"] == {"spark.sql.ansi.enabled": "true"}
    page = (ROOT / "docs" / "proof.md").read_text(encoding="utf-8")
    assert "(`runtime_version` `2.0`," in page


def test_the_fabric_wheel_keeps_exact_pins_named_in_the_proof_risks() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    kept = [
        dep
        for dep in project["project"]["dependencies"]
        if dep.split("==")[0] not in STACK
    ]
    assert kept == ["sqlglot==30.38.0", "duckdb==2.0.1", "pyyaml==6.0.4"]
    risks = (ROOT / "docs" / "proof.md").read_text(encoding="utf-8")
    assert "`sqlglot==30.38.0`, `duckdb==2.0.1` and `pyyaml==6.0.4`" in risks
