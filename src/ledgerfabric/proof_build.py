import argparse
import base64
import hashlib
import re
import shutil
import stat
import sys
import tempfile
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import TextIO

from ledgerfabric import __version__
from ledgerfabric.batches import BatchError, split_batches, write_batch_files
from ledgerfabric.items import Problem, check_workspace, list_dir, look, walk
from ledgerfabric.monitor import CleanParser
from ledgerfabric.pipeline import clean
from ledgerfabric.proof_http import say

ENVIRONMENT = "env_ledgerfabric.Environment"
LIBRARIES = "Libraries/CustomLibraries"
WHEEL = f"ledgerfabric-{__version__}-py3-none-any.whl"
SEED = 42
FILES = "proof-files"
WORKSPACE = "proof-workspace"
DEPLOY = "deploy"
STACK = ("delta-spark", "py4j", "pyspark")
REQUIRES = re.compile(r"Requires-Dist: *([A-Za-z0-9._-]+)")
INFO = f"ledgerfabric-{__version__}.dist-info"

Writer = Callable[[Path], None]


class BuildError(Exception):
    pass


def plain_file(path: Path) -> bool:
    info = look(path)
    return info is not None and stat.S_ISREG(info.st_mode)


def wheel_problem(root: Path) -> str | None:
    folder = root / ENVIRONMENT / LIBRARIES
    found = list_dir(folder)
    names = [path.name for path in found or []]
    if names != [WHEEL] or not plain_file(folder / WHEEL):
        return (
            f"{ENVIRONMENT}/{LIBRARIES} must hold only {WHEEL}: run make proof-files"
            f" and pass --workspace out/{WORKSPACE}"
        )
    return None


def project(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def without_stack(text: str) -> str:
    kept, dropped = [], set()
    head = True
    for line in text.splitlines(keepends=True):
        head = head and bool(line.strip())
        found = REQUIRES.match(line) if head else None
        name = project(found.group(1)) if found else ""
        if name in STACK:
            dropped.add(name)
        else:
            kept.append(line)
    missing = sorted(set(STACK) - dropped)
    if missing:
        raise BuildError(f"{WHEEL} does not require {', '.join(missing)}")
    return "".join(kept)


def fabric_wheel(source: Path, target: Path) -> None:
    meta, record = f"{INFO}/METADATA", f"{INFO}/RECORD"
    try:
        with zipfile.ZipFile(source) as wheel:
            entries = [(info, wheel.read(info)) for info in wheel.infolist()]
    except (OSError, zipfile.BadZipFile):
        raise BuildError(f"{WHEEL} is not a readable wheel") from None
    parts = {info.filename: data for info, data in entries}
    if meta not in parts or record not in parts:
        raise BuildError(f"{WHEEL} has no {meta} or {record}")
    try:
        data = without_stack(parts[meta].decode("utf-8")).encode("utf-8")
        rows = parts[record].decode("utf-8").splitlines()
    except UnicodeDecodeError:
        raise BuildError(f"{WHEEL} metadata is not UTF-8") from None
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest())
    line = f"{meta},sha256={digest.rstrip(b'=').decode('ascii')},{len(data)}"
    rows = [line if row.split(",", 1)[0] == meta else row for row in rows]
    parts[meta] = data
    parts[record] = ("\n".join(rows) + "\n").encode("utf-8")
    with zipfile.ZipFile(target, "x", zipfile.ZIP_DEFLATED) as out:
        for info, _ in entries:
            out.writestr(info, parts[info.filename], zipfile.ZIP_DEFLATED)


def fresh(path: Path) -> None:
    if look(path) is not None:
        raise BuildError(f"{clean(path.name)} exists already; move it away first")


def plain_tree(folder: Path) -> bool:
    info = look(folder)
    if info is None or not stat.S_ISDIR(info.st_mode):
        return False
    problems: list[Problem] = []
    _, ok = walk(folder, folder, problems)
    return ok and not problems


def build_workspace(source: Path, target: Path, wheel: Path) -> None:
    if check_workspace(source):
        raise BuildError("the workspace folder has problems; run make plan")
    if not plain_file(wheel):
        raise BuildError(f"{WHEEL} is not a plain file in the wheel folder")
    if not plain_tree(source.parent / DEPLOY):
        raise BuildError(f"{DEPLOY} is not a plain folder without links")
    shutil.copytree(source, target, symlinks=True)
    shutil.copytree(source.parent / DEPLOY, target.parent / DEPLOY, symlinks=True)
    libraries = target / ENVIRONMENT / LIBRARIES
    libraries.mkdir(parents=True)
    fabric_wheel(wheel, libraries / WHEEL)
    if check_workspace(target) or wheel_problem(target) is not None:
        raise BuildError("the copied workspace folder has problems")


def synthbiz_writer(folder: Path) -> None:
    try:
        from synthbiz.generate import Params, generate
        from synthbiz.io import write_dataset
    except ImportError:
        raise BuildError("synthbiz is missing: install the dev extra") from None
    write_dataset(generate(Params(seed=SEED, months=1)), folder)


def build_files(target: Path, schema: Path, write: Writer) -> str:
    if not plain_file(schema):
        raise BuildError(f"{clean(schema.name)} is not a plain file")
    with tempfile.TemporaryDirectory(dir=target.parent) as scratch:
        data = Path(scratch) / "synthbiz"
        write(data)
        batches, _ = split_batches(data, seed=SEED)
        (target / "schema").mkdir(parents=True)
        shutil.copyfile(schema, target / "schema" / "tables.json")
        write_batch_files(batches[0], target / "batches")
    return batches[0].batch_id


def build(args: argparse.Namespace, write: Writer, out: TextIO) -> int:
    files, space = args.out / FILES, args.out / WORKSPACE
    try:
        info = look(args.out)
        if info is None or not stat.S_ISDIR(info.st_mode):
            raise BuildError("--out is not a folder")
        for path in (files, space, args.out / DEPLOY):
            fresh(path)
        build_workspace(args.workspace, space, args.wheel_dir / WHEEL)
        batch = build_files(files, args.schema, write)
    except (BuildError, BatchError, OSError) as error:
        reason = type(error).__name__ if isinstance(error, OSError) else str(error)
        say(out, f"proof build failed: {clean(reason, 300)}")
        return 1
    say(out, f"wrote {clean(space, 300)} with {WHEEL}")
    say(out, f"wrote {clean(files, 300)} with batch {batch}")
    return 0


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = CleanParser(prog="python -m ledgerfabric.proof_build")
    parser.add_argument("--wheel-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, default=Path("workspace"))
    parser.add_argument("--schema", type=Path, default=Path("config/tables.json"))
    return parser.parse_args(argv)


def main(
    argv: list[str] | None = None,
    write: Writer = synthbiz_writer,
    out: TextIO | None = None,
) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    return build(args, write, out or sys.stdout)


if __name__ == "__main__":
    raise SystemExit(main())
