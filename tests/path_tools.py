from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

KINDS = ["file", "under a file", "read only", "under read only", "locked", "long"]


@contextmanager
def unusable(base: Path, kind: str) -> Iterator[Path]:
    (base / "file").write_text("x", encoding="utf-8")
    folder = base / "closed"
    folder.mkdir()
    paths = {
        "file": base / "file",
        "under a file": base / "file" / "work",
        "read only": folder,
        "under read only": folder / "work",
        "locked": folder / "work",
        "long": base / ("a" * 300),
    }
    folder.chmod(0 if kind == "locked" else 0o500)
    try:
        yield paths[kind]
    finally:
        folder.chmod(0o700)
