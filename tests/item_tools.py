import json
import uuid
from pathlib import Path

SCHEMA = (
    "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/"
    "platformProperties/2.0.0/schema.json"
)

FILES = {
    "Notebook": ["notebook-content.py"],
    "DataPipeline": ["pipeline-content.json"],
    "Lakehouse": [],
    "Warehouse": ["dbo/Tables/t.sql"],
    "Eventhouse": ["EventhouseProperties.json"],
    "KQLDatabase": ["DatabaseProperties.json", "DatabaseSchema.kql"],
    "KQLQueryset": ["RealTimeQueryset.json"],
}


def platform(name: str, kind: str, logical_id: str | None = None) -> dict[str, object]:
    return {
        "$schema": SCHEMA,
        "metadata": {"type": kind, "displayName": name},
        "config": {
            "version": "2.0",
            "logicalId": str(uuid.uuid4()) if logical_id is None else logical_id,
        },
    }


def write_item(root: Path, name: str, kind: str, logical_id: str | None = None) -> Path:
    folder = root / f"{name}.{kind}"
    folder.mkdir(parents=True)
    (folder / ".platform").write_text(
        json.dumps(platform(name, kind, logical_id)), encoding="utf-8"
    )
    for relative in FILES[kind]:
        target = folder / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("x", encoding="utf-8")
    return folder


def write_platform(folder: Path, data: object) -> None:
    (folder / ".platform").write_text(json.dumps(data), encoding="utf-8")
