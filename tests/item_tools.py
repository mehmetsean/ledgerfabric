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
    "Environment": ["Setting/Sparkcompute.yml"],
    "Warehouse": ["dbo/Tables/t.sql"],
    "Eventhouse": ["EventhouseProperties.json"],
    "KQLDatabase": ["DatabaseProperties.json", "DatabaseSchema.kql"],
    "KQLQueryset": ["RealTimeQueryset.json"],
}


LAKE_ID = "0c6f4a52-1b1e-4e33-9a57-5d0f2a7c9e11"
ENV_ID = "7d2e9b40-6c3a-4f18-8e25-1a9b4c6d0f22"
LAKE = "Bound-LH"
ENV = "Bound-ENV"
ZERO = "00000000-0000-0000-0000-000000000000"


def meta(lake_id: str = LAKE_ID, env_id: str = ENV_ID, name: str = LAKE) -> str:
    body = {
        "kernel_info": {"name": "synapse_pyspark"},
        "dependencies": {
            "lakehouse": {
                "default_lakehouse": lake_id,
                "default_lakehouse_name": name,
                "default_lakehouse_workspace_id": ZERO,
            },
            "environment": {"environmentId": env_id, "workspaceId": ZERO},
        },
    }
    lines = json.dumps(body, indent=2).splitlines()
    return "\n".join(f"# META {line}" for line in lines)


def notebook_text(block: str | None = None) -> str:
    head = meta() if block is None else block
    return (
        "# Fabric notebook source\n\n# METADATA ********************\n\n"
        f"{head}\n\n# CELL ********************\n\nx = 1\n"
    )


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
        text = notebook_text() if kind == "Notebook" else "x"
        target.write_text(text, encoding="utf-8")
    if kind == "Notebook":
        for name, other, logical in (
            (LAKE, "Lakehouse", LAKE_ID),
            (ENV, "Environment", ENV_ID),
        ):
            if not (root / f"{name}.{other}").exists():
                write_item(root, name, other, logical)
    return folder


def write_platform(folder: Path, data: object) -> None:
    (folder / ".platform").write_text(json.dumps(data), encoding="utf-8")
