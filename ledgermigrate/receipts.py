from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import tomlkit

from .models import MigrationPlan, StepApplyResult


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def receipt_dir(project_root: Path) -> Path:
    return project_root / ".ledgermigrate" / "receipts"


def write_receipt(
    project_root: Path,
    plan: MigrationPlan,
    *,
    backup_path: Path | None,
    backup_paths: tuple[str, ...] = (),
    provider_receipt_path: str | None = None,
    step_results: tuple[StepApplyResult, ...] = (),
    applied_steps: tuple[str, ...],
) -> Path:
    path = receipt_dir(project_root) / f"{uuid4()}.toml"
    path.parent.mkdir(parents=True, exist_ok=True)
    document = tomlkit.document()
    document.add("schema_version", 1)
    document.add("tool", plan.tool)
    document.add("plan_id", plan.plan_id)
    document.add("source_format", plan.source_format)
    document.add("target_format", plan.target_format)
    document.add("source_fingerprint", plan.source_fingerprint)
    document.add("status", "applied")
    document.add("applied_at", utc_now())
    document.add("backup_path", "" if backup_path is None else str(backup_path))
    document.add("backup_paths", list(backup_paths))
    document.add(
        "provider_receipt_path",
        "" if provider_receipt_path is None else provider_receipt_path,
    )
    document.add("steps", list(applied_steps))
    document.add(
        "step_results_json",
        json.dumps(
            [item.to_dict() for item in step_results],
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ),
    )
    temp = path.with_suffix(".tmp")
    temp.write_text(tomlkit.dumps(document), encoding="utf-8")
    temp.replace(path)
    return path
