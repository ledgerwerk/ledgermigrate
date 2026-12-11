from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .errors import PlanError
from .models import MigrationPlan


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(text, encoding="utf-8")
    temp.replace(path)


def read_plan(path: Path) -> MigrationPlan:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PlanError(f"Unable to read migration plan {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise PlanError("Migration plan root must be a JSON object.")
    plan = MigrationPlan.from_dict(value)
    if plan.schema_version != 1:
        raise PlanError(f"Unsupported migration plan schema {plan.schema_version}.")
    return plan
