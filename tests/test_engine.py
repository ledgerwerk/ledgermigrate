from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider


def _write_layout(root: Path, version: int) -> Path:
    data = root / ".ledger" / "taskledger" / "data"
    data.mkdir(parents=True)
    path = data / "storage.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "storage_layout_version": version,
                "record_schema_version": 1,
                "created_with_taskledger": "fixture",
                "created_at": "2026-01-01T00:00:00+00:00",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    return path


def test_current_layout_plan_is_noop(tmp_path: Path) -> None:
    _write_layout(tmp_path, 7)
    provider = TaskledgerProvider()
    plan = build_plan(provider, tmp_path)
    assert plan.steps == ()
    result = apply_plan(provider, plan)
    assert result.status == "up_to_date"


def test_layout6_plan_is_deterministic_and_blocked(tmp_path: Path) -> None:
    _write_layout(tmp_path, 6)
    provider = TaskledgerProvider()
    first = build_plan(provider, tmp_path)
    second = build_plan(provider, tmp_path)
    assert first.plan_id == second.plan_id
    assert [step.step_id for step in first.steps] == ["taskledger-layout-6-to-7"]
    assert first.blockers
    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, first)
    assert captured.value.code == "LEDGERMIGRATE_STEP_UNIMPLEMENTED"


def test_stale_plan_is_rejected(tmp_path: Path) -> None:
    path = _write_layout(tmp_path, 6)
    provider = TaskledgerProvider()
    plan = build_plan(provider, tmp_path)
    path.write_text(path.read_text(encoding="utf-8") + "# changed\n", encoding="utf-8")
    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)
    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"
