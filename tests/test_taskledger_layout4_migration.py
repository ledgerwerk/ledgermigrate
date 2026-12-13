"""Synthetic transient layout-4 coverage.

Tagged Taskledger v0.5.2 emits layout 3 and v0.6.0 emits layout 5.
The v0.6.0 source table defines 4-to-5 as a no-op step, so these adjacent
producer tags do not provide a stable layout-4 fixture.
"""

from __future__ import annotations

import base64
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError
from ledgermigrate.models import MigrationContext
from ledgermigrate.tools.taskledger import provider as provider_module
from ledgermigrate.tools.taskledger.context import (
    TaskledgerContext,
    fingerprint_mounts,
)
from ledgermigrate.tools.taskledger.migrations import (
    layout4_topology_migration,
    layout5_uuid_migration,
)
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"


def _context(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    layout_version: int = 4,
) -> TaskledgerContext:
    project = tmp_path / "project"
    project.mkdir()
    mounts = {
        role: tmp_path / f"external-{role}"
        for role in ("data", "logs", "runtime", "indexes")
    }
    for mount in mounts.values():
        mount.mkdir()
    storage_path = mounts["data"] / "storage.yaml"
    metadata: dict[str, Any] = {
        "storage_layout_version": layout_version,
        "record_schema_version": 1,
        "created_with_taskledger": "test",
        "created_at": "2020-01-01T00:00:00+00:00",
    }
    storage_path.write_text(yaml.safe_dump(metadata, sort_keys=False), encoding="utf-8")
    context = TaskledgerContext(
        project_root=project,
        project_uuid=_PROJECT_UUID,
        config_path=project / ".ledger" / "taskledger" / "config.toml",
        mounts=mounts,
        storage_path=storage_path,
        storage_metadata=metadata,
        layout_version=layout_version,
    )

    def load_context(_root: Path) -> TaskledgerContext:
        current_metadata = yaml.safe_load(storage_path.read_text(encoding="utf-8"))
        return replace(
            context,
            storage_metadata=current_metadata,
            layout_version=current_metadata["storage_layout_version"],
        )

    monkeypatch.setattr(provider_module, "load_taskledger_context", load_context)
    monkeypatch.setattr(
        layout4_topology_migration, "load_taskledger_context", load_context
    )
    monkeypatch.setattr(layout5_uuid_migration, "load_taskledger_context", load_context)
    return context


def test_layout4_route_is_deterministic_and_does_not_mutate_during_planning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    before = fingerprint_mounts(context.mounts)
    storage_before = context.storage_path.read_bytes()

    first = build_plan(provider, context.project_root)
    second = build_plan(provider, context.project_root)

    assert first.plan_id == second.plan_id
    assert first.source_format == "taskledger:layout-4"
    assert first.target_format == "taskledger:layout-7"
    assert [step.step_id for step in first.steps] == [
        "taskledger-layout-4-to-5",
        "taskledger-layout-5-to-6",
        "taskledger-layout-6-to-7",
    ]
    assert all(step.status == "implemented" for step in first.steps)
    assert first.blockers == ()
    assert first.provider_data["layout4_to5"]["transition"] == (
        "canonical-storage-topology"
    )
    assert first.provider_data["layout5_migration_plan"]["source_layout_version"] == 4
    target_storage = base64.b64decode(
        first.provider_data["layout5_migration_plan"]["storage_target_base64"]
    )
    assert yaml.safe_load(target_storage)["storage_layout_version"] == 6
    assert fingerprint_mounts(context.mounts) == before
    assert context.storage_path.read_bytes() == storage_before


def test_layout4_transition_is_checked_then_applied_transactionally_with_layout6(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    migration_context = MigrationContext(
        context.project_root, plan, tmp_path / "backups"
    )
    storage_before = context.storage_path.read_bytes()

    topology_result = provider.apply_step(migration_context, plan.steps[0])

    assert topology_result is not None
    assert topology_result.status == "validated"
    assert topology_result.details["changed"] is False
    assert topology_result.details["current_format_repair"] is False
    assert context.storage_path.read_bytes() == storage_before

    migration_result = provider.apply_step(migration_context, plan.steps[1])

    assert migration_result is not None
    assert migration_result.status == "applied"
    assert migration_result.backup_paths
    assert all(Path(path).exists() for path in migration_result.backup_paths)
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 6
    )
    journal_path = (
        context.mounts["data"] / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "record_schema_version"
        ]
        == 1
    )
    assert journal_path.is_file()
    assert provider.detect(context.project_root).format_id == "taskledger:layout-6"


def test_layout4_route_recovers_an_interrupted_layout5_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    migration_context = MigrationContext(
        context.project_root, plan, tmp_path / "backups"
    )
    provider.apply_step(migration_context, plan.steps[0])
    original_apply_operations = layout5_uuid_migration._apply_plan_operations

    def fail_apply_operations(*_args: object, **_kwargs: object) -> None:
        raise OSError("injected layout-5 interruption")

    monkeypatch.setattr(
        layout5_uuid_migration, "_apply_plan_operations", fail_apply_operations
    )
    with pytest.raises(ApplyError):
        provider.apply_step(migration_context, plan.steps[1])

    journal_path = (
        context.mounts["data"] / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == (
        "interrupted"
    )
    monkeypatch.setattr(
        layout5_uuid_migration,
        "_apply_plan_operations",
        original_apply_operations,
    )

    topology_result = provider.apply_step(migration_context, plan.steps[0])
    migration_result = provider.apply_step(migration_context, plan.steps[1])

    assert topology_result is not None
    assert topology_result.details["recovered_layout5_transaction"] is True
    assert migration_result is not None
    assert migration_result.details["recovered"] is True
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 6
    )


def test_layout4_transition_rejects_stale_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    context.storage_path.write_text(
        "storage_layout_version: 4\nrecord_schema_version: 2\n",
        encoding="utf-8",
    )

    with pytest.raises(ApplyError) as error:
        provider.apply_step(
            MigrationContext(context.project_root, plan, tmp_path / "backups"),
            plan.steps[0],
        )

    assert error.value.code == "LEDGERMIGRATE_STALE_PLAN"


def test_current_layout_is_not_repaired_by_the_historical_migration_route(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch, layout_version=7)
    numeric_task = (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / "task-0001" / "task.md"
    )
    numeric_task.parent.mkdir(parents=True)
    numeric_task.write_text("legacy-looking current-format data\n", encoding="utf-8")
    before = fingerprint_mounts(context.mounts)

    plan = build_plan(TaskledgerProvider(), context.project_root)

    assert plan.steps == ()
    assert plan.source_format == "taskledger:layout-7"
    assert plan.source_fingerprint == before
    assert numeric_task.is_file()
    assert fingerprint_mounts(context.mounts) == before


def test_layout4_route_applies_and_verifies_the_current_layout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert result.steps == tuple(step.step_id for step in plan.steps)
    assert provider.verify_local(context.project_root).status == "current"
    repeated = apply_plan(provider, plan)
    assert repeated.status == "already_applied"
