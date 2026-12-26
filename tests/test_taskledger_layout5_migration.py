from __future__ import annotations

import base64
import json
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import tomllib
import yaml
from ledgercore import uuid7
from ledgercore.frontmatter import read_front_matter_document, render_front_matter_text

from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.models import (
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepSpec,
)
from ledgermigrate.tools.taskledger.context import (
    TaskledgerContext,
    fingerprint_mounts,
)
from ledgermigrate.tools.taskledger.migrations import layout5_lock_review, layout6_plan
from ledgermigrate.tools.taskledger.migrations import (
    layout5_uuid_migration as migration,
)

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"


def _context(tmp_path: Path) -> TaskledgerContext:
    project = tmp_path / "project"
    project.mkdir()
    mounts = {
        role: tmp_path / "mounts" / role
        for role in ("data", "logs", "runtime", "indexes")
    }
    for mount in mounts.values():
        mount.mkdir(parents=True)
    storage_path = mounts["data"] / "storage.yaml"
    storage_metadata = {
        "storage_layout_version": 5,
        "record_schema_version": 1,
        "created_with_taskledger": "test",
        "created_at": "2020-01-01T00:00:00+00:00",
    }
    storage_path.write_text(
        yaml.safe_dump(storage_metadata, sort_keys=False), encoding="utf-8"
    )
    return TaskledgerContext(
        project_root=project,
        project_uuid=_PROJECT_UUID,
        config_path=project / ".ledger" / "taskledger" / "config.toml",
        mounts=mounts,
        storage_path=storage_path,
        storage_metadata=storage_metadata,
        layout_version=5,
    )


def _write_task(
    context: TaskledgerContext,
    task_id: str,
    *,
    parent_task_id: str | None = None,
    ledger_ref: str = "main",
) -> Path:
    task_path = (
        context.mounts["data"] / "ledgers" / ledger_ref / "tasks" / task_id / "task.md"
    )
    task_path.parent.mkdir(parents=True)
    metadata: dict[str, Any] = {
        "schema_version": 1,
        "object_type": "task",
        "id": task_id,
        "title": task_id,
        "slug": task_id,
        "status_stage": "draft",
        "created_at": "2020-01-01T00:00:00+00:00",
    }
    if parent_task_id is not None:
        metadata["parent_task_id"] = parent_task_id
    task_path.write_text(
        "---\n" + yaml.safe_dump(metadata, sort_keys=False) + "---\nTask body.\n",
        encoding="utf-8",
        newline="\n",
    )
    return task_path


def _write_reviewable_checkout_lock(
    context: TaskledgerContext, *, expired: bool = True
) -> tuple[Path, Path, Path]:
    _write_task(context, "task-0002")
    task_path = _write_task(context, "task-0001", parent_task_id="task-0002")
    task_metadata, task_body = read_front_matter_document(task_path)
    task_metadata.update(
        {
            "status_stage": "implementing",
            "accepted_plan_version": 1,
            "latest_implementation_run": "run-0001",
        }
    )
    task_path.write_text(
        render_front_matter_text(task_metadata, task_body), encoding="utf-8"
    )
    run_path = task_path.parent / "runs" / "run-0001.md"
    run_path.parent.mkdir()
    run_metadata = {
        "schema_version": 1,
        "object_type": "run",
        "run_id": "run-0001",
        "task_id": "task-0001",
        "run_type": "implementation",
        "status": "running",
        "started_at": "2020-01-01T00:00:00+00:00",
        "finished_at": None,
    }
    run_path.write_text(
        render_front_matter_text(run_metadata, "Implementation run body."),
        encoding="utf-8",
    )
    lock_path = (
        context.mounts["runtime"] / "checkouts" / "main" / "locks" / "task-0001.yaml"
    )
    lock_path.parent.mkdir(parents=True)
    lock = {
        "schema_version": 1,
        "object_type": "lock",
        "lock_id": "lock-legacy-0001",
        "task_id": "task-0001",
        "stage": "implementing",
        "run_type": "implementation",
        "run_id": "run-0001",
        "created_at": "2020-01-01T00:00:00+00:00",
        "expires_at": (
            "2000-01-01T02:00:00+00:00" if expired else "2999-01-01T02:00:00+00:00"
        ),
        "reason": "approved implementation",
        "holder": {
            "actor_type": "agent",
            "actor_name": "historical worker",
            "host": "unverifiable-host",
            "pid_scope": "unverifiable_harness",
        },
    }
    lock_path.write_text(yaml.safe_dump(lock, sort_keys=False), encoding="utf-8")
    return lock_path, task_path, run_path


def _write_requirement(context: TaskledgerContext) -> Path:
    requirement_path = (
        context.mounts["data"]
        / "ledgers"
        / "main"
        / "tasks"
        / "task-0001"
        / "requirements"
        / "req-0001.md"
    )
    requirement_path.parent.mkdir()
    metadata = {
        "schema_version": 1,
        "object_type": "dependency_requirement",
        "id": "req-0001",
        "parent_task_id": "task-0001",
        "required_task_id": "task-0003",
        "title": "Depends on task three",
    }
    requirement_path.write_text(
        "---\n"
        + yaml.safe_dump(metadata, sort_keys=False)
        + "---\nRequirement body.\n",
        encoding="utf-8",
        newline="\n",
    )
    return requirement_path


def _write_tombstone(context: TaskledgerContext, task_id: str) -> Path:
    path = (
        context.mounts["data"] / "ledgers" / "main" / "tombstones" / f"{task_id}.toml"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "schema_version = 1\n"
        'object_type = "task_id_tombstone"\n'
        f'id = "{task_id}"\n'
        'reason = "deleted before migration"\n'
        'created_at = "2020-01-02T00:00:00+00:00"\n',
        encoding="utf-8",
    )
    return path


def _migration_context(
    context: TaskledgerContext, provider_plan: ProviderPlanResult
) -> MigrationContext:
    plan = MigrationPlan(
        schema_version=1,
        tool="taskledger",
        project_root=str(context.project_root),
        source_format="taskledger:layout-5",
        target_format="taskledger:layout-7",
        source_fingerprint=provider_plan.source_fingerprint,
        steps=(
            StepSpec(
                "taskledger-layout-5-to-6",
                "taskledger:layout-5",
                "taskledger:layout-6",
                "Port layout 5 task identity migration.",
                "implemented",
            ),
        ),
        plan_id="sha256:layout5-test-plan",
        provider_data=provider_plan.provider_data,
        backup_mode="provider",
    )
    return MigrationContext(
        context.project_root, plan, context.project_root.parent / "backups"
    )


def _sample_source(context: TaskledgerContext) -> tuple[Path, Path, Path]:
    task_one = _write_task(context, "task-0001", parent_task_id="task-0003")
    _write_task(context, "task-0003")
    requirement = _write_requirement(context)
    tombstone = _write_tombstone(context, "task-0004")
    return task_one, requirement, tombstone


def test_layout5_plan_is_deterministic_read_only_and_preserves_allocation_gaps(
    tmp_path: Path,
) -> None:
    context = _context(tmp_path)
    task_one, requirement, tombstone = _sample_source(context)
    event_path = context.mounts["logs"] / "ledgers" / "main" / "events"
    event_path.parent.mkdir(parents=True)
    event_path.write_bytes(b'{"event_id":"legacy-evidence"}\n')
    before = fingerprint_mounts(context.mounts)
    task_one_bytes = task_one.read_bytes()
    requirement_bytes = requirement.read_bytes()
    tombstone_bytes = tombstone.read_bytes()

    first = migration.build_layout5_provider_plan(context)
    second = migration.build_layout5_provider_plan(context)

    assert first.blockers == ()
    assert first.source_fingerprint == second.source_fingerprint == before
    assert first.provider_data == second.provider_data
    assert fingerprint_mounts(context.mounts) == before
    assert task_one.read_bytes() == task_one_bytes
    assert requirement.read_bytes() == requirement_bytes
    assert tombstone.read_bytes() == tombstone_bytes

    ledger = first.provider_data["layout5_migration_plan"]["ledgers"][0]
    assert [item["legacy_task_id"] for item in ledger["task_renames"]] == [
        "task-0001",
        "task-0003",
    ]
    assert [item["legacy_task_id"] for item in ledger["tombstone_renames"]] == [
        "task-0004"
    ]
    assert [item["legacy_task_id"] for item in ledger["reservation_creates"]] == [
        "task-0002"
    ]
    assert len(ledger["relation_updates"]) == 2
    for item in ledger["task_renames"]:
        assert item["task_uuid"].split("-")[2][0] == "7"
    assert (
        base64.b64decode(ledger["tombstone_renames"][0]["original_contents_base64"])
        == tombstone_bytes
    )


def test_layout5_apply_backs_up_before_mutation_and_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    task_one, requirement, tombstone = _sample_source(context)
    event_path = context.mounts["logs"] / "ledgers" / "main" / "events"
    event_path.parent.mkdir(parents=True)
    event_bytes = b'{"event_id":"legacy-evidence"}\n'
    event_path.write_bytes(event_bytes)
    task_one_bytes = task_one.read_bytes()
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    apply_context = _migration_context(context, provider_plan)
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)

    result = migration.apply_layout5_to_layout6(apply_context)

    assert result.status == "applied"
    journal_path = Path(result.provider_receipt_path or "")
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    data_backup = Path(journal["backup_paths"]["data"])
    assert (data_backup / "storage.yaml").read_text(encoding="utf-8") == (
        context.storage_path.read_text(encoding="utf-8").replace(
            "storage_layout_version: 6", "storage_layout_version: 5"
        )
    )
    assert (data_backup / "ledgers/main/tasks/task-0001/task.md").read_bytes() == (
        task_one_bytes
    )
    assert not task_one.exists()
    assert not requirement.exists()
    assert not tombstone.exists()
    assert event_path.read_bytes() == event_bytes
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 6
    )

    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    task_uuids = {
        item["legacy_task_id"]: item["task_uuid"]
        for item in ledger_plan["task_renames"]
    }
    task_one_target = (
        context.mounts["data"]
        / "ledgers"
        / "main"
        / "tasks"
        / task_uuids["task-0001"]
        / "task.md"
    )
    task_metadata, _ = read_front_matter_document(task_one_target)
    assert task_metadata["parent_task_id"] == "task-0003"
    assert task_metadata["parent_task_uuid"] == task_uuids["task-0003"]
    requirement_target = task_one_target.parent / "requirements" / "req-0001.md"
    requirement_metadata, _ = read_front_matter_document(requirement_target)
    assert requirement_metadata["parent_task_uuid"] == task_uuids["task-0001"]
    assert requirement_metadata["required_task_uuid"] == task_uuids["task-0003"]

    tombstone_plan = ledger_plan["tombstone_renames"][0]
    tombstone_target = (
        context.mounts["data"] / "ledgers" / "main" / tombstone_plan["new"]
    )
    migrated_tombstone = tomllib.loads(tombstone_target.read_text(encoding="utf-8"))
    assert migrated_tombstone["schema_version"] == 2
    assert migrated_tombstone["legacy_task_id"] == "task-0004"
    reservation = ledger_plan["reservation_creates"][0]
    reservation_path = context.mounts["data"] / "ledgers" / "main" / reservation["new"]
    assert (
        tomllib.loads(reservation_path.read_text(encoding="utf-8"))["legacy_task_id"]
        == "task-0002"
    )

    after_apply = fingerprint_mounts(context.mounts)
    repeated = migration.apply_layout5_to_layout6(apply_context)
    assert repeated.status == "already_applied"
    assert fingerprint_mounts(context.mounts) == after_apply


def test_layout5_apply_recovers_after_tombstone_copy_interruption(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _sample_source(context)
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    apply_context = _migration_context(context, provider_plan)
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    tombstone_plan = ledger_plan["tombstone_renames"][0]
    ledger_dir = context.mounts["data"] / "ledgers" / "main"
    source = ledger_dir / tombstone_plan["old"]
    destination = ledger_dir / tombstone_plan["new"]
    original_atomic_write = migration.atomic_write_text
    fail_after_copy = True

    def write_then_fail(path: Path, content: str) -> None:
        nonlocal fail_after_copy
        original_atomic_write(path, content)
        if path == destination and fail_after_copy:
            fail_after_copy = False
            raise OSError("injected crash after tombstone copy")

    monkeypatch.setattr(migration, "atomic_write_text", write_then_fail)
    with pytest.raises(
        ApplyError, match="injected crash after tombstone copy"
    ) as failure:
        migration.apply_layout5_to_layout6(apply_context)
    assert failure.value.code == "TASKLEDGER_LAYOUT5_MIGRATION_INTERRUPTED"
    assert source.is_file()
    assert destination.read_bytes() == base64.b64decode(
        tombstone_plan["target_contents_base64"]
    )
    journal_path = (
        context.mounts["data"] / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "interrupted"
    assert journal["last_operation"]["kind"] == "task_renames"

    monkeypatch.setattr(migration, "atomic_write_text", original_atomic_write)
    resumed = migration.apply_layout5_to_layout6(apply_context)
    assert resumed.status == "applied"
    assert resumed.details["recovered"] is True
    assert not source.exists()
    assert destination.is_file()
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == "complete"


def test_layout5_plan_blocks_ambiguous_relationships_and_mixed_directories(
    tmp_path: Path,
) -> None:
    context = _context(tmp_path)
    _write_task(context, "task-0001", parent_task_id="task-9999")

    unresolved = migration.build_layout5_provider_plan(context)
    assert any(
        blocker["code"] == "unresolved_task_relation" for blocker in unresolved.blockers
    )

    uuid_directory = (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / str(uuid7())
    )
    uuid_directory.mkdir(parents=True)
    mixed = migration.build_layout5_provider_plan(context)
    assert any(
        blocker["code"] == "mixed_task_directories_without_migration_journal"
        for blocker in mixed.blockers
    )


def test_layout5_plan_rebuilds_nonempty_derived_lock_index(tmp_path: Path) -> None:
    context = _context(tmp_path)
    lock_index = context.mounts["indexes"] / "ledgers" / "main" / "active_locks.json"
    lock_index.parent.mkdir(parents=True)
    lock_index.write_text('[{"lock_id":"expired-cache-entry"}]\n', encoding="utf-8")

    plan = migration.build_layout5_provider_plan(context)

    assert plan.blockers == ()
    assert len(plan.warnings) == 1
    assert "Derived active-lock index" in plan.warnings[0]
    assert "will be rebuilt" in plan.warnings[0]


def test_layout5_reviewed_expired_checkout_lock_closes_run_with_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    lock_path, task_path, run_path = _write_reviewable_checkout_lock(context)
    index_path = context.mounts["indexes"] / "ledgers" / "main" / "active_locks.json"
    index_path.parent.mkdir(parents=True)
    index_path.write_text(
        json.dumps([yaml.safe_load(lock_path.read_text(encoding="utf-8"))]) + "\n",
        encoding="utf-8",
    )
    original_lock = lock_path.read_bytes()
    original_task = task_path.read_bytes()
    original_run = run_path.read_bytes()

    blocked = migration.build_layout5_provider_plan(context)
    assert any(
        item["code"] == "legacy_lock_resolution_required" for item in blocked.blockers
    )
    template = layout5_lock_review.lock_resolution_template(context)
    with pytest.raises(PlanError) as incomplete_review:
        migration.build_layout5_provider_plan(
            context, lock_resolution_content=json.dumps(template, sort_keys=True)
        )
    assert incomplete_review.value.code == "TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID"
    decision = template["decisions"][0]
    decision.update(
        {
            "reviewed_by": "project-owner",
            "implementation_complete": True,
            "holder_inactive_confirmed": True,
            "activity_check_evidence": "Verified no worker remains.",
            "reviewed_at": "2026-12-26T12:00:00+00:00",
            "reason": "Owner confirmed this implementation is complete.",
        }
    )
    provider_plan = migration.build_layout5_provider_plan(
        context, lock_resolution_content=json.dumps(template, sort_keys=True)
    )
    assert provider_plan.blockers == ()
    actions = provider_plan.provider_data["layout5_migration_plan"][
        "reviewed_lock_resolutions"
    ]
    assert len(actions) == 1
    assert actions[0]["lock_id"] == "lock-legacy-0001"

    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    task_rename = next(
        item
        for item in ledger_plan["task_renames"]
        if item["legacy_task_id"] == "task-0001"
    )
    task_uuid = task_rename["task_uuid"]
    migrated_task = (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / task_uuid / "task.md"
    )
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    original_atomic_write = migration.atomic_write_text
    resolved_task = base64.b64decode(actions[0]["task_target_base64"]).decode("utf-8")
    fail_after_task_update = True

    def write_then_fail(path: Path, content: str) -> None:
        nonlocal fail_after_task_update
        original_atomic_write(path, content)
        if (
            path == migrated_task
            and content == resolved_task
            and fail_after_task_update
        ):
            fail_after_task_update = False
            raise OSError("injected crash after reviewed task update")

    monkeypatch.setattr(migration, "atomic_write_text", write_then_fail)
    with pytest.raises(
        ApplyError, match="injected crash after reviewed task update"
    ) as failure:
        migration.apply_layout5_to_layout6(_migration_context(context, provider_plan))
    assert failure.value.code == "TASKLEDGER_LAYOUT5_MIGRATION_INTERRUPTED"

    monkeypatch.setattr(migration, "atomic_write_text", original_atomic_write)
    result = migration.apply_layout5_to_layout6(
        _migration_context(context, provider_plan)
    )
    assert result.status == "applied"
    assert result.details["recovered"] is True
    assert not lock_path.exists()
    lock_archive = context.mounts["data"] / actions[0]["lock_archive_path"]
    assert lock_archive.read_bytes() == original_lock
    migrated_run = migrated_task.parent / "runs" / "run-0001.md"
    task_metadata, _ = read_front_matter_document(migrated_task)
    run_metadata, _ = read_front_matter_document(migrated_run)
    assert task_metadata["status_stage"] == "implemented"
    assert run_metadata["status"] == "finished"
    assert run_metadata["finished_at"] == "2026-12-26T12:00:00+00:00"

    journal_path = (
        context.mounts["data"] / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    stored_action = journal["provider_plan"]["provider_data"]["layout5_migration_plan"][
        "reviewed_lock_resolutions"
    ][0]
    assert base64.b64decode(stored_action["task_original_base64"]) == original_task
    assert base64.b64decode(stored_action["run_original_base64"]) == original_run
    assert stored_action["reviewed_by"] == "project-owner"


def test_layout5_active_checkout_lock_cannot_be_overridden(
    tmp_path: Path,
) -> None:
    context = _context(tmp_path)
    _write_reviewable_checkout_lock(context, expired=False)
    template = layout5_lock_review.lock_resolution_template(context)

    plan = migration.build_layout5_provider_plan(
        context, lock_resolution_content=json.dumps(template, sort_keys=True)
    )

    assert any(item["code"] == "active_legacy_task_lock" for item in plan.blockers)
    assert template["decisions"] == []


def test_layout5_reviewed_lock_resolution_rejects_changed_run(
    tmp_path: Path,
) -> None:
    context = _context(tmp_path)
    _lock_path, _task_path, run_path = _write_reviewable_checkout_lock(context)
    template = layout5_lock_review.lock_resolution_template(context)
    template["decisions"][0].update(
        {
            "reviewed_by": "project-owner",
            "implementation_complete": True,
            "holder_inactive_confirmed": True,
            "activity_check_evidence": "Verified no worker remains.",
            "reviewed_at": "2026-12-26T12:00:00+00:00",
            "reason": "Reviewed implementation completion.",
        }
    )
    run_path.write_text(
        run_path.read_text(encoding="utf-8") + "Run changed after review.\n",
        encoding="utf-8",
    )

    with pytest.raises(PlanError) as failure:
        migration.build_layout5_provider_plan(
            context, lock_resolution_content=json.dumps(template, sort_keys=True)
        )

    assert failure.value.code == "TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE"


def test_layout5_malformed_checkout_lock_remains_blocked(tmp_path: Path) -> None:
    context = _context(tmp_path)
    lock_path, _task_path, _run_path = _write_reviewable_checkout_lock(context)
    lock_path.write_text("object_type: [broken\n", encoding="utf-8")

    plan = migration.build_layout5_provider_plan(context)

    assert any(item["code"] == "invalid_legacy_task_lock" for item in plan.blockers)


def test_layout5_stale_source_is_rejected_before_backup_or_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    task_one, _, _ = _sample_source(context)
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    apply_context = _migration_context(context, provider_plan)
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    task_one.write_text(
        task_one.read_text(encoding="utf-8") + "Changed.\n", encoding="utf-8"
    )

    with pytest.raises(ApplyError) as failure:
        migration.apply_layout5_to_layout6(apply_context)

    assert failure.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert task_one.is_file()
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 5
    )
    assert not list(
        context.mounts["data"].parent.glob(
            f"{context.mounts['data'].name}.layout6-backup-*"
        )
    )


def test_layout5_keeps_active_alias_and_event_history_resolvable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _sample_source(context)
    task_uuid = migration._deterministic_legacy_task_uuid(
        project_uuid=context.project_uuid,
        ledger_ref="main",
        legacy_task_id="task-0001",
        created_at="2020-01-01T00:00:00+00:00",
    )

    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True)
    active_path.write_text(
        yaml.safe_dump(
            {
                "object_type": "active_task",
                "schema_version": 1,
                "file_version": "v2",
                "task_id": "task-0001",
            }
        ),
        encoding="utf-8",
    )
    active_bytes = active_path.read_bytes()

    event_id = "legacy-event-0001"
    event_dir = context.mounts["logs"] / "ledgers" / "main" / "events"
    event_dir.mkdir(parents=True)
    event_bytes = (
        json.dumps(
            {
                "schema_version": 1,
                "object_type": "event",
                "file_version": "v2",
                "event_id": event_id,
                "ts": "2020-01-02T00:00:00+00:00",
                "event": "task.updated",
                "task_id": "task-0001",
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    event_path = event_dir / "2020-01-02.ndjson"
    event_path.write_bytes(event_bytes)

    history_mapping = {
        "event_id": event_id,
        "task_uuid": task_uuid,
        "task_id_at_recovery": "task-0001",
        "source_legacy_task_id": "task-0001",
        "basis": "explicit_uuid",
    }
    transaction_id = str(uuid7())
    history_path = (
        context.config_path.parent
        / "_recovery"
        / "event-identity-history"
        / f"{transaction_id}.json"
    )
    history_path.parent.mkdir(parents=True)
    history_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "object_type": "task_event_identity_attribution",
                "status": "complete",
                "transaction_id": transaction_id,
                "plan_id": "a" * 64,
                "completed_at": "2020-01-03T00:00:00+00:00",
                "prior_receipt_sha256": "b" * 64,
                "mappings": [history_mapping],
            },
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    history_bytes = history_path.read_bytes()

    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    migration.apply_layout5_to_layout6(_migration_context(context, provider_plan))

    assert active_path.read_bytes() == active_bytes
    assert event_path.read_bytes() == event_bytes
    assert history_path.read_bytes() == history_bytes

    context6 = replace(
        context,
        storage_metadata={
            **context.storage_metadata,
            "storage_layout_version": 6,
        },
        layout_version=6,
    )
    layout6_result = layout6_plan.build_layout6_provider_plan(
        context6, active_task=None, attribution_map_content=None
    )
    assert layout6_result.blockers == ()
    source = layout6_result.provider_data["migration_plan"]["source"]
    assert source["active_task_target"]["task_uuid"] == task_uuid
    assert source["event_identity_history"] == [
        {"event_id": event_id, "mapping": history_mapping}
    ]


def test_layout5_apply_recovers_mixed_task_directories_from_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _sample_source(context)
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    apply_context = _migration_context(context, provider_plan)
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    original_apply_rename = migration._apply_rename
    fail_after_rename = True

    def rename_then_fail(ledger_dir: Path, item: dict[str, Any]) -> None:
        nonlocal fail_after_rename
        original_apply_rename(ledger_dir, item)
        if fail_after_rename:
            fail_after_rename = False
            raise OSError("injected crash after task directory rename")

    monkeypatch.setattr(migration, "_apply_rename", rename_then_fail)
    with pytest.raises(ApplyError, match="injected crash after task directory rename"):
        migration.apply_layout5_to_layout6(apply_context)

    tasks_dir = context.mounts["data"] / "ledgers" / "main" / "tasks"
    names = {path.name for path in tasks_dir.iterdir()}
    assert any(name.startswith("task-") for name in names)
    assert any(len(name) == 36 for name in names)
    journal_path = (
        context.mounts["data"] / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "interrupted"

    monkeypatch.setattr(migration, "_apply_rename", original_apply_rename)
    resumed = migration.apply_layout5_to_layout6(apply_context)
    assert resumed.status == "applied"
    assert resumed.details["recovered"] is True
    assert all(not path.name.startswith("task-") for path in tasks_dir.iterdir())
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == "complete"


def test_layout5_plan_blocks_unresolved_git_conflicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _write_task(context, "task-0001")

    def fake_run(
        args: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        if args[-1] == "--is-inside-work-tree":
            return subprocess.CompletedProcess(args, 0, stdout="true\n", stderr="")
        return subprocess.CompletedProcess(
            args, 0, stdout="unmerged-file.md\n", stderr=""
        )

    monkeypatch.setattr(migration.subprocess, "run", fake_run)
    plan = migration.build_layout5_provider_plan(context)

    blocker = next(
        item for item in plan.blockers if item["code"] == "unresolved_git_conflicts"
    )
    assert blocker["paths"] == ["unmerged-file.md"]
    assert (
        context.storage_path.read_text(encoding="utf-8").find(
            "storage_layout_version: 5"
        )
        >= 0
    )


def test_layout5_plan_blocks_active_task_lock(tmp_path: Path) -> None:
    context = _context(tmp_path)
    task_path = _write_task(context, "task-0001")
    lock_path = task_path.parent / "lock.yaml"
    lock_path.write_text(
        yaml.safe_dump(
            {
                "schema_version": 1,
                "object_type": "lock",
                "lock_id": "active-lock",
                "task_id": "task-0001",
                "stage": "implementing",
                "run_id": "run-0001",
                "created_at": "2020-01-01T00:00:00+00:00",
                "expires_at": "2999-01-01T00:00:00+00:00",
                "reason": "active task lock",
                "holder": {"actor_type": "agent", "actor_name": "worker"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    plan = migration.build_layout5_provider_plan(context)

    assert any(
        blocker["code"] == "active_task_lock" and blocker["path"] == str(lock_path)
        for blocker in plan.blockers
    )


def test_layout5_expired_task_lock_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    task_path = _write_task(context, "task-0001")
    lock_path = task_path.parent / "lock.yaml"
    lock_bytes = yaml.safe_dump(
        {
            "schema_version": 1,
            "object_type": "lock",
            "lock_id": "expired-lock",
            "task_id": "task-0001",
            "stage": "implementing",
            "run_id": "run-0001",
            "created_at": "2020-01-01T00:00:00+00:00",
            "expires_at": "2000-01-01T02:00:00+00:00",
            "reason": "expired legacy lock",
            "holder": {"actor_type": "agent", "actor_name": "former-agent"},
        },
        sort_keys=False,
    ).encode("utf-8")
    lock_path.write_bytes(lock_bytes)
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    task_uuid = ledger_plan["task_renames"][0]["task_uuid"]

    migration.apply_layout5_to_layout6(_migration_context(context, provider_plan))

    migrated_lock = (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / task_uuid / "lock.yaml"
    )
    assert migrated_lock.read_bytes() == lock_bytes


def test_layout5_multi_ledger_apply_recovers_before_version_bump(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _write_task(context, "task-0001")
    _write_task(context, "task-0001", ledger_ref="feature")
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    apply_context = _migration_context(context, provider_plan)
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    original_apply_rename = migration._apply_rename
    fail_after_main_rename = True

    def rename_then_fail(ledger_dir: Path, item: dict[str, Any]) -> None:
        nonlocal fail_after_main_rename
        original_apply_rename(ledger_dir, item)
        if ledger_dir.name == "main" and fail_after_main_rename:
            fail_after_main_rename = False
            raise OSError("injected failure in the second ledger")

    monkeypatch.setattr(migration, "_apply_rename", rename_then_fail)
    with pytest.raises(ApplyError, match="injected failure in the second ledger"):
        migration.apply_layout5_to_layout6(apply_context)
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 5
    )

    monkeypatch.setattr(migration, "_apply_rename", original_apply_rename)
    result = migration.apply_layout5_to_layout6(apply_context)

    assert result.status == "applied"
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 6
    )
    for ledger_ref in ("feature", "main"):
        tasks_dir = context.mounts["data"] / "ledgers" / ledger_ref / "tasks"
        assert len(list(tasks_dir.iterdir())) == 1
        assert not next(tasks_dir.iterdir()).name.startswith("task-")


def test_layout5_apply_rejects_git_conflict_added_after_planning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    task_path = _write_task(context, "task-0001")
    conflict_state = {"present": False}

    def fake_run(
        args: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        if args[-1] == "--is-inside-work-tree":
            return subprocess.CompletedProcess(args, 0, stdout="true\n", stderr="")
        output = "unmerged-file.md\n" if conflict_state["present"] else ""
        return subprocess.CompletedProcess(args, 0, stdout=output, stderr="")

    monkeypatch.setattr(migration.subprocess, "run", fake_run)
    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    conflict_state["present"] = True

    with pytest.raises(ApplyError) as failure:
        migration.apply_layout5_to_layout6(_migration_context(context, provider_plan))

    assert failure.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert task_path.is_file()
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 5
    )
    assert not list(
        context.mounts["data"].parent.glob(
            f"{context.mounts['data'].name}.layout6-backup-*"
        )
    )


def _write_empty_legacy_reservation(context: TaskledgerContext) -> Path:
    source = context.mounts["data"] / "ledgers" / "main" / "tasks" / "task-0002"
    for name in ("audit", "handoffs", "questions", "requirements", "reviews"):
        (source / name).mkdir(parents=True, exist_ok=True)
    return source


def test_layout5_converts_proven_empty_existing_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    _sample_source(context)
    source = _write_empty_legacy_reservation(context)
    source_shape = migration._empty_reservation_shape(source)
    assert source_shape is not None
    source_digest = migration._tree_sha256(source)
    before = fingerprint_mounts(context.mounts)

    provider_plan = migration.build_layout5_provider_plan(context)
    assert provider_plan.blockers == ()
    assert fingerprint_mounts(context.mounts) == before
    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    assert [item["legacy_task_id"] for item in ledger_plan["task_renames"]] == [
        "task-0001",
        "task-0003",
    ]
    conversion = ledger_plan["reservation_conversions"][0]
    assert conversion["legacy_task_id"] == "task-0002"
    assert conversion["source_tree_sha256"] == source_digest
    assert conversion["source_shape"] == source_shape
    assert conversion["old"] == "tasks/task-0002"
    assert conversion["new"] == f"tombstones/{conversion['task_uuid']}.toml"

    monkeypatch.setattr(migration, "load_taskledger_context", lambda _root: context)
    result = migration.apply_layout5_to_layout6(
        _migration_context(context, provider_plan)
    )
    assert result.status == "applied"
    assert not source.exists()
    assert not (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / conversion["task_uuid"]
    ).exists()
    tombstone = context.mounts["data"] / "ledgers" / "main" / conversion["new"]
    payload = tomllib.loads(tombstone.read_text(encoding="utf-8"))
    assert payload["task_uuid"] == conversion["task_uuid"]
    assert payload["legacy_task_id"] == "task-0002"

    journal_path = Path(result.provider_receipt_path or "")
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    phases = [
        item["phase"]
        for item in journal["operation_history"]
        if item["kind"] == "reservation_conversions"
    ]
    assert "tombstone_published" in phases
    assert "source_removed" in phases
    backup_source = (
        Path(journal["backup_paths"]["data"])
        / "ledgers"
        / "main"
        / "tasks"
        / "task-0002"
    )
    assert sorted(path.name for path in backup_source.iterdir()) == sorted(
        source_shape["directories"]
    )
    assert not [path for path in backup_source.rglob("*") if path.is_file()]


@pytest.mark.parametrize("reference_kind", ["active", "event", "snapshot"])
def test_layout5_blocks_referenced_missing_record_directory(
    tmp_path: Path, reference_kind: str
) -> None:
    context = _context(tmp_path)
    _write_task(context, "task-0001")
    _write_task(context, "task-0003")
    source = _write_empty_legacy_reservation(context)
    task_uuid = migration._deterministic_legacy_task_uuid(
        project_uuid=context.project_uuid,
        ledger_ref="main",
        legacy_task_id="task-0002",
        created_at="legacy-reservation",
    )
    if reference_kind == "active":
        reference = context.mounts["runtime"] / "ledgers" / "main" / "active-task.yaml"
        reference.parent.mkdir(parents=True)
        reference.write_text(
            f"task_id: task-0002\ntask_uuid: {task_uuid}\n", encoding="utf-8"
        )
    elif reference_kind == "event":
        reference = context.mounts["logs"] / "ledgers" / "main" / "events.ndjson"
        reference.parent.mkdir(parents=True)
        reference.write_text(
            json.dumps({"task_id": "task-0002", "task_uuid": task_uuid}) + "\n",
            encoding="utf-8",
        )
    else:
        reference = (
            context.mounts["runtime"]
            / "ledgers"
            / "main"
            / "workspace-snapshots"
            / "task-0002"
            / "run-0001.workspace-snapshot.json"
        )
        reference.parent.mkdir(parents=True)
        reference.write_text(
            json.dumps({"task_id": "task-0002", "task_uuid": task_uuid}),
            encoding="utf-8",
        )
    before = fingerprint_mounts(context.mounts)

    provider_plan = migration.build_layout5_provider_plan(context)
    blockers = [
        item
        for item in provider_plan.blockers
        if item.get("code") == "incomplete_legacy_task_identity"
    ]
    assert len(blockers) == 1
    assert blockers[0]["classification"] == "referenced_missing_record"
    assert str(reference) in blockers[0]["references"]
    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    assert ledger_plan["reservation_conversions"] == []
    assert all(
        item["legacy_task_id"] != "task-0002" for item in ledger_plan["task_renames"]
    )
    assert source.is_dir()
    assert fingerprint_mounts(context.mounts) == before


@pytest.mark.parametrize("partial_shape", ["file", "unexpected_directory"])
def test_layout5_blocks_partial_missing_record_directory(
    tmp_path: Path, partial_shape: str
) -> None:
    context = _context(tmp_path)
    _write_task(context, "task-0001")
    _write_task(context, "task-0003")
    source = _write_empty_legacy_reservation(context)
    if partial_shape == "file":
        (source / "notes.txt").write_text("preserve me\n", encoding="utf-8")
    else:
        (source / "unexpected" / "nested").mkdir(parents=True)

    provider_plan = migration.build_layout5_provider_plan(context)
    blockers = [
        item
        for item in provider_plan.blockers
        if item.get("code") == "incomplete_legacy_task_identity"
    ]
    assert len(blockers) == 1
    assert blockers[0]["classification"] == "partial_missing_record"
    ledger_plan = provider_plan.provider_data["layout5_migration_plan"]["ledgers"][0]
    assert ledger_plan["reservation_conversions"] == []
    assert all(
        item["legacy_task_id"] != "task-0002" for item in ledger_plan["task_renames"]
    )
    assert source.exists()
