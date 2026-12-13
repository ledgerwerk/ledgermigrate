from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml
from ledgercore import uuid7

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.tools.taskledger import provider as provider_module
from ledgermigrate.tools.taskledger.context import (
    TaskledgerContext,
    fingerprint_mounts,
)
from ledgermigrate.tools.taskledger.migrations import layout6_apply as apply_module
from ledgermigrate.tools.taskledger.migrations.layout6_mount_topology import path_digest
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"


def _context(
    tmp_path: Path, monkeypatch: Any, *, co_located: bool = False
) -> TaskledgerContext:
    project = tmp_path / "project"
    project.mkdir()
    roles = ("data", "logs", "runtime", "indexes")
    if co_located:
        shared = tmp_path / "shared-mount"
        mounts = {
            name: shared if name != "indexes" else tmp_path / "external-indexes"
            for name in roles
        }
    else:
        mounts = {name: tmp_path / f"external-{name}" for name in roles}
    for mount in set(mounts.values()):
        mount.mkdir()
    storage = mounts["data"] / "storage.yaml"
    storage.write_text(
        "storage_layout_version: 6\n"
        "record_schema_version: 1\n"
        "created_with_taskledger: test\n"
        "created_at: '2026-01-01T00:00:00+00:00'\n",
        encoding="utf-8",
    )
    context = TaskledgerContext(
        project_root=project,
        project_uuid=_PROJECT_UUID,
        config_path=project / ".ledger" / "taskledger" / "config.toml",
        mounts=mounts,
        storage_path=storage,
        storage_metadata={
            "storage_layout_version": 6,
            "record_schema_version": 1,
            "created_with_taskledger": "test",
            "created_at": "2026-01-01T00:00:00+00:00",
        },
        layout_version=6,
    )

    def load_context(_root: Path) -> TaskledgerContext:
        metadata = yaml.safe_load(storage.read_text(encoding="utf-8"))
        return replace(
            context,
            storage_metadata=metadata,
            layout_version=metadata.get("storage_layout_version"),
        )

    monkeypatch.setattr(provider_module, "load_taskledger_context", load_context)
    return context


def _write_task(
    context: TaskledgerContext,
    task_id: str = "task-0001",
    *,
    ledger_ref: str = "main",
) -> str:
    task_uuid = str(uuid7())
    path = (
        context.mounts["data"]
        / "ledgers"
        / ledger_ref
        / "tasks"
        / task_uuid
        / "task.md"
    )
    path.parent.mkdir(parents=True)
    path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        f"id: {task_id}\n"
        f"title: {task_id}\n"
        f"slug: {task_id}\n"
        "status_stage: draft\n"
        "---\n"
        "Task body.\n",
        encoding="utf-8",
    )
    return task_uuid


def _write_task_event(
    context: TaskledgerContext,
    ledger_ref: str,
    event_id: str,
    task_uuid: str | None = None,
) -> Path:
    path = (
        context.mounts["logs"] / "ledgers" / ledger_ref / "events" / "2026-11-13.ndjson"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    event = {
        "schema_version": 1,
        "object_type": "event",
        "file_version": "v2",
        "event_id": event_id,
        "ts": "2026-11-13T04:05:06+00:00",
        "event": "task.updated",
        "task_id": "task-0001",
        "actor": {"actor_type": "agent", "actor_name": "test"},
        "harness": None,
        "data": {},
    }
    if task_uuid is not None:
        event["task_uuid"] = task_uuid
    path.write_text(json.dumps(event, sort_keys=True) + "\n", encoding="utf-8")
    return path


def _review_task_identity_template(
    context: TaskledgerContext,
    provider: TaskledgerProvider,
    tmp_path: Path,
    canonical_task_uuid: str,
) -> tuple[dict[str, object], Path]:
    template_path = tmp_path / "identity-template.yaml"
    result = provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    template["task_identity_groups"][0]["canonical_task_uuid"] = canonical_task_uuid
    reviewed_path = tmp_path / "reviewed-identity-map.yaml"
    reviewed_path.write_text(yaml.safe_dump(template), encoding="utf-8")
    return result, reviewed_path


def test_layout6_plan_is_deterministic_and_read_only(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    before = fingerprint_mounts(context.mounts)

    first = build_plan(provider, context.project_root)
    second = build_plan(provider, context.project_root)

    assert first.plan_id == second.plan_id
    assert first.source_fingerprint == second.source_fingerprint
    assert first.backup_mode == "provider"
    assert first.provider_data["migration_plan"]["source"]["layout_version"] == 6
    assert before == fingerprint_mounts(context.mounts)
    assert not list(tmp_path.glob("*.layout6-backup-*"))


def test_active_task_input_is_normalized_and_bound_to_plan_id(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid = _write_task(context)
    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True)
    active_path.write_text(
        yaml.safe_dump(
            {
                "object_type": "active_task",
                "schema_version": 1,
                "file_version": "v2",
                "task_id": "task-0001",
                "task_uuid": task_uuid,
            }
        ),
        encoding="utf-8",
    )
    provider = TaskledgerProvider()

    automatic = build_plan(provider, context.project_root)
    cleared = build_plan(
        provider, context.project_root, inputs={"active_task": "clear"}
    )
    explicit = build_plan(
        provider, context.project_root, inputs={"active_task": task_uuid}
    )

    automatic_source = automatic.provider_data["migration_plan"]["source"]
    cleared_source = cleared.provider_data["migration_plan"]["source"]
    explicit_source = explicit.provider_data["migration_plan"]["source"]
    assert automatic.plan_id != cleared.plan_id
    assert cleared.plan_id != explicit.plan_id
    assert (
        automatic_source["active_task_target"]["selected_by"] == "selected_ledger_ref"
    )
    assert cleared_source["active_task_target"] is None
    assert explicit_source["active_task_target"]["selected_by"] == "explicit"


def test_unknown_inputs_and_invalid_attribution_paths_are_rejected(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()

    with pytest.raises(PlanError, match="unknown inputs") as unknown:
        build_plan(provider, context.project_root, inputs={"guess": "value"})
    assert unknown.value.code == "LEDGERMIGRATE_UNKNOWN_PLAN_INPUT"

    in_mount = context.mounts["data"] / "review.yaml"
    in_mount.write_text("{}\n", encoding="utf-8")
    with pytest.raises(PlanError) as mounted:
        build_plan(
            provider,
            context.project_root,
            inputs={"attribution_map": str(in_mount)},
        )
    assert mounted.value.code == "TASKLEDGER_ATTRIBUTION_MAP_IN_MOUNT"

    target = tmp_path / "review.yaml"
    target.write_text("{}\n", encoding="utf-8")
    symlink = tmp_path / "review-link.yaml"
    symlink.symlink_to(target)
    with pytest.raises(PlanError) as linked:
        build_plan(
            provider,
            context.project_root,
            inputs={"attribution_map": str(symlink)},
        )
    assert linked.value.code == "TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT"


def test_embedded_attribution_content_changes_plan_identity(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    baseline = build_plan(provider, context.project_root)
    source_fingerprint = baseline.source_fingerprint
    content = (
        "schema_version: 1\n"
        "kind: taskledger_layout6_to_layout7_attribution\n"
        f"source_fingerprint: {source_fingerprint}\n"
        "events: []\n"
        "workspace_snapshots: []\n"
    )
    reviewed_file = tmp_path / "review.yaml"
    reviewed_file.write_text(content, encoding="utf-8")
    first = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_file)},
    )
    reviewed_file.write_text(content + "# reviewed\n", encoding="utf-8")
    second = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_file)},
    )

    assert first.source_fingerprint == second.source_fingerprint == source_fingerprint
    assert first.plan_id != second.plan_id
    embedded = first.provider_data["plan_inputs"]["attribution_map_content"]
    assert embedded == content
    expected_digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    assert (
        first.provider_data["plan_inputs"]["attribution_map_sha256"] == expected_digest
    )


def test_stale_layout6_source_is_rejected_before_mutation(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    changed_source = context.mounts["data"] / "additional-source.txt"
    changed_source.write_text("changed\n", encoding="utf-8")

    with pytest.raises(ApplyError) as stale:
        apply_plan(provider, plan)

    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not list(tmp_path.glob("*.layout6-backup-*"))


def test_active_lock_produces_an_actionable_blocked_plan(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    lock_path = context.mounts["runtime"] / "locks" / "active.yaml"
    lock_path.parent.mkdir()
    lock_path.write_text(
        yaml.safe_dump(
            {
                "object_type": "lock",
                "schema_version": 1,
                "file_version": "v2",
                "stage": "implementing",
                "lock_id": "lock-1",
                "task_id": "task-0001",
                "run_id": "run-1",
                "created_at": "2025-01-01T00:00:00Z",
                "reason": "active test lock",
            }
        ),
        encoding="utf-8",
    )

    plan = build_plan(TaskledgerProvider(), context.project_root)
    blockers = plan.provider_data["migration_plan"]["blockers"]
    lock_blocker = next(
        item for item in blockers if item["code"] == "locks_block_migration"
    )

    assert lock_blocker["active_count"] == 1
    assert lock_blocker["active"] == [str(lock_path)]


def test_attribution_template_is_written_outside_mounts(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    output = tmp_path / "review-template.yaml"
    before = fingerprint_mounts(context.mounts)

    result = TaskledgerProvider().write_attribution_template(
        context.project_root, output
    )

    assert result["output"] == str(output)
    assert result["source_fingerprint"]
    assert output.is_file()
    assert before == fingerprint_mounts(context.mounts)
    with pytest.raises(PlanError) as inside:
        TaskledgerProvider().write_attribution_template(
            context.project_root, context.mounts["data"] / "review.yaml"
        )
    assert inside.value.code == "TASKLEDGER_ATTRIBUTION_TEMPLATE_IN_MOUNT"
    dangling_output = tmp_path / "dangling-template.yaml"
    dangling_output.symlink_to(tmp_path / "missing-template.yaml")
    with pytest.raises(PlanError) as linked_output:
        TaskledgerProvider().write_attribution_template(
            context.project_root, dangling_output
        )
    assert linked_output.value.code == "TASKLEDGER_ATTRIBUTION_TEMPLATE_SYMLINK"


def test_reviewed_cross_namespace_task_identity_merge_deduplicates_equal_history(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    canonical_task_uuid = _write_task(context, "task-0001")
    feature_task_uuid = _write_task(context, "task-0001", ledger_ref="feature")
    _write_task_event(context, "main", "evt-cross-namespace-1")
    _write_task_event(
        context,
        "feature",
        "evt-cross-namespace-1",
        task_uuid=feature_task_uuid,
    )
    provider = TaskledgerProvider()

    blocked = build_plan(provider, context.project_root)
    assert any(
        item["code"] == "duplicate_event_id"
        for item in blocked.provider_data["migration_plan"]["blockers"]
    )

    template_result, reviewed_path = _review_task_identity_template(
        context, provider, tmp_path, canonical_task_uuid
    )
    assert template_result["task_identity_group_count"] == 1
    reviewed = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    migration_plan = reviewed.provider_data["migration_plan"]
    source = migration_plan["source"]
    assert migration_plan["blockers"] == []
    assert source["reviewed_attribution"]["task_identity_decision_count"] == 1
    assert any(
        item["event_id"] == "evt-cross-namespace-1"
        for item in source["event_deduplications"]
    )
    assert any(
        item["kind"] == "task_bundle" for item in source["task_bundle_deduplications"]
    )

    applied = apply_plan(provider, reviewed)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert len(list((context.mounts["data"] / "tasks").iterdir())) == 1
    migrated_events = context.mounts["logs"] / "events" / "2026-11-13.ndjson"
    event_rows = migrated_events.read_text(encoding="utf-8").splitlines()
    assert len(event_rows) == 1
    assert json.loads(event_rows[0])["event_id"] == "evt-cross-namespace-1"


def test_reviewed_task_identity_merge_keeps_divergent_bundles_blocked(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    canonical_task_uuid = _write_task(context, "task-0001")
    feature_uuid = _write_task(context, "task-0001", ledger_ref="feature")
    feature_task = (
        context.mounts["data"]
        / "ledgers"
        / "feature"
        / "tasks"
        / feature_uuid
        / "task.md"
    )
    feature_task.write_text(
        feature_task.read_text(encoding="utf-8") + "Divergent content.\n",
        encoding="utf-8",
    )
    _write_task_event(context, "main", "evt-divergent-namespace-1")
    _write_task_event(context, "feature", "evt-divergent-namespace-1")
    provider = TaskledgerProvider()
    _template_result, reviewed_path = _review_task_identity_template(
        context, provider, tmp_path, canonical_task_uuid
    )

    reviewed = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    blockers = reviewed.provider_data["migration_plan"]["blockers"]
    assert any(blocker["code"] == "divergent_task_uuid" for blocker in blockers)
    assert not any(blocker["code"] == "duplicate_event_id" for blocker in blockers)


def test_reviewed_event_attribution_template_is_exact_and_source_bound(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    first_uuid = _write_task(context, "task-0042")
    _write_task(context, "task-0042")
    event_path = (
        context.mounts["logs"] / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    )
    event_path.parent.mkdir(parents=True)
    event = {
        "schema_version": 1,
        "object_type": "event",
        "file_version": "v2",
        "event_id": "evt-ambiguous-1",
        "ts": "2026-11-13T04:05:06+00:00",
        "event": "task.updated",
        "task_id": "task-0042",
        "actor": {"actor_type": "agent", "actor_name": "test"},
        "harness": None,
        "data": {},
    }
    event_path.write_text(json.dumps(event, sort_keys=True) + "\n", encoding="utf-8")
    provider = TaskledgerProvider()
    blocked = build_plan(provider, context.project_root)
    assert any(
        item["code"] == "ambiguous_task_alias_reference"
        for item in blocked.provider_data["migration_plan"]["blockers"]
    )

    template_path = tmp_path / "attribution-template.yaml"
    template_result = provider.write_attribution_template(
        context.project_root, template_path
    )
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    assert template_result["event_decision_count"] == 1
    assert template["events"][0]["event_id"] == "evt-ambiguous-1"
    template["events"][0]["task_uuid"] = first_uuid
    reviewed_path = tmp_path / "reviewed-attribution.yaml"
    reviewed_path.write_text(yaml.safe_dump(template), encoding="utf-8")

    reviewed = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    source = reviewed.provider_data["migration_plan"]["source"]
    assert source["unresolved_events"] == []
    assert source["reviewed_attribution"]["event_decision_count"] == 1
    assert not any(
        item["code"] == "ambiguous_task_alias_reference"
        for item in reviewed.provider_data["migration_plan"]["blockers"]
    )
    original_event = event_path.read_bytes()
    event_path.write_bytes(original_event + b"\n")
    with pytest.raises(ApplyError) as stale_apply:
        apply_plan(provider, reviewed)
    assert stale_apply.value.code == "LEDGERMIGRATE_STALE_PLAN"
    with pytest.raises(PlanError, match="source fingerprint is stale"):
        build_plan(
            provider,
            context.project_root,
            inputs={"attribution_map": str(reviewed_path)},
        )

    event_path.write_bytes(original_event)
    original_mount_digests = {
        str(mount): path_digest(mount) for mount in context.mounts.values()
    }
    applied = apply_plan(provider, reviewed)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    step_details = applied.details["step_results"][0]["details"]
    for backup in step_details["physical_backups"]:
        assert (
            path_digest(Path(backup["backup"]))
            == original_mount_digests[backup["root"]]
        )
    repeated = apply_plan(provider, reviewed)
    assert repeated.status == "already_applied"
    assert repeated.provider_receipt_path == applied.provider_receipt_path


def test_apply_resumes_after_index_rebuild_failure(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_digests = {
        str(root): path_digest(root) for root in set(context.mounts.values())
    }
    original_rebuild = apply_module._rebuild_committed_indexes
    failed = False

    def fail_once(committed: TaskledgerContext) -> None:
        nonlocal failed
        receipt_path = (
            context.mounts["data"]
            / "migrations"
            / "layout6-to-layout7"
            / f"{plan.plan_id}.json"
        )
        assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == (
            "finalizing"
        )
        if not failed:
            failed = True
            raise OSError("injected index rebuild interruption")
        original_rebuild(committed)

    monkeypatch.setattr(apply_module, "_rebuild_committed_indexes", fail_once)
    with pytest.raises(OSError, match="injected index rebuild interruption"):
        apply_plan(provider, plan)

    receipt_path = (
        context.mounts["data"]
        / "migrations"
        / "layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    pending = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert pending["status"] == "finalizing"
    monkeypatch.setattr(apply_module, "_rebuild_committed_indexes", original_rebuild)

    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    complete = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert complete["status"] == "complete"
    for backup in complete["physical_backups"]:
        assert path_digest(Path(backup["backup"])) == original_digests[backup["root"]]
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))
    repeated = apply_plan(provider, plan)
    assert repeated.status == "already_applied"
    assert repeated.backup_paths == recovered.backup_paths


def test_apply_resumes_after_storage_metadata_write_failure(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_atomic_write = apply_module.atomic_write_text
    failed = False

    def fail_storage_metadata(path: Path, content: str) -> None:
        nonlocal failed
        if path == context.storage_path and not failed:
            failed = True
            raise OSError("injected storage metadata interruption")
        original_atomic_write(path, content)

    monkeypatch.setattr(apply_module, "atomic_write_text", fail_storage_metadata)
    with pytest.raises(OSError, match="injected storage metadata interruption"):
        apply_plan(provider, plan)

    receipt_path = (
        context.mounts["data"]
        / "migrations"
        / "layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == (
        "finalizing"
    )
    assert (
        yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))[
            "storage_layout_version"
        ]
        == 6
    )
    monkeypatch.setattr(apply_module, "atomic_write_text", original_atomic_write)

    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == (
        "complete"
    )
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))


def test_apply_resumes_after_partial_root_publication(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_publish = apply_module._publish_stage
    published_once = False

    def publish_then_interrupt(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal published_once
        original_publish(stage, root, managed)
        if not published_once:
            published_once = True
            raise OSError("injected publication interruption")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_interrupt)
    with pytest.raises(OSError, match="injected publication interruption"):
        apply_plan(provider, plan)

    journal_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == (
        "publishing"
    )
    monkeypatch.setattr(apply_module, "_publish_stage", original_publish)

    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == (
        "complete"
    )
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))


def test_apply_resumes_after_publication_before_provider_receipt(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_finalize = apply_module._finalize_layout7_migration

    def interrupt_before_receipt(*args: Any, **kwargs: Any) -> Any:
        raise OSError("injected post-publication interruption")

    monkeypatch.setattr(
        apply_module, "_finalize_layout7_migration", interrupt_before_receipt
    )
    with pytest.raises(OSError, match="injected post-publication interruption"):
        apply_plan(provider, plan)

    receipt_path = (
        context.mounts["data"]
        / "migrations"
        / "layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    assert not receipt_path.exists()
    monkeypatch.setattr(apply_module, "_finalize_layout7_migration", original_finalize)

    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == (
        "complete"
    )


@pytest.mark.parametrize(
    "failure_point",
    (
        "after_backup",
        "after_index_rebuild",
        "mid_residue_removal",
        "after_residue_removal",
        "after_verification",
        "after_completion_receipt",
    ),
)
def test_apply_recovers_at_finalization_boundaries(
    tmp_path: Path, monkeypatch: Any, failure_point: str
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    raised = False

    def fail_once() -> None:
        nonlocal raised
        if not raised:
            raised = True
            raise OSError(f"injected {failure_point} interruption")

    original_digests = {
        str(root): path_digest(root) for root in set(context.mounts.values())
    }
    if failure_point == "after_backup":
        original = apply_module._write_layout7_journal

        def fail_journal_after_backup(
            context_arg: TaskledgerContext,
            plan_arg: Any,
            journal: dict[str, Any],
        ) -> None:
            fail_once()
            original(context_arg, plan_arg, journal)

        monkeypatch.setattr(
            apply_module, "_write_layout7_journal", fail_journal_after_backup
        )
        restore = lambda: monkeypatch.setattr(
            apply_module, "_write_layout7_journal", original
        )
    elif failure_point == "after_index_rebuild":
        original = apply_module._remove_layout6_residue

        def fail_before_residue(context_arg: TaskledgerContext) -> None:
            fail_once()
            original(context_arg)

        monkeypatch.setattr(
            apply_module, "_remove_layout6_residue", fail_before_residue
        )
        restore = lambda: monkeypatch.setattr(
            apply_module, "_remove_layout6_residue", original
        )
    elif failure_point == "mid_residue_removal":
        original = apply_module._remove_layout6_residue

        def remove_some_residue(context_arg: TaskledgerContext) -> None:
            ledgers = context_arg.mounts["data"] / "ledgers"
            if ledgers.exists():
                apply_module.shutil.rmtree(ledgers)
            fail_once()
            original(context_arg)

        monkeypatch.setattr(
            apply_module, "_remove_layout6_residue", remove_some_residue
        )
        restore = lambda: monkeypatch.setattr(
            apply_module, "_remove_layout6_residue", original
        )
    elif failure_point == "after_residue_removal":
        original = apply_module._verify_layout7

        def fail_before_verification(*args: Any, **kwargs: Any) -> list[str]:
            fail_once()
            return original(*args, **kwargs)

        monkeypatch.setattr(apply_module, "_verify_layout7", fail_before_verification)
        restore = lambda: monkeypatch.setattr(apply_module, "_verify_layout7", original)
    elif failure_point == "after_verification":
        original = apply_module.atomic_write_text
        receipt_path = (
            context.mounts["data"]
            / "migrations"
            / "layout6-to-layout7"
            / f"{plan.plan_id}.json"
        )

        def fail_completion_receipt(path: Path, content: str) -> None:
            if path == receipt_path and json.loads(content).get("status") == "complete":
                fail_once()
            original(path, content)

        monkeypatch.setattr(apply_module, "atomic_write_text", fail_completion_receipt)
        restore = lambda: monkeypatch.setattr(
            apply_module, "atomic_write_text", original
        )
    else:
        original = apply_module.shutil.rmtree
        stage_path = (
            context.mounts["data"].parent
            / f".taskledger-layout7-stage-{plan.plan_id[:12]}"
        )

        def fail_stage_cleanup(path: Path, *args: Any, **kwargs: Any) -> None:
            if path == stage_path:
                fail_once()
            original(path, *args, **kwargs)

        monkeypatch.setattr(apply_module.shutil, "rmtree", fail_stage_cleanup)
        restore = lambda: monkeypatch.setattr(apply_module.shutil, "rmtree", original)

    with pytest.raises(OSError, match=f"injected {failure_point} interruption"):
        apply_plan(provider, plan)
    restore()

    recovered = apply_plan(provider, plan)

    assert recovered.status in ("applied", "already_applied")
    assert provider.verify_local(context.project_root).status == "current"
    receipt_path = (
        context.mounts["data"]
        / "migrations"
        / "layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    journal_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    complete_receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert complete_receipt["status"] == "complete"
    assert json.loads(journal_path.read_text(encoding="utf-8"))["status"] == (
        "complete"
    )
    for backup in complete_receipt["physical_backups"]:
        assert path_digest(Path(backup["backup"])) == original_digests[backup["root"]]
    assert len(complete_receipt["physical_backups"]) == len(original_digests)
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))


def test_event_identity_history_uses_only_effective_transactions(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid = _write_task(context, "task-0042")
    _write_task(context, "task-0042")
    event_path = (
        context.mounts["logs"] / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    )
    event_path.parent.mkdir(parents=True)
    event = {
        "schema_version": 1,
        "object_type": "event",
        "file_version": "v2",
        "event_id": "evt-history-1",
        "ts": "2026-11-13T04:05:06+00:00",
        "event": "task.updated",
        "task_id": "task-0042",
        "actor": {"actor_type": "agent", "actor_name": "test"},
        "harness": None,
        "data": {},
    }
    event_path.write_text(json.dumps(event, sort_keys=True) + "\n", encoding="utf-8")
    transaction_id = str(uuid7())
    ledger_dir = context.config_path.parent
    history_path = (
        ledger_dir / "_recovery" / "event-identity-history" / f"{transaction_id}.json"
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
                "completed_at": "2026-11-13T04:05:06+00:00",
                "prior_receipt_sha256": "b" * 64,
                "mappings": [
                    {
                        "event_id": "evt-history-1",
                        "task_uuid": task_uuid,
                        "task_id_at_recovery": "task-0001",
                        "source_legacy_task_id": "task-0042",
                        "basis": "before_candidate_creation",
                    }
                ],
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    provider = TaskledgerProvider()

    completed = build_plan(provider, context.project_root)
    completed_source = completed.provider_data["migration_plan"]["source"]
    assert completed_source["unresolved_events"] == []
    assert completed_source["event_resolutions"][0]["history_basis"] == (
        "before_candidate_creation"
    )

    archive = (
        ledger_dir / "_recovery" / "mixed-layout-journals" / f"{transaction_id}.json"
    )
    archive.parent.mkdir(parents=True)
    archive.write_text(
        json.dumps({"transaction_id": transaction_id, "status": "rolled_back"}),
        encoding="utf-8",
    )
    rolled_back = build_plan(provider, context.project_root)
    rolled_back_source = rolled_back.provider_data["migration_plan"]["source"]

    assert rolled_back.plan_id != completed.plan_id
    assert rolled_back_source["event_identity_history"] == []
    assert rolled_back_source["unresolved_events"][0]["event_id"] == "evt-history-1"


def test_apply_revalidates_sources_after_staging_before_publishing(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid = _write_task(context)
    task_path = (
        context.mounts["data"] / "ledgers" / "main" / "tasks" / task_uuid / "task.md"
    )
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_revalidate = apply_module._revalidate
    changed = False

    def change_after_staging(*args: Any) -> None:
        nonlocal changed
        if not changed:
            task_path.write_text(
                task_path.read_text(encoding="utf-8") + "\nchanged\n",
                encoding="utf-8",
            )
            changed = True
        original_revalidate(*args)

    monkeypatch.setattr(apply_module, "_revalidate", change_after_staging)
    with pytest.raises(ApplyError) as stale:
        apply_plan(provider, plan)

    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert changed
    assert not (context.mounts["data"] / "tasks").exists()
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))
    assert not list(tmp_path.glob("external-*.layout6-backup-*"))
    metadata = yaml.safe_load(context.storage_path.read_text())
    assert metadata["storage_layout_version"] == 6


def test_apply_publishes_a_colocated_physical_root_once(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch, co_located=True)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    assert not plan.blockers
    published_roots: list[Path] = []
    original_publish = apply_module._publish_stage

    def record_publish(stage: Path, root: Path, managed: dict[Path, str]) -> None:
        published_roots.append(root.resolve())
        original_publish(stage, root, managed)

    monkeypatch.setattr(apply_module, "_publish_stage", record_publish)
    result = apply_plan(provider, plan)

    assert result.status == "applied"
    expected_roots = sorted(
        {path.resolve() for path in context.mounts.values()},
        key=lambda path: path.as_posix(),
    )
    assert published_roots == expected_roots
    assert provider.verify_local(context.project_root).status == "current"


def test_apply_does_not_overwrite_unmanaged_targets(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    unmanaged = context.mounts["data"] / "0-unmanaged.txt"
    unmanaged.write_text("original", encoding="utf-8")
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_revalidate = apply_module._revalidate
    tampered = False

    def tamper_staged_unmanaged(*args: Any) -> None:
        nonlocal tampered
        if not tampered:
            stage = next(tmp_path.glob(".taskledger-layout7-stage-*"))
            groups = apply_module._mount_groups(context)
            staged_root = next(
                root
                for _group, root in apply_module.physical_mount_stage_paths(
                    groups, stage
                )
            )
            staged_file = staged_root / unmanaged.name
            staged_file.write_text("different", encoding="utf-8")
            marker_path = stage / "stage-complete.json"
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
            marker["stage_digest"] = apply_module._stage_digest(stage, marker_path)
            marker_path.write_text(json.dumps(marker), encoding="utf-8")
            tampered = True
        original_revalidate(*args)

    monkeypatch.setattr(apply_module, "_revalidate", tamper_staged_unmanaged)
    with pytest.raises(ApplyError) as conflict:
        apply_plan(provider, plan)

    assert conflict.value.code == "TASKLEDGER_LAYOUT7_TARGET_CONFLICT"
    assert conflict.value.details["backup_paths"]
    assert unmanaged.read_text(encoding="utf-8") == "original"
    assert not (context.mounts["data"] / "tasks").exists()
    metadata = yaml.safe_load(context.storage_path.read_text(encoding="utf-8"))
    assert metadata["storage_layout_version"] == 6


def test_completed_receipt_reallocation_is_planned_and_applied(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    tasks = context.mounts["data"] / "ledgers" / "main" / "tasks"
    historical_uuid = str(uuid7())

    def write_record(
        task_path: Path, *, created_at: str, title: str, include_identity: bool
    ) -> None:
        task_path.parent.mkdir(parents=True, exist_ok=True)
        identity = (
            f"task_uuid: {historical_uuid}\nlegacy_task_id: task-0001\n"
            if include_identity
            else ""
        )
        task_path.write_text(
            "---\n"
            "schema_version: 1\n"
            "object_type: task\n"
            "id: task-0001\n"
            f"title: {title}\n"
            f"slug: {title.lower().replace(' ', '-')}\n"
            "status_stage: draft\n"
            f'created_at: "{created_at}"\n'
            f"{identity}"
            "---\n"
            f"{title} body.\n",
            encoding="utf-8",
        )

    write_record(
        tasks / historical_uuid / "task.md",
        created_at="2024-01-01T00:00:00+00:00",
        title="Historical owner",
        include_identity=True,
    )
    write_record(
        tasks / "task-0001" / "task.md",
        created_at="2026-01-03T00:00:00+00:00",
        title="Later task",
        include_identity=False,
    )
    receipt = {
        "schema_version": 1,
        "object_type": "task_directory_migration",
        "from_layout": 5,
        "to_layout": 6,
        "status": "complete",
        "completed_at": "2025-01-02T00:00:00+00:00",
        "task_renames": [
            {
                "old": "tasks/task-0001",
                "new": f"tasks/{historical_uuid}",
                "legacy_task_id": "task-0001",
                "task_uuid": historical_uuid,
            }
        ],
        "tombstone_renames": [],
        "reservation_creates": [],
    }
    receipt_path = tasks.parent / "task-directory-migration-v5-to-v6.json"
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    provider = TaskledgerProvider()

    initial_plan = build_plan(provider, context.project_root)
    initial_source = initial_plan.provider_data["migration_plan"]["source"]
    initial_action = initial_source["completed_receipt_reallocations"][0]
    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True, exist_ok=True)
    active_path.write_text(
        yaml.safe_dump(
            {
                "object_type": "active_task",
                "schema_version": 1,
                "activated_at": "2025-01-03T00:00:00+00:00",
                "task_id": "task-0001",
            }
        ),
        encoding="utf-8",
    )
    ambiguous_plan = build_plan(provider, context.project_root)
    assert any(
        blocker["code"] == "ambiguous_task_alias_reference"
        for blocker in ambiguous_plan.provider_data["migration_plan"]["blockers"]
    )
    clear_plan = build_plan(
        provider, context.project_root, inputs={"active_task": "clear"}
    )
    clear_source = clear_plan.provider_data["migration_plan"]["source"]
    assert clear_source["active_task_target"] is None
    assert clear_source["reviewed_active_pointer_resolution"][0]["decision"] == "clear"
    plan = build_plan(
        provider,
        context.project_root,
        inputs={"active_task": initial_action["task_uuid"]},
    )
    source = plan.provider_data["migration_plan"]["source"]
    actions = source["completed_receipt_reallocations"]
    assert len(actions) == 1
    assert actions[0]["legacy_task_id"] == "task-0001"
    assert actions[0]["historical_owner"]["task_uuid"] == historical_uuid
    assert actions[0]["proposed_task_id"] == "task-0002"
    assert source["active_task_target"]["task_uuid"] == actions[0]["task_uuid"]
    active_decisions = source["reviewed_active_pointer_resolution"]
    assert len(active_decisions) == 1
    assert active_decisions[0]["decision"] == "rebind"
    assert active_decisions[0]["target_task_uuid"] == actions[0]["task_uuid"]
    assert plan.provider_data["migration_plan"]["blockers"] == []

    original_git_probe = apply_module._git_conflict_blockers
    monkeypatch.setattr(
        apply_module,
        "_git_conflict_blockers",
        lambda _root: [{"code": "unresolved_git_conflicts"}],
    )
    with pytest.raises(ApplyError) as changed_git_state:
        apply_plan(provider, plan)
    assert changed_git_state.value.code == "LEDGERMIGRATE_STALE_PLAN"
    physical_backups = plan.provider_data["migration_plan"]["physical_backups"]
    assert not any(Path(item["backup"]).exists() for item in physical_backups)
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))
    monkeypatch.setattr(apply_module, "_git_conflict_blockers", original_git_probe)

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    receipt_value = json.loads(
        Path(result.provider_receipt_path).read_text(encoding="utf-8")
    )
    active_payload = yaml.safe_load(
        (context.mounts["runtime"] / "active-task.yaml").read_text(encoding="utf-8")
    )
    assert active_payload["task_uuid"] == actions[0]["task_uuid"]
    assert active_payload["activated_at"] == "2025-01-03T00:00:00+00:00"
    assert receipt_value["completed_receipt_reallocations"] == actions
    assert receipt_value["reviewed_active_pointer_resolution"] == active_decisions
    migrated = context.mounts["data"] / "tasks" / actions[0]["task_uuid"] / "task.md"
    metadata = yaml.safe_load(migrated.read_text(encoding="utf-8").split("---", 2)[1])
    assert metadata["id"] == "task-0002"
    assert metadata["title"] == "Later task"
    assert "Later task body." in migrated.read_text(encoding="utf-8")
