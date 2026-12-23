from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import stat
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import tomllib
import yaml
from ledgercore import (
    StorageBinding,
    initialize_config_binding,
    initialize_external_store,
    initialize_storage_binding,
    parse_ledger_manifest_v3,
    read_storage_binding,
    uuid7,
    validate_ledger_layout_storage,
    write_ledger_manifest,
    write_storage_binding,
)

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.tools.taskledger import provider as provider_module
from ledgermigrate.tools.taskledger import recovery as recovery_module
from ledgermigrate.tools.taskledger.context import (
    TaskledgerContext,
    fingerprint_mounts,
    load_taskledger_context,
)
from ledgermigrate.tools.taskledger.migrations import layout6_apply as apply_module
from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    Layout6Namespace,
)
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


def _ledgercore_context(
    tmp_path: Path,
    monkeypatch: Any,
    *,
    mount_names: tuple[str, ...] = ("data", "logs", "runtime", "indexes"),
) -> TaskledgerContext:
    project = tmp_path / "project"
    project.mkdir()
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {"uuid": _PROJECT_UUID, "name": "migration-fixture"},
            "ledgers": {
                "taskledger": {
                    "mounts": {
                        name: {
                            "storage": "external",
                            "root": f"../external-{name}",
                        }
                        for name in mount_names
                    }
                }
            },
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)
    context = load_taskledger_context(project)
    assert context is not None
    assert context.ledger_layout is not None
    for mount in context.ledger_layout.mounts.values():
        assert mount.root is not None
        initialize_external_store(mount.root)
    initialize_config_binding(context.ledger_layout)
    initialize_storage_binding(context.ledger_layout.mounts["data"])
    initialize_storage_binding(context.ledger_layout.mounts["indexes"])
    context.storage_path.write_text(
        "storage_layout_version: 6\n"
        "record_schema_version: 1\n"
        "created_with_taskledger: test\n"
        "created_at: '2026-01-01T00:00:00+00:00'\n",
        encoding="utf-8",
    )
    for role in ("logs", "runtime"):
        mount = context.mounts[role]
        mount.mkdir(parents=True, exist_ok=True)
        (mount / f"legacy-{role}.txt").write_text("history\n", encoding="utf-8")

    def load_context(_root: Path) -> TaskledgerContext | None:
        return load_taskledger_context(project)

    monkeypatch.setattr(provider_module, "load_taskledger_context", load_context)
    updated = load_taskledger_context(project)
    assert updated is not None
    return updated


def _write_task(
    context: TaskledgerContext,
    task_id: str = "task-0001",
    *,
    ledger_ref: str = "main",
    task_uuid: str | None = None,
) -> str:
    task_uuid = task_uuid or str(uuid7())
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


def _complete_layout7_migration(
    tmp_path: Path, monkeypatch: Any
) -> tuple[TaskledgerContext, TaskledgerProvider, Any, Any]:
    context = _ledgercore_context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    result = apply_plan(provider, plan)
    assert result.status == "applied"
    return context, provider, plan, result


def test_copy_mount_extras_skips_namespace_local_indexes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    namespaces: list[Layout6Namespace] = []
    for ref in ("feature", "main"):
        data_dir = context.mounts["data"] / "ledgers" / ref
        index_path = data_dir / "indexes" / "dependencies.json"
        index_path.parent.mkdir(parents=True)
        index_path.write_text(f"{ref} index\n", encoding="utf-8")
        (data_dir / f"{ref}-extra.txt").write_text(ref, encoding="utf-8")
        namespaces.append(
            Layout6Namespace(
                ref=ref,
                data_dir=data_dir,
                logs_dir=context.mounts["logs"] / "ledgers" / ref,
                indexes_dir=context.mounts["indexes"] / "ledgers" / ref,
                runtime_dir=context.mounts["runtime"] / "ledgers" / ref,
            )
        )

    stage_roots = {
        role: tmp_path / "stage" / role
        for role in ("data", "logs", "runtime", "indexes")
    }
    for root in stage_roots.values():
        root.mkdir(parents=True)

    apply_module._copy_mount_extras(context, tuple(namespaces), stage_roots)

    assert not (stage_roots["data"] / "indexes").exists()
    for ref in ("feature", "main"):
        assert (stage_roots["data"] / f"{ref}-extra.txt").read_text(
            encoding="utf-8"
        ) == ref


def test_copy_mount_extras_skips_namespace_local_task_directory_receipts(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    namespaces: list[Layout6Namespace] = []
    receipt_bytes = {
        "clean-start": b'{"ledger_ref":"clean-start","status":"complete"}\n',
        "main": b'{"ledger_ref":"main","status":"complete","different":true}\n',
    }
    receipt_paths: dict[str, Path] = {}
    for ref, content in receipt_bytes.items():
        data_dir = context.mounts["data"] / "ledgers" / ref
        data_dir.mkdir(parents=True, exist_ok=True)
        receipt_path = data_dir / "task-directory-migration-v5-to-v6.json"
        receipt_path.write_bytes(content)
        receipt_paths[ref] = receipt_path
        namespaces.append(
            Layout6Namespace(
                ref=ref,
                data_dir=data_dir,
                logs_dir=context.mounts["logs"] / "ledgers" / ref,
                indexes_dir=context.mounts["indexes"] / "ledgers" / ref,
                runtime_dir=context.mounts["runtime"] / "ledgers" / ref,
            )
        )

    stage_roots = {
        role: tmp_path / "stage" / role
        for role in ("data", "logs", "runtime", "indexes")
    }
    for root in stage_roots.values():
        root.mkdir(parents=True)

    apply_module._copy_mount_extras(context, tuple(namespaces), stage_roots)

    assert not (stage_roots["data"] / "task-directory-migration-v5-to-v6.json").exists()
    for ref, path in receipt_paths.items():
        assert path.read_bytes() == receipt_bytes[ref]


def test_layout6_apply_preserves_divergent_namespace_task_directory_receipts_in_backup(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context, "task-0001", ledger_ref="clean-start")
    _write_task(context, "task-0002", ledger_ref="main")
    receipts: dict[str, bytes] = {}
    for offset, ref in enumerate(("clean-start", "main"), start=1):
        receipt_path = (
            context.mounts["data"]
            / "ledgers"
            / ref
            / "task-directory-migration-v5-to-v6.json"
        )
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": 1,
            "object_type": "task_directory_migration",
            "from_layout": 5,
            "to_layout": 6,
            "status": "complete",
            "completed_at": f"2025-01-0{offset}T00:00:00+00:00",
            "task_renames": [],
            "tombstone_renames": [],
            "reservation_creates": [],
        }
        receipt_path.write_text(json.dumps(payload), encoding="utf-8")
        receipts[ref] = receipt_path.read_bytes()

    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    assert plan.blockers == ()

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    physical_backups = result.details["step_results"][0]["details"]["physical_backups"]
    data_backup = next(
        Path(item["backup"])
        for item in physical_backups
        if "data" in item["logical_roles"]
    )
    for ref, content in receipts.items():
        assert (
            data_backup / "ledgers" / ref / "task-directory-migration-v5-to-v6.json"
        ).read_bytes() == content
    assert not (
        context.mounts["data"] / "task-directory-migration-v5-to-v6.json"
    ).exists()


def _nonbinding_mount_fingerprint(context: TaskledgerContext) -> str:
    digest = hashlib.sha256()
    roots = sorted({Path(path).resolve() for path in context.mounts.values()})
    for root in roots:
        digest.update(root.as_posix().encode("utf-8"))
        for path in (root, *sorted(root.rglob("*"))):
            if path.name == ".ledger-project.toml":
                continue
            info = path.lstat()
            relative = "." if path == root else path.relative_to(root).as_posix()
            digest.update(relative.encode("utf-8"))
            digest.update(str(stat.S_IMODE(info.st_mode)).encode("ascii"))
            if path.is_file():
                digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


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


def test_apply_binds_nonempty_secondary_mounts_and_preserves_valid_markers(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    layout = context.ledger_layout
    assert layout is not None
    _write_task(context)
    original_markers = {
        name: (context.mounts[name] / ".ledger-project.toml").read_bytes()
        for name in ("data", "indexes")
    }

    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    repeated_plan = build_plan(provider, context.project_root)
    binding_evidence = plan.provider_data["migration_plan"]["target"][
        "storage_bindings"
    ]
    assert plan.plan_id == repeated_plan.plan_id
    assert {row["mount"]: row["action"] for row in binding_evidence} == {
        "data": "preserve",
        "indexes": "preserve",
        "logs": "initialize",
        "runtime": "initialize",
    }
    staged_bindings: list[list[dict[str, Any]]] = []
    assert_stage_marker = apply_module._assert_stage_marker

    def capture_stage_marker(
        stage: Path,
        plan_id: str,
        storage_bindings: list[dict[str, Any]] | None = None,
    ) -> None:
        stage_marker = json.loads(
            (stage / "stage-complete.json").read_text(encoding="utf-8")
        )
        staged_bindings.append(stage_marker["storage_bindings"])
        assert_stage_marker(stage, plan_id, storage_bindings)

    monkeypatch.setattr(apply_module, "_assert_stage_marker", capture_stage_marker)
    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert staged_bindings
    assert all(item == binding_evidence for item in staged_bindings)
    for name, mount in layout.mounts.items():
        assert read_storage_binding(mount.path).mount == name
    for name, content in original_markers.items():
        assert (context.mounts[name] / ".ledger-project.toml").read_bytes() == content
    assert (context.mounts["logs"] / "legacy-logs.txt").read_text() == "history\n"
    assert (context.mounts["runtime"] / "legacy-runtime.txt").read_text() == "history\n"
    assert validate_ledger_layout_storage(layout).valid
    assert TaskledgerProvider().verify_local(context.project_root).status == "current"
    receipt = json.loads(Path(result.provider_receipt_path).read_text(encoding="utf-8"))
    journal = json.loads(
        apply_module._layout7_journal_path(context, plan).read_text(encoding="utf-8")
    )
    assert receipt["storage_bindings"] == binding_evidence
    assert journal["storage_bindings"] == binding_evidence


def test_apply_binds_only_declared_mounts_with_two_mount_aliases(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _ledgercore_context(
        tmp_path, monkeypatch, mount_names=("data", "indexes")
    )
    layout = context.ledger_layout
    assert layout is not None
    assert set(layout.mounts) == {"data", "indexes"}
    assert context.mounts["data"] == context.mounts["logs"] == context.mounts["runtime"]
    _write_task(context)

    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    binding_evidence = plan.provider_data["migration_plan"]["target"][
        "storage_bindings"
    ]
    assert {row["mount"] for row in binding_evidence} == {"data", "indexes"}

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert read_storage_binding(context.mounts["data"]).mount == "data"
    assert read_storage_binding(context.mounts["indexes"]).mount == "indexes"
    assert validate_ledger_layout_storage(layout).valid
    assert TaskledgerProvider().verify_local(context.project_root).status == "current"


def test_completed_receipt_repairs_missing_bindings_once(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, _initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    layout = context.ledger_layout
    assert layout is not None
    assert _initial.receipt_path is not None
    top_level_receipt_path = Path(_initial.receipt_path)
    top_level_receipt_bytes = top_level_receipt_path.read_bytes()
    assert _initial.provider_receipt_path is not None
    provider_receipt_path = Path(_initial.provider_receipt_path)
    provider_receipt_bytes = provider_receipt_path.read_bytes()
    migration_journal_path = apply_module._layout7_journal_path(context, plan)
    migration_journal_bytes = migration_journal_path.read_bytes()
    before_valid = fingerprint_mounts(context.mounts)
    already_applied = apply_plan(provider, plan)
    assert already_applied.status == "already_applied"
    assert already_applied.details["binding_repair"]["repair_performed"] is False
    assert already_applied.details["binding_repair"]["repair_journal_path"] is None
    assert fingerprint_mounts(context.mounts) == before_valid

    for name in ("logs", "runtime"):
        (layout.mounts[name].path / ".ledger-project.toml").unlink()
    content_before = _nonbinding_mount_fingerprint(context)
    repaired = apply_plan(provider, plan)

    assert repaired.status == "applied"
    assert repaired.details["recovered"] is True
    repair_details = repaired.details["binding_repair"]
    assert set(repair_details["repaired_mounts"]) == {"logs", "runtime"}
    assert _nonbinding_mount_fingerprint(context) == content_before
    assert provider_receipt_path.read_bytes() == provider_receipt_bytes
    assert migration_journal_path.read_bytes() == migration_journal_bytes
    assert top_level_receipt_path.read_bytes() == top_level_receipt_bytes
    assert validate_ledger_layout_storage(layout).valid
    repair_path = Path(repair_details["repair_journal_path"])
    repair_journal = json.loads(repair_path.read_text(encoding="utf-8"))
    assert repair_journal["status"] == "complete"
    assert repair_journal["plan_id"] == plan.plan_id
    assert repair_journal["source_fingerprint"] == plan.source_fingerprint

    after_repair = fingerprint_mounts(context.mounts)
    repair_journal_mtime = repair_path.stat().st_mtime_ns
    original_atomic_write = apply_module.atomic_write_text

    def reject_repair_journal_write(path: Path, content: str) -> None:
        if path == repair_path:
            raise AssertionError("completed repair journal was rewritten")
        original_atomic_write(path, content)

    monkeypatch.setattr(apply_module, "atomic_write_text", reject_repair_journal_write)
    repeated = apply_plan(provider, plan)
    assert repeated.status == "already_applied"
    assert repeated.details["binding_repair"]["repair_performed"] is False
    assert repair_path.stat().st_mtime_ns == repair_journal_mtime
    assert fingerprint_mounts(context.mounts) == after_repair


def test_completed_receipt_repair_resumes_after_partial_marker_write(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, _initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    layout = context.ledger_layout
    assert layout is not None
    for name in ("logs", "runtime"):
        (layout.mounts[name].path / ".ledger-project.toml").unlink()
    content_before = _nonbinding_mount_fingerprint(context)
    original_initialize = apply_module.initialize_storage_binding
    interrupted = False

    def initialize_then_interrupt(mount: Any, *, require_empty: bool) -> Any:
        nonlocal interrupted
        result = original_initialize(mount, require_empty=require_empty)
        if mount.name == "logs" and not interrupted:
            interrupted = True
            raise KeyboardInterrupt("injected binding repair interruption")
        return result

    monkeypatch.setattr(
        apply_module, "initialize_storage_binding", initialize_then_interrupt
    )
    with pytest.raises(KeyboardInterrupt, match="injected binding repair"):
        apply_plan(provider, plan)

    repair_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout7-binding-repairs"
        / f"{plan.plan_id}.json"
    )
    pending = json.loads(repair_path.read_text(encoding="utf-8"))
    assert pending["status"] == "prepared"
    assert read_storage_binding(layout.mounts["logs"].path).mount == "logs"
    assert not (layout.mounts["runtime"].path / ".ledger-project.toml").exists()

    monkeypatch.setattr(apply_module, "initialize_storage_binding", original_initialize)
    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert set(recovered.details["binding_repair"]["repaired_mounts"]) == {
        "logs",
        "runtime",
    }
    assert _nonbinding_mount_fingerprint(context) == content_before
    assert validate_ledger_layout_storage(layout).valid


def test_completed_receipt_repair_refuses_mismatched_marker(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, _initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    layout = context.ledger_layout
    assert layout is not None
    logs_marker = layout.mounts["logs"].path / ".ledger-project.toml"
    logs_marker.unlink()
    runtime = layout.mounts["runtime"]
    runtime_marker = runtime.path / ".ledger-project.toml"
    write_storage_binding(
        runtime.path,
        StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid="7cc6cf89-8f5b-4d15-b098-45da12b08a42",
            project_name="other-project",
            tool="taskledger",
            mount="runtime",
            storage="external",
        ),
    )
    mismatched_bytes = runtime_marker.read_bytes()
    content_before = _nonbinding_mount_fingerprint(context)

    with pytest.raises(ApplyError) as conflict:
        apply_plan(provider, plan)

    assert conflict.value.code == "TASKLEDGER_LAYOUT7_BINDING_CONFLICT"
    assert not logs_marker.exists()
    assert runtime_marker.read_bytes() == mismatched_bytes
    assert _nonbinding_mount_fingerprint(context) == content_before
    repair_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout7-binding-repairs"
        / f"{plan.plan_id}.json"
    )
    assert not repair_path.exists()


def test_completed_receipt_repair_refuses_unpublished_mount(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    layout = context.ledger_layout
    assert layout is not None
    logs_root = str(layout.mounts["logs"].path)
    logs_marker = layout.mounts["logs"].path / ".ledger-project.toml"
    logs_marker.unlink()

    receipt_path = Path(initial.provider_receipt_path)
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["published_physical_roots"].remove(logs_root)
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    journal_path = apply_module._layout7_journal_path(context, plan)
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    journal["published_physical_roots"].remove(logs_root)
    journal_path.write_text(json.dumps(journal), encoding="utf-8")
    content_before = _nonbinding_mount_fingerprint(context)

    with pytest.raises(ApplyError) as unowned:
        apply_plan(provider, plan)

    assert unowned.value.code == "TASKLEDGER_LAYOUT7_JOURNAL_INVALID"
    assert not logs_marker.exists()
    assert _nonbinding_mount_fingerprint(context) == content_before
    repair_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout7-binding-repairs"
        / f"{plan.plan_id}.json"
    )
    assert not repair_path.exists()


def test_apply_refuses_to_replace_a_mismatched_mount_binding(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    layout = context.ledger_layout
    assert layout is not None
    _write_task(context)
    runtime = layout.mounts["runtime"]
    runtime.path.mkdir(parents=True, exist_ok=True)
    write_storage_binding(
        runtime.path,
        StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid="7cc6cf89-8f5b-4d15-b098-45da12b08a42",
            project_name="other-project",
            tool="taskledger",
            mount="runtime",
            storage="external",
        ),
    )
    marker = runtime.path / ".ledger-project.toml"
    original_marker = marker.read_bytes()
    plan = build_plan(TaskledgerProvider(), context.project_root)

    assert any(
        blocker.get("code") == "invalid_storage_binding" for blocker in plan.blockers
    )
    with pytest.raises(ApplyError) as conflict:
        apply_plan(TaskledgerProvider(), plan)

    assert conflict.value.code == "LEDGERMIGRATE_MIGRATION_BLOCKED"
    assert marker.read_bytes() == original_marker
    assert not list(tmp_path.rglob("*.layout6-backup-*"))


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


def test_active_task_staged_pointer_is_rolled_back_after_later_stage_failure(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid = _write_task(context)
    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True)
    original_bytes = (
        b"object_type: active_task\nschema_version: 1\n"
        + f"task_id: task-0001\ntask_uuid: {task_uuid}\n".encode()
    )
    active_path.write_bytes(original_bytes)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_write_runtime_controls = apply_module._write_runtime_controls

    def fail_after_active_task_write(
        source_summary: dict[str, Any], runtime_stage: Path
    ) -> None:
        assert (runtime_stage / "active-task.yaml").is_file()
        raise OSError("injected post-pointer stage failure")

    monkeypatch.setattr(
        apply_module, "_write_runtime_controls", fail_after_active_task_write
    )
    with pytest.raises(OSError, match="injected post-pointer stage failure"):
        apply_plan(provider, plan)
    assert active_path.read_bytes() == original_bytes
    physical_backups = plan.provider_data["migration_plan"]["physical_backups"]
    assert not any(Path(item["backup"]).exists() for item in physical_backups)
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))

    monkeypatch.setattr(
        apply_module, "_write_runtime_controls", original_write_runtime_controls
    )
    result = apply_plan(provider, plan)
    assert result.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"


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
    reviewed_file.write_text(content, encoding="utf-8", newline="\n")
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


def test_attribution_template_includes_snapshot_owner_conflicts(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    old_owner_uuid = _write_task(context, "task-0003")
    old_task_record = (
        context.mounts["data"]
        / "ledgers"
        / "main"
        / "tasks"
        / old_owner_uuid
        / "task.md"
    )
    old_task_record.write_text(
        old_task_record.read_text(encoding="utf-8").replace(
            "slug: task-0003\n",
            "slug: task-0003\nlegacy_task_id: task-0003\n",
        ),
        encoding="utf-8",
    )
    run_owner_uuid = _write_task(context, "task-0057")
    run_path = (
        context.mounts["data"]
        / "ledgers"
        / "main"
        / "tasks"
        / run_owner_uuid
        / "runs"
        / "run-0003.md"
    )
    run_path.parent.mkdir()
    snapshot_ref = (
        "runtime/checkouts/main/workspace-snapshots/"
        "task-0003/run-0003.workspace-snapshot.json"
    )
    run_path.write_text(
        "---\nschema_version: 1\nobject_type: run\n"
        "run_id: run-0003\ntask_id: task-0057\n"
        f"workspace_snapshot_ref: {snapshot_ref}\n---\n",
        encoding="utf-8",
    )
    snapshot_path = context.mounts["runtime"] / snapshot_ref.removeprefix("runtime/")
    snapshot_path.parent.mkdir(parents=True)
    snapshot_bytes = b'{"entries":[]}\n'
    snapshot_path.write_bytes(snapshot_bytes)

    provider = TaskledgerProvider()
    blocked = build_plan(provider, context.project_root)
    blockers = blocked.provider_data["migration_plan"]["blockers"]
    assert (
        blocked.provider_data["migration_plan"]["source"]["workspace_snapshot_count"]
        == 1
    )
    assert any(
        item["code"] == "workspace_snapshot_owner_conflict" for item in blockers
    ), blockers
    blocker = next(
        item for item in blockers if item["code"] == "workspace_snapshot_owner_conflict"
    )
    assert blocker["candidate_task_uuids"] == sorted((old_owner_uuid, run_owner_uuid))
    assert (
        blocked.provider_data["migration_plan"]["source"]["attribution_remediation"][
            "workspace_snapshot_count"
        ]
        == 1
    )

    template_path = tmp_path / "snapshot-attribution-template.yaml"
    result = provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    assert result["snapshot_decision_count"] == 1
    decision = template["workspace_snapshots"][0]
    assert decision["relative_path"] == ("task-0003/run-0003.workspace-snapshot.json")
    assert decision["source_sha256"] == hashlib.sha256(snapshot_bytes).hexdigest()
    assert decision["task_uuid"] == ""
    assert old_owner_uuid in template_path.read_text(encoding="utf-8")
    assert run_owner_uuid in template_path.read_text(encoding="utf-8")
    decision["task_uuid"] = run_owner_uuid
    reviewed_path = tmp_path / "reviewed-snapshot-attribution.yaml"
    reviewed_path.write_text(
        yaml.safe_dump(template, sort_keys=False), encoding="utf-8"
    )
    reviewed = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    migration_plan = reviewed.provider_data["migration_plan"]
    assert migration_plan["blockers"] == []
    source = migration_plan["source"]
    assert source["reviewed_attribution"]["snapshot_decision_count"] == 1
    resolution = source["workspace_snapshot_resolutions"][0]
    assert resolution["task_uuid"] == run_owner_uuid
    assert resolution["basis"] == "operator_reviewed_layout_migration"
    assert resolution["referenced_by"][0]["owner_task_uuid"] == run_owner_uuid

    applied = apply_plan(provider, reviewed)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    migrated_snapshot = (
        context.mounts["runtime"]
        / "workspace-snapshots"
        / run_owner_uuid
        / snapshot_path.name
    )
    assert migrated_snapshot.read_bytes() == snapshot_bytes
    receipt = json.loads(
        Path(applied.provider_receipt_path).read_text(encoding="utf-8")
    )
    assert receipt["reviewed_attribution"]["snapshot_decision_count"] == 1
    assert receipt["workspace_snapshot_resolutions"][0]["task_uuid"] == run_owner_uuid
    assert (
        receipt["workspace_snapshot_resolutions"][0]["basis"]
        == "operator_reviewed_layout_migration"
    )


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


def test_reviewed_task_identity_merge_selects_and_preserves_canonical_bundle(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    canonical_task_uuid = _write_task(context, "task-0001")
    feature_uuid = _write_task(context, "task-0001", ledger_ref="feature")
    main_task = (
        context.mounts["data"]
        / "ledgers"
        / "main"
        / "tasks"
        / canonical_task_uuid
        / "task.md"
    )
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
    feature_task_bytes = feature_task.read_bytes()
    _write_task_event(context, "main", "evt-divergent-namespace-1")
    _write_task_event(context, "feature", "evt-divergent-namespace-1")
    provider = TaskledgerProvider()
    _template_result, reviewed_path = _review_task_identity_template(
        context, provider, tmp_path, canonical_task_uuid
    )
    reviewed_map = yaml.safe_load(reviewed_path.read_text(encoding="utf-8"))
    reviewed_map["task_identity_groups"][0]["canonical_source_ledger_ref"] = ""
    reviewed_path.write_text(yaml.safe_dump(reviewed_map), encoding="utf-8")
    uuid_only = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    assert any(
        blocker["code"] == "divergent_task_uuid"
        for blocker in uuid_only.provider_data["migration_plan"]["blockers"]
    )

    reviewed_map["task_identity_groups"][0]["canonical_source_ledger_ref"] = "main"
    reviewed_path.write_text(yaml.safe_dump(reviewed_map), encoding="utf-8")

    reviewed = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    migration_plan = reviewed.provider_data["migration_plan"]
    blockers = migration_plan["blockers"]
    assert not any(blocker["code"] == "divergent_task_uuid" for blocker in blockers)
    assert not any(blocker["code"] == "duplicate_event_id" for blocker in blockers)
    assert migration_plan["source"]["task_bundle_deduplications"] == []
    selections = migration_plan["source"]["canonical_task_bundle_selections"]
    assert len(selections) == 1
    selection = selections[0]
    assert selection["canonical_source_ledger_ref"] == "main"
    assert selection["selected_source_path"] == str(main_task.parent)
    assert selection["selected_source_bundle_fingerprint"]
    assert (
        selection["selected_source_file_fingerprints"]["task.md"]
        == hashlib.sha256(main_task.read_bytes()).hexdigest()
    )
    assert len(selection["nonselected_sources"]) == 1
    nonselected = selection["nonselected_sources"][0]
    assert nonselected["source_ledger_ref"] == "feature"
    assert nonselected["source_path"] == str(feature_task.parent)
    assert nonselected["source_bundle_fingerprint"]
    assert (
        nonselected["source_file_fingerprints"]["task.md"]
        == hashlib.sha256(feature_task_bytes).hexdigest()
    )

    applied = apply_plan(provider, reviewed)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    migrated_task = context.mounts["data"] / "tasks" / canonical_task_uuid / "task.md"
    migrated_text = migrated_task.read_text(encoding="utf-8")
    assert "Task body." in migrated_text
    assert "Divergent content." not in migrated_text
    data_backup = next(
        Path(path)
        for path in applied.backup_paths
        if (
            Path(path) / "ledgers" / "feature" / "tasks" / feature_uuid / "task.md"
        ).is_file()
    )
    preserved_feature_task = (
        data_backup / "ledgers" / "feature" / "tasks" / feature_uuid / "task.md"
    )
    assert preserved_feature_task.read_bytes() == feature_task_bytes
    receipt = json.loads(
        Path(applied.provider_receipt_path).read_text(encoding="utf-8")
    )
    assert receipt["canonical_task_bundle_selections"] == selections
    assert (
        receipt["reviewed_attribution"]["task_identity_groups"][0][
            "canonical_source_ledger_ref"
        ]
        == "main"
    )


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


def test_grouped_event_review_is_recorded_in_migration_receipt_and_backup(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context, "task-0042")
    _write_task(context, "task-0042")
    event_path = (
        context.mounts["logs"] / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    )
    event_path.parent.mkdir(parents=True)
    events = [
        {
            "schema_version": 1,
            "object_type": "event",
            "file_version": "v2",
            "event_id": f"evt-grouped-{index}",
            "ts": f"2026-11-13T04:05:0{index}+00:00",
            "event": "task.updated",
            "task_id": "task-0042",
            "actor": {"actor_type": "agent", "actor_name": "test"},
            "harness": None,
            "data": {},
        }
        for index in (1, 2)
    ]
    original_event_bytes = b"".join(
        (json.dumps(event, sort_keys=True) + "\n").encode("utf-8") for event in events
    )
    event_path.write_bytes(original_event_bytes)

    provider = TaskledgerProvider()
    template_path = tmp_path / "grouped-event-template.yaml"
    provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    group = template["event_groups"][0]
    assert group["event_ids"] == ["evt-grouped-1", "evt-grouped-2"]
    task_uuid = group["candidate_task_uuids"][0]
    group["task_uuid"] = task_uuid
    reviewed_path = tmp_path / "grouped-event-map.yaml"
    reviewed_path.write_text(yaml.safe_dump(template), encoding="utf-8")

    plan = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    source = plan.provider_data["migration_plan"]["source"]
    assert source["unresolved_events"] == []
    reviewed_attribution = source["reviewed_attribution"]
    assert reviewed_attribution["event_group_decision_count"] == 1
    assert reviewed_attribution["event_groups"][0]["group_id"] == group["group_id"]
    resolutions = [
        row
        for row in source["event_resolutions"]
        if row["event_id"] in group["event_ids"]
    ]
    assert len(resolutions) == group["event_count"]
    assert all(row["reviewed_group_id"] == group["group_id"] for row in resolutions)
    assert all(
        row["event_map_sha256"] == reviewed_attribution["content_sha256"]
        for row in resolutions
    )

    applied = apply_plan(provider, plan)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    receipt = json.loads(
        Path(applied.provider_receipt_path).read_text(encoding="utf-8")
    )
    receipt_attribution = receipt["reviewed_attribution"]
    assert receipt_attribution["event_groups"][0]["group_id"] == group["group_id"]
    receipt_rows = [
        row
        for row in receipt["event_resolutions"]
        if row["event_id"] in group["event_ids"]
    ]
    assert all(row["reviewed_group_id"] == group["group_id"] for row in receipt_rows)

    backups = applied.details["step_results"][0]["details"]["physical_backups"]
    log_backup = next(
        Path(row["backup"])
        for row in backups
        if row["root"] == str(context.mounts["logs"])
    )
    assert (
        log_backup / "ledgers" / "main" / "events" / event_path.name
    ).read_bytes() == original_event_bytes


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
            raise KeyboardInterrupt("injected index rebuild interruption")
        original_rebuild(committed)

    monkeypatch.setattr(apply_module, "_rebuild_committed_indexes", fail_once)
    with pytest.raises(KeyboardInterrupt, match="injected index rebuild interruption"):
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
            raise KeyboardInterrupt("injected storage metadata interruption")
        original_atomic_write(path, content)

    monkeypatch.setattr(apply_module, "atomic_write_text", fail_storage_metadata)
    with pytest.raises(
        KeyboardInterrupt, match="injected storage metadata interruption"
    ):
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


def test_apply_error_after_metadata_write_rolls_back_exact_bytes_and_modes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid = _write_task(context)
    tasks_dir = context.mounts["data"] / "ledgers" / "main" / "tasks"
    task_path = tasks_dir / task_uuid / "task.md"
    event_path = _write_task_event(context, "main", "evt-rollback", task_uuid)
    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True)
    active_bytes = (
        b"object_type: active_task\nschema_version: 1\n"
        b"task_id: task-0001\n"
        + f"task_uuid: {task_uuid}\n".encode()
        + b"activated_at: '2026-01-03T00:00:00+00:00'\n"
    )
    active_path.write_bytes(active_bytes)
    receipt_path = context.mounts["data"] / "receipts" / "previous.json"
    receipt_path.parent.mkdir()
    receipt_bytes = b'{"status":"complete","evidence":"preserve"}\n'
    receipt_path.write_bytes(receipt_bytes)
    for path in (
        context.storage_path,
        task_path,
        event_path,
        active_path,
        receipt_path,
    ):
        path.chmod(0o640)
    original_files = {
        path: (path.read_bytes(), stat.S_IMODE(path.stat().st_mode))
        for path in (
            context.storage_path,
            task_path,
            event_path,
            active_path,
            receipt_path,
        )
    }
    original_root_digests = {
        str(root): path_digest(root) for root in set(context.mounts.values())
    }
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_atomic_write = apply_module.atomic_write_text
    failed = False

    def write_metadata_then_fail(path: Path, content: str) -> None:
        nonlocal failed
        original_atomic_write(path, content)
        if path == context.storage_path and not failed:
            failed = True
            raise OSError("injected failure after metadata write")

    monkeypatch.setattr(apply_module, "atomic_write_text", write_metadata_then_fail)
    with pytest.raises(OSError, match="injected failure after metadata write"):
        apply_plan(provider, plan)

    journal_path = apply_module._layout7_journal_path(context, plan)
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "rolled_back"
    assert journal["rollback"]["status"] == "complete"
    for path, (contents, mode) in original_files.items():
        assert path.read_bytes() == contents
        assert stat.S_IMODE(path.stat().st_mode) == mode
    assert {
        str(root): path_digest(root) for root in set(context.mounts.values())
    } == original_root_digests
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))

    monkeypatch.setattr(apply_module, "atomic_write_text", original_atomic_write)
    applied = apply_plan(provider, plan)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert apply_plan(provider, plan).status == "already_applied"


def test_apply_recovers_after_receipt_restore_failure(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    receipt_path = context.mounts["data"] / "receipts" / "previous.json"
    receipt_path.parent.mkdir()
    receipt_path.write_bytes(b'{"status":"complete"}\n')
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_atomic_write = apply_module.atomic_write_text
    original_restore = apply_module._restore_layout7_mount_root
    failed_metadata = False
    failed_restore = False
    data_root = context.mounts["data"].resolve()

    def write_metadata_then_fail(path: Path, content: str) -> None:
        nonlocal failed_metadata
        original_atomic_write(path, content)
        if path == context.storage_path and not failed_metadata:
            failed_metadata = True
            raise OSError("injected apply failure before receipt restore")

    def fail_receipt_restore_once(
        root: Path,
        backup: Path,
        staged_backup: Path,
        displaced_root: Path,
        expected_digest: str,
        initial_digest: str,
    ) -> None:
        nonlocal failed_restore
        if root == data_root and not failed_restore:
            failed_restore = True
            raise OSError("injected receipt restore failure")
        original_restore(
            root,
            backup,
            staged_backup,
            displaced_root,
            expected_digest,
            initial_digest,
        )

    monkeypatch.setattr(apply_module, "atomic_write_text", write_metadata_then_fail)
    monkeypatch.setattr(
        apply_module, "_restore_layout7_mount_root", fail_receipt_restore_once
    )
    with pytest.raises(ApplyError) as failed_apply:
        apply_plan(provider, plan)
    assert failed_apply.value.code == "TASKLEDGER_LAYOUT7_ROLLBACK_FAILED"
    journal_path = apply_module._layout7_journal_path(context, plan)
    failed_journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert failed_journal["status"] == "rollback_failed"
    assert failed_journal["rollback"]["status"] == "failed"

    monkeypatch.setattr(apply_module, "atomic_write_text", original_atomic_write)
    recovered = apply_plan(provider, plan)
    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert any(
        (Path(path) / "receipts" / "previous.json").read_bytes()
        == b'{"status":"complete"}\n'
        for path in recovered.backup_paths
    )
    assert apply_plan(provider, plan).status == "already_applied"


def test_apply_error_after_bundle_move_rolls_back_before_metadata_write(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    original_root_digests = {
        str(root): path_digest(root) for root in set(context.mounts.values())
    }
    original_storage_bytes = context.storage_path.read_bytes()
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_publish = apply_module._publish_stage
    failed = False

    def publish_then_fail(stage: Path, root: Path, managed: dict[Path, str]) -> None:
        nonlocal failed
        original_publish(stage, root, managed)
        if not failed:
            failed = True
            raise OSError("injected failure after bundle move")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_fail)
    with pytest.raises(OSError, match="injected failure after bundle move"):
        apply_plan(provider, plan)

    journal = json.loads(
        apply_module._layout7_journal_path(context, plan).read_text(encoding="utf-8")
    )
    assert journal["status"] == "rolled_back"
    assert context.storage_path.read_bytes() == original_storage_bytes
    assert {
        str(root): path_digest(root) for root in set(context.mounts.values())
    } == original_root_digests
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))


def test_corrupted_backup_blocks_automatic_rollback_and_retry(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_publish = apply_module._publish_stage
    corrupted = False

    def publish_then_corrupt_backup(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal corrupted
        original_publish(stage, root, managed)
        if not corrupted:
            corrupted = True
            backup = root.with_name(
                f"{root.name}.layout6-backup-"
                f"{plan.source_fingerprint.removeprefix('sha256:')[:12]}"
            )
            (backup / "tampered-after-backup").write_text("changed", encoding="utf-8")
            raise OSError("injected failure with corrupted backup")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_corrupt_backup)
    with pytest.raises(ApplyError) as failed_apply:
        apply_plan(provider, plan)
    assert failed_apply.value.code == "TASKLEDGER_LAYOUT7_ROLLBACK_FAILED"
    journal_path = apply_module._layout7_journal_path(context, plan)
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "rollback_failed"
    live_digests = {
        str(root): path_digest(root) for root in set(context.mounts.values())
    }

    with pytest.raises(ApplyError) as blocked_retry:
        apply_plan(provider, plan)
    assert blocked_retry.value.code == "TASKLEDGER_LAYOUT7_ROLLBACK_FAILED"
    assert {
        str(root): path_digest(root) for root in set(context.mounts.values())
    } == live_digests


def test_apply_resumes_after_partial_root_publication(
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
                "task_id": "task-0001",
                "task_uuid": task_uuid,
                "activated_at": "2026-01-03T00:00:00+00:00",
            }
        ),
        encoding="utf-8",
    )
    original_active_bytes = active_path.read_bytes()
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    source = plan.provider_data["migration_plan"]["source"]
    assert (
        source["active_task_pointer_fingerprints"][0]["sha256"]
        == hashlib.sha256(original_active_bytes).hexdigest()
    )
    original_publish = apply_module._publish_stage
    interrupted_after_runtime = False
    original_runtime_root = context.mounts["runtime"].resolve()

    def publish_then_interrupt(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal interrupted_after_runtime
        original_publish(stage, root, managed)
        if root == original_runtime_root and not interrupted_after_runtime:
            interrupted_after_runtime = True
            raise KeyboardInterrupt("injected publication interruption")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="injected publication interruption"):
        apply_plan(provider, plan)

    journal_path = (
        context.config_path.parent
        / "_recovery"
        / "taskledger-layout6-to-layout7"
        / f"{plan.plan_id}.json"
    )
    journal_value = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal_value["status"] == "publishing"
    active_recovery = journal_value["active_task_recovery"]
    journal_pointer = active_recovery["source_pointers"][0]
    assert {
        key: journal_pointer[key] for key in ("source_ledger_ref", "path", "sha256")
    } == source["active_task_pointer_fingerprints"][0]
    assert base64.b64decode(journal_pointer["before_contents_base64"]) == (
        original_active_bytes
    )
    assert active_recovery["target"]["task_uuid"] == task_uuid
    assert (
        base64.b64decode(active_recovery["target"]["contents_base64"])
        == Path(active_recovery["target"]["staged_path"]).read_bytes()
    )
    published_active_pointer = context.mounts["runtime"] / "active-task.yaml"
    assert published_active_pointer.read_bytes() == base64.b64decode(
        active_recovery["target"]["contents_base64"]
    )
    assert active_path.read_bytes() == original_active_bytes
    original_journal_bytes = journal_path.read_bytes()
    tampered_journal = json.loads(original_journal_bytes)
    tampered_journal["active_task_recovery"]["target"]["sha256"] = "0" * 64
    journal_path.write_text(json.dumps(tampered_journal), encoding="utf-8")
    with pytest.raises(ApplyError) as changed_active_journal:
        apply_plan(provider, plan)
    assert changed_active_journal.value.code == "TASKLEDGER_LAYOUT7_JOURNAL_INVALID"
    assert active_path.read_bytes() == original_active_bytes
    journal_path.write_bytes(original_journal_bytes)
    monkeypatch.setattr(apply_module, "_publish_stage", original_publish)

    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    completed_journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert completed_journal["status"] == "complete"
    runtime_backup = Path(
        completed_journal["active_task_recovery"]["runtime_backup"]["path"]
    )
    assert (
        runtime_backup / "checkouts" / "main" / "active-task.yaml"
    ).read_bytes() == original_active_bytes
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))


def test_apply_resumes_after_publishing_a_mount_binding(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    layout = context.ledger_layout
    assert layout is not None
    _write_task(context)
    existing_markers = {
        name: (mount.path / ".ledger-project.toml").read_bytes()
        for name, mount in layout.mounts.items()
        if (mount.path / ".ledger-project.toml").is_file()
    }
    missing_name, missing_mount = next(
        (name, mount)
        for name, mount in layout.mounts.items()
        if not (mount.path / ".ledger-project.toml").exists()
    )
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    binding_evidence = plan.provider_data["migration_plan"]["target"][
        "storage_bindings"
    ]
    original_publish = apply_module._publish_stage
    interrupted = False

    def publish_then_interrupt(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal interrupted
        original_publish(stage, root, managed)
        if root.resolve() == missing_mount.path.resolve() and not interrupted:
            interrupted = True
            raise KeyboardInterrupt("injected binding publication interruption")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="injected binding publication"):
        apply_plan(provider, plan)

    assert interrupted
    assert read_storage_binding(missing_mount.path).mount == missing_name
    journal_path = apply_module._layout7_journal_path(context, plan)
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "publishing"
    assert journal["storage_bindings"] == binding_evidence

    monkeypatch.setattr(apply_module, "_publish_stage", original_publish)
    recovered = apply_plan(provider, plan)

    assert recovered.status == "applied"
    for name, mount in layout.mounts.items():
        assert read_storage_binding(mount.path).mount == name
    for name, content in existing_markers.items():
        marker = layout.mounts[name].path / ".ledger-project.toml"
        assert marker.read_bytes() == content
    assert validate_ledger_layout_storage(layout).valid
    assert TaskledgerProvider().verify_local(context.project_root).status == "current"


def test_resume_rejects_unmanaged_source_change_after_partial_publication(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    unmanaged = context.mounts["data"] / "unmanaged.txt"
    unmanaged.write_text("before", encoding="utf-8")
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_publish = apply_module._publish_stage

    def publish_then_interrupt(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        original_publish(stage, root, managed)
        raise KeyboardInterrupt("injected process interruption")

    monkeypatch.setattr(apply_module, "_publish_stage", publish_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="injected process interruption"):
        apply_plan(provider, plan)
    unmanaged.write_text("external change", encoding="utf-8")
    monkeypatch.setattr(apply_module, "_publish_stage", original_publish)

    with pytest.raises(ApplyError) as stale_resume:
        apply_plan(provider, plan)

    assert stale_resume.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert unmanaged.read_text(encoding="utf-8") == "external change"
    journal = json.loads(
        apply_module._layout7_journal_path(context, plan).read_text(encoding="utf-8")
    )
    assert journal["status"] == "publishing"


def test_apply_resumes_after_publication_before_provider_receipt(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_task(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)
    original_finalize = apply_module._finalize_layout7_migration

    def interrupt_before_receipt(*args: Any, **kwargs: Any) -> Any:
        raise KeyboardInterrupt("injected post-publication interruption")

    monkeypatch.setattr(
        apply_module, "_finalize_layout7_migration", interrupt_before_receipt
    )
    with pytest.raises(
        KeyboardInterrupt, match="injected post-publication interruption"
    ):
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
            raise KeyboardInterrupt(f"injected {failure_point} interruption")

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

    with pytest.raises(
        KeyboardInterrupt, match=f"injected {failure_point} interruption"
    ):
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


def test_empty_reappeared_completed_receipt_path_migrates_with_backup(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    historical_uuid = str(uuid7())
    _write_task(context, "task-0001", task_uuid=historical_uuid)
    tasks = context.mounts["data"] / "ledgers" / "main" / "tasks"
    candidate = tasks / "task-0001"
    for name in (
        "audit",
        "handoffs",
        "links",
        "questions",
        "requirements",
        "reviews",
    ):
        (candidate / name).mkdir(parents=True)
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
    receipt_bytes = receipt_path.read_bytes()
    provider = TaskledgerProvider()

    plan = build_plan(provider, context.project_root)

    assert plan.blockers == ()
    source = plan.provider_data["migration_plan"]["source"]
    empty_paths = source["completed_receipt_empty_paths"]
    assert len(empty_paths) == 1
    assert empty_paths[0]["legacy_task_id"] == "task-0001"
    data_backup = next(
        Path(item["backup"])
        for item in plan.provider_data["migration_plan"]["physical_backups"]
        if "data" in item["logical_roles"]
    )
    assert not data_backup.exists()
    stale_payload = candidate / "audit" / "new-evidence.md"
    stale_payload.write_text("source changed after planning\n", encoding="utf-8")
    with pytest.raises(ApplyError) as stale:
        apply_plan(provider, plan)
    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not data_backup.exists()
    stale_payload.unlink()
    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    assert not candidate.exists()
    target_task_path = context.mounts["data"] / "tasks" / historical_uuid / "task.md"
    target_text = target_task_path.read_text(encoding="utf-8")
    target_metadata = yaml.safe_load(target_text.split("---", 2)[1])
    assert target_metadata["id"] == "task-0001"
    assert "Task body." in target_text
    assert (data_backup / "ledgers" / "main" / "tasks" / "task-0001" / "audit").is_dir()
    receipt_backup = data_backup / "ledgers" / "main" / receipt_path.name
    assert receipt_backup.read_bytes() == receipt_bytes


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
    requirement_path = tasks / "task-0001" / "requirements" / "req-0001.md"
    requirement_path.parent.mkdir(parents=True, exist_ok=True)

    def write_requirement(required_uuid: str | None) -> None:
        uuid_line = (
            f"required_task_uuid: {required_uuid}\n"
            if required_uuid is not None
            else ""
        )
        required_id = "task-0099" if required_uuid is not None else "task-0001"
        requirement_path.write_text(
            "---\n"
            "schema_version: 1\n"
            "object_type: requirement\n"
            "id: req-0001\n"
            f"task_id: {required_id}\n"
            f"required_task_id: {required_id}\n"
            "parent_task_id: task-0001\n"
            f"{uuid_line}"
            "---\n"
            "Requirement body.\n",
            encoding="utf-8",
        )

    write_requirement(None)
    ambiguous_requirement_bytes = requirement_path.read_bytes()
    ambiguous_plan = build_plan(provider, context.project_root)
    ambiguous_blockers = ambiguous_plan.provider_data["migration_plan"]["blockers"]
    assert any(
        blocker["code"] == "ambiguous_task_alias_reference"
        and blocker.get("path") == str(requirement_path)
        for blocker in ambiguous_blockers
    )
    assert requirement_path.read_bytes() == ambiguous_requirement_bytes
    write_requirement(historical_uuid)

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
    original_active_bytes = active_path.read_bytes()
    ambiguous_plan = build_plan(provider, context.project_root)
    assert any(
        blocker["code"] == "ambiguous_task_alias_reference"
        for blocker in ambiguous_plan.provider_data["migration_plan"]["blockers"]
    )
    unknown_active_override = str(uuid7())
    invalid_rebind_plan = build_plan(
        provider,
        context.project_root,
        inputs={"active_task": unknown_active_override},
    )
    invalid_rebind_blockers = invalid_rebind_plan.provider_data["migration_plan"][
        "blockers"
    ]
    assert any(
        blocker["code"] == "unknown_active_task_override"
        for blocker in invalid_rebind_blockers
    )
    assert any(
        blocker["code"] == "ambiguous_task_alias_reference"
        for blocker in invalid_rebind_blockers
    )
    candidate_directory = tasks / "task-0001"
    runs_dir = candidate_directory / "runs"
    run_path = runs_dir / "run-active-recovery.md"
    runs_dir.mkdir()
    run_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: run\n"
        "run_id: run-active-recovery\n"
        "task_id: task-0001\n"
        "run_type: implementation\n"
        "status: running\n"
        "started_at: '2026-01-03T00:00:00+00:00'\n"
        "---\n",
        encoding="utf-8",
    )
    historical_run_path = tasks / historical_uuid / "runs" / "run-historical.md"
    historical_run_path.parent.mkdir()
    historical_run_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: run\n"
        "run_id: run-historical\n"
        "task_id: task-0001\n"
        "run_type: implementation\n"
        "status: running\n"
        "started_at: '2024-01-03T00:00:00+00:00'\n"
        "---\n",
        encoding="utf-8",
    )
    running_plan = build_plan(
        provider, context.project_root, inputs={"active_task": "clear"}
    )
    running_blocker = next(
        blocker
        for blocker in running_plan.provider_data["migration_plan"]["blockers"]
        if blocker["code"] == "active_task_recovery_running_run"
    )
    assert {run["run_id"] for run in running_blocker["runs"]} == {
        "run-active-recovery",
        "run-historical",
    }
    running_target_uuid = running_plan.provider_data["migration_plan"]["source"][
        "completed_receipt_reallocations"
    ][0]["task_uuid"]
    running_rebind_plan = build_plan(
        provider,
        context.project_root,
        inputs={"active_task": running_target_uuid},
    )
    assert any(
        blocker["code"] == "active_task_recovery_running_run"
        for blocker in running_rebind_plan.provider_data["migration_plan"]["blockers"]
    )
    run_path.unlink()
    runs_dir.rmdir()
    historical_run_path.unlink()
    historical_run_path.parent.rmdir()
    outside_runs = tmp_path / "outside-runs"
    outside_runs.mkdir()
    runs_dir.symlink_to(outside_runs, target_is_directory=True)
    protected_path_plan = build_plan(
        provider, context.project_root, inputs={"active_task": "clear"}
    )
    assert any(
        blocker["code"] == "symlink_source" and blocker["path"] == str(runs_dir)
        for blocker in protected_path_plan.provider_data["migration_plan"]["blockers"]
    )
    runs_dir.unlink()
    clear_plan = build_plan(
        provider, context.project_root, inputs={"active_task": "clear"}
    )
    clear_source = clear_plan.provider_data["migration_plan"]["source"]
    assert clear_source["active_task_target"] is None
    assert clear_source["reviewed_active_pointer_resolution"][0]["decision"] == "clear"
    clear_decision = clear_source["reviewed_active_pointer_resolution"][0]
    assert clear_decision["source_fingerprint"] == clear_source["source_fingerprint"]
    assert (
        clear_decision["pointer_sha256"]
        == clear_source["active_task_pointer_fingerprints"][0]["sha256"]
    )
    assert clear_decision["target_task_uuid"] is None
    assert set(clear_decision["candidate_task_uuids"]) == {
        item["task_uuid"] for item in clear_decision["candidate_details"]
    }
    plan = build_plan(
        provider,
        context.project_root,
        inputs={"active_task": initial_action["task_uuid"]},
    )
    source = plan.provider_data["migration_plan"]["source"]
    actions = source["completed_receipt_reallocations"]
    relationship_rows = source["completed_receipt_relationship_backfills"]
    assert len(relationship_rows) == 1
    relationship = relationship_rows[0]
    assert relationship["decision"] == "backfill"
    assert relationship["fields"] == [
        "parent_task_id",
        "parent_task_uuid",
        "task_id",
        "required_task_id",
    ]
    assert len(relationship["source_sha256"]) == 64
    assert relationship["basis"] == {
        "parent": "bundle_owner",
        "required": "task_uuid",
    }
    assert relationship["values"] == {
        "parent_task_id": "task-0002",
        "parent_task_uuid": actions[0]["task_uuid"],
        "task_id": "task-0001",
        "required_task_id": "task-0001",
        "required_task_uuid": historical_uuid,
    }
    assert len(actions) == 1
    assert actions[0]["legacy_task_id"] == "task-0001"
    assert actions[0]["historical_owner"]["task_uuid"] == historical_uuid
    assert actions[0]["proposed_task_id"] == "task-0002"
    assert source["active_task_target"]["task_uuid"] == actions[0]["task_uuid"]
    active_decisions = source["reviewed_active_pointer_resolution"]
    pointer_fingerprints = source["active_task_pointer_fingerprints"]
    assert pointer_fingerprints[0]["path"] == str(active_path)
    active_pointer_sha256 = hashlib.sha256(original_active_bytes).hexdigest()
    assert pointer_fingerprints[0]["sha256"] == active_pointer_sha256
    assert active_decisions[0]["pointer_sha256"] == active_pointer_sha256
    assert len(active_decisions) == 1
    assert active_decisions[0]["decision"] == "rebind"
    candidate_details = active_decisions[0]["candidate_details"]
    assert [item["generation"] for item in candidate_details] == [
        "historical_owner",
        "reallocated_candidate",
    ]
    assert candidate_details[0]["task_uuid"] == historical_uuid
    assert candidate_details[1]["task_uuid"] == actions[0]["task_uuid"]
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
    original_requirement_bytes = requirement_path.read_bytes()
    requirement_path.write_bytes(original_requirement_bytes + b"\nchanged")
    with pytest.raises(ApplyError) as changed_relationship_source:
        apply_plan(provider, plan)
    assert changed_relationship_source.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not any(Path(item["backup"]).exists() for item in physical_backups)
    assert not list(tmp_path.glob(".taskledger-layout7-stage-*"))
    requirement_path.write_bytes(original_requirement_bytes)

    result = apply_plan(provider, plan)

    data_backup = next(
        Path(item["backup"])
        for item in physical_backups
        if "data" in item["logical_roles"]
    )
    assert (
        data_backup
        / "ledgers"
        / "main"
        / "tasks"
        / "task-0001"
        / "requirements"
        / "req-0001.md"
    ).read_bytes() == original_requirement_bytes
    assert result.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    receipt_value = json.loads(
        Path(result.provider_receipt_path).read_text(encoding="utf-8")
    )
    assert receipt_value["active_task_pointer_fingerprints"] == pointer_fingerprints
    journal_path = apply_module._layout7_journal_path(context, plan)
    journal_value = json.loads(journal_path.read_text(encoding="utf-8"))
    active_recovery = journal_value["active_task_recovery"]
    journal_pointer = active_recovery["source_pointers"][0]
    assert {
        key: journal_pointer[key] for key in ("source_ledger_ref", "path", "sha256")
    } == pointer_fingerprints[0]
    assert base64.b64decode(journal_pointer["before_contents_base64"]) == (
        original_active_bytes
    )
    assert active_recovery["reviewed_decisions"] == active_decisions
    assert active_recovery["target"]["task_uuid"] == actions[0]["task_uuid"]
    active_target_bytes = (context.mounts["runtime"] / "active-task.yaml").read_bytes()
    assert (
        active_recovery["target"]["sha256"]
        == hashlib.sha256(active_target_bytes).hexdigest()
    )
    assert base64.b64decode(active_recovery["target"]["contents_base64"]) == (
        active_target_bytes
    )
    runtime_backup = Path(active_recovery["runtime_backup"]["path"])
    assert (
        runtime_backup / "checkouts" / "main" / "active-task.yaml"
    ).read_bytes() == original_active_bytes
    active_payload = yaml.safe_load(
        (context.mounts["runtime"] / "active-task.yaml").read_text(encoding="utf-8")
    )
    assert active_payload["task_uuid"] == actions[0]["task_uuid"]
    assert active_payload["activated_at"] == "2025-01-03T00:00:00+00:00"
    assert receipt_value["completed_receipt_reallocations"] == actions
    assert (
        receipt_value["completed_receipt_relationship_backfills"] == relationship_rows
    )
    migrated_requirement = (
        context.mounts["data"]
        / "tasks"
        / actions[0]["task_uuid"]
        / "requirements"
        / "req-0001.md"
    )
    requirement_metadata = yaml.safe_load(
        migrated_requirement.read_text(encoding="utf-8").split("---", 2)[1]
    )
    assert requirement_metadata["parent_task_id"] == "task-0002"
    assert requirement_metadata["parent_task_uuid"] == actions[0]["task_uuid"]
    assert requirement_metadata["required_task_id"] == "task-0001"
    assert requirement_metadata["required_task_uuid"] == historical_uuid
    assert requirement_metadata["task_id"] == "task-0001"
    assert receipt_value["reviewed_active_pointer_resolution"] == active_decisions
    migrated = context.mounts["data"] / "tasks" / actions[0]["task_uuid"] / "task.md"
    metadata = yaml.safe_load(migrated.read_text(encoding="utf-8").split("---", 2)[1])
    assert metadata["id"] == "task-0002"
    assert metadata["title"] == "Later task"
    assert "Later task body." in migrated.read_text(encoding="utf-8")


def _make_layout7_index_stale(context: TaskledgerContext) -> tuple[Path, bytes, bytes]:
    index_path = context.mounts["indexes"] / "tasks.json"
    index_bytes = index_path.read_bytes()
    index = json.loads(index_bytes)
    assert index["entries"]
    entry = index["entries"][0]
    task_path = context.mounts["data"] / entry["path"]
    task_bytes = task_path.read_bytes()
    info = task_path.stat()
    os.utime(task_path, ns=(info.st_atime_ns, info.st_mtime_ns + 5_000_000_000))
    return index_path, index_bytes, task_bytes


def _without_mtime_fields(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _without_mtime_fields(item)
            for key, item in value.items()
            if key != "mtime_ns"
        }
    if isinstance(value, list):
        return [_without_mtime_fields(item) for item in value]
    return value


def test_layout7_recovery_records_backup_drift_and_empty_missing_backups(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    context = provider_module.load_taskledger_context(context.project_root)
    assert context is not None
    layout = context.ledger_layout
    assert layout is not None
    (layout.mounts["logs"].path / ".ledger-project.toml").unlink()
    state = apply_module._completed_layout7_repair_state(
        context,
        plan,
        Path(initial.provider_receipt_path),
        validate_backups=False,
    )
    data_backup = next(
        Path(item["backup"])
        for item in state["physical_backups"]
        if item["root"] == str(layout.mounts["data"].path)
    )
    (data_backup / "drifted-evidence.txt").write_text("preserve\n", encoding="utf-8")

    recovery_plan = provider.build_recovery_plan(plan)
    assert recovery_plan["blockers"] == []
    assert any(item["status"] == "drifted" for item in recovery_plan["backup_evidence"])
    assert recovery_plan == provider.build_recovery_plan(plan)
    recovery_journal = (
        Path(recovery_plan["journal_parent"]) / f"{recovery_plan['plan_id']}.json"
    )
    snapshot_root = Path(recovery_plan["snapshot_parent"]) / recovery_plan["plan_id"]
    with pytest.raises(ApplyError) as review_required:
        provider.apply_recovery_plan(recovery_plan, plan)
    assert (
        review_required.value.code == "TASKLEDGER_LAYOUT7_BACKUP_DRIFT_REVIEW_REQUIRED"
    )
    assert not recovery_journal.exists()
    assert not snapshot_root.exists()

    result = provider.apply_recovery_plan(recovery_plan, plan, accept_backup_drift=True)
    assert result["status"] == "recovered"
    assert result["accepted_backup_drift"] is True
    assert (data_backup / "drifted-evidence.txt").read_text(
        encoding="utf-8"
    ) == "preserve\n"
    assert all(
        path_digest(Path(item["snapshot"])) == item["digest"]
        for item in result["snapshots"]
    )

    missing_empty = tmp_path / "missing-empty-backup"
    evidence = recovery_module._backup_evidence(
        {
            "journal": {
                "backup_digests": {
                    str(missing_empty): recovery_module._EMPTY_TREE_DIGEST
                }
            },
            "physical_backups": [
                {"root": str(missing_empty), "backup": str(missing_empty)}
            ],
        }
    )
    assert evidence[0]["status"] == "missing_empty"


def test_layout7_recovery_repairs_index_metadata_and_is_idempotent(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    context = provider_module.load_taskledger_context(context.project_root)
    assert context is not None
    layout = context.ledger_layout
    assert layout is not None
    index_path, old_index_bytes, task_bytes = _make_layout7_index_stale(context)
    old_index = json.loads(old_index_bytes)
    for name in ("logs", "runtime"):
        (layout.mounts[name].path / ".ledger-project.toml").unlink()
    provider_receipt = Path(initial.provider_receipt_path)
    top_level_receipt = Path(initial.receipt_path)
    migration_journal = apply_module._layout7_journal_path(context, plan)
    evidence_before = {
        path: path.read_bytes()
        for path in (provider_receipt, top_level_receipt, migration_journal)
    }
    state = apply_module._completed_layout7_repair_state(
        context, plan, provider_receipt, validate_backups=False
    )
    backup_digests = {
        Path(item["backup"]): path_digest(Path(item["backup"]))
        for item in state["physical_backups"]
    }

    recovery_plan = provider.build_recovery_plan(plan)
    assert recovery_plan["blockers"] == []
    assert recovery_plan["task_index_patch"] is not None
    assert len(recovery_plan["task_index_patch"]["updated_entries"]) == 1
    assert recovery_plan == provider.build_recovery_plan(plan)
    result = provider.apply_recovery_plan(recovery_plan, plan)

    assert result["status"] == "recovered"
    assert result["index_repair_applied"] is True
    assert set(result["repaired_mounts"]) == {"logs", "runtime"}
    assert apply_module.verify_taskledger_layout7(context) == []
    new_index = json.loads(index_path.read_bytes())
    assert _without_mtime_fields(old_index) == _without_mtime_fields(new_index)
    assert old_index["entries"][0]["size"] == new_index["entries"][0]["size"]
    task_path = context.mounts["data"] / old_index["entries"][0]["path"]
    assert task_path.read_bytes() == task_bytes
    assert {path: path_digest(path) for path in backup_digests} == backup_digests
    assert {path: path.read_bytes() for path in evidence_before} == evidence_before
    assert all(
        path_digest(Path(item["snapshot"])) == item["digest"]
        for item in result["snapshots"]
    )

    recovery_journal = Path(result["recovery_journal"])
    journal_mtime = recovery_journal.stat().st_mtime_ns
    repeated = provider.apply_recovery_plan(recovery_plan, plan)
    assert repeated["status"] == "already_recovered"
    assert recovery_journal.stat().st_mtime_ns == journal_mtime
    current_plan = provider.build_recovery_plan(plan)
    assert current_plan["status"] == "current"
    assert current_plan["blockers"] == []
    assert current_plan["task_index_patch"] is None
    assert current_plan["completed_recovery_plan_id"] == recovery_plan["plan_id"]
    current_result = provider.apply_recovery_plan(current_plan, plan)
    assert current_result["status"] == "already_recovered"
    assert current_result["completed_recovery_plan_id"] == recovery_plan["plan_id"]
    assert recovery_journal.stat().st_mtime_ns == journal_mtime


def test_layout7_recovery_rejects_stale_mounts_and_resumes_interruption(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context, provider, plan, initial = _complete_layout7_migration(
        tmp_path, monkeypatch
    )
    layout = context.ledger_layout
    assert layout is not None
    _make_layout7_index_stale(context)
    for name in ("logs", "runtime"):
        (layout.mounts[name].path / ".ledger-project.toml").unlink()
    recovery_plan = provider.build_recovery_plan(plan)
    top_level_receipt = Path(initial.receipt_path)
    original_receipt_bytes = top_level_receipt.read_bytes()
    top_level_receipt.write_bytes(original_receipt_bytes + b"\n")
    with pytest.raises(ApplyError) as changed_receipt:
        provider.apply_recovery_plan(recovery_plan, plan)
    assert changed_receipt.value.code == "LEDGERMIGRATE_STALE_PLAN"
    top_level_receipt.write_bytes(original_receipt_bytes)
    late_change = layout.mounts["data"].path / "late-change.txt"
    late_change.write_text("changed\n", encoding="utf-8")
    with pytest.raises(ApplyError) as stale:
        provider.apply_recovery_plan(recovery_plan, plan)
    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not (
        Path(recovery_plan["journal_parent"]) / f"{recovery_plan['plan_id']}.json"
    ).exists()

    (layout.mounts["data"].path / "late-change.txt").unlink()
    recovery_plan = provider.build_recovery_plan(plan)
    original_copytree = recovery_module.shutil.copytree
    snapshot_interrupted = False

    def copy_then_interrupt(
        source: Any, destination: Any, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal snapshot_interrupted
        result = original_copytree(source, destination, *args, **kwargs)
        if not snapshot_interrupted:
            snapshot_interrupted = True
            raise KeyboardInterrupt("injected snapshot interruption")
        return result

    monkeypatch.setattr(recovery_module.shutil, "copytree", copy_then_interrupt)
    with pytest.raises(KeyboardInterrupt, match="injected snapshot interruption"):
        provider.apply_recovery_plan(recovery_plan, plan)
    snapshot_journal = (
        Path(recovery_plan["journal_parent"]) / f"{recovery_plan['plan_id']}.json"
    )
    assert not snapshot_journal.exists()
    monkeypatch.setattr(recovery_module.shutil, "copytree", original_copytree)
    original_initialize = recovery_module.initialize_storage_binding
    interrupted = False

    def initialize_then_interrupt(mount: Any, *, require_empty: bool) -> Any:
        nonlocal interrupted
        result = original_initialize(mount, require_empty=require_empty)
        if mount.name == "logs" and not interrupted:
            interrupted = True
            raise KeyboardInterrupt("injected recovery interruption")
        return result

    monkeypatch.setattr(
        recovery_module, "initialize_storage_binding", initialize_then_interrupt
    )
    with pytest.raises(KeyboardInterrupt, match="injected recovery interruption"):
        provider.apply_recovery_plan(recovery_plan, plan)
    pending = json.loads(
        (
            Path(recovery_plan["journal_parent"]) / f"{recovery_plan['plan_id']}.json"
        ).read_text(encoding="utf-8")
    )
    assert pending["status"] == "prepared"
    assert pending["index_repair_applied"] is True
    assert (layout.mounts["logs"].path / ".ledger-project.toml").is_file()
    assert not (layout.mounts["runtime"].path / ".ledger-project.toml").exists()

    monkeypatch.setattr(
        recovery_module, "initialize_storage_binding", original_initialize
    )
    resumed = provider.apply_recovery_plan(recovery_plan, plan)
    assert resumed["status"] == "recovered"
    assert set(resumed["repaired_mounts"]) == {"logs", "runtime"}
    verified_context = provider_module.load_taskledger_context(context.project_root)
    assert verified_context is not None
    assert apply_module.verify_taskledger_layout7(verified_context) == []


def _write_incomplete_identity(context: TaskledgerContext) -> tuple[str, Path]:
    task_uuid = str(uuid7())
    source = context.mounts["data"] / "ledgers" / "main" / "tasks" / task_uuid
    (source / "audit").mkdir(parents=True)
    return task_uuid, source


def test_layout6_recovery_plan_reports_reviewable_preflight_without_mutation(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    task_uuid, source = _write_incomplete_identity(context)
    before = fingerprint_mounts(context.mounts)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)

    recovery_plan = provider.build_recovery_plan(plan)

    assert recovery_plan["kind"] == "taskledger_layout6_preflight_recovery"
    assert recovery_plan["status"] == "review_required"
    assert recovery_plan["migration_plan_id"] == plan.plan_id
    assert recovery_plan["source_fingerprint"] == plan.source_fingerprint
    assert recovery_plan["reviewable_incomplete_identity_count"] == 1
    assert any(item.get("task_uuid") == task_uuid for item in recovery_plan["blockers"])
    assert before == fingerprint_mounts(context.mounts)
    with pytest.raises(ApplyError) as failure:
        provider.apply_recovery_plan(recovery_plan, plan)
    assert (
        failure.value.code == "TASKLEDGER_LAYOUT6_RECOVERY_REQUIRES_NEW_MIGRATION_PLAN"
    )
    assert source.is_dir()
    assert before == fingerprint_mounts(context.mounts)


def test_layout6_preflight_recovery_rejects_bad_plan_id_and_stale_source(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    _write_incomplete_identity(context)
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)

    with pytest.raises(PlanError) as invalid:
        provider.build_recovery_plan(replace(plan, plan_id="sha256:wrong"))
    assert invalid.value.code == "TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID"

    (context.mounts["data"] / "new-evidence.txt").write_text(
        "changed source\n", encoding="utf-8"
    )
    with pytest.raises(PlanError) as stale:
        provider.build_recovery_plan(plan)
    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"


def test_layout6_preflight_recovery_rejects_nonreviewable_blocker(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    lock = context.mounts["runtime"] / "locks" / "active.yaml"
    lock.parent.mkdir(parents=True)
    lock.write_text(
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
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)

    with pytest.raises(PlanError) as unavailable:
        provider.build_recovery_plan(plan)
    assert unavailable.value.code == "TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE"
    assert unavailable.value.details["non_reviewable_blocker_codes"] == [
        "locks_block_migration"
    ]
    assert unavailable.value.details["blockers"]
    assert any("Do not apply" in item for item in unavailable.value.remediation)


def test_layout6_recovery_error_explains_unreviewable_receipt_candidate(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _context(tmp_path, monkeypatch)
    historical_uuid = str(uuid7())
    _write_task(context, "task-0001", task_uuid=historical_uuid)
    tasks = context.mounts["data"] / "ledgers" / "main" / "tasks"
    candidate = tasks / "task-0001"
    payload = candidate / "audit" / "event.md"
    payload.parent.mkdir(parents=True)
    payload.write_text("unattributed payload\n", encoding="utf-8")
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
    (tasks.parent / "task-directory-migration-v5-to-v6.json").write_text(
        json.dumps(receipt), encoding="utf-8"
    )
    provider = TaskledgerProvider()
    plan = build_plan(provider, context.project_root)

    with pytest.raises(PlanError) as unavailable:
        provider.build_recovery_plan(plan)

    assert unavailable.value.code == "TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE"
    assert (
        "completed_receipt_candidate_record_missing"
        in unavailable.value.details["non_reviewable_blocker_codes"]
    )
    blocker = next(
        item
        for item in unavailable.value.details["blockers"]
        if item.get("code") == "completed_receipt_candidate_record_missing"
    )
    assert blocker["candidate_entries"] == [
        {"path": "audit", "kind": "directory"},
        {"path": "audit/event.md", "kind": "file"},
    ]
    assert unavailable.value.remediation
    assert any("Do not apply" in item for item in unavailable.value.remediation)


def _planledger_incomplete_fixture(
    context: TaskledgerContext,
) -> tuple[str, str, Path, bytes, Path, bytes]:
    live_uuids = [str(uuid7()) for _ in range(27)]
    task_uuid = str(uuid7())
    all_uuids = sorted((*live_uuids, task_uuid))
    task_id = f"task-{all_uuids.index(task_uuid) + 1:04d}"
    for number, live_uuid in enumerate(live_uuids, start=1):
        _write_task(
            context,
            f"source-{number:04d}",
            task_uuid=live_uuid,
        )
        if number == 1:
            task_path = (
                context.mounts["data"]
                / "ledgers"
                / "main"
                / "tasks"
                / live_uuid
                / "task.md"
            )
            text = task_path.read_text(encoding="utf-8")
            task_path.write_text(
                text.replace(
                    "status_stage: draft\n---",
                    f"status_stage: draft\nparent_task_id: {task_id}\n---",
                ),
                encoding="utf-8",
            )
    task_dir = context.mounts["data"] / "ledgers" / "main" / "tasks" / task_uuid
    for name in ("audit", "handoffs", "questions", "requirements", "reviews"):
        (task_dir / name).mkdir(parents=True, exist_ok=True)

    active_path = context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
    active_path.parent.mkdir(parents=True, exist_ok=True)
    active_path.write_text(
        yaml.safe_dump(
            {
                "object_type": "active_task",
                "schema_version": 1,
                "file_version": "v2",
                "task_id": task_id,
                "task_uuid": task_uuid,
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    event_path = (
        context.mounts["logs"] / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    )
    event_path.parent.mkdir(parents=True, exist_ok=True)
    event_bytes = (
        json.dumps(
            {
                "schema_version": 1,
                "object_type": "event",
                "file_version": "v2",
                "event_id": "evt-incomplete-identity",
                "ts": "2026-11-13T04:05:06+00:00",
                "event": "task.updated",
                "task_id": task_id,
                "task_uuid": task_uuid,
                "actor": {"actor_type": "agent", "actor_name": "test"},
                "harness": None,
                "data": {},
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    event_path.write_bytes(event_bytes)

    snapshot_path = (
        context.mounts["runtime"]
        / "checkouts"
        / "main"
        / "workspace-snapshots"
        / task_id
        / "run-0003.workspace-snapshot.json"
    )
    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    snapshot_bytes = json.dumps({"workspace": "preserve"}, sort_keys=True).encode(
        "utf-8"
    )
    snapshot_path.write_bytes(snapshot_bytes)

    release_path = context.mounts["data"] / "ledgers" / "main" / "releases" / "1.0.md"
    release_path.parent.mkdir(parents=True, exist_ok=True)
    release_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: release\n"
        "version: '1.0'\n"
        "created_at: '2026-11-13T04:05:06+00:00'\n"
        f"boundary_task_id: {task_id}\n"
        f"boundary_task_uuid: {task_uuid}\n"
        "---\nRelease body.\n",
        encoding="utf-8",
    )
    return task_uuid, task_id, task_dir, event_bytes, snapshot_path, snapshot_bytes


def test_layout6_incomplete_identity_evidence_and_restore_live_migration(
    tmp_path: Path, monkeypatch: Any
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    task_uuid, task_id, source_dir, event_bytes, snapshot_path, snapshot_bytes = (
        _planledger_incomplete_fixture(context)
    )
    before = fingerprint_mounts(context.mounts)
    provider = TaskledgerProvider()
    blocked_plan = build_plan(provider, context.project_root)
    blocker = next(
        item
        for item in blocked_plan.blockers
        if item.get("code") == "incomplete_task_bundle"
        and item.get("task_uuid") == task_uuid
    )
    assert blocker["classification"] == "referenced_missing_record"
    assert blocker["reference_summary"] == {
        "active_task_count": 1,
        "event_count": 1,
        "workspace_snapshot_count": 1,
        "relationship_count": 1,
        "release_count": 1,
    }
    assert blocker["review_required"] is True
    source = blocked_plan.provider_data["migration_plan"]["source"]
    evidence = next(
        row
        for row in source["incomplete_task_identity_evidence"]
        if row["task_uuid"] == task_uuid
    )
    assert evidence["legacy_task_id"] == task_id
    assert len(evidence["reference_evidence_sha256"]) == 64
    assert blocker["reference_evidence_sha256"] == evidence["reference_evidence_sha256"]
    assert evidence["reference_examples"]["active_task"]
    assert evidence["reference_examples"]["events"]
    assert evidence["reference_examples"]["workspace_snapshots"]
    assert evidence["reference_examples"]["relationships"]
    assert evidence["reference_examples"]["releases"]

    template_path = tmp_path / "incomplete-attribution.yaml"
    provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    decision = next(
        row
        for row in template["incomplete_task_identities"]
        if row["task_uuid"] == task_uuid
    )
    assert decision["decision"] == ""
    template_text = template_path.read_text(encoding="utf-8")
    assert "active_task_references" in template_text
    assert "event_references" in template_text
    assert "workspace_snapshot_references" in template_text
    assert "relationship_references" in template_text
    assert "release_references" in template_text
    assert "reference_evidence_sha256" in template_text
    assert before == fingerprint_mounts(context.mounts)

    record_path = tmp_path / "authoritative-task.md"
    record_bytes = (
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        f"id: {task_id}\n"
        f"legacy_task_id: {task_id}\n"
        "title: Recovered authoritative task\n"
        "slug: recovered-authoritative-task\n"
        "status_stage: draft\n"
        "created_at: '2026-11-13T04:05:06+00:00'\n"
        "---\nRecovered task body.\n"
    ).encode()
    record_path.write_bytes(record_bytes)
    decision.update(
        {
            "decision": "restore_live",
            "task_record_source_path": str(record_path),
            "task_record_source_sha256": hashlib.sha256(record_bytes).hexdigest(),
        }
    )
    reviewed_path = tmp_path / "reviewed-incomplete-attribution.yaml"
    reviewed_path.write_text(
        yaml.safe_dump(template, sort_keys=False), encoding="utf-8"
    )

    reviewed_plan = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    assert not any(
        item.get("code") == "incomplete_task_bundle" for item in reviewed_plan.blockers
    )
    assert not any(
        item.get("code") == "active_task_targets_nonlive_identity"
        for item in reviewed_plan.blockers
    )
    reviewed_source = reviewed_plan.provider_data["migration_plan"]["source"]
    stored_decision = reviewed_source["incomplete_task_identity_decisions"][0]
    assert (
        stored_decision["task_record_source_sha256"]
        == hashlib.sha256(record_bytes).hexdigest()
    )
    assert base64.b64decode(stored_decision["task_record_bytes_base64"]) == record_bytes

    applied = apply_plan(provider, reviewed_plan)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"
    output_task = context.mounts["data"] / "tasks" / task_uuid / "task.md"
    output_metadata = yaml.safe_load(
        output_task.read_text(encoding="utf-8").split("---", 2)[1]
    )
    assert output_metadata["id"] == task_id
    assert output_metadata["task_uuid"] == task_uuid
    assert not (source_dir / "task.md").exists()
    physical_backups = applied.details["step_results"][0]["details"]["physical_backups"]
    runtime_backup = next(
        Path(item["backup"])
        for item in physical_backups
        if "runtime" in item["logical_roles"]
    )
    logs_backup = next(
        Path(item["backup"])
        for item in physical_backups
        if "logs" in item["logical_roles"]
    )
    assert (
        runtime_backup
        / "checkouts"
        / "main"
        / "workspace-snapshots"
        / task_id
        / snapshot_path.name
    ).read_bytes() == snapshot_bytes
    assert (
        snapshot_bytes
        == (
            context.mounts["runtime"]
            / "workspace-snapshots"
            / task_uuid
            / snapshot_path.name
        ).read_bytes()
    )
    backup_event = logs_backup / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    assert backup_event.read_bytes() == event_bytes
    event_files = sorted((context.mounts["logs"] / "events").rglob("*.ndjson"))
    output_events = [
        json.loads(line)
        for path in event_files
        for line in path.read_text().splitlines()
    ]
    recovered_event = next(
        row for row in output_events if row["event_id"] == "evt-incomplete-identity"
    )
    assert recovered_event["task_uuid"] == task_uuid
    assert event_bytes.endswith(b"\n")
    active = yaml.safe_load(
        (context.mounts["runtime"] / "active-task.yaml").read_text(encoding="utf-8")
    )
    assert active["task_id"] == task_id
    assert active["task_uuid"] == task_uuid
    release = yaml.safe_load(
        (context.mounts["data"] / "releases" / "1.0.md")
        .read_text(encoding="utf-8")
        .split("---", 2)[1]
    )
    assert release["boundary_task_uuid"] == task_uuid
    doctor = shutil.which("taskledger")
    if doctor is not None:
        validation = subprocess.run(
            [doctor, "--json", "doctor"],
            cwd=context.project_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert validation.returncode == 0, validation.stdout + validation.stderr


@pytest.mark.parametrize("active_action", ["clear", "rebind"])
def test_layout6_preserve_nonlive_requires_explicit_active_resolution(
    tmp_path: Path, monkeypatch: Any, active_action: str
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    task_uuid, task_id, _source_dir, _event_bytes, _snapshot_path, snapshot_bytes = (
        _planledger_incomplete_fixture(context)
    )
    provider = TaskledgerProvider()
    template_path = tmp_path / "preserve-template.yaml"
    provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    decision = next(
        row
        for row in template["incomplete_task_identities"]
        if row["task_uuid"] == task_uuid
    )
    decision.update(
        {
            "decision": "preserve_nonlive",
            "reason": "Operator reviewed the historical identity as non-live.",
        }
    )
    reviewed_path = tmp_path / "preserve-reviewed.yaml"
    reviewed_path.write_text(
        yaml.safe_dump(template, sort_keys=False), encoding="utf-8"
    )
    inputs: dict[str, str] = {"attribution_map": str(reviewed_path)}
    if active_action == "rebind":
        inputs["active_task"] = next(
            path.name
            for path in sorted(
                (context.mounts["data"] / "ledgers" / "main" / "tasks").iterdir()
            )
            if path.name != task_uuid and (path / "task.md").is_file()
        )
    else:
        inputs["active_task"] = "clear"

    without_override = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(reviewed_path)},
    )
    active_blocker = next(
        item
        for item in without_override.blockers
        if item.get("code") == "active_task_targets_nonlive_identity"
    )
    assert active_blocker["task_uuid"] == task_uuid
    assert active_blocker["task_id"] == task_id
    tombstone_rebind = build_plan(
        provider,
        context.project_root,
        inputs={
            "attribution_map": str(reviewed_path),
            "active_task": task_uuid,
        },
    )
    assert any(
        item.get("code") == "active_task_targets_nonlive_identity"
        and item.get("task_uuid") == task_uuid
        for item in tombstone_rebind.blockers
    )

    reviewed_plan = build_plan(provider, context.project_root, inputs=inputs)
    assert not any(
        item.get("code") == "active_task_targets_nonlive_identity"
        for item in reviewed_plan.blockers
    )
    assert not any(
        item.get("code") == "incomplete_task_bundle" for item in reviewed_plan.blockers
    )
    applied = apply_plan(provider, reviewed_plan)
    assert applied.status == "applied"
    assert provider.verify_local(context.project_root).status == "current"

    assert not (context.mounts["data"] / "tasks" / task_uuid).exists()
    tombstone = tomllib.loads(
        (context.mounts["data"] / "tombstones" / f"{task_uuid}.toml").read_text(
            encoding="utf-8"
        )
    )
    assert tombstone["task_uuid"] == task_uuid
    assert tombstone["legacy_task_id"] == task_id
    assert (
        tombstone["reason"] == "Operator reviewed the historical identity as non-live."
    )
    snapshot_output = (
        context.mounts["runtime"]
        / "workspace-snapshots"
        / task_uuid
        / "run-0003.workspace-snapshot.json"
    )
    assert snapshot_output.read_bytes() == snapshot_bytes
    active_path = context.mounts["runtime"] / "active-task.yaml"
    if active_action == "clear":
        assert not active_path.exists()
    else:
        active = yaml.safe_load(active_path.read_text(encoding="utf-8"))
        assert active["task_uuid"] == inputs["active_task"]
        assert active["task_uuid"] != task_uuid

    doctor = shutil.which("taskledger")
    if doctor is not None:
        validation = subprocess.run(
            [doctor, "--json", "doctor"],
            cwd=context.project_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert validation.returncode == 0, validation.stdout + validation.stderr


@pytest.mark.parametrize("stale_evidence", ["source_tree", "task_record"])
def test_layout6_restore_live_rejects_stale_reviewed_evidence(
    tmp_path: Path, monkeypatch: Any, stale_evidence: str
) -> None:
    context = _ledgercore_context(tmp_path, monkeypatch)
    task_uuid, task_id, source_dir, _event_bytes, _snapshot_path, _snapshot_bytes = (
        _planledger_incomplete_fixture(context)
    )
    provider = TaskledgerProvider()
    template_path = tmp_path / "stale-template.yaml"
    provider.write_attribution_template(context.project_root, template_path)
    template = yaml.safe_load(template_path.read_text(encoding="utf-8"))
    decision = next(
        row
        for row in template["incomplete_task_identities"]
        if row["task_uuid"] == task_uuid
    )
    record_path = tmp_path / "stale-authoritative-task.md"
    record_bytes = (
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        f"id: {task_id}\n"
        f"legacy_task_id: {task_id}\n"
        "title: Reviewed task\n"
        "slug: reviewed-task\n"
        "status_stage: draft\n"
        f"task_uuid: {task_uuid}\n"
        "---\nReviewed task body.\n"
    ).encode()
    record_path.write_bytes(record_bytes)
    decision.update(
        {
            "decision": "restore_live",
            "task_record_source_path": str(record_path),
            "task_record_source_sha256": hashlib.sha256(record_bytes).hexdigest(),
        }
    )
    attribution_path = tmp_path / "stale-reviewed-attribution.yaml"
    attribution_path.write_text(
        yaml.safe_dump(template, sort_keys=False), encoding="utf-8"
    )
    plan = build_plan(
        provider,
        context.project_root,
        inputs={"attribution_map": str(attribution_path)},
    )

    if stale_evidence == "source_tree":
        (source_dir / "unexpected-after-plan.txt").write_text(
            "changed bundle", encoding="utf-8"
        )
    else:
        record_path.write_bytes(record_bytes.replace(b"Reviewed task", b"Changed task"))
    before_apply = fingerprint_mounts(context.mounts)

    with pytest.raises((ApplyError, PlanError)) as failure:
        apply_plan(provider, plan)

    assert failure.value.code in {
        "LEDGERMIGRATE_STALE_PLAN",
        "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
    }
    assert before_apply == fingerprint_mounts(context.mounts)
