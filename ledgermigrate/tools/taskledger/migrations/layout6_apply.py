from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import stat
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import yaml
from ledgercore import (
    StorageBinding,
    StorageBindingError,
    parse_uuid7,
    validate_ledger_layout_storage,
)
from ledgercore.atomic import atomic_write_text
from ledgercore.frontmatter import read_front_matter_document, render_front_matter_text
from ledgercore.storage_binding import (
    BindingStorage,
    initialize_storage_binding,
    storage_binding_to_mapping,
    validate_storage_binding,
)

from ....errors import ApplyError, PlanError
from ....io import write_json
from ....models import MigrationPlan, StepApplyResult
from ..context import TaskledgerContext
from .layout6_attribution import (
    ReviewedLayout6Attributions,
    ReviewedLayout6TaskIdentityGroup,
    load_layout6_attribution_map_bytes,
    load_layout6_incomplete_task_identities_bytes,
    load_layout6_task_identity_groups_bytes,
)
from .layout6_branch_layout import Layout6Namespace, discover_layout6_source
from .layout6_identity_resolution import Layout6IdentityResolver
from .layout6_incomplete import (
    incomplete_identity_candidates,
    resolve_incomplete_task_identities,
)
from .layout6_mixed_recovery import (
    _git_conflict_blockers,
    plan_completed_receipt_recovery,
)
from .layout6_mount_topology import (
    PhysicalMountGroup,
    backup_physical_mount_groups,
    compose_physical_mount_stages,
    copy_tree_checked,
    discover_physical_mount_groups,
    fingerprint_physical_mount_groups,
    merge_tree,
    path_digest,
    physical_mount_stage_paths,
)
from .layout6_plan import (
    _completed_receipt_relationship_overrides,
    _plan_completed_receipt_relationship_backfills,
    _read_event_identity_history,
    _task_relationship_blockers,
)
from .layout6_primary import (
    Layout6IntroductionAssessment,
    Layout6PrimaryInventory,
    collect_introductions,
    collect_releases,
    reconcile_duplicate_identities,
    reviewable_task_identity_groups,
    reviewed_task_identity_reallocations,
    rewrite_task_metadata,
    scan_layout6_tasks,
)
from .layout6_root_overlay import ROOT_OVERLAY_REF, root_overlay_namespace
from .layout6_secondary_merge import (
    Layout6EventAssessment,
    Layout6SnapshotAssessment,
    _merge_agent_logs,
    _write_events,
    _write_snapshots,
    assess_events,
    assess_snapshots,
    collect_repo_registry,
)

_STAGE_PREFIX = ".taskledger-layout7-stage-"
_LAYOUT7_RECEIPT_DIR = "migrations/layout6-to-layout7"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_text(value: object) -> str:
    return json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


_LAYOUT7_JOURNAL_DIR = "_recovery/taskledger-layout6-to-layout7"
_LAYOUT7_BINDING_REPAIR_DIR = "_recovery/taskledger-layout7-binding-repairs"


def _layout7_journal_path(context: TaskledgerContext, plan: MigrationPlan) -> Path:
    return context.config_path.parent / _LAYOUT7_JOURNAL_DIR / f"{plan.plan_id}.json"


def _write_layout7_journal(
    context: TaskledgerContext, plan: MigrationPlan, journal: dict[str, Any]
) -> None:
    path = _layout7_journal_path(context, plan)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, _json_text(journal))


def _update_layout7_journal(
    context: TaskledgerContext,
    plan: MigrationPlan,
    *,
    status: str,
    **updates: Any,
) -> None:
    path = _layout7_journal_path(context, plan)
    if path.is_symlink() or not path.is_file():
        raise ApplyError(
            f"Taskledger migration journal is missing or unsafe: {path}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    try:
        journal = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Taskledger migration journal is unreadable: {path}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        ) from exc
    if (
        not isinstance(journal, dict)
        or journal.get("plan_id") != plan.plan_id
        or journal.get("source_fingerprint") != plan.source_fingerprint
    ):
        raise ApplyError(
            f"Taskledger migration journal conflicts with this plan: {path}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    journal.update(updates)
    journal["status"] = status
    _write_layout7_journal(context, plan, journal)


def _mount_groups(context: TaskledgerContext) -> tuple[PhysicalMountGroup, ...]:
    groups, blockers = discover_physical_mount_groups(
        tuple(
            (name, context.mounts[name])
            for name in ("data", "logs", "runtime", "indexes")
        )
    )
    if blockers:
        raise ApplyError(
            "Taskledger mount topology changed during apply.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"blockers": blockers},
        )
    return groups


def _assert_layout7_backups(
    context: TaskledgerContext,
    plan: MigrationPlan,
    physical_backups: list[dict[str, Any]],
    expected_digests: dict[str, Any] | None = None,
) -> None:
    groups = _mount_groups(context)
    backups_by_root: dict[Path, Path] = {}
    for item in physical_backups:
        raw_root = item.get("root")
        raw_backup = item.get("backup")
        if not isinstance(raw_root, str) or not isinstance(raw_backup, str):
            raise ApplyError(
                "Taskledger migration has invalid physical-backup evidence.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        root = Path(raw_root)
        backup = Path(raw_backup)
        expected_backup = root.with_name(
            f"{root.name}.layout6-backup-"
            f"{plan.source_fingerprint.removeprefix('sha256:')[:12]}"
        )
        if backup != expected_backup or backup.is_symlink() or not backup.is_dir():
            raise ApplyError(
                f"Taskledger migration backup is missing or unsafe: {backup}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            )
        digest = path_digest(backup)
        if digest is None or (
            expected_digests is not None and expected_digests.get(raw_root) != digest
        ):
            raise ApplyError(
                f"Taskledger migration backup is missing or changed: {backup}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            )
        backups_by_root[root] = backup
    if set(backups_by_root) != {group.root for group in groups}:
        raise ApplyError(
            "Taskledger migration backups do not match the reviewed mount topology.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    blockers: list[dict[str, object]] = []
    digest = fingerprint_physical_mount_groups(
        groups, blockers, content_roots=backups_by_root
    )
    if blockers or f"sha256:{digest}" != plan.source_fingerprint:
        raise ApplyError(
            "Taskledger migration backups do not match the reviewed source.",
            code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            details={"blockers": blockers},
        )


def _namespaces(context: TaskledgerContext) -> tuple[Layout6Namespace, ...]:
    source = discover_layout6_source(
        context.mounts["data"],
        context.mounts["logs"],
        context.mounts["indexes"],
        context.mounts["runtime"],
    )
    overlay = root_overlay_namespace(
        type(
            "Mounts",
            (),
            {
                "data_root": context.mounts["data"],
                "logs_root": context.mounts["logs"],
                "runtime_root": context.mounts["runtime"],
                "indexes_root": context.mounts["indexes"],
            },
        )()
    )
    return tuple(sorted((*source.namespaces, overlay), key=lambda item: item.ref))


def _migration_sources(
    context: TaskledgerContext,
    plan: MigrationPlan,
) -> tuple[
    tuple[Layout6Namespace, ...],
    dict[UUID, Path],
    Layout6PrimaryInventory,
    Layout6IntroductionAssessment,
    dict[tuple[str, str], str],
    dict[UUID, str],
    Layout6IdentityResolver,
    Layout6EventAssessment,
    Layout6SnapshotAssessment,
    bytes | None,
]:
    namespaces = _namespaces(context)
    plan_inputs = plan.provider_data.get("plan_inputs")
    if not isinstance(plan_inputs, dict):
        raise ApplyError(
            "Stored Taskledger plan inputs are invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    raw_map = plan_inputs.get("attribution_map_content")
    raw_digest = plan_inputs.get("attribution_map_sha256")
    content: bytes | None = None
    if raw_map is None:
        if raw_digest is not None:
            raise ApplyError(
                "Stored Taskledger attribution digest has no content.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
    elif isinstance(raw_map, str) and isinstance(raw_digest, str):
        content = raw_map.encode("utf-8")
        if hashlib.sha256(content).hexdigest() != raw_digest:
            raise ApplyError(
                "Stored Taskledger attribution content digest is invalid.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
    else:
        raise ApplyError(
            "Stored Taskledger attribution input is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    completed_receipt_recovery = plan_completed_receipt_recovery(
        namespaces, context.project_uuid, project_root=context.project_root
    )
    reallocated_task_uuids = {
        item.path: item.task_uuid for item in completed_receipt_recovery.reallocated
    }
    empty_path_fingerprints = completed_receipt_recovery.empty_path_fingerprints
    initial_inventory = scan_layout6_tasks(
        namespaces,
        context.project_uuid,
        reallocated_task_uuids,
        empty_receipt_path_fingerprints=empty_path_fingerprints,
    )
    task_identity_candidates = reviewable_task_identity_groups(initial_inventory)
    incomplete_task_candidates = incomplete_identity_candidates(initial_inventory)
    reviewed_incomplete_task_identities = (
        load_layout6_incomplete_task_identities_bytes(
            content,
            source_label="embedded reviewed layout-6 attribution map",
            source_fingerprint=plan.source_fingerprint,
            incomplete_task_candidates=incomplete_task_candidates,
            managed_mounts=tuple(context.mounts.values()),
        )
        if content is not None
        else ()
    )
    reviewed_task_identity_groups: tuple[ReviewedLayout6TaskIdentityGroup, ...] = ()
    inventory = initial_inventory
    canonical_task_bundle_paths: dict[UUID, Path] = {}
    if content is not None:
        reviewed_task_identity_groups = load_layout6_task_identity_groups_bytes(
            content,
            source_label="embedded reviewed layout-6 attribution map",
            source_fingerprint=plan.source_fingerprint,
            task_identity_candidates=task_identity_candidates,
        )
        if reviewed_task_identity_groups:
            (
                identity_reallocations,
                uuid_alias_mappings,
                canonical_task_bundle_paths,
            ) = reviewed_task_identity_reallocations(
                initial_inventory,
                [decision.to_dict() for decision in reviewed_task_identity_groups],
            )
            inventory = scan_layout6_tasks(
                namespaces,
                context.project_uuid,
                {**reallocated_task_uuids, **identity_reallocations},
                uuid_alias_mappings,
                empty_receipt_path_fingerprints=empty_path_fingerprints,
            )
    inventory, unresolved_incomplete_identities = resolve_incomplete_task_identities(
        inventory,
        incomplete_task_candidates,
        reviewed_incomplete_task_identities,
    )
    stored_plan_data = plan.provider_data.get("migration_plan")
    stored_source = (
        stored_plan_data.get("source") if isinstance(stored_plan_data, dict) else None
    )
    if not isinstance(stored_source, dict):
        raise ApplyError(
            "Taskledger migration source evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    planned_incomplete_decisions = stored_source.get(
        "incomplete_task_identity_decisions", []
    )
    current_incomplete_decisions = [
        item.to_dict(include_bytes=True)
        for item in reviewed_incomplete_task_identities
        if item.decision is not None
    ]
    if planned_incomplete_decisions != current_incomplete_decisions:
        raise ApplyError(
            "Reviewed incomplete task identity evidence changed during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    if unresolved_incomplete_identities:
        raise ApplyError(
            "Incomplete Taskledger identities remain unresolved during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"identities": unresolved_incomplete_identities},
        )
    introductions = collect_introductions(namespaces)
    (
        task_blockers,
        _,
        _,
        canonical_task_bundle_selections,
    ) = reconcile_duplicate_identities(
        inventory, introductions.id_map, canonical_task_bundle_paths
    )
    completed_receipt_relationships, relation_blockers = (
        _plan_completed_receipt_relationship_backfills(
            inventory, completed_receipt_recovery.reallocated
        )
    )
    relationship_overrides = _completed_receipt_relationship_overrides(
        completed_receipt_relationships
    )
    _relationship_count, relationship_blockers = _task_relationship_blockers(
        inventory, introductions.id_map, relationship_overrides
    )
    releases = collect_releases(namespaces, inventory.resolver)
    event_history, history_blockers = _read_event_identity_history(
        context.config_path.parent
    )
    blockers = [
        *completed_receipt_recovery.blockers,
        *inventory.blockers,
        *introductions.blockers,
        *task_blockers,
        *relation_blockers,
        *relationship_blockers,
        *releases.blockers,
        *history_blockers,
    ]
    if blockers:
        raise ApplyError(
            "Taskledger layout-6 sources changed or became invalid during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"blockers": blockers},
        )
    stored_plan_data = plan.provider_data.get("migration_plan")
    stored_source = (
        stored_plan_data.get("source") if isinstance(stored_plan_data, dict) else None
    )
    recovery_rows = completed_receipt_recovery.plan_rows()
    for row, item in zip(
        recovery_rows, completed_receipt_recovery.reallocated, strict=True
    ):
        row["proposed_task_id"] = inventory.project_aliases[item.task_uuid]
    if (
        not isinstance(stored_source, dict)
        or stored_source.get("completed_receipt_reallocations") != recovery_rows
        or stored_source.get("completed_receipt_empty_paths")
        != completed_receipt_recovery.empty_path_plan_rows()
        or stored_source.get("completed_receipt_relationship_backfills")
        != completed_receipt_relationships
    ):
        raise ApplyError(
            "Taskledger completed-receipt recovery changed during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    if (
        stored_source.get("canonical_task_bundle_selections")
        != canonical_task_bundle_selections
    ):
        raise ApplyError(
            "Reviewed canonical task bundle selection changed during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={
                "planned": stored_source.get("canonical_task_bundle_selections"),
                "current": canonical_task_bundle_selections,
            },
        )
    aliases = inventory.project_aliases
    event_assessment = assess_events(
        namespaces, inventory.resolver, aliases, event_history
    )
    snapshot_assessment = assess_snapshots(
        namespaces, inventory.tasks, inventory.resolver, aliases
    )
    reviewed: ReviewedLayout6Attributions | None = None
    if content is not None:
        reviewed = load_layout6_attribution_map_bytes(
            content,
            source_label="embedded reviewed layout-6 attribution map",
            source_fingerprint=plan.source_fingerprint,
            unresolved_events=event_assessment.unresolved_events,
            unresolved_snapshots=snapshot_assessment.blockers,
            task_identity_candidates=task_identity_candidates,
            incomplete_task_candidates=incomplete_task_candidates,
            managed_mounts=tuple(context.mounts.values()),
        )
        if reviewed.task_identity_groups != reviewed_task_identity_groups:
            raise ApplyError(
                "Reviewed task identity decisions changed during staging.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        if reviewed.incomplete_task_identities != reviewed_incomplete_task_identities:
            raise ApplyError(
                "Reviewed incomplete task identity decisions changed during staging.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        event_assessment = assess_events(
            namespaces, inventory.resolver, aliases, event_history, reviewed
        )
        snapshot_assessment = assess_snapshots(
            namespaces,
            inventory.tasks,
            inventory.resolver,
            aliases,
            reviewed,
        )
    secondary_blockers = [*event_assessment.blockers, *snapshot_assessment.blockers]
    if secondary_blockers:
        raise ApplyError(
            "Taskledger secondary-state attribution changed during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"blockers": secondary_blockers},
        )
    repo_content, repo_blockers, _ = collect_repo_registry(namespaces)
    if repo_blockers:
        raise ApplyError(
            "Taskledger repository registry changed during staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"blockers": repo_blockers},
        )
    return (
        namespaces,
        canonical_task_bundle_paths,
        inventory,
        introductions,
        introductions.id_map,
        aliases,
        inventory.resolver,
        event_assessment,
        snapshot_assessment,
        repo_content,
    )


def _copy_mount_extras(
    context: TaskledgerContext,
    namespaces: tuple[Layout6Namespace, ...],
    stage_roots: dict[str, Path],
) -> None:
    data_excluded = {
        "storage.yaml",
        "state.toml",
        "ledgers",
        "checkouts",
        "tasks",
        "intros",
        "releases",
        "tombstones",
        "repos.json",
        "events",
        "agent-logs",
        "locks",
        "workspace-snapshots",
        "active-task.yaml",
        "actor.yaml",
        "harness.yaml",
    }
    runtime_excluded = {
        "checkouts",
        "locks",
        "workspace-snapshots",
        "active-task.yaml",
        "actor.yaml",
        "harness.yaml",
    }
    root_entries = (
        (context.mounts["data"], stage_roots["data"], data_excluded),
        (
            context.mounts["logs"],
            stage_roots["logs"],
            {"ledgers", "events", "agent-logs"},
        ),
        (context.mounts["runtime"], stage_roots["runtime"], runtime_excluded),
    )
    grouped: dict[Path, tuple[Path, Path, set[str]]] = {}
    for root, destination, excluded in root_entries:
        item = grouped.setdefault(root.resolve(), (root, destination, set()))
        item[2].update(excluded)
    for root, destination, excluded in grouped.values():
        if not root.exists():
            continue
        for entry in sorted(root.iterdir(), key=lambda item: item.name):
            if entry.name not in excluded:
                merge_tree(entry, destination / entry.name)

    namespace_roots: dict[Path, tuple[Path, Path, set[str]]] = {}
    for namespace in namespaces:
        if namespace.ref == ROOT_OVERLAY_REF:
            continue
        for source_root, destination, excluded in (
            (
                namespace.data_dir,
                stage_roots["data"],
                {
                    "indexes",
                    "tasks",
                    "intros",
                    "releases",
                    "tombstones",
                    "task-directory-migration-v5-to-v6.json",
                    "repos.json",
                    "active-task.yaml",
                },
            ),
            (namespace.logs_dir, stage_roots["logs"], {"events", "agent-logs"}),
            (namespace.runtime_dir, stage_roots["runtime"], runtime_excluded),
        ):
            item = namespace_roots.setdefault(
                source_root.resolve(), (source_root, destination, set())
            )
            item[2].update(excluded)
    for source_root, destination, excluded in namespace_roots.values():
        if not source_root.exists():
            continue
        for entry in sorted(source_root.iterdir(), key=lambda item: item.name):
            if entry.name not in excluded:
                merge_tree(entry, destination / entry.name)


def _write_task_bundle(
    task: Any,
    destination: Path,
    aliases: dict[UUID, str],
    resolver: Layout6IdentityResolver,
    introduction_map: dict[tuple[str, str], str],
    blockers: list[dict[str, object]],
    relationship_rows: dict[tuple[str, str, str], dict[str, object]] | None = None,
) -> None:
    if task.recovered_task_record is not None:
        rewritten = rewrite_task_metadata(
            task.metadata,
            task=task,
            aliases=aliases,
            resolver=resolver,
            introduction_map=introduction_map,
            blockers=blockers,
            path=task.task_path,
            is_task_record=True,
        )
        atomic_write_text(
            destination / "task.md",
            render_front_matter_text(rewritten, task.body),
        )
    for path in sorted(task.path.rglob("*")):
        relative = path.relative_to(task.path)
        target = destination / relative
        if path.is_symlink():
            blockers.append({"code": "symlink_source", "path": str(path)})
            continue
        if path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
            continue
        if path.suffix.lower() == ".md":
            metadata, body = read_front_matter_document(path)
            row = (relationship_rows or {}).get(
                (task.namespace.ref, str(task.task_uuid), relative.as_posix())
            )
            if row is not None:
                values = row.get("values")
                if (
                    row.get("decision") not in {"backfill", "stable"}
                    or not isinstance(row.get("source_sha256"), str)
                    or not isinstance(values, dict)
                ):
                    raise ApplyError(
                        "Reviewed completed-receipt relationship evidence is invalid.",
                        code="LEDGERMIGRATE_INVALID_PLAN",
                    )
                if (
                    hashlib.sha256(path.read_bytes()).hexdigest()
                    != row["source_sha256"]
                ):
                    raise ApplyError(
                        f"Taskledger relationship source changed during staging: "
                        f"{path}.",
                        code="LEDGERMIGRATE_STALE_PLAN",
                    )
                metadata = {**metadata, **values}
            rewritten = rewrite_task_metadata(
                metadata,
                task=task,
                aliases=aliases,
                resolver=resolver,
                introduction_map=introduction_map,
                blockers=blockers,
                path=path,
                is_task_record=relative.as_posix() == "task.md",
            )
            target.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(target, render_front_matter_text(rewritten, body))
        else:
            merge_tree(path, target)


def _trees_equal(left: Path, right: Path) -> bool:
    def files(root: Path) -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        for path in sorted(root.rglob("*")):
            if path.is_symlink():
                raise ApplyError(
                    f"Staged task bundle contains a symlink: {path}.",
                    code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
                )
            if path.is_file():
                result[path.relative_to(root).as_posix()] = path.read_bytes()
        return result

    return files(left) == files(right)


def _write_introductions(
    assessment: Layout6IntroductionAssessment, stage: Path
) -> None:
    written: set[str] = set()
    for source in assessment.records:
        target_id = assessment.id_map[(source.namespace.ref, str(source.record["id"]))]
        target_slug = assessment.slug_map[
            (source.namespace.ref, str(source.record["id"]))
        ]
        if target_id in written:
            continue
        written.add(target_id)
        metadata, body = read_front_matter_document(source.path)
        metadata = dict(metadata)
        metadata["id"] = target_id
        metadata["slug"] = target_slug
        target = stage / "intros" / f"{target_id}.md"
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_text(target, render_front_matter_text(metadata, body))


def _release_filename(version: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._+-]*", version):
        raise PlanError(f"Unsupported Taskledger release version: {version}")
    return f"{version}.md"


def _write_releases(
    namespaces: tuple[Layout6Namespace, ...],
    stage: Path,
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
) -> None:
    written: set[str] = set()
    for namespace in namespaces:
        if not namespace.releases_dir.exists():
            continue
        for path in sorted(namespace.releases_dir.glob("*.md")):
            if path.is_symlink():
                raise ApplyError(
                    f"Taskledger release source is a symlink: {path}.",
                    code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
                )
            metadata, body = read_front_matter_document(path)
            version = metadata.get("version")
            task_id = metadata.get("boundary_task_id")
            task_uuid = metadata.get("boundary_task_uuid")
            if not isinstance(version, str) or not isinstance(task_id, str):
                raise ApplyError(
                    f"Taskledger release source is invalid: {path}.",
                    code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
                )
            resolution = resolver.resolve(
                namespace.ref,
                task_id,
                task_uuid if isinstance(task_uuid, str) else None,
            )
            if resolution.task_uuid is None or resolution.task_uuid not in aliases:
                raise ApplyError(
                    f"Taskledger release boundary changed during staging: {path}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
            if version in written:
                continue
            written.add(version)
            updated = dict(metadata)
            updated["boundary_task_id"] = aliases[resolution.task_uuid]
            updated["boundary_task_uuid"] = str(resolution.task_uuid)
            updated.setdefault("schema_version", 1)
            updated.setdefault("object_type", "release")
            updated.setdefault("file_version", "v2")
            target = stage / "releases" / _release_filename(version)
            target.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(target, render_front_matter_text(updated, body))


def _write_tombstones(
    inventory: Layout6PrimaryInventory, aliases: dict[UUID, str], stage: Path
) -> None:
    written: set[object] = set()
    for identity in inventory.identities:
        if (
            identity.state not in {"tombstone", "reserved"}
            or identity.task_uuid in written
        ):
            continue
        written.add(identity.task_uuid)
        source = identity.tombstone or {}
        reason = source.get(
            "reason", "Task identity reservation preserved during layout migration."
        )
        created_at = source.get("created_at", "2000-01-01T00:00:00+00:00")
        if not isinstance(reason, str) or not isinstance(created_at, str):
            raise ApplyError(
                f"Taskledger tombstone metadata is invalid: {identity.path}.",
                code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            )
        legacy_id = identity.legacy_task_id or str(aliases[identity.task_uuid])
        values: dict[str, object] = {
            "schema_version": 2,
            "object_type": "task_identity_tombstone",
            "task_uuid": str(identity.task_uuid),
            "legacy_task_id": aliases[identity.task_uuid],
            "source_legacy_task_id": legacy_id,
            "reason": reason,
            "created_at": created_at,
            "source_ledger_ref": identity.namespace.ref,
        }
        for key in ("quarantined_path", "transaction_id"):
            value = source.get(key)
            if isinstance(value, str):
                values[key] = value
        lines = [
            f"{key} = {json.dumps(value)}"
            if isinstance(value, str)
            else f"{key} = {value}"
            for key, value in values.items()
        ]
        target = stage / "tombstones" / f"{identity.task_uuid}.toml"
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_text(target, "\n".join((*lines, "")))


def _write_active_task(
    selected: object,
    aliases: dict[UUID, str],
    live_task_uuids: set[UUID],
    runtime_stage: Path,
) -> None:
    if not isinstance(selected, dict):
        return
    task_uuid_value = selected.get("task_uuid")
    if not isinstance(task_uuid_value, str):
        raise ApplyError(
            "Taskledger active-task decision has no UUID.",
            code="TASKLEDGER_INVALID_PLAN",
        )
    try:
        task_uuid = parse_uuid7(task_uuid_value)
    except ValueError as exc:
        raise ApplyError(
            "Taskledger active-task decision has an invalid UUID.",
            code="TASKLEDGER_INVALID_PLAN",
        ) from exc
    if task_uuid not in live_task_uuids or task_uuid not in aliases:
        raise ApplyError(
            "Taskledger active-task decision references an unknown task.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    source_path = selected.get("path")
    payload: dict[str, object] = {}
    if isinstance(source_path, str) and Path(source_path).is_file():
        loaded = yaml.safe_load(Path(source_path).read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ApplyError(
                "Taskledger active-task source changed during staging.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        payload = loaded
    payload.update(
        {
            "schema_version": 1,
            "object_type": "active_task",
            "file_version": "v2",
            "task_id": aliases[task_uuid],
            "task_uuid": str(task_uuid),
            "activated_at": payload.get("activated_at")
            if isinstance(payload.get("activated_at"), str)
            else _now(),
            "activated_by": payload.get("activated_by")
            if isinstance(payload.get("activated_by"), dict)
            else {
                "actor_type": "agent",
                "actor_name": "taskledger",
                "role": None,
                "tool": None,
                "session_id": None,
            },
        }
    )
    payload.setdefault("reason", None)
    payload.setdefault("previous_task_id", None)
    target = runtime_stage / "active-task.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(
        target, yaml.safe_dump(payload, sort_keys=False, allow_unicode=True)
    )


def _write_runtime_controls(
    source_summary: dict[str, Any], runtime_stage: Path
) -> None:
    choices = source_summary.get("runtime_control_choices", [])
    if not isinstance(choices, list):
        raise ApplyError(
            "Taskledger runtime control evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    for choice in choices:
        if not isinstance(choice, dict):
            raise ApplyError(
                "Taskledger runtime control evidence is invalid.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        name = choice.get("name")
        raw_path = choice.get("selected_path")
        if name not in {"actor.yaml", "harness.yaml"} or not isinstance(raw_path, str):
            raise ApplyError(
                "Taskledger runtime control choice is invalid.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        source = Path(raw_path)
        if source.is_symlink() or not source.is_file():
            raise ApplyError(
                f"Taskledger runtime control changed during staging: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        target = runtime_stage / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())


def _write_indexes(data: Path, runtime: Path, indexes: Path) -> None:
    generated_at = _now()
    task_entries: list[dict[str, object]] = []
    dependencies: list[dict[str, object]] = []
    sidecars: dict[str, dict[str, object]] = {}
    task_files = sorted((data / "tasks").glob("*/task.md"))
    for path in task_files:
        metadata, _body = read_front_matter_document(path)
        task_id = metadata.get("id")
        task_uuid = metadata.get("task_uuid")
        if not isinstance(task_id, str) or not isinstance(task_uuid, str):
            raise ApplyError(
                f"Staged task record is missing identity metadata: {path}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            )
        stat = path.stat()
        task_entries.append(
            {
                "id": task_id,
                "task_uuid": task_uuid,
                "slug": metadata.get("slug", ""),
                "title": metadata.get("title", ""),
                "status_stage": metadata.get(
                    "status_stage", metadata.get("status", "draft")
                ),
                "priority": metadata.get("priority"),
                "labels": metadata.get("labels", []),
                "owner": metadata.get("owner"),
                "created_at": metadata.get("created_at", ""),
                "updated_at": metadata.get("updated_at", ""),
                "description_summary": metadata.get("description_summary"),
                "latest_plan_version": metadata.get("latest_plan_version"),
                "accepted_plan_version": metadata.get("accepted_plan_version"),
                "latest_planning_run": metadata.get("latest_planning_run"),
                "latest_implementation_run": metadata.get("latest_implementation_run"),
                "latest_validation_run": metadata.get("latest_validation_run"),
                "archived_at": metadata.get("archived_at"),
                "closed_at": metadata.get("closed_at"),
                "path": path.relative_to(data).as_posix(),
                "size": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
            }
        )
        requirements = metadata.get("requirements")
        requirement_entries: list[dict[str, object]] = []
        if isinstance(requirements, list):
            for requirement in requirements:
                if isinstance(requirement, str):
                    requirement_entries.append(
                        {"task_uuid": None, "task_id": requirement}
                    )
                elif isinstance(requirement, dict):
                    ref = requirement.get(
                        "required_task_id", requirement.get("task_id")
                    )
                    uuid = requirement.get(
                        "required_task_uuid", requirement.get("task_uuid")
                    )
                    requirement_entries.append(
                        {
                            "task_uuid": uuid if isinstance(uuid, str) else None,
                            "task_id": ref if isinstance(ref, str) else None,
                        }
                    )
        dependencies.append(
            {
                "task_uuid": task_uuid,
                "task_id": task_id,
                "requirements": requirement_entries,
            }
        )
        todos = metadata.get("todos")
        todo_items = (
            [item for item in todos if isinstance(item, dict)]
            if isinstance(todos, list)
            else []
        )
        done_count = sum(item.get("done") is True for item in todo_items)
        first_open = next(
            (item.get("id") for item in todo_items if item.get("done") is not True),
            None,
        )
        key = task_uuid or task_id
        sidecars[key] = {
            "task_id": task_id,
            "task_uuid": task_uuid,
            "todos": {
                "total": len(todo_items),
                "done": done_count,
                "open": len(todo_items) - done_count,
                "first_open_id": first_open,
            },
            "questions": {"open": 0, "required_open": 0},
            "handoffs": {"open": 0},
            "reviews": {
                "latest_implementation_run": metadata.get("latest_implementation_run"),
                "has_review_for_latest_implementation_run": False,
            },
            "runs": {
                "running": [],
                "latest_implementation_status": None,
                "latest_validation_status": None,
            },
            "locks": {
                "has_lock": False,
                "stage": None,
                "run_id": None,
                "expires_at": None,
            },
        }
    indexes.mkdir(parents=True, exist_ok=True)
    write_json(
        indexes / "tasks.json",
        {
            "schema_version": 2,
            "object_type": "task_index",
            "generated_at": generated_at,
            "entries": sorted(task_entries, key=lambda item: str(item["id"])),
        },
    )
    write_json(
        indexes / "task_sidecars.json",
        {
            "schema_version": 2,
            "object_type": "task_sidecar_index",
            "generated_at": generated_at,
            "entries": sidecars,
        },
    )
    introductions = []
    for path in sorted((data / "intros").glob("*.md")):
        metadata, _body = read_front_matter_document(path)
        introductions.append(
            {key: metadata.get(key) for key in ("id", "slug", "title")}
        )
    write_json(indexes / "introductions.json", introductions)
    write_json(indexes / "dependencies.json", dependencies)
    write_json(indexes / "active_locks.json", [])
    (runtime / "locks").mkdir(parents=True, exist_ok=True)


def _stage_digest(stage: Path, marker: Path) -> str:
    files: list[dict[str, str]] = []
    for path in sorted(stage.rglob("*")):
        if path == marker:
            continue
        if path.is_symlink():
            raise ApplyError(
                f"Layout-7 stage contains a symlink: {path}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            )
        if path.is_file():
            files.append(
                {
                    "path": path.relative_to(stage).as_posix(),
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }
            )
    return hashlib.sha256(
        json.dumps(files, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _verify_stage(stage: Path, expected_uuids: set[str]) -> None:
    task_files = sorted((stage / "data" / "tasks").glob("*/task.md"))
    actual_uuids = {path.parent.name for path in task_files}
    if actual_uuids != expected_uuids:
        raise ApplyError(
            "Staged task UUID inventory does not match the reviewed plan.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            details={
                "expected": sorted(expected_uuids),
                "actual": sorted(actual_uuids),
            },
        )
    aliases: set[str] = set()
    for path in task_files:
        try:
            task_uuid = parse_uuid7(path.parent.name)
            metadata, _body = read_front_matter_document(path)
        except (OSError, ValueError, TypeError) as exc:
            raise ApplyError(
                f"Staged task record is invalid: {path}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            ) from exc
        task_id = metadata.get("id")
        if (
            metadata.get("object_type") != "task"
            or metadata.get("task_uuid") != str(task_uuid)
            or not isinstance(task_id, str)
            or task_id in aliases
        ):
            raise ApplyError(
                f"Staged task identity is invalid or duplicated: {path}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            )
        aliases.add(task_id)
    required_indexes = (
        "tasks.json",
        "task_sidecars.json",
        "active_locks.json",
        "dependencies.json",
        "introductions.json",
    )
    if any(not (stage / "indexes" / name).is_file() for name in required_indexes):
        raise ApplyError(
            "Staged layout-7 indexes are incomplete.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )


def _managed_replacements(plan_data: dict[str, Any]) -> dict[Path, str]:
    target = plan_data.get("target")
    replacements = (
        target.get("managed_replacements") if isinstance(target, dict) else None
    )
    if not isinstance(replacements, list):
        raise ApplyError(
            "Taskledger migration plan has no managed replacement evidence.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    result: dict[Path, str] = {}
    for item in replacements:
        if not isinstance(item, dict):
            continue
        raw_path = item.get("managed_path")
        digest = item.get("source_sha256")
        if isinstance(raw_path, str) and isinstance(digest, str):
            result[Path(raw_path)] = digest
    return result


def _assert_managed_targets_unchanged(plan_data: dict[str, Any]) -> None:
    for path, digest in _managed_replacements(plan_data).items():
        if path.is_symlink() or not path.exists() or path_digest(path) != digest:
            raise ApplyError(
                f"Managed Taskledger target changed after planning: {path}.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"path": str(path), "expected_sha256": digest},
            )


def _publish_stage(
    stage: Path,
    root: Path,
    managed_replacements: dict[Path, str],
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    for source in sorted(stage.iterdir(), key=lambda item: item.name):
        destination = root / source.name
        expected_digest = managed_replacements.get(destination)
        if destination.is_symlink():
            raise ApplyError(
                f"Taskledger target is a symlink: {destination}.",
                code="TASKLEDGER_LAYOUT7_TARGET_CONFLICT",
            )
        if destination.exists():
            current_digest = path_digest(destination)
            if expected_digest is None:
                if current_digest == path_digest(source):
                    continue
                raise ApplyError(
                    f"Unmanaged Taskledger target would be overwritten: {destination}.",
                    code="TASKLEDGER_LAYOUT7_TARGET_CONFLICT",
                )
            if current_digest != expected_digest:
                raise ApplyError(
                    f"Managed Taskledger target changed after planning: {destination}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
            if current_digest == path_digest(source):
                continue
            if destination.is_dir():
                shutil.rmtree(destination)
            else:
                destination.unlink()
        elif expected_digest is not None:
            raise ApplyError(
                f"Managed Taskledger target disappeared after planning: {destination}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        copy_tree_checked(source, destination)


def _remove_layout6_residue(context: TaskledgerContext) -> None:
    for root, name in (
        (context.mounts["data"], "ledgers"),
        (context.mounts["data"], "state.toml"),
        (context.mounts["logs"], "ledgers"),
        (context.mounts["runtime"], "checkouts"),
        (context.mounts["indexes"], "ledgers"),
    ):
        path = root / name
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        elif path.exists() or path.is_symlink():
            path.unlink()


def _verify_layout7_metadata_and_residue(context: TaskledgerContext) -> list[str]:
    errors: list[str] = []
    metadata = context.storage_metadata
    if context.layout_version != 7 or not isinstance(metadata, dict):
        return ["storage.yaml does not declare layout 7"]
    if metadata.get("storage_layout_version") != 7:
        errors.append("storage layout version is not 7")
    if metadata.get("record_schema_version") != 1:
        errors.append("record schema version is not 1")
    for root, name in (
        (context.mounts["data"], "ledgers"),
        (context.mounts["data"], "state.toml"),
        (context.mounts["logs"], "ledgers"),
        (context.mounts["runtime"], "checkouts"),
        (context.mounts["indexes"], "ledgers"),
    ):
        path = root / name
        if path.exists() or path.is_symlink():
            errors.append(f"layout-6 residue remains: {path}")
    return errors


def _verify_layout7_directories(context: TaskledgerContext) -> list[str]:
    errors: list[str] = []
    for role, name in (
        ("data", "tasks"),
        ("data", "intros"),
        ("data", "releases"),
        ("data", "tombstones"),
        ("logs", "events"),
        ("logs", "agent-logs"),
        ("runtime", "locks"),
        ("runtime", "workspace-snapshots"),
    ):
        path = context.mounts[role] / name
        if path.is_symlink() or not path.is_dir():
            errors.append(f"managed directory is missing or unsafe: {path}")
    if context.mounts["indexes"].is_symlink() or not context.mounts["indexes"].is_dir():
        errors.append(
            f"indexes directory is missing or unsafe: {context.mounts['indexes']}"
        )
    if context.storage_path.is_symlink():
        errors.append(f"storage metadata is a symlink: {context.storage_path}")
    for role, name in (
        ("data", "repos.json"),
        ("data", "migrations"),
        ("runtime", "active-task.yaml"),
        ("runtime", "actor.yaml"),
        ("runtime", "harness.yaml"),
    ):
        path = context.mounts[role] / name
        if path.is_symlink():
            errors.append(f"managed target is a symlink: {path}")
    return errors


def _verify_layout7_tasks(context: TaskledgerContext) -> tuple[list[str], Path]:
    errors: list[str] = []
    tasks_dir = context.mounts["data"] / "tasks"
    if tasks_dir.is_symlink() or not tasks_dir.is_dir():
        return [
            f"Taskledger tasks directory is missing or unsafe: {tasks_dir}"
        ], tasks_dir
    aliases: set[str] = set()
    for task_dir in sorted(tasks_dir.iterdir()):
        if task_dir.is_symlink() or not task_dir.is_dir():
            errors.append(f"invalid task directory: {task_dir}")
            continue
        try:
            task_uuid = parse_uuid7(task_dir.name)
            task_path = task_dir / "task.md"
            if task_path.is_symlink():
                errors.append(f"task record is a symlink: {task_path}")
                continue
            task, _body = read_front_matter_document(task_path)
        except (OSError, ValueError, TypeError) as exc:
            errors.append(f"unreadable task record {task_dir}: {exc}")
            continue
        task_id = task.get("id")
        if (
            task.get("object_type") != "task"
            or task.get("task_uuid") != str(task_uuid)
            or not isinstance(task_id, str)
            or task_id in aliases
        ):
            errors.append(f"invalid or duplicate task identity: {task_path}")
            continue
        aliases.add(task_id)
    return errors, tasks_dir


def _verify_layout7_indexes(context: TaskledgerContext, tasks_dir: Path) -> list[str]:
    errors: list[str] = []
    indexes = context.mounts["indexes"]
    if indexes.is_symlink() or not indexes.is_dir():
        return [f"indexes directory is missing or unsafe: {indexes}"]
    required: dict[str, tuple[type, int | None, str | None]] = {
        "tasks.json": (dict, 2, "task_index"),
        "task_sidecars.json": (dict, 2, "task_sidecar_index"),
        "active_locks.json": (list, None, None),
        "dependencies.json": (list, None, None),
        "introductions.json": (list, None, None),
    }
    task_index: dict[str, Any] | None = None
    for name, (root_type, schema, object_type) in required.items():
        path = indexes / name
        if path.is_symlink():
            errors.append(f"index is a symlink: {path}")
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"index is invalid: {path}: {exc}")
            continue
        if not isinstance(value, root_type):
            errors.append(f"index has an invalid root type: {path}")
            continue
        if schema is not None and (
            not isinstance(value, dict)
            or value.get("schema_version") != schema
            or value.get("object_type") != object_type
        ):
            errors.append(f"index has an invalid schema: {path}")
        if name == "tasks.json" and isinstance(value, dict):
            task_index = value
    if task_index is not None:
        entries = task_index.get("entries")
        if not isinstance(entries, list):
            errors.append("task index entries are invalid")
        else:
            for entry in entries:
                if not isinstance(entry, dict) or not isinstance(
                    entry.get("path"), str
                ):
                    errors.append("task index contains an invalid entry")
                    continue
                task_path = (context.mounts["data"] / entry["path"]).resolve()
                if (
                    not task_path.is_relative_to(tasks_dir.resolve())
                    or not task_path.is_file()
                ):
                    errors.append(f"task index path is invalid: {task_path}")
                    continue
                stat = task_path.stat()
                if (
                    entry.get("size") != stat.st_size
                    or entry.get("mtime_ns") != stat.st_mtime_ns
                ):
                    errors.append(f"task index entry is stale: {task_path}")
    dirty_names = {
        "tasks.json": "task_index",
        "task_sidecars.json": "sidecar_index",
        "active_locks.json": "active_locks",
        "dependencies.json": "dependencies",
        "introductions.json": "introductions",
    }
    for filename, dirty_name in dirty_names.items():
        if (indexes / f".{dirty_name}.dirty").exists():
            errors.append(f"derived index is marked dirty: {filename}")
    return errors


def _verify_layout7_events(context: TaskledgerContext) -> list[str]:
    errors: list[str] = []
    event_root = context.mounts["logs"] / "events"
    if event_root.is_symlink() or not event_root.is_dir():
        return errors
    for event_file in sorted(event_root.glob("*.ndjson")):
        if event_file.is_symlink():
            errors.append(f"event log is a symlink: {event_file}")
            continue
        try:
            lines = event_file.read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            errors.append(f"event log is unreadable: {event_file}: {exc}")
            continue
        for line_number, line in enumerate(lines, 1):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                errors.append(f"invalid event {event_file}:{line_number}: {exc}")
                continue
            if not isinstance(payload, dict):
                errors.append(f"invalid event {event_file}:{line_number}")
            elif payload.get("task_id") == "*" and payload.get("task_uuid") is not None:
                errors.append(
                    f"global event carries task UUID: {event_file}:{line_number}"
                )
    return errors


def _rebuild_committed_indexes(context: TaskledgerContext) -> None:
    indexes = context.mounts["indexes"]
    _write_indexes(context.mounts["data"], context.mounts["runtime"], indexes)
    for name in (
        "task_index",
        "sidecar_index",
        "active_locks",
        "dependencies",
        "introductions",
    ):
        marker = indexes / f".{name}.dirty"
        if marker.is_symlink():
            raise ApplyError(
                f"Taskledger derived-index marker is a symlink: {marker}.",
                code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            )
        if marker.exists():
            marker.unlink()


def _verify_layout7_storage_bindings(context: TaskledgerContext) -> list[str]:
    layout = context.ledger_layout
    if layout is None:
        return []

    report = validate_ledger_layout_storage(layout)
    errors: list[str] = []
    for result in report.results:
        if result.valid:
            continue
        mounts = [
            name for name, mount in layout.mounts.items() if mount.path == result.path
        ]
        owner = f"mount {', '.join(mounts)}" if mounts else "tool configuration"
        reason = result.reason or "invalid storage binding"
        errors.append(
            f"Ledgercore storage binding invalid for {owner} at {result.path}: {reason}"
        )
    return errors


def _verify_layout7_active_task(context: TaskledgerContext) -> list[str]:
    path = context.mounts["runtime"] / "active-task.yaml"
    if path.is_symlink():
        return [f"active-task pointer is a symlink: {path}"]
    if not path.exists():
        return []
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise TypeError("active-task pointer must be a mapping")
        if (
            payload.get("schema_version") != 1
            or payload.get("object_type") != "active_task"
            or payload.get("file_version") != "v2"
        ):
            raise ValueError("active-task pointer has an invalid schema")
        task_id = payload.get("task_id")
        task_uuid_value = payload.get("task_uuid")
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("active-task pointer task_id is invalid")
        task_number = re.fullmatch(r"task-(\d{4,})", task_id)
        if (
            task_number is None
            or int(task_number.group(1)) == 0
            or task_id != f"task-{int(task_number.group(1)):04d}"
        ):
            raise ValueError("active-task pointer task_id is not canonical")
        if not isinstance(task_uuid_value, str):
            raise TypeError("active-task pointer task_uuid is invalid")
        task_uuid = parse_uuid7(task_uuid_value)
        if str(task_uuid) != task_uuid_value:
            raise ValueError("active-task pointer task_uuid is not canonical")
        task_path = context.mounts["data"] / "tasks" / str(task_uuid) / "task.md"
        if task_path.is_symlink() or not task_path.is_file():
            raise ValueError(
                "active-task pointer does not reference a live task record"
            )
        metadata, _body = read_front_matter_document(task_path)
        if (
            metadata.get("object_type") != "task"
            or metadata.get("id") != task_id
            or metadata.get("task_uuid") != str(task_uuid)
        ):
            raise ValueError(
                "active-task pointer identity does not match its live task"
            )
    except (OSError, ValueError, TypeError, yaml.YAMLError) as exc:
        return [f"invalid active-task pointer {path}: {exc}"]
    return []


def _verify_layout7(
    context: TaskledgerContext, expected_plan_id: str | None = None
) -> list[str]:
    errors = _verify_layout7_metadata_and_residue(context)
    errors.extend(_verify_layout7_storage_bindings(context))
    errors.extend(_verify_layout7_directories(context))
    task_errors, tasks_dir = _verify_layout7_tasks(context)
    errors.extend(task_errors)
    errors.extend(_verify_layout7_active_task(context))
    errors.extend(_verify_layout7_indexes(context, tasks_dir))
    errors.extend(_verify_layout7_events(context))
    if expected_plan_id is not None:
        receipt = (
            context.mounts["data"] / _LAYOUT7_RECEIPT_DIR / f"{expected_plan_id}.json"
        )
        if receipt.is_symlink() or not receipt.is_file():
            errors.append(f"provider migration receipt is missing: {receipt}")
    stage_parent = context.mounts["data"].parent
    expected_stage = (
        stage_parent / f"{_STAGE_PREFIX}{expected_plan_id[:12]}"
        if expected_plan_id is not None
        else None
    )
    for stage in stage_parent.glob(f"{_STAGE_PREFIX}*"):
        if stage != expected_stage:
            errors.append(f"unexpected layout migration stage remains: {stage}")
    return errors


def _revalidate(context: TaskledgerContext, plan: MigrationPlan, step: Any) -> None:
    from ..provider import TaskledgerProvider

    provider = TaskledgerProvider()
    detection = provider.detect(context.project_root)
    result = provider.revalidate_step_plan(
        project_root=context.project_root,
        detection=detection,
        route=(step,),
        provider_data=plan.provider_data,
    )
    if (
        result.source_fingerprint != plan.source_fingerprint
        or result.provider_data != plan.provider_data
    ):
        raise ApplyError(
            "Taskledger sources changed during staging; regenerate the plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"planned_id": plan.plan_id},
        )


def _layout7_storage_binding_evidence(
    plan_data: dict[str, Any],
) -> list[dict[str, Any]]:
    target = plan_data.get("target")
    bindings = target.get("storage_bindings") if isinstance(target, dict) else None
    if not isinstance(bindings, list) or not all(
        isinstance(item, dict) for item in bindings
    ):
        raise ApplyError(
            "Taskledger storage-binding plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    return bindings


def _stage_layout7_storage_bindings(
    context: TaskledgerContext,
    stage_roots: dict[str, Path],
    bindings: list[dict[str, Any]],
) -> None:
    layout = context.ledger_layout
    if layout is None:
        if bindings:
            raise ApplyError(
                "Storage-binding plan evidence has no resolved Ledgercore layout.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        return

    by_mount = {item.get("mount"): item for item in bindings}
    if len(by_mount) != len(bindings) or set(by_mount) != set(layout.mounts):
        raise ApplyError(
            "Storage-binding plan evidence does not match the resolved mounts.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    for name, mount in layout.mounts.items():
        if name not in stage_roots or context.mounts.get(name) != mount.path:
            raise ApplyError(
                f"Resolved Ledgercore mount does not match Taskledger mount {name!r}.",
                code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
            )
        evidence = by_mount[name]
        marker = mount.path / ".ledger-project.toml"
        staged_marker = stage_roots[name] / ".ledger-project.toml"
        expected = StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid=layout.project_uuid,
            project_name=None,
            tool=layout.ledger_name,
            mount=name,
            storage=cast(BindingStorage, mount.storage),
        )
        marker_existed = marker.exists() or marker.is_symlink()
        if (
            evidence.get("root") != str(mount.path)
            or evidence.get("marker_path") != str(marker)
            or evidence.get("storage") != mount.storage
            or evidence.get("expected_binding") != storage_binding_to_mapping(expected)
            or evidence.get("marker_existed") is not marker_existed
        ):
            raise ApplyError(
                f"Storage-binding evidence changed for mount {name!r}.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"mount": name, "path": str(marker)},
            )
        action = evidence.get("action")
        if marker_existed:
            if marker.is_symlink() or not marker.is_file():
                raise ApplyError(
                    f"Existing Ledgercore binding is unsafe for mount {name!r}.",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                    details={"mount": name, "path": str(marker)},
                )
            validation = validate_storage_binding(mount)
            if not validation.valid:
                raise ApplyError(
                    f"Existing Ledgercore binding conflicts with mount {name!r}: "
                    f"{validation.reason}",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                    details={"mount": name, "path": str(marker)},
                )
            try:
                marker_sha256 = hashlib.sha256(marker.read_bytes()).hexdigest()
                marker_mode = stat.S_IMODE(marker.stat().st_mode)
            except OSError as exc:
                raise ApplyError(
                    f"Unable to read Ledgercore binding for mount {name!r}: {exc}",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                    details={"mount": name, "path": str(marker)},
                ) from exc
            if (
                action != "preserve"
                or evidence.get("marker_sha256") != marker_sha256
                or evidence.get("marker_mode") != marker_mode
            ):
                raise ApplyError(
                    f"Storage-binding evidence changed for mount {name!r}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                    details={"mount": name, "path": str(marker)},
                )
            shutil.copy2(marker, staged_marker)
            continue
        if (
            action != "initialize"
            or evidence.get("marker_sha256") is not None
            or evidence.get("marker_mode") is not None
        ):
            raise ApplyError(
                f"Storage-binding evidence changed for mount {name!r}.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"mount": name, "path": str(marker)},
            )
        staged_mount = replace(
            mount, path=stage_roots[name], binding_path=staged_marker
        )
        try:
            initialize_storage_binding(staged_mount, require_empty=False)
        except StorageBindingError as exc:
            raise ApplyError(
                f"Unable to stage Ledgercore binding for mount {name!r}: {exc}",
                code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                details={"mount": name, "path": str(marker)},
            ) from exc


def _populate_layout7_stage(
    context: TaskledgerContext,
    plan: MigrationPlan,
    source_summary: dict[str, Any],
    stage_base: Path,
    expected_uuids: set[str],
    selected_active: Any,
) -> None:
    stage_roots = {
        name: stage_base / name for name in ("data", "logs", "runtime", "indexes")
    }
    for path in stage_roots.values():
        path.mkdir()
    (
        namespaces,
        canonical_task_bundle_paths,
        inventory,
        introductions,
        introduction_map,
        aliases,
        resolver,
        event_assessment,
        snapshot_assessment,
        repo_content,
    ) = _migration_sources(context, plan)
    raw_relationship_rows = source_summary.get(
        "completed_receipt_relationship_backfills", []
    )
    if not isinstance(raw_relationship_rows, list) or not all(
        isinstance(row, dict) for row in raw_relationship_rows
    ):
        raise ApplyError(
            "Reviewed completed-receipt relationship rows are invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    relationship_rows: dict[tuple[str, str, str], dict[str, object]] = {}
    for row in raw_relationship_rows:
        source_ref = row.get("source_ledger_ref")
        task_uuid = row.get("source_task_uuid")
        relative_path = row.get("relative_path")
        if not all(
            isinstance(value, str) for value in (source_ref, task_uuid, relative_path)
        ):
            raise ApplyError(
                "Reviewed completed-receipt relationship identity is invalid.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        key = (source_ref, task_uuid, relative_path)
        if key in relationship_rows:
            raise ApplyError(
                "Reviewed completed-receipt relationship path is duplicated.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        relationship_rows[key] = row
    actual_uuids = {str(task.task_uuid) for task in inventory.tasks}
    if actual_uuids != expected_uuids:
        raise ApplyError(
            "Taskledger task inventory changed while staging.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    _copy_mount_extras(context, namespaces, stage_roots)
    for role, name in (
        ("data", "tasks"),
        ("data", "intros"),
        ("data", "releases"),
        ("data", "tombstones"),
        ("logs", "events"),
        ("logs", "agent-logs"),
        ("runtime", "locks"),
        ("runtime", "workspace-snapshots"),
    ):
        (stage_roots[role] / name).mkdir(parents=True, exist_ok=True)
    blockers: list[dict[str, object]] = []
    seen_live: set[UUID] = set()
    for task in inventory.tasks:
        selected_source_path = canonical_task_bundle_paths.get(task.task_uuid)
        if selected_source_path is not None and task.path != selected_source_path:
            continue
        target = stage_roots["data"] / "tasks" / str(task.task_uuid)
        if task.task_uuid in seen_live:
            duplicate = (
                stage_base / "duplicate" / task.namespace.ref / str(task.task_uuid)
            )
            duplicate.parent.mkdir(parents=True, exist_ok=True)
            _write_task_bundle(
                task,
                duplicate,
                aliases,
                resolver,
                introduction_map,
                blockers,
                relationship_rows,
            )
            if not _trees_equal(target, duplicate):
                raise ApplyError(
                    f"Divergent task copies for UUID {task.task_uuid}.",
                    code="TASKLEDGER_LAYOUT7_IDENTITY_CONFLICT",
                )
            shutil.rmtree(duplicate.parent.parent, ignore_errors=True)
            continue
        seen_live.add(task.task_uuid)
        target.mkdir(parents=True, exist_ok=True)
        _write_task_bundle(
            task,
            target,
            aliases,
            resolver,
            introduction_map,
            blockers,
            relationship_rows,
        )
    _write_introductions(introductions, stage_roots["data"])
    _write_releases(namespaces, stage_roots["data"], resolver, aliases)
    _write_tombstones(inventory, aliases, stage_roots["data"])
    _write_events(event_assessment, stage_roots["logs"])
    _write_snapshots(snapshot_assessment, stage_roots["runtime"])
    _merge_agent_logs(namespaces, stage_roots["logs"])
    _write_active_task(
        selected_active,
        aliases,
        {task.task_uuid for task in inventory.tasks},
        stage_roots["runtime"],
    )
    _write_runtime_controls(source_summary, stage_roots["runtime"])
    if repo_content is not None:
        (stage_roots["data"] / "repos.json").write_bytes(repo_content)
    if blockers:
        raise ApplyError(
            "Taskledger task relationships could not be rewritten.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            details={"blockers": blockers},
        )
    _write_indexes(stage_roots["data"], stage_roots["runtime"], stage_roots["indexes"])
    migration_plan = plan.provider_data.get("migration_plan")
    if not isinstance(migration_plan, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    binding_evidence = _layout7_storage_binding_evidence(migration_plan)
    _stage_layout7_storage_bindings(context, stage_roots, binding_evidence)
    _verify_stage(stage_base, expected_uuids)
    groups = _mount_groups(context)
    compose_physical_mount_stages(groups, stage_base)


def _assert_stage_marker(
    stage: Path,
    plan_id: str,
    storage_bindings: list[dict[str, Any]] | None = None,
) -> None:
    marker = stage / "stage-complete.json"
    if stage.is_symlink() or marker.is_symlink() or not marker.is_file():
        raise ApplyError(
            f"Taskledger migration stage is missing or unsafe: {stage}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    try:
        saved = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Taskledger migration stage marker is invalid: {marker}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        ) from exc
    if (
        not isinstance(saved, dict)
        or saved.get("plan_id") != plan_id
        or saved.get("stage_digest") != _stage_digest(stage, marker)
        or (
            storage_bindings is not None
            and saved.get("storage_bindings") != storage_bindings
        )
    ):
        raise ApplyError(
            f"Taskledger migration stage does not match the plan: {stage}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )


def _prepare_layout7_stage(
    context: TaskledgerContext,
    plan: MigrationPlan,
    source_summary: dict[str, Any],
) -> tuple[Path, set[str], Any]:
    stage_base = context.mounts["data"].parent / f"{_STAGE_PREFIX}{plan.plan_id[:12]}"
    if stage_base.is_symlink():
        raise ApplyError(
            f"Taskledger migration stage is a symlink: {stage_base}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    stage_marker = stage_base / "stage-complete.json"
    selected_active = source_summary.get("active_task_target")
    raw_uuids = source_summary.get("live_task_uuids")
    if not isinstance(raw_uuids, list) or not all(
        isinstance(item, str) for item in raw_uuids
    ):
        raise ApplyError(
            "Taskledger plan lacks the live task UUID inventory.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    expected_uuids = set(raw_uuids)
    migration_plan = plan.provider_data.get("migration_plan")
    if not isinstance(migration_plan, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    binding_evidence = _layout7_storage_binding_evidence(migration_plan)
    if stage_marker.is_file() and not stage_marker.is_symlink():
        _assert_stage_marker(stage_base, plan.plan_id, binding_evidence)
        _verify_stage(stage_base, expected_uuids)
        return stage_base, expected_uuids, selected_active
    if stage_base.exists():
        raise ApplyError(
            f"Unverified Taskledger stage already exists: {stage_base}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    stage_base.mkdir(parents=True)
    try:
        _populate_layout7_stage(
            context, plan, source_summary, stage_base, expected_uuids, selected_active
        )
        atomic_write_text(
            stage_marker,
            _json_text(
                {
                    "plan_id": plan.plan_id,
                    "storage_bindings": binding_evidence,
                    "stage_digest": _stage_digest(stage_base, stage_marker),
                }
            ),
        )
    except Exception:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise
    return stage_base, expected_uuids, selected_active


def _active_task_recovery_journal(
    context: TaskledgerContext,
    source: dict[str, Any],
    stage_base: Path,
    physical_backups: list[dict[str, Any]],
    backup_digests: dict[str, str | None],
) -> dict[str, Any]:
    pointer_sources = source.get("active_task_pointer_fingerprints", [])
    decisions = source.get("reviewed_active_pointer_resolution", [])
    target = source.get("active_task_target")
    if (
        not isinstance(pointer_sources, list)
        or not all(isinstance(item, dict) for item in pointer_sources)
        or not isinstance(decisions, list)
        or not all(isinstance(item, dict) for item in decisions)
    ):
        raise ApplyError(
            "Taskledger active-task recovery evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    runtime_backup = next(
        (
            item
            for item in physical_backups
            if "runtime" in item.get("logical_roles", [])
        ),
        None,
    )
    if not isinstance(runtime_backup, dict):
        raise ApplyError(
            "Taskledger runtime backup is missing from active-task evidence.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    root = runtime_backup.get("root")
    backup_path = runtime_backup.get("backup")
    if not isinstance(root, str) or not isinstance(backup_path, str):
        raise ApplyError(
            "Taskledger runtime backup evidence is invalid.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    source_evidence: list[dict[str, Any]] = []
    for pointer in pointer_sources:
        path_value = pointer.get("path")
        expected_sha256 = pointer.get("sha256")
        if not isinstance(path_value, str) or not isinstance(expected_sha256, str):
            raise ApplyError(
                "Taskledger active-task pointer evidence is invalid.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        pointer_path = Path(path_value)
        if pointer_path.is_symlink() or not pointer_path.is_file():
            raise ApplyError(
                f"Taskledger active-task source changed during staging: "
                f"{pointer_path}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        pointer_bytes = pointer_path.read_bytes()
        pointer_sha256 = hashlib.sha256(pointer_bytes).hexdigest()
        if pointer_sha256 != expected_sha256:
            raise ApplyError(
                f"Taskledger active-task source changed during staging: "
                f"{pointer_path}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        source_evidence.append(
            {
                **pointer,
                "before_contents_base64": base64.b64encode(pointer_bytes).decode(
                    "ascii"
                ),
            }
        )
    staged_pointer = stage_base / "runtime" / "active-task.yaml"
    if staged_pointer.is_symlink():
        raise ApplyError(
            "Taskledger staged active-task pointer is a symlink.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    staged_pointer_bytes = (
        staged_pointer.read_bytes() if staged_pointer.is_file() else None
    )
    staged_sha256 = (
        hashlib.sha256(staged_pointer_bytes).hexdigest()
        if staged_pointer_bytes is not None
        else None
    )
    after_contents_base64 = (
        base64.b64encode(staged_pointer_bytes).decode("ascii")
        if staged_pointer_bytes is not None
        else None
    )
    target_uuid = target.get("task_uuid") if isinstance(target, dict) else None
    if target_uuid is not None and not isinstance(target_uuid, str):
        raise ApplyError(
            "Taskledger active-task target UUID is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    return {
        "schema_version": 1,
        "source_pointers": source_evidence,
        "reviewed_decisions": decisions,
        "target": {
            "path": str(context.mounts["runtime"] / "active-task.yaml"),
            "staged_path": str(staged_pointer),
            "sha256": staged_sha256,
            "contents_base64": after_contents_base64,
            "task_uuid": target_uuid,
        },
        "runtime_backup": {
            "root": root,
            "path": backup_path,
            "sha256": backup_digests.get(root),
        },
    }


def _publish_layout7_roots(
    context: TaskledgerContext,
    plan: MigrationPlan,
    step: Any,
    plan_data: dict[str, Any],
    stage_base: Path,
) -> tuple[dict[str, str], list[dict[str, Any]], list[str], dict[Path, str], list[str]]:
    binding_evidence = _layout7_storage_binding_evidence(plan_data)
    try:
        _assert_stage_marker(stage_base, plan.plan_id, binding_evidence)
        _revalidate(context, plan, step)
        _assert_managed_targets_unchanged(plan_data)
        _assert_stage_marker(stage_base, plan.plan_id, binding_evidence)
    except ApplyError:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise
    source = plan_data.get("source")
    recovery_rows = (
        source.get("completed_receipt_reallocations")
        if isinstance(source, dict)
        else None
    )
    if isinstance(recovery_rows, list) and recovery_rows:
        git_blockers = _git_conflict_blockers(context.project_root)
        if git_blockers:
            shutil.rmtree(stage_base, ignore_errors=True)
            raise ApplyError(
                "Git conflict state changed during completed-receipt recovery.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"blockers": git_blockers},
            )
    groups = _mount_groups(context)
    try:
        backup_paths, physical_backups = backup_physical_mount_groups(
            groups, plan.source_fingerprint
        )
    except PlanError as exc:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise ApplyError(
            str(exc),
            code=exc.code,
            details=exc.details,
        ) from exc
    try:
        _revalidate(context, plan, step)
        _assert_managed_targets_unchanged(plan_data)
        _assert_stage_marker(stage_base, plan.plan_id, binding_evidence)
    except ApplyError:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise
    except PlanError as exc:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise ApplyError(
            "Taskledger sources changed after backup and before publication.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"backup_paths": backup_paths, "reason": str(exc)},
        ) from exc
    managed_replacements = _managed_replacements(plan_data)
    target = plan_data.get("target")
    deletions = target.get("managed_deletions") if isinstance(target, dict) else None
    if not isinstance(deletions, list) or not all(
        isinstance(path, str) for path in deletions
    ):
        raise ApplyError(
            "Taskledger managed deletion evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    source = plan_data.get("source")
    if not isinstance(source, dict):
        raise ApplyError(
            "Taskledger migration plan source evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    raw_uuids = source.get("live_task_uuids")
    if not isinstance(raw_uuids, list) or not all(
        isinstance(item, str) for item in raw_uuids
    ):
        raise ApplyError(
            "Taskledger plan lacks the live task UUID inventory.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    backup_digests = {
        str(item["root"]): path_digest(Path(str(item["backup"])))
        for item in physical_backups
    }
    try:
        _assert_layout7_backups(context, plan, physical_backups, backup_digests)
    except ApplyError:
        shutil.rmtree(stage_base, ignore_errors=True)
        raise
    journal: dict[str, Any] = {
        "schema_version": 1,
        "object_type": "taskledger_layout6_to_layout7_transaction",
        "status": "publishing",
        "plan_id": plan.plan_id,
        "source_fingerprint": plan.source_fingerprint,
        "stage_path": str(stage_base),
        "expected_task_uuids": raw_uuids,
        "backup_paths": backup_paths,
        "physical_backups": physical_backups,
        "backup_digests": backup_digests,
        "managed_deletions": deletions,
        "storage_bindings": binding_evidence,
        "active_task_recovery": _active_task_recovery_journal(
            context, source, stage_base, physical_backups, backup_digests
        ),
        "published_physical_roots": [],
        "deleted_managed_paths": [],
    }
    _write_layout7_journal(context, plan, journal)
    published: list[str] = []
    try:
        _revalidate(context, plan, step)
        _assert_managed_targets_unchanged(plan_data)
    except (ApplyError, PlanError) as exc:
        journal["status"] = "rolled_back"
        journal["rollback"] = {
            "status": "not_started",
            "reason": "source changed before publication",
        }
        _write_layout7_journal(context, plan, journal)
        shutil.rmtree(stage_base, ignore_errors=True)
        if isinstance(exc, ApplyError):
            raise
        raise ApplyError(
            "Taskledger sources changed after backup and before publication.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"backup_paths": backup_paths, "reason": str(exc)},
        ) from exc
    for group, staged_root in physical_mount_stage_paths(groups, stage_base):
        if staged_root.is_symlink() or not staged_root.is_dir():
            raise ApplyError(
                f"Composed Taskledger stage is missing or unsafe: {staged_root}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
                details={"backup_paths": backup_paths},
            )
        try:
            _publish_stage(staged_root, group.root, managed_replacements)
        except ApplyError as exc:
            raise ApplyError(
                str(exc),
                code=exc.code,
                details={**exc.details, "backup_paths": backup_paths},
            ) from exc
        published.append(str(group.root))
        journal["published_physical_roots"] = published
        _write_layout7_journal(context, plan, journal)
    for raw_path in deletions:
        path = Path(raw_path)
        expected_digest = managed_replacements.get(path)
        if (
            path.is_symlink()
            or expected_digest is None
            or not path.exists()
            or path_digest(path) != expected_digest
        ):
            raise ApplyError(
                f"Managed Taskledger deletion target changed: {path}.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"backup_paths": backup_paths},
            )
        path.unlink()
        journal["deleted_managed_paths"].append(raw_path)
        _write_layout7_journal(context, plan, journal)
    storage_path = context.storage_path
    expected_storage_digest = managed_replacements.get(storage_path)
    if (
        expected_storage_digest is None
        or path_digest(storage_path) != expected_storage_digest
    ):
        raise ApplyError(
            "Taskledger storage metadata changed before layout-7 publication.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"backup_paths": backup_paths},
        )
    journal["status"] = "published"
    _write_layout7_journal(context, plan, journal)
    return backup_paths, physical_backups, published, managed_replacements, deletions


def _finish_layout7_finalization(
    context: TaskledgerContext,
    plan: MigrationPlan,
    receipt_path: Path,
    receipt: dict[str, Any],
    stage_base: Path,
    expected_uuids: set[str],
    backup_paths: dict[str, str],
    physical_backups: list[dict[str, Any]],
    published: list[str],
) -> StepApplyResult:
    previous_meta = context.storage_metadata
    if not isinstance(previous_meta, dict):
        raise ApplyError(
            "Taskledger storage metadata is invalid.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
        )
    created_with = previous_meta.get("created_with_taskledger")
    created_at = previous_meta.get("created_at")
    record_schema = previous_meta.get("record_schema_version")
    migration_timestamp = receipt.get("migration_timestamp")
    if (
        not isinstance(created_with, str)
        or not isinstance(created_at, str)
        or record_schema != 1
        or not isinstance(migration_timestamp, str)
    ):
        raise ApplyError(
            "Taskledger storage metadata is incomplete or has an unsupported schema.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
        )
    updated_meta = {
        "storage_layout_version": 7,
        "record_schema_version": record_schema,
        "created_with_taskledger": created_with,
        "created_at": created_at,
        "last_migrated_with_taskledger": "ledgermigrate",
        "last_migrated_at": migration_timestamp,
    }
    atomic_write_text(
        context.storage_path, yaml.safe_dump(updated_meta, sort_keys=False)
    )
    _update_layout7_journal(context, plan, status="metadata_committed")
    committed = TaskledgerContext(
        project_root=context.project_root,
        project_uuid=context.project_uuid,
        config_path=context.config_path,
        mounts=dict(context.mounts),
        storage_path=context.storage_path,
        storage_metadata=updated_meta,
        layout_version=7,
        ledger_layout=context.ledger_layout,
    )
    _rebuild_committed_indexes(committed)
    _update_layout7_journal(context, plan, status="indexes_rebuilt")
    _remove_layout6_residue(committed)
    _update_layout7_journal(context, plan, status="residue_removed")
    errors = _verify_layout7(committed, plan.plan_id)
    if errors:
        raise ApplyError(
            "Taskledger layout-7 post-publication verification failed.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            details={
                "errors": errors,
                "backup_paths": backup_paths,
                "stage": str(stage_base),
                "recovery": (
                    "Retry apply with the same reviewed plan to resume finalization."
                ),
            },
        )
    _update_layout7_journal(context, plan, status="verified")
    complete_receipt = {**receipt, "status": "complete"}
    atomic_write_text(receipt_path, _json_text(complete_receipt))
    _update_layout7_journal(context, plan, status="receipt_complete")
    if stage_base.exists() or stage_base.is_symlink():
        if stage_base.is_symlink():
            raise ApplyError(
                f"Taskledger migration stage is unsafe: {stage_base}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
                details={"backup_paths": backup_paths},
            )
        shutil.rmtree(stage_base)
    _update_layout7_journal(context, plan, status="complete")
    return StepApplyResult(
        status="applied",
        backup_paths=tuple(dict.fromkeys(backup_paths.values())),
        provider_receipt_path=str(receipt_path),
        details={
            "source_layout_version": 6,
            "target_layout_version": 7,
            "task_count": len(expected_uuids),
            "physical_backups": physical_backups,
            "published_physical_roots": published,
            "storage_bindings": receipt.get("storage_bindings", []),
        },
    )


def _finalize_layout7_migration(
    context: TaskledgerContext,
    plan: MigrationPlan,
    plan_data: dict[str, Any],
    source_summary: dict[str, Any],
    stage_base: Path,
    expected_uuids: set[str],
    selected_active: Any,
    backup_paths: dict[str, str],
    physical_backups: list[dict[str, Any]],
    published: list[str],
    deletions: list[str],
) -> StepApplyResult:
    previous_meta = context.storage_metadata
    if not isinstance(previous_meta, dict):
        raise ApplyError(
            "Taskledger storage metadata is invalid.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
        )
    now = _now()
    provider_receipt = (
        context.mounts["data"] / _LAYOUT7_RECEIPT_DIR / f"{plan.plan_id}.json"
    )
    target = plan_data.get("target")
    receipt_value = {
        "schema_version": 1,
        "object_type": "taskledger_layout_migration",
        "status": "finalizing",
        "plan_id": plan.plan_id,
        "source_layout_version": 6,
        "target_layout_version": 7,
        "source_fingerprint": plan.source_fingerprint,
        "selected_source_ledger_ref": source_summary.get("selected_ledger_ref"),
        "completed_receipt_reallocations": source_summary.get(
            "completed_receipt_reallocations", []
        ),
        "completed_receipt_relationship_backfills": source_summary.get(
            "completed_receipt_relationship_backfills", []
        ),
        "reviewed_active_pointer_resolution": source_summary.get(
            "reviewed_active_pointer_resolution", []
        ),
        "active_task_pointer_fingerprints": source_summary.get(
            "active_task_pointer_fingerprints", []
        ),
        "alias_mapping": source_summary.get("alias_mapping", []),
        "introduction_remaps": source_summary.get("introduction_remaps", []),
        "active_task_selection_rule": source_summary.get(
            "active_task_selection_rule", []
        ),
        "runtime_control_choices": source_summary.get("runtime_control_choices", []),
        "locks": source_summary.get("locks", {}),
        "alias_collisions": source_summary.get("alias_collisions", []),
        "root_overlay": source_summary.get("root_overlay", {}),
        "active_task_candidates": source_summary.get("active_task_candidates", []),
        "displaced_active_task_candidates": source_summary.get(
            "displaced_active_task_candidates", []
        ),
        "ledger_refs": source_summary.get("ledger_refs", []),
        "task_count": len(expected_uuids),
        "active_task_target": selected_active,
        "reviewed_attribution": source_summary.get("reviewed_attribution"),
        "canonical_task_bundle_selections": source_summary.get(
            "canonical_task_bundle_selections", []
        ),
        "event_resolution_summary": source_summary.get("event_resolution_summary", {}),
        "event_resolutions": source_summary.get("event_resolutions", []),
        "workspace_snapshot_resolution_summary": source_summary.get(
            "workspace_snapshot_resolution_summary", {}
        ),
        "workspace_snapshot_resolutions": source_summary.get(
            "workspace_snapshot_resolutions", []
        ),
        "physical_mount_groups": plan_data.get("physical_mount_groups", []),
        "storage_bindings": _layout7_storage_binding_evidence(plan_data),
        "physical_backups": physical_backups,
        "backup_paths": backup_paths,
        "managed_replacements": target.get("managed_replacements", [])
        if isinstance(target, dict)
        else [],
        "managed_deletions": deletions,
        "published_physical_roots": published,
        "migration_timestamp": now,
    }
    if provider_receipt.is_symlink():
        raise ApplyError(
            f"Taskledger migration receipt is a symlink: {provider_receipt}.",
            code="TASKLEDGER_LAYOUT7_RECEIPT_INVALID",
            details={"backup_paths": backup_paths},
        )
    if provider_receipt.exists():
        try:
            prior = json.loads(provider_receipt.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ApplyError(
                f"Taskledger migration receipt is unreadable: {provider_receipt}.",
                code="TASKLEDGER_LAYOUT7_RECEIPT_INVALID",
                details={"backup_paths": backup_paths},
            ) from exc
        if (
            not isinstance(prior, dict)
            or prior.get("status") != "finalizing"
            or prior.get("plan_id") != plan.plan_id
            or prior.get("source_fingerprint") != plan.source_fingerprint
        ):
            raise ApplyError(
                f"Taskledger migration receipt conflicts with this plan: "
                f"{provider_receipt}.",
                code="TASKLEDGER_LAYOUT7_RECEIPT_INVALID",
                details={"backup_paths": backup_paths},
            )
        receipt_value = prior
    else:
        atomic_write_text(provider_receipt, _json_text(receipt_value))
    _update_layout7_journal(context, plan, status="finalizing")
    return _finish_layout7_finalization(
        context,
        plan,
        provider_receipt,
        receipt_value,
        stage_base,
        expected_uuids,
        backup_paths,
        physical_backups,
        published,
    )


def apply_layout6_to_layout7(migration_context: Any, step: Any) -> StepApplyResult:
    from ..provider import _context_for_plan

    plan: MigrationPlan = migration_context.plan
    context = _context_for_plan(Path(plan.project_root))
    plan_data = plan.provider_data.get("migration_plan")
    source_summary = plan_data.get("source") if isinstance(plan_data, dict) else None
    if not isinstance(plan_data, dict) or not isinstance(source_summary, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    if plan_data.get("kind") != "taskledger_layout_migration_plan":
        raise ApplyError(
            "Taskledger migration plan kind is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    stage_base, expected_uuids, selected_active = _prepare_layout7_stage(
        context, plan, source_summary
    )
    _verify_stage(stage_base, expected_uuids)
    try:
        backup_paths, physical_backups, published, _managed, deletions = (
            _publish_layout7_roots(context, plan, step, plan_data, stage_base)
        )
        return _finalize_layout7_migration(
            context,
            plan,
            plan_data,
            source_summary,
            stage_base,
            expected_uuids,
            selected_active,
            backup_paths,
            physical_backups,
            published,
            deletions,
        )
    except Exception as exc:
        journal_path = _layout7_journal_path(context, plan)
        rollback_excluded = isinstance(exc, ApplyError) and exc.code in {
            "LEDGERMIGRATE_STALE_PLAN",
            "TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            "TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        }
        if journal_path.is_file() and not rollback_excluded:
            journal = _load_layout7_journal(journal_path, plan)
            if (
                journal.get("status") not in {"complete", "rolled_back"}
                and matching_layout7_receipt(context, plan) is None
            ):
                _rollback_layout7_transaction(context, plan, journal_path, journal)
        elif not journal_path.exists() and stage_base.exists():
            shutil.rmtree(stage_base, ignore_errors=True)
        raise


def cleanup_completed_stage(context: TaskledgerContext, plan: MigrationPlan) -> None:
    stage = context.mounts["data"].parent / f"{_STAGE_PREFIX}{plan.plan_id[:12]}"
    if not stage.exists() and not stage.is_symlink():
        return
    marker = stage / "stage-complete.json"
    if stage.is_symlink() or marker.is_symlink() or not marker.is_file():
        raise ApplyError(
            f"Completed Taskledger stage is unsafe: {stage}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    try:
        saved = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Completed Taskledger stage is invalid: {marker}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        ) from exc
    if (
        not isinstance(saved, dict)
        or saved.get("plan_id") != plan.plan_id
        or saved.get("stage_digest") != _stage_digest(stage, marker)
    ):
        raise ApplyError(
            f"Completed Taskledger stage does not match the plan: {stage}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    plan_data = plan.provider_data.get("migration_plan")
    source = plan_data.get("source") if isinstance(plan_data, dict) else None
    raw_uuids = source.get("live_task_uuids") if isinstance(source, dict) else None
    if not isinstance(raw_uuids, list) or not all(
        isinstance(item, str) for item in raw_uuids
    ):
        raise ApplyError(
            "Taskledger plan lacks the live task UUID inventory.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    _verify_stage(stage, set(raw_uuids))
    shutil.rmtree(stage)


def verify_taskledger_layout7(context: TaskledgerContext) -> list[str]:
    return _verify_layout7(context)


def pending_layout7_journal(
    context: TaskledgerContext, plan: MigrationPlan
) -> Path | None:
    path = _layout7_journal_path(context, plan)
    if path.is_symlink() or path.parent.is_symlink() or path.parent.parent.is_symlink():
        return path
    if not path.is_file():
        return None
    try:
        journal = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return path
    if not isinstance(journal, dict) or journal.get("status") not in {
        "complete",
        "rolled_back",
    }:
        return path
    return None


def _load_layout7_journal(path: Path, plan: MigrationPlan) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise ApplyError(
            f"Taskledger migration journal is missing or unsafe: {path}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Taskledger migration journal is unreadable: {path}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        ) from exc
    if (
        not isinstance(value, dict)
        or value.get("schema_version") != 1
        or value.get("object_type") != "taskledger_layout6_to_layout7_transaction"
        or value.get("plan_id") != plan.plan_id
        or value.get("source_fingerprint") != plan.source_fingerprint
    ):
        raise ApplyError(
            "Taskledger migration journal is not bound to this reviewed plan.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={
                "journal": str(path),
                "recovery": (
                    "Preserve the project and backups, then inspect the journal "
                    "before retrying."
                ),
            },
        )
    return value


def _validate_layout7_active_task_pointer_bytes(
    source_pointers: list[dict[str, Any]],
    target: dict[str, Any],
    source_summary: dict[str, Any],
    staged_pointer_bytes: bytes | None,
    journal_path: Path,
) -> list[tuple[Path, bytes]]:
    pointer_fingerprints: list[dict[str, str]] = []
    pointer_contents: list[tuple[Path, bytes]] = []
    try:
        for pointer in source_pointers:
            source_ref = pointer.get("source_ledger_ref")
            path_value = pointer.get("path")
            expected_sha256 = pointer.get("sha256")
            encoded_before = pointer.get("before_contents_base64")
            if (
                not isinstance(source_ref, str)
                or not isinstance(path_value, str)
                or not isinstance(expected_sha256, str)
                or not isinstance(encoded_before, str)
            ):
                raise TypeError("Active-task source evidence is invalid.")
            before_bytes = base64.b64decode(encoded_before, validate=True)
            if hashlib.sha256(before_bytes).hexdigest() != expected_sha256:
                raise ValueError("Active-task source bytes do not match their digest.")
            pointer_fingerprints.append(
                {
                    "source_ledger_ref": source_ref,
                    "path": path_value,
                    "sha256": expected_sha256,
                }
            )
            pointer_contents.append((Path(path_value), before_bytes))
        encoded_after = target.get("contents_base64")
        if encoded_after is None:
            after_bytes = None
        elif isinstance(encoded_after, str):
            after_bytes = base64.b64decode(encoded_after, validate=True)
        else:
            raise ValueError("Active-task target bytes are invalid.")
    except (ValueError, TypeError) as exc:
        raise ApplyError(
            "Taskledger active-task journal bytes are invalid.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        ) from exc

    if (
        pointer_fingerprints
        != source_summary.get("active_task_pointer_fingerprints", [])
        or after_bytes != staged_pointer_bytes
    ):
        raise ApplyError(
            "Taskledger active-task journal bytes differ from the reviewed plan.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )
    return pointer_contents


def _validate_layout7_active_task_backup(
    runtime_backup: dict[str, Any],
    physical_backups: list[dict[str, Any]],
    backup_digests: dict[str, Any],
    pointer_contents: list[tuple[Path, bytes]],
    journal_path: Path,
) -> None:
    backup_root = runtime_backup.get("root")
    backup_path_value = runtime_backup.get("path")
    backup_sha256 = runtime_backup.get("sha256")
    matching_runtime_backup = any(
        item.get("root") == backup_root
        and item.get("backup") == backup_path_value
        and "runtime" in item.get("logical_roles", [])
        for item in physical_backups
    )
    if (
        not matching_runtime_backup
        or not isinstance(backup_root, str)
        or not isinstance(backup_path_value, str)
        or backup_sha256 != backup_digests.get(backup_root)
    ):
        raise ApplyError(
            "Taskledger active-task backup evidence does not match the journal.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )

    backup_root_path = Path(backup_root)
    backup_path = Path(backup_path_value)
    for pointer_path, before_bytes in pointer_contents:
        try:
            relative = pointer_path.relative_to(backup_root_path)
        except ValueError as exc:
            raise ApplyError(
                "Taskledger active-task source is outside its runtime backup.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
                details={"journal": str(journal_path)},
            ) from exc
        backed_pointer = backup_path / relative
        if (
            backed_pointer.is_symlink()
            or not backed_pointer.is_file()
            or backed_pointer.read_bytes() != before_bytes
        ):
            raise ApplyError(
                "Taskledger active-task backup differs from its journal: "
                f"{backed_pointer}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
                details={"recovery": "Do not remove the journal or migration stage."},
            )


def _validate_layout7_active_task_recovery(
    context: TaskledgerContext,
    stage: Path,
    journal: dict[str, Any],
    source_summary: dict[str, Any],
    physical_backups: list[dict[str, Any]],
    backup_digests: dict[str, Any],
    journal_path: Path,
) -> None:
    active_recovery = journal.get("active_task_recovery")
    if active_recovery is None:
        return
    if not isinstance(active_recovery, dict):
        raise ApplyError(
            "Taskledger active-task journal evidence is invalid.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )
    target = active_recovery.get("target")
    runtime_backup = active_recovery.get("runtime_backup")
    source_pointers = active_recovery.get("source_pointers")
    decisions = active_recovery.get("reviewed_decisions")
    staged_pointer = stage / "runtime" / "active-task.yaml"
    if staged_pointer.is_symlink():
        raise ApplyError(
            "Taskledger staged active-task pointer is a symlink.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    staged_pointer_bytes = (
        staged_pointer.read_bytes() if staged_pointer.is_file() else None
    )
    staged_sha256 = (
        hashlib.sha256(staged_pointer_bytes).hexdigest()
        if staged_pointer_bytes is not None
        else None
    )
    selected_active = source_summary.get("active_task_target")
    selected_task_uuid = (
        selected_active.get("task_uuid") if isinstance(selected_active, dict) else None
    )
    if (
        active_recovery.get("schema_version") != 1
        or not isinstance(target, dict)
        or not isinstance(runtime_backup, dict)
        or not isinstance(source_pointers, list)
        or not all(isinstance(item, dict) for item in source_pointers)
        or not isinstance(decisions, list)
        or not all(isinstance(item, dict) for item in decisions)
        or target.get("path") != str(context.mounts["runtime"] / "active-task.yaml")
        or target.get("staged_path") != str(staged_pointer)
        or target.get("sha256") != staged_sha256
        or target.get("task_uuid") != selected_task_uuid
        or decisions != source_summary.get("reviewed_active_pointer_resolution", [])
    ):
        raise ApplyError(
            "Taskledger active-task journal evidence is invalid.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )

    pointer_contents = _validate_layout7_active_task_pointer_bytes(
        source_pointers,
        target,
        source_summary,
        staged_pointer_bytes,
        journal_path,
    )
    _validate_layout7_active_task_backup(
        runtime_backup,
        physical_backups,
        backup_digests,
        pointer_contents,
        journal_path,
    )


def _validate_layout7_journal_data(
    context: TaskledgerContext,
    plan: MigrationPlan,
    journal: dict[str, Any],
    journal_path: Path,
) -> tuple[Path, list[str], dict[str, str], list[dict[str, Any]], list[str]]:
    stage = context.mounts["data"].parent / f"{_STAGE_PREFIX}{plan.plan_id[:12]}"
    raw_uuids = journal.get("expected_task_uuids")
    raw_backups = journal.get("backup_paths")
    physical_backups = journal.get("physical_backups")
    backup_digests = journal.get("backup_digests")
    deletions = journal.get("managed_deletions")
    if (
        journal.get("stage_path") != str(stage)
        or not isinstance(raw_uuids, list)
        or not all(isinstance(item, str) for item in raw_uuids)
        or not isinstance(raw_backups, dict)
        or not all(
            isinstance(role, str) and isinstance(path, str)
            for role, path in raw_backups.items()
        )
        or not isinstance(physical_backups, list)
        or not all(isinstance(item, dict) for item in physical_backups)
        or not isinstance(backup_digests, dict)
        or not isinstance(deletions, list)
        or not all(isinstance(item, str) for item in deletions)
    ):
        raise ApplyError(
            "Taskledger migration journal has incomplete recovery data.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )
    plan_data = plan.provider_data.get("migration_plan")
    if not isinstance(plan_data, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    source_summary = plan_data.get("source")
    if not isinstance(source_summary, dict):
        raise ApplyError(
            "Taskledger migration plan source evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    binding_evidence = _layout7_storage_binding_evidence(plan_data)
    if journal.get("storage_bindings") != binding_evidence:
        raise ApplyError(
            "Taskledger journal storage-binding evidence differs from the plan.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            details={"journal": str(journal_path)},
        )
    _validate_layout7_active_task_recovery(
        context,
        stage,
        journal,
        source_summary,
        physical_backups,
        backup_digests,
        journal_path,
    )
    for backup in physical_backups:
        root = backup.get("root")
        raw_path = backup.get("backup")
        if not isinstance(root, str) or not isinstance(raw_path, str):
            raise ApplyError(
                "Taskledger migration journal contains an invalid backup entry.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        backup_path = Path(raw_path)
        expected_digest = backup_digests.get(root)
        if (
            backup_path.is_symlink()
            or not backup_path.exists()
            or not isinstance(expected_digest, str)
            or path_digest(backup_path) != expected_digest
        ):
            raise ApplyError(
                f"Taskledger migration backup is missing or changed: {backup_path}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
                details={"recovery": "Do not remove the journal or migration stage."},
            )
    if stage.is_symlink() or not stage.is_dir():
        raise ApplyError(
            f"Taskledger migration stage is missing or unsafe: {stage}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            details={"backup_paths": raw_backups},
        )
    _assert_stage_marker(stage, plan.plan_id, binding_evidence)
    _verify_stage(stage, set(raw_uuids))
    return stage, raw_uuids, raw_backups, physical_backups, deletions


def _assert_unmanaged_mount_contents_unchanged(
    group: PhysicalMountGroup,
    staged_root: Path,
    backup_root: Path,
    managed_replacements: dict[Path, str],
    deletions: list[str],
) -> None:
    deleted_paths = {Path(raw_path) for raw_path in deletions}
    names = {
        child.name
        for root in (group.root, staged_root, backup_root)
        if root.is_dir()
        for child in root.iterdir()
    }
    for name in sorted(names):
        target = group.root / name
        if target in managed_replacements or target in deleted_paths:
            continue
        backup_target = backup_root / name
        staged_target = staged_root / name
        if backup_target.exists():
            if not target.exists() or path_digest(target) != path_digest(backup_target):
                raise ApplyError(
                    f"Unmanaged Taskledger source changed during recovery: {target}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                    details={"backup": str(backup_target)},
                )
        elif target.exists() and (
            not staged_target.exists()
            or path_digest(target) != path_digest(staged_target)
        ):
            raise ApplyError(
                f"Unmanaged Taskledger target changed during recovery: {target}.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"staged": str(staged_target)},
            )


def _restore_interrupted_managed_targets(
    group: PhysicalMountGroup,
    staged_root: Path,
    backup_root: Path,
    managed_replacements: dict[Path, str],
    journal_path: Path,
    *,
    strict_current_digest: bool = False,
) -> None:
    for staged_target in sorted(staged_root.iterdir(), key=lambda item: item.name):
        target = group.root / staged_target.name
        expected_digest = managed_replacements.get(target)
        if expected_digest is None or not target.exists() or target.is_symlink():
            continue
        current_digest = path_digest(target)
        staged_digest = path_digest(staged_target)
        if current_digest in (expected_digest, staged_digest):
            continue
        if strict_current_digest:
            raise ApplyError(
                f"Managed Taskledger target changed during recovery: {target}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        backup_target = backup_root / target.relative_to(group.root)
        if (
            backup_target.is_symlink()
            or not backup_target.exists()
            or path_digest(backup_target) != expected_digest
        ):
            raise ApplyError(
                f"Cannot restore interrupted Taskledger target: {target}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            )
        conflict = (
            journal_path.parent / "interrupted-targets" / group.root.name / target.name
        )
        if conflict.exists() and path_digest(conflict) != current_digest:
            raise ApplyError(
                f"Interrupted Taskledger target evidence conflicts: {conflict}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            )
        if not conflict.exists():
            conflict.parent.mkdir(parents=True, exist_ok=True)
            copy_tree_checked(target, conflict)
        if target.is_dir():
            shutil.rmtree(target)
        else:
            target.unlink()
        copy_tree_checked(backup_target, target)


def _resume_layout7_publication(
    context: TaskledgerContext,
    plan: MigrationPlan,
    journal_path: Path,
    journal: dict[str, Any],
    plan_data: dict[str, Any],
    stage: Path,
    backups: dict[str, str],
    physical_backups: list[dict[str, Any]],
    deletions: list[str],
) -> dict[str, Any]:
    managed_replacements = _managed_replacements(plan_data)
    backup_by_root = {
        str(item["root"]): Path(str(item["backup"])) for item in physical_backups
    }
    published = journal.get("published_physical_roots", [])
    if not isinstance(published, list) or not all(
        isinstance(item, str) for item in published
    ):
        raise ApplyError(
            "Taskledger migration journal has invalid publication progress.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    for group, staged_root in physical_mount_stage_paths(_mount_groups(context), stage):
        if staged_root.is_symlink() or not staged_root.is_dir():
            raise ApplyError(
                f"Composed Taskledger stage is missing or unsafe: {staged_root}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
                details={"backup_paths": backups},
            )
        backup_root = backup_by_root.get(str(group.root))
        if backup_root is None:
            raise ApplyError(
                f"Taskledger migration journal has no backup for {group.root}.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        _assert_unmanaged_mount_contents_unchanged(
            group, staged_root, backup_root, managed_replacements, deletions
        )
        _restore_interrupted_managed_targets(
            group,
            staged_root,
            backup_root,
            managed_replacements,
            journal_path,
            strict_current_digest=str(group.root) in published,
        )
        _publish_stage(staged_root, group.root, managed_replacements)
        if str(group.root) not in published:
            published.append(str(group.root))
        journal["published_physical_roots"] = published
        _write_layout7_journal(context, plan, journal)
    for raw_path in deletions:
        path = Path(raw_path)
        expected_digest = managed_replacements.get(path)
        if path.is_symlink() or expected_digest is None:
            raise ApplyError(
                f"Managed Taskledger deletion target is unsafe: {path}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        if path.exists():
            if path_digest(path) != expected_digest:
                raise ApplyError(
                    f"Managed Taskledger deletion target changed: {path}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                    details={"backup_paths": backups},
                )
            path.unlink()
        deleted = journal.get("deleted_managed_paths", [])
        if not isinstance(deleted, list):
            deleted = []
        if raw_path not in deleted:
            deleted.append(raw_path)
        journal["deleted_managed_paths"] = deleted
        _write_layout7_journal(context, plan, journal)
    journal["status"] = "published"
    _write_layout7_journal(context, plan, journal)
    return journal


def _remove_layout7_rollback_path(path: Path) -> None:
    if path.is_symlink():
        raise ApplyError(
            f"Taskledger rollback artifact is a symlink: {path}.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
        )
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def _restore_layout7_mount_root(
    root: Path,
    backup: Path,
    staged_backup: Path,
    displaced_root: Path,
    expected_digest: str,
    initial_digest: str,
) -> None:
    if root.is_symlink() or backup.is_symlink() or not backup.is_dir():
        raise ApplyError(
            f"Taskledger rollback path is missing or unsafe: {root}.",
            code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
        )
    if staged_backup.is_symlink() or displaced_root.is_symlink():
        raise ApplyError(
            "Taskledger rollback staging path is unsafe.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
        )
    if path_digest(backup) != expected_digest:
        raise ApplyError(
            f"Taskledger migration backup is missing or changed: {backup}.",
            code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
        )
    if staged_backup.exists() and path_digest(staged_backup) != expected_digest:
        _remove_layout7_rollback_path(staged_backup)
    current_digest = path_digest(root) if root.exists() else None
    if current_digest == expected_digest:
        if staged_backup.exists():
            _remove_layout7_rollback_path(staged_backup)
        if displaced_root.exists():
            if path_digest(displaced_root) != initial_digest:
                raise ApplyError(
                    f"Taskledger rollback evidence changed: {displaced_root}.",
                    code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
                )
            _remove_layout7_rollback_path(displaced_root)
        return
    if current_digest is not None and current_digest != initial_digest:
        raise ApplyError(
            f"Taskledger mount changed during rollback: {root}.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
        )
    if not staged_backup.exists():
        copy_tree_checked(backup, staged_backup)
        if path_digest(staged_backup) != expected_digest:
            _remove_layout7_rollback_path(staged_backup)
            raise ApplyError(
                f"Taskledger rollback copy could not be verified: {staged_backup}.",
                code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
            )
    if root.exists():
        if displaced_root.exists():
            raise ApplyError(
                f"Taskledger rollback target already exists: {displaced_root}.",
                code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
            )
        os.replace(root, displaced_root)
    elif not displaced_root.exists() or path_digest(displaced_root) != initial_digest:
        raise ApplyError(
            f"Taskledger rollback source is missing: {root}.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
        )
    os.replace(staged_backup, root)
    if path_digest(root) != expected_digest:
        raise ApplyError(
            f"Taskledger rollback verification failed: {root}.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
        )
    if displaced_root.exists():
        if path_digest(displaced_root) != initial_digest:
            raise ApplyError(
                f"Taskledger rollback evidence changed: {displaced_root}.",
                code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
            )
        _remove_layout7_rollback_path(displaced_root)


def _rollback_layout7_transaction(
    context: TaskledgerContext,
    plan: MigrationPlan,
    journal_path: Path,
    journal: dict[str, Any],
) -> None:
    plan_data = plan.provider_data.get("migration_plan")
    if not isinstance(plan_data, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    binding_evidence = _layout7_storage_binding_evidence(plan_data)
    if journal.get("storage_bindings") != binding_evidence:
        raise ApplyError(
            "Taskledger journal storage-binding evidence differs from the plan.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    rollback = journal.get("rollback")
    physical_backups = journal.get("physical_backups")
    backup_digests = journal.get("backup_digests")
    if (
        not isinstance(physical_backups, list)
        or not all(isinstance(item, dict) for item in physical_backups)
        or not isinstance(backup_digests, dict)
    ):
        raise ApplyError(
            "Taskledger migration journal lacks verified rollback backups.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    try:
        _assert_layout7_backups(
            context,
            plan,
            physical_backups,
            backup_digests,
        )
        if rollback is None:
            groups = _mount_groups(context)
            backup_by_root = {str(item["root"]): item for item in physical_backups}
            items: list[dict[str, Any]] = []
            for group in groups:
                backup_item = backup_by_root.get(str(group.root))
                if backup_item is None:
                    raise ApplyError(
                        f"Taskledger migration has no backup for {group.root}.",
                        code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
                    )
                backup_path = Path(str(backup_item["backup"]))
                initial_digest = path_digest(group.root)
                expected_digest = backup_digests.get(str(group.root))
                if not isinstance(initial_digest, str) or not isinstance(
                    expected_digest, str
                ):
                    raise ApplyError(
                        f"Taskledger rollback source is unsafe: {group.root}.",
                        code="TASKLEDGER_LAYOUT7_ROLLBACK_CONFLICT",
                    )
                suffix = plan.plan_id[:12]
                items.append(
                    {
                        "root": str(group.root),
                        "backup": str(backup_path),
                        "backup_sha256": expected_digest,
                        "initial_sha256": initial_digest,
                        "staged_backup": str(
                            group.root.with_name(
                                f".{group.root.name}.layout7-rollback-{suffix}.tmp"
                            )
                        ),
                        "displaced_root": str(
                            group.root.with_name(
                                f".{group.root.name}.layout7-rollback-{suffix}.original"
                            )
                        ),
                        "status": "pending",
                    }
                )
            rollback = {"status": "started", "items": items}
            journal["rollback"] = rollback
            journal["status"] = "rolling_back"
            _write_layout7_journal(context, plan, journal)
        if not isinstance(rollback, dict) or not isinstance(
            rollback.get("items"), list
        ):
            raise ApplyError(
                "Taskledger migration journal has invalid rollback progress.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        groups = _mount_groups(context)
        if len(rollback["items"]) != len(groups):
            raise ApplyError(
                "Taskledger migration journal has incomplete rollback progress.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        for group, item in zip(groups, rollback["items"], strict=True):
            if not isinstance(item, dict) or item.get("root") != str(group.root):
                raise ApplyError(
                    "Taskledger migration journal has invalid rollback targets.",
                    code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
                )
            suffix = plan.plan_id[:12]
            expected_backup = group.root.with_name(
                f"{group.root.name}.layout6-backup-"
                f"{plan.source_fingerprint.removeprefix('sha256:')[:12]}"
            )
            expected_staged_backup = group.root.with_name(
                f".{group.root.name}.layout7-rollback-{suffix}.tmp"
            )
            expected_displaced_root = group.root.with_name(
                f".{group.root.name}.layout7-rollback-{suffix}.original"
            )
            if (
                item.get("backup") != str(expected_backup)
                or item.get("staged_backup") != str(expected_staged_backup)
                or item.get("displaced_root") != str(expected_displaced_root)
            ):
                raise ApplyError(
                    "Taskledger migration journal has unsafe rollback paths.",
                    code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
                )
            initial_digest = item.get("initial_sha256")
            expected_digest = item.get("backup_sha256")
            if not isinstance(initial_digest, str) or not isinstance(
                expected_digest, str
            ):
                raise ApplyError(
                    "Taskledger migration journal has invalid rollback digests.",
                    code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
                )
            _restore_layout7_mount_root(
                group.root,
                Path(str(item["backup"])),
                Path(str(item["staged_backup"])),
                Path(str(item["displaced_root"])),
                expected_digest,
                initial_digest,
            )
            item["status"] = "restored"
            _write_layout7_journal(context, plan, journal)
        stage_value = journal.get("stage_path")
        if not isinstance(stage_value, str):
            raise ApplyError(
                "Taskledger migration journal has an invalid stage path.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        stage = Path(stage_value)
        if stage.is_symlink():
            raise ApplyError(
                f"Taskledger migration stage is unsafe: {stage}.",
                code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
            )
        if stage.exists():
            _assert_stage_marker(stage, plan.plan_id, binding_evidence)
            shutil.rmtree(stage)
        rollback["status"] = "complete"
        journal["status"] = "rolled_back"
        journal["rolled_back_at"] = _now()
        _write_layout7_journal(context, plan, journal)
    except Exception as exc:
        if isinstance(rollback, dict):
            rollback["status"] = "failed"
            rollback["error"] = str(exc)
        journal["status"] = "rollback_failed"
        _write_layout7_journal(context, plan, journal)
        raise ApplyError(
            "Taskledger migration failed and rollback is incomplete.",
            code="TASKLEDGER_LAYOUT7_ROLLBACK_FAILED",
            details={"journal": str(journal_path), "cause": str(exc)},
        ) from exc


def _completed_layout7_transaction(
    context: TaskledgerContext,
    plan: MigrationPlan,
    receipt_path: Path,
) -> StepApplyResult | None:
    receipt = matching_layout7_receipt(context, plan)
    if receipt is None:
        return None
    cleanup_completed_stage(context, plan)
    errors = verify_taskledger_layout7(context)
    if errors:
        raise ApplyError(
            "Previously applied Taskledger migration failed verification.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            details={"errors": errors},
        )
    value = json.loads(receipt.read_text(encoding="utf-8"))
    raw_backups = value.get("backup_paths", {})
    backups = (
        tuple(str(path) for path in raw_backups.values())
        if isinstance(raw_backups, dict)
        else ()
    )
    return StepApplyResult(
        status="already_applied",
        backup_paths=backups,
        provider_receipt_path=str(receipt),
        details={"already_applied": True, "recovered": True},
    )


def resume_layout7_transaction(
    context: TaskledgerContext, plan: MigrationPlan, journal_path: Path
) -> StepApplyResult:
    journal = _load_layout7_journal(journal_path, plan)
    plan_data = plan.provider_data.get("migration_plan")
    source = plan_data.get("source") if isinstance(plan_data, dict) else None
    if (
        not isinstance(plan_data, dict)
        or not isinstance(source, dict)
        or context.layout_version not in (6, 7)
    ):
        raise ApplyError(
            "Taskledger migration journal is not bound to this reviewed plan.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    receipt_path = (
        context.mounts["data"] / _LAYOUT7_RECEIPT_DIR / f"{plan.plan_id}.json"
    )
    completed = _completed_layout7_transaction(context, plan, receipt_path)
    if completed is not None:
        _update_layout7_journal(context, plan, status="complete")
        return completed
    if journal.get("status") in {"rolling_back", "rollback_failed"}:
        _rollback_layout7_transaction(context, plan, journal_path, journal)
        raw_backups = journal.get("backup_paths")
        backup_paths = (
            tuple(str(path) for path in raw_backups.values())
            if isinstance(raw_backups, dict)
            else ()
        )
        return StepApplyResult(
            status="rolled_back",
            backup_paths=backup_paths,
            provider_receipt_path=str(journal_path),
            details={"rolled_back": True},
        )
    if pending_layout7_receipt(context, plan) is not None:
        return resume_layout7_finalization(context, plan, receipt_path)
    stage, _, backups, physical, deletions = _validate_layout7_journal_data(
        context, plan, journal, journal_path
    )
    status = journal.get("status")
    if status == "publishing":
        journal = _resume_layout7_publication(
            context,
            plan,
            journal_path,
            journal,
            plan_data,
            stage,
            backups,
            physical,
            deletions,
        )
        status = journal.get("status")
    resumable_statuses = {
        "published",
        "finalizing",
        "metadata_committed",
        "indexes_rebuilt",
        "residue_removed",
        "verified",
        "receipt_complete",
    }
    if status not in resumable_statuses:
        raise ApplyError(
            f"Taskledger migration journal has unknown state: {status!r}.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    if pending_layout7_receipt(context, plan) is not None:
        return resume_layout7_finalization(context, plan, receipt_path)
    if status != "published":
        raise ApplyError(
            "Taskledger migration journal is missing its finalization receipt.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    if context.layout_version == 6:
        managed = _managed_replacements(plan_data)
        expected_storage = managed.get(context.storage_path)
        if (
            expected_storage is None
            or path_digest(context.storage_path) != expected_storage
        ):
            raise ApplyError(
                "Taskledger storage metadata changed before finalization recovery.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"backup_paths": backups},
            )
    raw_uuids = source.get("live_task_uuids")
    if not isinstance(raw_uuids, list) or not all(
        isinstance(item, str) for item in raw_uuids
    ):
        raise ApplyError(
            "Taskledger plan lacks the live task UUID inventory.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    return _finalize_layout7_migration(
        context,
        plan,
        plan_data,
        source,
        stage,
        set(raw_uuids),
        source.get("active_task_target"),
        backups,
        physical,
        list(journal.get("published_physical_roots", [])),
        deletions,
    )


def pending_layout7_receipt(
    context: TaskledgerContext, plan: MigrationPlan
) -> Path | None:
    path = context.mounts["data"] / _LAYOUT7_RECEIPT_DIR / f"{plan.plan_id}.json"
    if (
        path.is_symlink()
        or path.parent.is_symlink()
        or path.parent.parent.is_symlink()
        or not path.is_file()
    ):
        return None
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    plan_data = plan.provider_data.get("migration_plan")
    source = plan_data.get("source") if isinstance(plan_data, dict) else None
    if (
        not isinstance(receipt, dict)
        or receipt.get("plan_id") != plan.plan_id
        or receipt.get("status") != "finalizing"
        or receipt.get("source_fingerprint") != plan.source_fingerprint
        or receipt.get("source_layout_version") != 6
        or receipt.get("target_layout_version") != 7
        or not isinstance(source, dict)
        or receipt.get("reviewed_attribution") != source.get("reviewed_attribution")
    ):
        return None
    inputs = plan.provider_data.get("plan_inputs")
    if isinstance(inputs, dict):
        digest = inputs.get("attribution_map_sha256")
        reviewed = receipt.get("reviewed_attribution")
        if digest is None and reviewed is not None:
            return None
        if digest is not None and (
            not isinstance(reviewed, dict) or reviewed.get("content_sha256") != digest
        ):
            return None
        active_input = inputs.get("active_task")
        target = receipt.get("active_task_target")
        target_uuid = target.get("task_uuid") if isinstance(target, dict) else None
        if active_input == "clear" and target_uuid is not None:
            return None
        if (
            isinstance(active_input, str)
            and active_input != "clear"
            and target_uuid != active_input
        ):
            return None
    return path


def resume_layout7_finalization(
    context: TaskledgerContext, plan: MigrationPlan, receipt_path: Path
) -> StepApplyResult:
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Taskledger migration receipt is unreadable: {receipt_path}.",
            code="TASKLEDGER_LAYOUT7_RECEIPT_INVALID",
        ) from exc
    plan_data = plan.provider_data.get("migration_plan")
    if not isinstance(plan_data, dict):
        raise ApplyError(
            "Taskledger migration plan evidence is invalid.",
            code="LEDGERMIGRATE_INVALID_PLAN",
        )
    binding_evidence = _layout7_storage_binding_evidence(plan_data)
    source = plan_data.get("source") if isinstance(plan_data, dict) else None
    raw_uuids = source.get("live_task_uuids") if isinstance(source, dict) else None
    raw_backups = receipt.get("backup_paths") if isinstance(receipt, dict) else None
    raw_physical_backups = (
        receipt.get("physical_backups") if isinstance(receipt, dict) else None
    )
    raw_published = (
        receipt.get("published_physical_roots") if isinstance(receipt, dict) else None
    )
    if (
        context.layout_version not in (6, 7)
        or not isinstance(receipt, dict)
        or receipt.get("status") != "finalizing"
        or not isinstance(source, dict)
        or not isinstance(raw_uuids, list)
        or not all(isinstance(item, str) for item in raw_uuids)
        or receipt.get("storage_bindings") != binding_evidence
        or not isinstance(raw_backups, dict)
        or not all(
            isinstance(role, str) and isinstance(path, str)
            for role, path in raw_backups.items()
        )
        or not isinstance(raw_physical_backups, list)
        or not all(isinstance(item, dict) for item in raw_physical_backups)
        or not isinstance(raw_published, list)
        or not all(isinstance(item, str) for item in raw_published)
    ):
        raise ApplyError(
            "Taskledger migration receipt lacks safe finalization state.",
            code="TASKLEDGER_LAYOUT7_RECEIPT_INVALID",
            details={
                "receipt": str(receipt_path),
                "recovery": (
                    "Preserve the project and backups, then inspect this receipt "
                    "before retrying."
                ),
            },
        )
    stage_base = context.mounts["data"].parent / f"{_STAGE_PREFIX}{plan.plan_id[:12]}"
    if stage_base.is_symlink():
        raise ApplyError(
            f"Taskledger migration stage is unsafe: {stage_base}.",
            code="TASKLEDGER_LAYOUT7_STAGE_INVALID",
        )
    if stage_base.exists():
        _assert_stage_marker(stage_base, plan.plan_id, binding_evidence)
        _verify_stage(stage_base, set(raw_uuids))
    return _finish_layout7_finalization(
        context,
        plan,
        receipt_path,
        receipt,
        stage_base,
        set(raw_uuids),
        raw_backups,
        raw_physical_backups,
        raw_published,
    )


def matching_layout7_receipt(
    context: TaskledgerContext, plan: MigrationPlan
) -> Path | None:
    path = context.mounts["data"] / _LAYOUT7_RECEIPT_DIR / f"{plan.plan_id}.json"
    if (
        path.is_symlink()
        or path.parent.is_symlink()
        or path.parent.parent.is_symlink()
        or not path.is_file()
    ):
        return None
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    plan_data = plan.provider_data.get("migration_plan")
    source = plan_data.get("source") if isinstance(plan_data, dict) else None
    if (
        not isinstance(receipt, dict)
        or receipt.get("plan_id") != plan.plan_id
        or receipt.get("status") != "complete"
        or receipt.get("source_fingerprint") != plan.source_fingerprint
        or receipt.get("source_layout_version") != 6
        or receipt.get("target_layout_version") != 7
        or not isinstance(source, dict)
        or receipt.get("reviewed_attribution") != source.get("reviewed_attribution")
    ):
        return None
    inputs = plan.provider_data.get("plan_inputs")
    if isinstance(inputs, dict):
        digest = inputs.get("attribution_map_sha256")
        reviewed = receipt.get("reviewed_attribution")
        if digest is None and reviewed is not None:
            return None
        if digest is not None and (
            not isinstance(reviewed, dict) or reviewed.get("content_sha256") != digest
        ):
            return None
        active_input = inputs.get("active_task")
        target = receipt.get("active_task_target")
        target_uuid = target.get("task_uuid") if isinstance(target, dict) else None
        if active_input == "clear" and target_uuid is not None:
            return None
        if (
            isinstance(active_input, str)
            and active_input != "clear"
            and target_uuid != active_input
        ):
            return None
    return path


def _layout7_repair_error(
    message: str, *, code: str = "TASKLEDGER_LAYOUT7_REPAIR_BLOCKED"
) -> ApplyError:
    return ApplyError(message, code=code)


def _completed_layout7_repair_state(
    context: TaskledgerContext,
    plan: MigrationPlan,
    provider_receipt_path: Path,
    *,
    validate_backups: bool = True,
) -> dict[str, Any]:
    layout = context.ledger_layout
    if context.layout_version != 7 or layout is None:
        raise _layout7_repair_error(
            "Completed layout-7 binding repair requires the resolved current layout."
        )
    if any(
        path.is_symlink()
        for path in (
            provider_receipt_path,
            provider_receipt_path.parent,
            provider_receipt_path.parent.parent,
        )
    ):
        raise _layout7_repair_error(
            "The completed Taskledger provider receipt is unsafe."
        )
    try:
        receipt = json.loads(provider_receipt_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise _layout7_repair_error(
            "The completed Taskledger provider receipt is unreadable."
        ) from exc
    if (
        not isinstance(receipt, dict)
        or receipt.get("plan_id") != plan.plan_id
        or receipt.get("source_fingerprint") != plan.source_fingerprint
        or receipt.get("status") != "complete"
        or receipt.get("target_layout_version") != 7
    ):
        raise _layout7_repair_error(
            "The completed Taskledger receipt does not match this reviewed plan."
        )

    journal_path = _layout7_journal_path(context, plan)
    if any(
        path.is_symlink()
        for path in (journal_path, journal_path.parent, journal_path.parent.parent)
    ):
        raise _layout7_repair_error(
            "The completed Taskledger migration journal is unsafe.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    journal = _load_layout7_journal(journal_path, plan)
    physical_backups = receipt.get("physical_backups")
    published_roots = receipt.get("published_physical_roots")
    backup_paths = receipt.get("backup_paths")
    backup_digests = journal.get("backup_digests")
    if (
        journal.get("status") != "complete"
        or not isinstance(physical_backups, list)
        or not all(isinstance(item, dict) for item in physical_backups)
        or not isinstance(published_roots, list)
        or not all(isinstance(item, str) for item in published_roots)
        or not isinstance(backup_paths, dict)
        or not all(
            isinstance(role, str) and isinstance(path, str)
            for role, path in backup_paths.items()
        )
        or physical_backups != journal.get("physical_backups")
        or published_roots != journal.get("published_physical_roots")
        or backup_paths != journal.get("backup_paths")
        or not isinstance(backup_digests, dict)
        or not all(
            isinstance(root, str) and isinstance(digest, str)
            for root, digest in backup_digests.items()
        )
        or len(set(published_roots)) != len(published_roots)
    ):
        raise _layout7_repair_error(
            "Completed receipt and migration journal evidence is inconsistent.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )

    groups = _mount_groups(context)
    expected_roles = {str(group.root): list(group.logical_roles) for group in groups}
    backup_roots: dict[str, dict[str, Any]] = {}
    for item in physical_backups:
        root = item.get("root")
        if not isinstance(root, str) or root in backup_roots:
            raise _layout7_repair_error(
                "Completed receipt has duplicate or invalid physical-backup roots.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        if item.get("logical_roles") != expected_roles.get(root):
            raise _layout7_repair_error(
                "Completed receipt physical roots differ from current mount topology.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        backup_roots[root] = item
    if (
        set(backup_roots) != set(expected_roles)
        or set(published_roots) != set(backup_roots)
        or set(backup_digests) != set(backup_roots)
    ):
        raise _layout7_repair_error(
            "Completed receipt does not prove publication of every backed-up root.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    if validate_backups:
        _assert_layout7_backups(context, plan, physical_backups, backup_digests)

    plan_data = plan.provider_data.get("migration_plan")
    target = plan_data.get("target") if isinstance(plan_data, dict) else None
    if isinstance(target, dict) and "storage_bindings" in target:
        planned_bindings = target.get("storage_bindings")
        if (
            not isinstance(planned_bindings, list)
            or receipt.get("storage_bindings") != planned_bindings
            or journal.get("storage_bindings") != planned_bindings
        ):
            raise _layout7_repair_error(
                "Completed binding evidence differs from the reviewed plan.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
    return {
        "receipt": receipt,
        "journal": journal,
        "journal_path": journal_path,
        "physical_backups": physical_backups,
        "published_roots": published_roots,
        "backup_digests": backup_digests,
        "backup_roots": set(backup_roots),
    }


def _current_layout7_binding_evidence(
    context: TaskledgerContext,
    state: dict[str, Any],
    *,
    extra_allowed_errors: set[str] | None = None,
) -> list[dict[str, Any]]:
    layout = context.ledger_layout
    assert layout is not None
    current: list[dict[str, Any]] = []
    missing: dict[str, Any] = {}
    for name, mount in sorted(layout.mounts.items()):
        root = str(mount.path)
        if root not in state["backup_roots"] or root not in state["published_roots"]:
            raise _layout7_repair_error(
                f"Mount {name!r} is not owned by the completed migration receipt."
            )
        if mount.path.is_symlink() or not mount.path.is_dir():
            raise _layout7_repair_error(
                f"Migration-owned mount {name!r} is missing or unsafe."
            )
        marker = mount.path / ".ledger-project.toml"
        marker_existed = marker.exists() or marker.is_symlink()
        action = "initialize"
        marker_sha256: str | None = None
        marker_mode: int | None = None
        if marker_existed:
            if marker.is_symlink() or not marker.is_file():
                raise _layout7_repair_error(
                    f"Existing binding marker is unsafe for mount {name!r}.",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                )
            validation = validate_storage_binding(mount)
            if not validation.valid:
                raise _layout7_repair_error(
                    f"Existing binding marker conflicts with mount {name!r}: "
                    f"{validation.reason}",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                )
            action = "preserve"
            marker_sha256 = hashlib.sha256(marker.read_bytes()).hexdigest()
            marker_mode = stat.S_IMODE(marker.stat().st_mode)
        else:
            missing[name] = mount
        expected = StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid=layout.project_uuid,
            project_name=None,
            tool=layout.ledger_name,
            mount=name,
            storage=cast(BindingStorage, mount.storage),
        )
        current.append(
            {
                "mount": name,
                "root": root,
                "marker_path": str(marker),
                "expected_binding": storage_binding_to_mapping(expected),
                "action": action,
                "before_sha256": marker_sha256,
                "before_mode": marker_mode,
            }
        )

    allowed_errors = set(extra_allowed_errors or ())
    for mount in missing.values():
        validation = validate_storage_binding(mount)
        if validation.reason != f"unbound non-empty storage directory {mount.path}":
            continue
        owner_names = [
            name for name, actual in layout.mounts.items() if actual.path == mount.path
        ]
        owner = f"mount {', '.join(owner_names)}"
        allowed_errors.add(
            f"Ledgercore storage binding invalid for {owner} at {mount.path}: "
            f"{validation.reason}"
        )
    errors = verify_taskledger_layout7(context)
    if any(error not in allowed_errors for error in errors):
        raise _layout7_repair_error(
            "Completed Taskledger content is not safe for binding-only repair.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
        )
    return current


def _validate_binding_repair_rows(
    saved_bindings: list[dict[str, Any]], current_bindings: list[dict[str, Any]]
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    if not all(isinstance(item.get("mount"), str) for item in saved_bindings):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal has invalid mount identifiers.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    saved_by_mount: dict[str, dict[str, Any]] = {
        item["mount"]: item for item in saved_bindings
    }
    current_by_mount = {item["mount"]: item for item in current_bindings}
    if len(saved_by_mount) != len(saved_bindings) or set(saved_by_mount) != set(
        current_by_mount
    ):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal has incomplete marker evidence.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    for name, saved in saved_by_mount.items():
        current = current_by_mount[name]
        if any(
            saved.get(key) != current.get(key)
            for key in ("root", "marker_path", "expected_binding")
        ):
            raise _layout7_repair_error(
                f"Binding-repair evidence changed for mount {name!r}.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
        action = saved.get("action")
        if action == "preserve":
            unchanged = (
                current.get("action") == "preserve"
                and saved.get("before_sha256") == current.get("before_sha256")
                and saved.get("before_mode") == current.get("before_mode")
            )
            if not unchanged:
                raise _layout7_repair_error(
                    f"Preserved binding changed for mount {name!r}.",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                )
        elif action == "initialize":
            unchanged = (
                saved.get("before_sha256") is None
                and saved.get("before_mode") is None
                and current.get("action") in {"initialize", "preserve"}
            )
            if not unchanged:
                raise _layout7_repair_error(
                    f"Repair target changed for mount {name!r}.",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                )
        else:
            raise _layout7_repair_error(
                "Taskledger binding-repair journal has an invalid action.",
                code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
            )
    initialize_names = {
        name
        for name, binding in saved_by_mount.items()
        if binding.get("action") == "initialize"
    }
    return current_by_mount, initialize_names


def _load_layout7_binding_repair_journal(
    path: Path,
    plan: MigrationPlan,
    provider_receipt_path: Path,
    state: dict[str, Any],
    current_bindings: list[dict[str, Any]],
) -> dict[str, Any] | None:
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file():
        raise _layout7_repair_error(
            "Taskledger binding-repair journal is unsafe.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    try:
        saved = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise _layout7_repair_error(
            "Taskledger binding-repair journal is unreadable.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        ) from exc
    if (
        not isinstance(saved, dict)
        or saved.get("schema_version") != 1
        or saved.get("object_type") != "taskledger_layout7_binding_repair"
        or saved.get("plan_id") != plan.plan_id
        or saved.get("source_fingerprint") != plan.source_fingerprint
        or saved.get("provider_receipt") != str(provider_receipt_path)
        or saved.get("migration_journal") != str(state["journal_path"])
        or saved.get("physical_backups") != state["physical_backups"]
        or saved.get("published_physical_roots") != state["published_roots"]
        or saved.get("backup_digests") != state["backup_digests"]
        or saved.get("status") not in {"prepared", "complete"}
    ):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal is not bound to this receipt.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    saved_bindings = saved.get("bindings")
    if not isinstance(saved_bindings, list) or not all(
        isinstance(item, dict) for item in saved_bindings
    ):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal has invalid marker evidence.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    current_by_mount, initialize_names = _validate_binding_repair_rows(
        saved_bindings, current_bindings
    )
    repaired = saved.get("repaired_mounts")
    if (
        not isinstance(repaired, list)
        or not all(isinstance(name, str) for name in repaired)
        or len(set(repaired)) != len(repaired)
        or not set(repaired).issubset(initialize_names)
    ):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal has invalid progress.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    if saved.get("status") == "complete" and (
        set(repaired) != initialize_names
        or any(
            current_by_mount[name].get("action") != "preserve"
            for name in initialize_names
        )
    ):
        raise _layout7_repair_error(
            "Completed binding-repair journal no longer matches the mount markers.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    return saved


def repair_completed_layout7_bindings(
    context: TaskledgerContext,
    plan: MigrationPlan,
    provider_receipt_path: Path,
) -> dict[str, Any]:
    if context.ledger_layout is None:
        return {
            "repair_performed": False,
            "repaired_mounts": [],
            "repair_journal_path": None,
        }
    state = _completed_layout7_repair_state(context, plan, provider_receipt_path)
    current_bindings = _current_layout7_binding_evidence(context, state)
    repair_path = (
        context.config_path.parent
        / _LAYOUT7_BINDING_REPAIR_DIR
        / f"{plan.plan_id}.json"
    )
    if any(
        path.is_symlink() for path in (repair_path.parent, repair_path.parent.parent)
    ):
        raise _layout7_repair_error(
            "Taskledger binding-repair journal path is unsafe.",
            code="TASKLEDGER_LAYOUT7_JOURNAL_INVALID",
        )
    repair_journal = _load_layout7_binding_repair_journal(
        repair_path, plan, provider_receipt_path, state, current_bindings
    )
    if repair_journal is not None and repair_journal["status"] == "complete":
        return {
            "repair_performed": False,
            "repaired_mounts": repair_journal["repaired_mounts"],
            "repair_journal_path": str(repair_path),
            "bindings": repair_journal["bindings"],
        }
    if repair_journal is None:
        initialize_names = [
            row["mount"] for row in current_bindings if row["action"] == "initialize"
        ]
        if not initialize_names:
            return {
                "repair_performed": False,
                "repaired_mounts": [],
                "repair_journal_path": None,
            }
        repair_journal = {
            "schema_version": 1,
            "object_type": "taskledger_layout7_binding_repair",
            "status": "prepared",
            "plan_id": plan.plan_id,
            "source_fingerprint": plan.source_fingerprint,
            "provider_receipt": str(provider_receipt_path),
            "migration_journal": str(state["journal_path"]),
            "physical_backups": state["physical_backups"],
            "published_physical_roots": state["published_roots"],
            "backup_digests": state["backup_digests"],
            "bindings": current_bindings,
            "repaired_mounts": [],
        }
    repair_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(repair_path, _json_text(repair_journal))
    repaired = list(repair_journal["repaired_mounts"])
    repair_performed = True
    layout = context.ledger_layout
    assert layout is not None
    for row in repair_journal["bindings"]:
        name = row["mount"]
        if row["action"] != "initialize":
            continue
        mount = layout.mounts[name]
        marker = mount.path / ".ledger-project.toml"
        if not marker.exists():
            try:
                initialize_storage_binding(mount, require_empty=False)
            except StorageBindingError as exc:
                raise _layout7_repair_error(
                    f"Unable to initialize binding for mount {name!r}: {exc}",
                    code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
                ) from exc
        if not validate_storage_binding(mount).valid:
            raise _layout7_repair_error(
                f"Repaired binding is invalid for mount {name!r}.",
                code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
            )
        if name not in repaired:
            repaired.append(name)
            repair_journal["repaired_mounts"] = repaired
            atomic_write_text(repair_path, _json_text(repair_journal))
    if verify_taskledger_layout7(context):
        raise _layout7_repair_error(
            "Taskledger binding repair did not produce a healthy layout-7 project.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
        )
    repair_journal["status"] = "complete"
    repair_journal["repaired_mounts"] = repaired
    atomic_write_text(repair_path, _json_text(repair_journal))
    return {
        "repair_performed": repair_performed,
        "repaired_mounts": repaired,
        "repair_journal_path": str(repair_path),
        "bindings": repair_journal["bindings"],
    }
