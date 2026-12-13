"""Read-only evidence collection for Taskledger layout-6 plans."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import yaml
from ledgercore import parse_uuid7
from ledgercore.frontmatter import read_front_matter_document

from ....errors import PlanError
from ....models import ProviderPlanResult
from ..context import TaskledgerContext
from .layout6_attribution import (
    ReviewedLayout6Attributions,
    load_layout6_attribution_map_bytes,
    load_layout6_task_identity_groups_bytes,
    render_layout6_attribution_template,
    write_layout6_attribution_template,
)
from .layout6_branch_layout import Layout6Namespace, discover_layout6_source
from .layout6_identity_resolution import (
    Layout6IdentityResolver,
    reference_blocker,
)
from .layout6_mixed_recovery import plan_completed_receipt_recovery
from .layout6_mount_topology import (
    PhysicalMountGroup,
    discover_physical_mount_groups,
    fingerprint_physical_mount_groups,
    managed_replacement_candidates,
)
from .layout6_primary import (
    collect_introductions,
    collect_releases,
    reconcile_duplicate_identities,
    reviewable_task_identity_groups,
    reviewed_task_identity_reallocations,
    scan_layout6_tasks,
    task_bundle_fingerprint,
)
from .layout6_root_overlay import (
    ROOT_OVERLAY_REF,
    root_overlay_namespace,
    runtime_control_choices,
    summarize_root_overlay,
)
from .layout6_secondary_merge import _inspect_secondary_state


def _read_event_identity_history(
    ledger_dir: Path,
) -> tuple[dict[str, dict[str, object]], list[dict[str, object]]]:
    directory = ledger_dir / "_recovery" / "event-identity-history"
    history: dict[str, dict[str, object]] = {}
    blockers: list[dict[str, object]] = []
    if not directory.exists() and not directory.is_symlink():
        return history, blockers
    if directory.is_symlink() or not directory.is_dir():
        return history, [
            {"code": "invalid_event_identity_history_path", "path": str(directory)}
        ]

    expected_keys = {
        "schema_version",
        "object_type",
        "status",
        "transaction_id",
        "plan_id",
        "completed_at",
        "prior_receipt_sha256",
        "mappings",
    }
    for path in sorted(directory.glob("*.json")):
        try:
            if path.is_symlink() or not path.is_file():
                raise ValueError("History path is not a regular file.")
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                raise TypeError("History metadata must be a mapping.")
            schema_version = payload.get("schema_version")
            mappings = payload.get("mappings")
            if (
                set(payload) != expected_keys
                or not isinstance(schema_version, int)
                or isinstance(schema_version, bool)
                or schema_version not in {1, 2}
                or payload.get("object_type") != "task_event_identity_attribution"
                or payload.get("status") != "complete"
                or payload.get("transaction_id") != path.stem
                or not _is_sha256(payload.get("plan_id"))
                or not _is_sha256(payload.get("prior_receipt_sha256"))
                or not isinstance(mappings, list)
            ):
                raise ValueError("History metadata is invalid.")
            transaction_uuid = parse_uuid7(path.stem)
            if str(transaction_uuid) != path.stem:
                raise ValueError("History transaction ID is not a canonical UUIDv7.")
            _aware_timestamp(payload.get("completed_at"))
            file_mappings: list[dict[str, object]] = []
            seen_event_ids: set[str] = set()
            for raw_mapping in mappings:
                mapping = _validate_event_identity_history_mapping(
                    raw_mapping, schema_version
                )
                event_id = str(mapping["event_id"])
                if event_id in seen_event_ids:
                    raise ValueError("History contains a duplicate event ID.")
                seen_event_ids.add(event_id)
                file_mappings.append(mapping)
            has_reviewed_mapping = any(
                item["basis"] == "operator_reviewed_mapping" for item in file_mappings
            )
            if (schema_version == 2) != has_reviewed_mapping:
                raise ValueError("History schema version does not match its mappings.")
            status = _event_history_transaction_status(ledger_dir, path.stem)
            if status in {
                "prepared",
                "rollback_in_progress",
                "rollback_incomplete",
                "rolled_back",
            }:
                continue
            for mapping in file_mappings:
                event_id = str(mapping["event_id"])
                existing = history.get(event_id)
                if (
                    existing is not None
                    and existing["task_uuid"] != mapping["task_uuid"]
                ):
                    raise ValueError(
                        "Conflicting history entries reference this event ID."
                    )
                history[event_id] = mapping
        except (OSError, ValueError, TypeError, yaml.YAMLError) as exc:
            blockers.append(
                {
                    "code": "invalid_event_identity_history",
                    "path": str(path),
                    "message": str(exc),
                }
            )
    return history, blockers


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _aware_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise TypeError("Timestamp is missing.")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Timestamp must include a timezone.")
    return parsed


def _legacy_task_number(value: object) -> int | None:
    if not isinstance(value, str) or not value.startswith("task-"):
        return None
    suffix = value[5:]
    if not suffix.isdigit():
        return None
    number = int(suffix)
    return number if number > 0 and f"task-{number:04d}" == value else None


def _valid_history_source_path(value: object) -> bool:
    if not isinstance(value, str) or not value.startswith("tasks/") or "\\" in value:
        return False
    path = PurePosixPath(value)
    return (
        not path.is_absolute()
        and path.as_posix() == value
        and all(part not in {"", ".", ".."} for part in path.parts)
    )


def _validate_event_identity_history_mapping(
    value: object, schema_version: int
) -> dict[str, object]:
    if not isinstance(value, dict):
        raise TypeError("History mapping is invalid.")
    basis = value.get("basis")
    mapping_keys = {
        "event_id",
        "task_uuid",
        "task_id_at_recovery",
        "source_legacy_task_id",
        "basis",
    }
    reviewed_keys = mapping_keys | {
        "source_path",
        "source_fingerprint",
        "event_map_sha256",
        "event_map_schema_version",
    }
    expected_keys = (
        reviewed_keys if basis == "operator_reviewed_mapping" else mapping_keys
    )
    event_id = value.get("event_id")
    task_uuid_value = value.get("task_uuid")
    task_id = value.get("task_id_at_recovery")
    legacy_id = value.get("source_legacy_task_id")
    allowed_bases = {
        "explicit_uuid",
        "before_candidate_creation",
        "reviewed_candidate_boundary",
        "operator_reviewed_mapping",
        "candidate_generation_interval",
    }
    try:
        task_uuid = (
            parse_uuid7(task_uuid_value) if isinstance(task_uuid_value, str) else None
        )
    except ValueError:
        task_uuid = None
    if (
        set(value) != expected_keys
        or not isinstance(event_id, str)
        or not event_id.strip()
        or task_uuid is None
        or str(task_uuid) != task_uuid_value
        or _legacy_task_number(task_id) is None
        or _legacy_task_number(legacy_id) is None
        or not isinstance(basis, str)
        or basis not in allowed_bases
        or (basis == "operator_reviewed_mapping" and schema_version != 2)
    ):
        raise ValueError("History mapping values are invalid.")
    result: dict[str, object] = {
        "event_id": event_id,
        "task_uuid": str(task_uuid),
        "task_id_at_recovery": task_id,
        "source_legacy_task_id": legacy_id,
        "basis": basis,
    }
    if basis == "operator_reviewed_mapping":
        event_map_schema_version = value.get("event_map_schema_version")
        if (
            not _valid_history_source_path(value.get("source_path"))
            or not _is_sha256(value.get("source_fingerprint"))
            or not _is_sha256(value.get("event_map_sha256"))
            or not isinstance(event_map_schema_version, int)
            or isinstance(event_map_schema_version, bool)
            or event_map_schema_version not in {1, 2}
        ):
            raise ValueError("Reviewed event identity history provenance is invalid.")
        result.update(
            {
                "source_path": value["source_path"],
                "source_fingerprint": value["source_fingerprint"],
                "event_map_sha256": value["event_map_sha256"],
                "event_map_schema_version": event_map_schema_version,
            }
        )
    return result


def _event_history_transaction_status(ledger_dir: Path, transaction_id: str) -> str:
    known_statuses = {
        "prepared",
        "complete",
        "rolled_back",
        "rollback_incomplete",
        "rollback_in_progress",
    }
    archive = (
        ledger_dir / "_recovery" / "mixed-layout-journals" / f"{transaction_id}.json"
    )
    active = ledger_dir / "task-directory-migration-v5-to-v6.json"
    for path in (archive, active):
        if path.is_symlink():
            raise ValueError(f"Recovery journal is a symlink: {path}.")
        if not path.exists():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError(f"Recovery journal is invalid: {path}.") from exc
        if not isinstance(payload, dict):
            raise TypeError(f"Recovery journal must be a mapping: {path}.")
        if path == active and payload.get("transaction_id") != transaction_id:
            continue
        if payload.get("transaction_id") != transaction_id:
            raise ValueError(f"Recovery journal transaction does not match: {path}.")
        status = payload.get("status")
        if not isinstance(status, str) or status not in known_statuses:
            raise ValueError(f"Recovery journal status is invalid: {path}.")
        return status
    return "replaced"


def _active_task_candidates(
    selected_ref: str,
    namespaces: tuple[Layout6Namespace, ...],
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    candidates: list[dict[str, object]] = []
    blockers: list[dict[str, object]] = []
    for namespace in namespaces:
        path = namespace.active_task_path
        if path.is_symlink():
            blockers.append({"code": "symlink_source", "path": str(path)})
            continue
        if not path.exists():
            continue
        try:
            payload = yaml.safe_load(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                raise TypeError("Active task state must be a mapping.")
            if payload.get("object_type") != "active_task":
                raise ValueError("Active task object_type is invalid.")
            schema_version = payload.get("schema_version")
            if (
                not isinstance(schema_version, int)
                or isinstance(schema_version, bool)
                or schema_version != 1
            ):
                raise ValueError("Active task schema_version is invalid.")
            if "file_version" in payload and payload["file_version"] != "v2":
                raise ValueError("Active task file_version is unsupported.")
            task_id = payload.get("task_id")
            task_uuid = payload.get("task_uuid")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError("Active task task_id is missing or invalid.")
            if task_uuid is not None and not isinstance(task_uuid, str):
                raise ValueError("Active task task_uuid is invalid.")
        except (OSError, ValueError, UnicodeError, yaml.YAMLError) as exc:
            blockers.append(
                {
                    "code": "invalid_active_task",
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                    "message": str(exc),
                }
            )
            continue
        resolution = resolver.resolve(namespace.ref, task_id, task_uuid)
        if resolution.task_uuid is None or resolution.task_uuid not in aliases:
            blockers.append(
                reference_blocker(
                    resolution,
                    source_scope=namespace.ref,
                    path=path,
                    field="task_id",
                    task_id=task_id,
                    task_uuid=task_uuid,
                )
            )
            continue
        candidates.append(
            {
                "source_ledger_ref": namespace.ref,
                "path": str(path),
                "task_uuid": str(resolution.task_uuid),
                "task_id": aliases[resolution.task_uuid],
                "selected": namespace.ref == selected_ref,
            }
        )
    return candidates, blockers


def _review_ambiguous_active_task_references(
    blockers: list[dict[str, object]],
    override: str | None,
    source_fingerprint: str,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    if override is None:
        return [], blockers
    selected_uuid: UUID | None = None
    if override != "clear":
        try:
            selected_uuid = parse_uuid7(override)
        except ValueError:
            return [], blockers
        if str(selected_uuid) != override:
            return [], blockers

    reviewed: list[dict[str, object]] = []
    remaining: list[dict[str, object]] = []
    for blocker in blockers:
        candidate_uuids = blocker.get("candidate_task_uuids")
        if (
            blocker.get("code") != "ambiguous_task_alias_reference"
            or blocker.get("field") != "task_id"
            or not isinstance(candidate_uuids, list)
            or not all(isinstance(item, str) for item in candidate_uuids)
            or (
                override != "clear"
                and selected_uuid is not None
                and str(selected_uuid) not in candidate_uuids
            )
        ):
            remaining.append(blocker)
            continue
        reviewed.append(
            {
                "source_ledger_ref": blocker.get("source_ledger_ref"),
                "path": blocker.get("path"),
                "stored_task_id": blocker.get("task_id"),
                "stored_task_uuid": blocker.get("task_uuid"),
                "candidate_task_uuids": candidate_uuids,
                "source_fingerprint": source_fingerprint,
                "decision": "clear" if override == "clear" else "rebind",
                "target_task_uuid": (
                    str(selected_uuid) if selected_uuid is not None else None
                ),
            }
        )
    return reviewed, remaining


def _select_active_task(
    candidates: list[dict[str, object]],
    blockers: list[dict[str, object]],
    aliases: dict[UUID, str],
    override: str | None,
) -> dict[str, object] | None:
    if override == "clear":
        return None
    if override is not None:
        try:
            task_uuid = parse_uuid7(override)
        except ValueError:
            blockers.append({"code": "invalid_active_task_override", "value": override})
            return None
        if str(task_uuid) != override or task_uuid not in aliases:
            blockers.append(
                {"code": "unknown_active_task_override", "task_uuid": override}
            )
            return None
        return {
            "task_uuid": str(task_uuid),
            "task_id": aliases[task_uuid],
            "selected_by": "explicit",
        }

    selected_candidates = [item for item in candidates if item["selected"] is True]
    if selected_candidates:
        return {**selected_candidates[0], "selected_by": "selected_ledger_ref"}
    if len(candidates) == 1:
        return {**candidates[0], "selected_by": "sole_candidate"}
    if len(candidates) > 1:
        blockers.append(
            {
                "code": "ambiguous_active_task",
                "candidates": candidates,
            }
        )
    return None


def _read_layout6_lock_status(path: Path, now: datetime) -> str:
    if path.is_symlink():
        raise ValueError("Symlink lock is unsafe.")
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or payload.get("object_type") != "lock":
        raise ValueError("Lock data is not a lock mapping.")
    schema_version = payload.get("schema_version")
    if (
        not isinstance(schema_version, int)
        or isinstance(schema_version, bool)
        or schema_version > 1
    ):
        raise ValueError("Lock schema_version is invalid.")
    if "file_version" in payload and payload["file_version"] != "v2":
        raise ValueError("Lock file_version is unsupported.")
    stage = payload.get("stage")
    if stage is None:
        stage = {
            "planning": "planning",
            "implementation": "implementing",
            "validation": "validating",
        }.get(str(payload.get("run_type", "")))
    if stage not in {"planning", "implementing", "validating"}:
        raise ValueError("Lock stage is invalid.")
    for field in ("lock_id", "task_id", "run_id", "created_at", "reason"):
        if not isinstance(payload.get(field), str) or not payload[field]:
            raise ValueError(f"Lock {field} is missing or invalid.")
    expires_at = payload.get("expires_at")
    if expires_at is None:
        return "active"
    if not isinstance(expires_at, str):
        raise TypeError("Lock expiration is invalid.")
    return "expired" if _aware_timestamp(expires_at) < now else "active"


def _inspect_locks(
    namespaces: tuple[Layout6Namespace, ...], shared_locks_dir: Path
) -> dict[str, object]:
    sources: dict[Path, str] = {}
    for namespace in namespaces:
        if namespace.locks_dir.exists():
            for path in namespace.locks_dir.glob("*.yaml"):
                sources[path] = namespace.ref
        if namespace.tasks_dir.exists():
            for path in namespace.tasks_dir.glob("*/lock.yaml"):
                sources.setdefault(path, namespace.ref)
    if shared_locks_dir.exists():
        for path in shared_locks_dir.glob("*.yaml"):
            sources[path] = ROOT_OVERLAY_REF

    active: list[str] = []
    malformed: list[str] = []
    candidates: list[dict[str, str]] = []
    expired = 0
    now = datetime.now(timezone.utc)
    ordered_sources = sorted(sources.items(), key=lambda item: (str(item[0]), item[1]))
    for path, source_ref in ordered_sources:
        candidate = {"source_ledger_ref": source_ref, "path": str(path)}
        try:
            status = _read_layout6_lock_status(path, now)
            candidate["status"] = status
            if status == "expired":
                expired += 1
            else:
                active.append(str(path))
        except (OSError, ValueError, TypeError, UnicodeError, yaml.YAMLError) as exc:
            malformed.append(f"{path}: {exc}")
            candidate["status"] = "malformed"
            candidate["message"] = str(exc)
        candidates.append(candidate)
    return {
        "selection_rule": [
            "scan_all_namespace_and_task_locks",
            "scan_root_overlay_locks",
            "no_single_source_selected",
            "active_or_malformed_blocks_migration",
        ],
        "lock_file_count": len(sources),
        "active_count": len(active),
        "expired_count": expired,
        "malformed_count": len(malformed),
        "active": active,
        "malformed": malformed,
        "candidates": candidates,
    }


def _task_relationship_blockers(
    inventory: Any, introductions: dict[tuple[str, str], str]
) -> tuple[int, list[dict[str, object]]]:
    blockers: list[dict[str, object]] = []
    relationship_count = 0
    relation_fields = (
        "parent_task_id",
        "boundary_task_id",
        "required_task_id",
        "previous_task_id",
        "related_task_id",
    )
    for task in inventory.tasks:
        try:
            _files, task_blockers = task_bundle_fingerprint(
                task,
                inventory.project_aliases,
                inventory.resolver,
                introductions,
            )
            blockers.extend(task_blockers)
            for path in sorted(task.path.rglob("*.md")):
                if path.is_symlink():
                    continue
                metadata, _body = read_front_matter_document(path)
                for relation_key in relation_fields:
                    uuid_key = relation_key.removesuffix("_id") + "_uuid"
                    if (
                        metadata.get(relation_key) is not None
                        or metadata.get(uuid_key) is not None
                    ):
                        relationship_count += 1
        except Exception as exc:  # noqa: BLE001
            blockers.append(
                {
                    "code": "invalid_task_bundle",
                    "source_ledger_ref": task.namespace.ref,
                    "path": str(task.path),
                    "task_uuid": str(task.task_uuid),
                    "message": str(exc),
                }
            )
    return relationship_count, blockers


def _layout6_source_summary(
    *,
    source: Any,
    namespaces: tuple[Layout6Namespace, ...],
    inventory: Any,
    introduction_map: dict[tuple[str, str], str],
    introduction_slug_map: dict[tuple[str, str], str],
    introduction_deduplications: list[dict[str, object]],
    task_deduplications: list[dict[str, object]],
    tombstone_deduplications: list[dict[str, object]],
    releases: Any,
    release_deduplications: list[dict[str, object]],
    repo_registry_content: bytes | None,
    repo_registry_deduplications: list[dict[str, object]],
    lock_summary: dict[str, object],
    candidates: list[dict[str, object]],
    selected_active: dict[str, object] | None,
    event_assessment: Any,
    snapshot_assessment: Any,
    event_deduplications: list[dict[str, object]],
    agent_log_deduplications: list[dict[str, object]],
    snapshot_deduplications: list[dict[str, object]],
    event_count: int,
    global_event_count: int,
    agent_log_count: int,
    snapshot_count: int,
    physical_groups: tuple[PhysicalMountGroup, ...],
    source_fingerprint: str,
    attribution_data: ReviewedLayout6Attributions | None,
    relationship_count: int,
    root_overlay: dict[str, object],
    event_identity_history: dict[str, dict[str, object]],
    control_choices: list[dict[str, object]],
    control_warnings: list[dict[str, object]],
    task_identity_candidates: list[dict[str, object]],
) -> tuple[dict[str, object], list[object]]:
    alias_mapping = [
        {
            "source_ledger_ref": claim.source_scope,
            "old_task_id": claim.alias,
            "task_uuid": str(claim.task_uuid),
            "new_task_id": inventory.project_aliases[claim.task_uuid],
            "claim_strength": claim.strength,
            "source_path": str(claim.source_path),
        }
        for claim in inventory.resolver.claims
    ]
    intro_remaps = [
        {
            "source_ledger_ref": ref,
            "old_intro_ref": old_ref,
            "new_intro_id": introduction_map[(ref, old_ref)],
            "new_intro_slug": slug,
        }
        for (ref, old_ref), slug in sorted(introduction_slug_map.items())
    ]
    reviewable_events = [
        item
        for item in event_assessment.unresolved_events
        if item.get("code") == "ambiguous_task_alias_reference"
    ]
    reviewable_snapshots = [
        item
        for item in snapshot_assessment.blockers
        if item.get("code") == "ambiguous_workspace_snapshot_owner"
    ]
    attribution_remediation = None
    if reviewable_events or reviewable_snapshots or task_identity_candidates:
        attribution_remediation = {
            "event_count": len(reviewable_events),
            "workspace_snapshot_count": len(reviewable_snapshots),
            "task_identity_group_count": len(task_identity_candidates),
            "template_command": (
                "ledgermigrate attribution-template --tool taskledger "
                "--project PROJECT --output PATH"
            ),
            "plan_command": (
                "ledgermigrate plan --tool taskledger --input-file attribution_map=PATH"
            ),
        }
    summary: dict[str, object] = {
        "layout_version": 6,
        "source_fingerprint": source_fingerprint,
        "reviewable_task_identity_groups": task_identity_candidates,
        "reviewed_attribution": (
            attribution_data.summary() if attribution_data is not None else None
        ),
        "attribution_remediation": attribution_remediation,
        "physical_mount_groups": [
            {"root": str(group.root), "logical_roles": list(group.logical_roles)}
            for group in physical_groups
        ],
        "active_task_selection_rule": [
            "explicit_override",
            "selected_ledger_ref",
            "sole_candidate",
            "ambiguous_candidates_block",
        ],
        "root_overlay": root_overlay,
        "runtime_control_choices": control_choices,
        "event_identity_history": [
            {"event_id": event_id, "mapping": mapping}
            for event_id, mapping in sorted(event_identity_history.items())
        ],
        "selected_ledger_ref": source.selected_ref,
        "ledger_refs": list(source.refs),
        "task_count_by_ref": {
            namespace.ref: sum(
                task.namespace.ref == namespace.ref for task in inventory.tasks
            )
            for namespace in namespaces
        },
        "task_uuid_count": len({item.task_uuid for item in inventory.identities}),
        "tombstone_reserved_count": len(
            {
                item.task_uuid
                for item in inventory.identities
                if item.state in {"tombstone", "reserved"}
            }
        ),
        "alias_mapping": alias_mapping,
        "alias_collisions": inventory.resolver.collisions(),
        "task_bundle_deduplications": task_deduplications,
        "tombstone_deduplications": tombstone_deduplications,
        "introduction_remaps": intro_remaps,
        "introduction_deduplications": introduction_deduplications,
        "release_versions": list(releases.summaries),
        "release_deduplications": release_deduplications,
        "repo_registry_present": repo_registry_content is not None,
        "repo_registry_sha256": (
            hashlib.sha256(repo_registry_content).hexdigest()
            if repo_registry_content is not None
            else None
        ),
        "repo_registry_deduplications": repo_registry_deduplications,
        "active_task_candidates": candidates,
        "active_task_target": selected_active,
        "displaced_active_task_candidates": [
            item
            for item in candidates
            if selected_active is not None
            and item.get("task_uuid") != selected_active.get("task_uuid")
        ],
        "locks": lock_summary,
        "event_count": event_count,
        "global_event_count": global_event_count,
        "event_resolution_summary": event_assessment.resolution_summary(),
        "event_resolutions": [
            {
                "source_ledger_ref": item.source.source_ledger_ref,
                "relative_path": item.source.relative_path,
                "line_number": item.source.line_number,
                "event_id": item.source.event.event_id,
                "raw_sha256": item.source.raw_sha256,
                "task_uuid": str(item.task_uuid) if item.task_uuid else None,
                "task_id": item.normalized.task_id,
                "basis": item.basis,
                "history_basis": item.history_basis,
            }
            for item in event_assessment.resolved_events
        ],
        "event_deduplications": event_deduplications,
        "unresolved_events": list(event_assessment.unresolved_events),
        "unresolved_event_attributions": list(event_assessment.unresolved_events),
        "reviewable_event_attributions": reviewable_events,
        "agent_log_count": agent_log_count,
        "agent_log_deduplications": agent_log_deduplications,
        "workspace_snapshot_count": snapshot_count,
        "snapshot_resolution_summary": snapshot_assessment.resolution_summary(),
        "workspace_snapshot_resolution_summary": (
            snapshot_assessment.resolution_summary()
        ),
        "workspace_snapshot_resolutions": [
            {
                "source_ledger_ref": item.source.source_ledger_ref,
                "relative_path": item.source.relative_path,
                "source_sha256": item.source.source_sha256,
                "legacy_task_id": item.source.legacy_task_id,
                "payload_task_uuid": (
                    str(item.source.payload_task_uuid)
                    if item.source.payload_task_uuid is not None
                    else None
                ),
                "task_uuid": str(item.task_uuid),
                "basis": item.basis,
                "referenced_by": [
                    {
                        "owner_task_uuid": str(reference.owner_task_uuid),
                        "owner_source_ledger_ref": reference.owner_source_ledger_ref,
                        "run_path": str(reference.run_path),
                        "workspace_snapshot_ref": reference.workspace_snapshot_ref,
                    }
                    for reference in item.source.referenced_by
                ],
            }
            for item in snapshot_assessment.resolved_snapshots
        ],
        "snapshot_deduplications": snapshot_deduplications,
        "unresolved_workspace_snapshots": list(snapshot_assessment.blockers),
        "unresolved_workspace_snapshot_attributions": list(
            snapshot_assessment.blockers
        ),
        "reviewable_workspace_snapshot_attributions": reviewable_snapshots,
        "relationship_rewrite_count": relationship_count,
    }
    warnings: list[object] = [
        "Retain layout-6 namespaces as provenance; layout 7 is active after commit."
    ]
    warnings.extend(control_warnings)
    warnings.extend(sorted(inventory.resolver.reference_warnings, key=str))
    return summary, warnings


def build_layout6_provider_plan(
    context: TaskledgerContext,
    *,
    active_task: str | None,
    attribution_map_content: bytes | None,
) -> ProviderPlanResult:
    source = discover_layout6_source(
        context.mounts["data"],
        context.mounts["logs"],
        context.mounts["indexes"],
        context.mounts["runtime"],
    )
    overlay = root_overlay_namespace(
        SimpleNamespace(
            data_root=context.mounts["data"],
            logs_root=context.mounts["logs"],
            runtime_root=context.mounts["runtime"],
            indexes_root=context.mounts["indexes"],
        )
    )
    namespaces = tuple(sorted((*source.namespaces, overlay), key=lambda item: item.ref))
    roots = tuple(
        (name, context.mounts[name]) for name in ("data", "logs", "runtime", "indexes")
    )
    physical_groups, topology_blockers = discover_physical_mount_groups(roots)
    blockers = list(topology_blockers)
    storage_metadata = context.storage_metadata
    if (
        not isinstance(storage_metadata, dict)
        or storage_metadata.get("storage_layout_version") != 6
        or storage_metadata.get("record_schema_version") != 1
        or not isinstance(storage_metadata.get("created_with_taskledger"), str)
        or not isinstance(storage_metadata.get("created_at"), str)
    ):
        blockers.append({"code": "invalid_storage_metadata"})
    source_digest = fingerprint_physical_mount_groups(physical_groups, blockers)
    source_fingerprint = f"sha256:{source_digest}"

    completed_receipt_recovery = plan_completed_receipt_recovery(
        namespaces, context.project_uuid, project_root=context.project_root
    )
    blockers.extend(completed_receipt_recovery.blockers)
    reallocated_task_uuids = {
        item.path: item.task_uuid for item in completed_receipt_recovery.reallocated
    }
    initial_inventory = scan_layout6_tasks(
        namespaces, context.project_uuid, reallocated_task_uuids
    )
    task_identity_candidates = reviewable_task_identity_groups(initial_inventory)
    inventory = initial_inventory
    if attribution_map_content is not None:
        reviewed_task_identity_groups = load_layout6_task_identity_groups_bytes(
            attribution_map_content,
            source_label="embedded reviewed layout-6 attribution map",
            source_fingerprint=source_fingerprint,
            task_identity_candidates=task_identity_candidates,
        )
        if reviewed_task_identity_groups:
            identity_reallocations, uuid_alias_mappings = (
                reviewed_task_identity_reallocations(
                    initial_inventory,
                    [decision.to_dict() for decision in reviewed_task_identity_groups],
                )
            )
            inventory = scan_layout6_tasks(
                namespaces,
                context.project_uuid,
                {**reallocated_task_uuids, **identity_reallocations},
                uuid_alias_mappings,
            )
    blockers.extend(inventory.blockers)
    blockers.extend(
        {
            "code": "incomplete_task_bundle",
            "source_ledger_ref": item.namespace.ref,
            "path": str(item.path),
            "task_uuid": str(item.task_uuid),
        }
        for item in inventory.identities
        if item.state == "incomplete"
    )
    introductions = collect_introductions(namespaces)
    blockers.extend(introductions.blockers)
    task_blockers, task_deduplications, tombstone_deduplications = (
        reconcile_duplicate_identities(inventory, introductions.id_map)
    )
    blockers.extend(task_blockers)
    relationship_count, relationship_blockers = _task_relationship_blockers(
        inventory, introductions.id_map
    )
    blockers.extend(relationship_blockers)
    releases = collect_releases(namespaces, inventory.resolver)
    blockers.extend(releases.blockers)

    repo_registry_content, repo_blockers, repo_registry_deduplications = (
        _inspect_repo_registry(namespaces)
    )
    blockers.extend(repo_blockers)
    lock_summary = _inspect_locks(namespaces, context.mounts["runtime"] / "locks")
    if lock_summary["active_count"] or lock_summary["malformed_count"]:
        blockers.append({"code": "locks_block_migration", **lock_summary})
    candidates, active_blockers = _active_task_candidates(
        source.selected_ref, namespaces, inventory.resolver, inventory.project_aliases
    )
    reviewed_active_pointer_resolution, active_blockers = (
        _review_ambiguous_active_task_references(
            active_blockers, active_task, source_fingerprint
        )
    )
    blockers.extend(active_blockers)
    selected_active = _select_active_task(
        candidates, blockers, inventory.project_aliases, active_task
    )
    if selected_active is not None and reviewed_active_pointer_resolution:
        preferred = next(
            (
                row["path"]
                for row in reviewed_active_pointer_resolution
                if row.get("source_ledger_ref") == source.selected_ref
            ),
            reviewed_active_pointer_resolution[0]["path"],
        )
        selected_active = {**selected_active, "path": preferred}
    event_history, history_blockers = _read_event_identity_history(
        context.config_path.parent
    )
    blockers.extend(history_blockers)
    secondary = _inspect_secondary_state(
        namespaces,
        inventory.tasks,
        inventory.resolver,
        inventory.project_aliases,
        event_history,
    )
    (
        event_count,
        global_event_count,
        agent_log_count,
        snapshot_count,
        secondary_blockers,
        event_deduplications,
        agent_log_deduplications,
        snapshot_deduplications,
        event_assessment,
        snapshot_assessment,
    ) = secondary
    attribution_data = None
    if attribution_map_content is not None:
        attribution_data = load_layout6_attribution_map_bytes(
            attribution_map_content,
            source_label="embedded reviewed layout-6 attribution map",
            source_fingerprint=source_fingerprint,
            unresolved_events=event_assessment.unresolved_events,
            unresolved_snapshots=snapshot_assessment.blockers,
            task_identity_candidates=task_identity_candidates,
        )
        secondary = _inspect_secondary_state(
            namespaces,
            inventory.tasks,
            inventory.resolver,
            inventory.project_aliases,
            event_history,
            attribution_data,
        )
        (
            event_count,
            global_event_count,
            agent_log_count,
            snapshot_count,
            secondary_blockers,
            event_deduplications,
            agent_log_deduplications,
            snapshot_deduplications,
            event_assessment,
            snapshot_assessment,
        ) = secondary
    blockers.extend(secondary_blockers)

    control_choices, control_warnings, control_blockers = runtime_control_choices(
        namespaces, source.selected_ref
    )
    blockers.extend(control_blockers)
    root_overlay = summarize_root_overlay(overlay, inventory.tasks, candidates)
    source_summary, warnings = _layout6_source_summary(
        source=source,
        namespaces=namespaces,
        inventory=inventory,
        introduction_map=introductions.id_map,
        introduction_slug_map=introductions.slug_map,
        introduction_deduplications=list(introductions.deduplications),
        task_deduplications=task_deduplications,
        tombstone_deduplications=tombstone_deduplications,
        releases=releases,
        release_deduplications=list(releases.deduplications),
        repo_registry_content=repo_registry_content,
        repo_registry_deduplications=repo_registry_deduplications,
        lock_summary=lock_summary,
        candidates=candidates,
        selected_active=selected_active,
        event_assessment=event_assessment,
        snapshot_assessment=snapshot_assessment,
        event_deduplications=event_deduplications,
        agent_log_deduplications=agent_log_deduplications,
        snapshot_deduplications=snapshot_deduplications,
        event_count=event_count,
        global_event_count=global_event_count,
        agent_log_count=agent_log_count,
        snapshot_count=snapshot_count,
        relationship_count=relationship_count,
        physical_groups=physical_groups,
        source_fingerprint=source_fingerprint,
        attribution_data=attribution_data,
        root_overlay=root_overlay,
        event_identity_history=event_history,
        task_identity_candidates=task_identity_candidates,
        control_choices=control_choices,
        control_warnings=control_warnings,
    )
    recovery_rows = completed_receipt_recovery.plan_rows()
    for row, item in zip(
        recovery_rows, completed_receipt_recovery.reallocated, strict=True
    ):
        row["proposed_task_id"] = inventory.project_aliases[item.task_uuid]
    source_summary["completed_receipt_reallocations"] = recovery_rows
    source_summary["reviewed_active_pointer_resolution"] = (
        reviewed_active_pointer_resolution
    )
    source_summary["live_task_uuids"] = sorted(
        str(task.task_uuid) for task in inventory.tasks
    )
    target_paths = _target_paths(context)
    replacements = managed_replacement_candidates(physical_groups)
    backup_paths: dict[str, str] = {}
    physical_backups: list[dict[str, object]] = []
    for group in physical_groups:
        backup = group.root.with_name(
            f"{group.root.name}.layout6-backup-{source_digest[:12]}"
        )
        physical_backups.append(
            {
                "root": str(group.root),
                "logical_roles": list(group.logical_roles),
                "backup": str(backup),
            }
        )
        for role in group.logical_roles:
            backup_paths[role] = str(backup)
    active_path = context.mounts["runtime"] / "active-task.yaml"
    managed_deletions = [
        str(active_path) if selected_active is None and active_path.exists() else None
    ]
    managed_deletions = [path for path in managed_deletions if path is not None]
    plan_data: dict[str, object] = {
        "kind": "taskledger_layout_migration_plan",
        "source": source_summary,
        "target": {
            "layout_version": 7,
            "paths": target_paths,
            "managed_replacements": replacements,
            "managed_deletions": managed_deletions,
        },
        "backup_paths": backup_paths,
        "physical_backups": physical_backups,
        "blockers": blockers,
        "warnings": warnings,
    }
    input_content_text = (
        attribution_map_content.decode("utf-8")
        if attribution_map_content is not None
        else None
    )
    provider_data = {
        "ledger_project_uuid": context.project_uuid,
        "mounts": {name: str(path) for name, path in context.mounts.items()},
        "storage_meta": str(context.storage_path),
        "source_fingerprint": source_fingerprint,
        "migration_plan": plan_data,
        "plan_inputs": {
            "active_task": active_task,
            "attribution_map_content": input_content_text,
            "attribution_map_sha256": (
                hashlib.sha256(attribution_map_content).hexdigest()
                if attribution_map_content is not None
                else None
            ),
        },
        "repo_registry_base64": (
            base64.b64encode(repo_registry_content).decode("ascii")
            if repo_registry_content is not None
            else None
        ),
    }
    return ProviderPlanResult(
        source_fingerprint=source_fingerprint,
        blockers=tuple(blockers),
        warnings=tuple(str(item) for item in warnings),
        provider_data=provider_data,
        backup_mode="provider",
    )


def _inspect_repo_registry(
    namespaces: tuple[Layout6Namespace, ...],
) -> tuple[bytes | None, list[dict[str, object]], list[dict[str, object]]]:
    from .layout6_secondary_merge import collect_repo_registry

    return collect_repo_registry(namespaces)


def _target_paths(context: TaskledgerContext) -> dict[str, str]:
    data = context.mounts["data"]
    logs = context.mounts["logs"]
    runtime = context.mounts["runtime"]
    indexes = context.mounts["indexes"]
    return {
        "data": str(data),
        "tasks": str(data / "tasks"),
        "introductions": str(data / "intros"),
        "releases": str(data / "releases"),
        "tombstones": str(data / "tombstones"),
        "runtime": str(runtime),
        "locks": str(runtime / "locks"),
        "workspace_snapshots": str(runtime / "workspace-snapshots"),
        "logs": str(logs),
        "events": str(logs / "events"),
        "agent_logs": str(logs / "agent-logs"),
        "indexes": str(indexes),
    }


def write_layout6_attribution_template_for_context(
    context: TaskledgerContext, output: Path
) -> dict[str, object]:
    result = build_layout6_provider_plan(
        context, active_task=None, attribution_map_content=None
    )
    plan_data = result.provider_data["migration_plan"]
    if not isinstance(plan_data, dict):
        raise PlanError(
            "Taskledger provider did not produce migration evidence.",
            code="TASKLEDGER_INVALID_PLAN_EVIDENCE",
        )
    source_data = plan_data.get("source")
    if not isinstance(source_data, dict):
        raise PlanError("Taskledger plan source evidence is invalid.")
    source_fingerprint = source_data.get("source_fingerprint")
    unresolved_events = source_data.get("unresolved_events", [])
    unresolved_snapshots = source_data.get("unresolved_workspace_snapshots", [])
    task_identity_candidates = source_data.get("reviewable_task_identity_groups", [])
    output_path = output.expanduser().resolve(strict=False)
    if not isinstance(source_fingerprint, str):
        raise PlanError("Taskledger source fingerprint is missing.")
    if (
        not isinstance(unresolved_events, list)
        or not isinstance(unresolved_snapshots, list)
        or not isinstance(task_identity_candidates, list)
    ):
        raise PlanError("Taskledger attribution evidence is invalid.")
    raw_output = output.expanduser()
    if raw_output.is_symlink():
        raise PlanError(
            "Attribution template output must not be a symlink.",
            code="TASKLEDGER_ATTRIBUTION_TEMPLATE_SYMLINK",
            details={"output": str(raw_output)},
        )
    for mount in context.mounts.values():
        managed_root = mount.resolve(strict=False)
        if output_path == managed_root or managed_root in output_path.parents:
            raise PlanError(
                "Attribution template output must be outside Taskledger mounts.",
                code="TASKLEDGER_ATTRIBUTION_TEMPLATE_IN_MOUNT",
                details={"output": str(output_path), "mount": str(managed_root)},
            )
    template = render_layout6_attribution_template(
        source_fingerprint,
        unresolved_events,
        unresolved_snapshots,
        task_identity_candidates,
    )
    write_layout6_attribution_template(output_path, template)
    return {
        "output": str(output_path),
        "source_fingerprint": source_fingerprint,
        "event_decision_count": sum(
            row.get("code") == "ambiguous_task_alias_reference"
            for row in unresolved_events
            if isinstance(row, dict)
        ),
        "snapshot_decision_count": sum(
            row.get("code") == "ambiguous_workspace_snapshot_owner"
            for row in unresolved_snapshots
            if isinstance(row, dict)
        ),
        "task_identity_group_count": len(task_identity_candidates),
    }
