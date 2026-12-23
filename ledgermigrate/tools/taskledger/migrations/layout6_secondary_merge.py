"""Shared source accounting for layout-6 secondary records."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from uuid import UUID

from ledgercore.atomic import atomic_write_text
from ledgercore.frontmatter import (
    read_front_matter_document as read_markdown_front_matter,
)

from ....errors import PlanError
from .layout6_attribution import (
    ReviewedLayout6Attributions,
    ReviewedLayout6EventAttribution,
)
from .layout6_branch_layout import Layout6Namespace
from .layout6_identity_resolution import (
    Layout6IdentityResolver,
    TaskReferenceResolution,
    reference_blocker,
)
from .layout6_mount_topology import merge_tree as _merge_tree


@dataclass(frozen=True, slots=True)
class TaskEvent:
    ts: str
    event: str
    task_id: str
    event_id: str
    actor: dict[str, object]
    harness: dict[str, object] | None
    data: dict[str, object]
    file_version: str
    schema_version: int
    object_type: str
    task_uuid: str | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, object]) -> TaskEvent:
        schema_version = payload.get("schema_version")
        if not isinstance(schema_version, int) or schema_version > 1:
            raise _event_error("Unsupported event schema version.")
        if payload.get("object_type") != "event":
            raise _event_error("Event object_type must be 'event'.")
        file_version = payload.get("file_version", "v2")
        if file_version != "v2":
            raise _event_error("Unsupported event file version.")

        required = ("event_id", "ts", "event", "task_id")
        values: dict[str, str] = {}
        for key in required:
            value = payload.get(key)
            if not isinstance(value, str) or not value:
                raise _event_error(f"Missing or invalid event {key} value.")
            values[key] = value

        raw_actor = payload.get("actor")
        actor = (
            dict(raw_actor)
            if isinstance(raw_actor, dict)
            else {
                "actor_type": "agent",
                "actor_name": "taskledger",
                "tool": None,
                "session_id": None,
                "host": None,
                "pid": None,
                "actor_id": None,
                "role": None,
                "harness_id": None,
                "command_pid": None,
                "pid_scope": None,
            }
        )
        raw_harness = payload.get("harness")
        if raw_harness is not None and not isinstance(raw_harness, dict):
            raise _event_error("Event harness must be a mapping or null.")
        data = payload.get("data")
        raw_task_uuid = payload.get("task_uuid")
        task_uuid = raw_task_uuid if isinstance(raw_task_uuid, str) else None
        return cls(
            **values,
            actor=actor,
            harness=dict(raw_harness) if isinstance(raw_harness, dict) else None,
            data=dict(data) if isinstance(data, dict) else {},
            file_version=str(file_version),
            schema_version=schema_version,
            object_type="event",
            task_uuid=task_uuid,
        )

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": self.schema_version,
            "object_type": self.object_type,
            "file_version": self.file_version,
            "event_id": self.event_id,
            "ts": self.ts,
            "event": self.event,
            "task_id": self.task_id,
            "actor": dict(self.actor),
            "harness": dict(self.harness) if self.harness is not None else None,
            "data": dict(self.data),
        }
        if self.task_uuid is not None:
            payload["task_uuid"] = self.task_uuid
        return payload


@dataclass(frozen=True, slots=True)
class EventLogRecord:
    event: TaskEvent
    path: Path
    line_number: int
    raw_sha256: str


def _event_error(message: str) -> PlanError:
    return PlanError(message, code="TASKLEDGER_LAYOUT7_SOURCE_INVALID")


def load_event_records(events_dir: Path) -> list[EventLogRecord]:
    if not events_dir.exists():
        return []
    records: list[EventLogRecord] = []
    seen_ids: set[str] = set()
    for path in sorted(events_dir.glob("*.ndjson")):
        try:
            with path.open("rb") as handle:
                for line_number, raw_line in enumerate(handle, start=1):
                    if not raw_line.strip():
                        continue
                    try:
                        payload = json.loads(raw_line)
                    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                        raise _event_error(f"Invalid event log {path}: {exc}") from exc
                    if not isinstance(payload, dict):
                        continue
                    event = TaskEvent.from_dict(payload)
                    if event.event_id in seen_ids:
                        raise _event_error(f"Duplicate event id: {event.event_id}")
                    seen_ids.add(event.event_id)
                    records.append(
                        EventLogRecord(
                            event=event,
                            path=path,
                            line_number=line_number,
                            raw_sha256=hashlib.sha256(raw_line).hexdigest(),
                        )
                    )
        except OSError as exc:
            raise _event_error(f"Unable to read event log {path}: {exc}") from exc
    return records


@dataclass(frozen=True, slots=True)
class Layout6EventSource:
    source_ledger_ref: str
    relative_path: str
    path: Path
    line_number: int
    raw_sha256: str
    event: TaskEvent


@dataclass(frozen=True, slots=True)
class Layout6ResolvedEvent:
    source: Layout6EventSource
    normalized: TaskEvent
    basis: str
    task_uuid: UUID | None
    history_basis: str | None = None
    reviewed_event_map_sha256: str | None = None
    reviewed_event_map_schema_version: int | None = None
    reviewed_group_id: str | None = None


@dataclass(frozen=True, slots=True)
class Layout6EventAssessment:
    resolved_events: tuple[Layout6ResolvedEvent, ...]
    events_to_write: tuple[TaskEvent, ...]
    unresolved_events: tuple[dict[str, object], ...]
    blockers: tuple[dict[str, object], ...]
    deduplications: tuple[dict[str, object], ...]
    event_count: int
    global_event_count: int
    resolution_counts: tuple[tuple[str, int], ...]

    def resolution_summary(self) -> dict[str, int]:
        return dict(self.resolution_counts)


@dataclass(frozen=True, slots=True)
class SnapshotRunReference:
    owner_task_uuid: UUID
    owner_source_ledger_ref: str
    run_path: Path
    workspace_snapshot_ref: str


@dataclass(frozen=True, slots=True)
class Layout6SnapshotSource:
    source_ledger_ref: str
    relative_path: str
    path: Path
    content: bytes
    source_sha256: str
    legacy_task_id: str
    payload_task_uuid: object | None
    referenced_by: tuple[SnapshotRunReference, ...]


@dataclass(frozen=True, slots=True)
class Layout6ResolvedSnapshot:
    source: Layout6SnapshotSource
    task_uuid: UUID
    basis: str


@dataclass(frozen=True, slots=True)
class Layout6SnapshotAssessment:
    resolved_snapshots: tuple[Layout6ResolvedSnapshot, ...]
    blockers: tuple[dict[str, object], ...]
    deduplications: tuple[dict[str, object], ...]
    snapshot_count: int
    resolution_counts: tuple[tuple[str, int], ...]

    def resolution_summary(self) -> dict[str, int]:
        return dict(self.resolution_counts)


def snapshot_reference_owners(
    task_sources: tuple[Any, ...],
) -> dict[tuple[str, str], tuple[SnapshotRunReference, ...]]:
    owners: dict[tuple[str, str], list[SnapshotRunReference]] = {}
    for task in task_sources:
        runs_dir = task.path / "runs"
        if not runs_dir.is_dir():
            continue
        for run_path in sorted(runs_dir.glob("*.md")):
            if run_path.is_symlink():
                continue
            try:
                metadata, _body = read_markdown_front_matter(run_path)
            except Exception:  # noqa: BLE001, S112
                continue
            reference = metadata.get("workspace_snapshot_ref")
            if not isinstance(reference, str):
                continue
            parts = Path(reference).parts
            if "workspace-snapshots" not in parts:
                continue
            relative_parts = parts[parts.index("workspace-snapshots") + 1 :]
            if not relative_parts or any(
                part in {".", ".."} for part in relative_parts
            ):
                continue
            relative = Path(*relative_parts).as_posix()
            owner = SnapshotRunReference(
                owner_task_uuid=task.task_uuid,
                owner_source_ledger_ref=task.namespace.ref,
                run_path=run_path,
                workspace_snapshot_ref=reference,
            )
            owners.setdefault((task.namespace.ref, relative), []).append(owner)
    return {
        key: tuple(
            sorted(
                references,
                key=lambda item: (
                    str(item.owner_task_uuid),
                    item.owner_source_ledger_ref,
                    item.run_path.as_posix(),
                    item.workspace_snapshot_ref,
                ),
            )
        )
        for key, references in owners.items()
    }


def _snapshot_references_details(
    references: tuple[SnapshotRunReference, ...],
) -> list[dict[str, object]]:
    return [
        {
            "owner_task_uuid": str(reference.owner_task_uuid),
            "owner_source_ledger_ref": reference.owner_source_ledger_ref,
            "run_path": str(reference.run_path),
            "workspace_snapshot_ref": reference.workspace_snapshot_ref,
        }
        for reference in references
    ]


def _snapshot_candidate_details(
    resolver: Layout6IdentityResolver,
    source_scope: str,
    legacy_task_id: str,
    candidates: tuple[UUID, ...],
    references: tuple[SnapshotRunReference, ...],
) -> list[dict[str, object]]:
    details: list[dict[str, object]] = []
    for task_uuid in sorted(candidates, key=str):
        claims = [
            claim
            for claim in resolver.claims
            if claim.source_scope == source_scope
            and claim.alias == legacy_task_id
            and claim.task_uuid == task_uuid
        ]
        details.append(
            {
                "task_uuid": str(task_uuid),
                "legacy_alias": legacy_task_id,
                "claim_strengths": sorted({claim.strength for claim in claims}),
                "source_paths": sorted({str(claim.source_path) for claim in claims}),
                "referenced_by": _snapshot_references_details(
                    tuple(
                        reference
                        for reference in references
                        if reference.owner_task_uuid == task_uuid
                    )
                ),
            }
        )
    return details


def _snapshot_blocker(
    source: Layout6SnapshotSource,
    resolver: Layout6IdentityResolver,
    code: str,
    reason: str,
    candidates: tuple[UUID, ...],
) -> dict[str, object]:
    return {
        "code": code,
        "source_ledger_ref": source.source_ledger_ref,
        "path": str(source.path),
        "relative_path": source.relative_path,
        "source_sha256": source.source_sha256,
        "legacy_task_id": source.legacy_task_id,
        "payload_task_uuid": source.payload_task_uuid,
        "candidate_task_uuids": sorted(str(item) for item in candidates),
        "candidates": _snapshot_candidate_details(
            resolver,
            source.source_ledger_ref,
            source.legacy_task_id,
            candidates,
            source.referenced_by,
        ),
        "referenced_by": _snapshot_references_details(source.referenced_by),
        "reason": reason,
    }


def _assess_snapshot_source(
    namespace: Layout6Namespace,
    path: Path,
    content: bytes,
    payload: dict[str, object],
    references_by_path: Mapping[tuple[str, str], tuple[SnapshotRunReference, ...]],
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
    reviewed_task_uuid: UUID | None = None,
) -> tuple[Layout6ResolvedSnapshot | None, dict[str, object] | None]:
    relative_path = path.relative_to(namespace.workspace_snapshots_dir).as_posix()
    legacy_task_id = path.parent.name
    payload_task_uuid = payload.get("task_uuid")
    referenced_by = references_by_path.get((namespace.ref, relative_path), ())
    source = Layout6SnapshotSource(
        source_ledger_ref=namespace.ref,
        relative_path=relative_path,
        path=path,
        content=content,
        source_sha256=hashlib.sha256(content).hexdigest(),
        legacy_task_id=legacy_task_id,
        payload_task_uuid=payload_task_uuid,
        referenced_by=referenced_by,
    )
    if payload_task_uuid is not None and not isinstance(payload_task_uuid, str):
        return None, _snapshot_blocker(
            source,
            resolver,
            "invalid_workspace_snapshot_owner",
            "Snapshot task_uuid must be a UUID string or null.",
            (),
        )

    alias_resolution = resolver.resolve(namespace.ref, legacy_task_id, None)
    alias_candidates = alias_resolution.candidates
    referenced_owners = tuple(
        sorted({reference.owner_task_uuid for reference in referenced_by}, key=str)
    )
    task_uuid: UUID | None = None
    basis: str | None = None

    if isinstance(payload_task_uuid, str):
        explicit_resolution = resolver.resolve(
            namespace.ref, legacy_task_id, payload_task_uuid
        )
        if (
            explicit_resolution.status != "resolved"
            or explicit_resolution.task_uuid is None
        ):
            code = (
                "workspace_snapshot_identity_conflict"
                if explicit_resolution.status == "uuid_alias_mismatch"
                else "unresolved_workspace_snapshot_owner"
            )
            return None, _snapshot_blocker(
                source,
                resolver,
                code,
                (
                    "Explicit snapshot task_uuid conflicts with layout-6 "
                    "identity evidence."
                ),
                explicit_resolution.candidates,
            )
        if referenced_owners and explicit_resolution.task_uuid not in referenced_owners:
            conflict_candidates = tuple(
                sorted(
                    (*referenced_owners, explicit_resolution.task_uuid),
                    key=str,
                )
            )
            if reviewed_task_uuid not in conflict_candidates:
                return None, _snapshot_blocker(
                    source,
                    resolver,
                    "workspace_snapshot_owner_conflict",
                    (
                        "Explicit snapshot task_uuid conflicts with run-reference "
                        "ownership."
                    ),
                    conflict_candidates,
                )
            task_uuid = reviewed_task_uuid
            basis = "operator_reviewed_layout_migration"
        else:
            task_uuid = explicit_resolution.task_uuid
            basis = "explicit_payload_task_uuid"
    elif len(referenced_owners) == 1:
        task_uuid = referenced_owners[0]
        authoritative_claims = {
            claim.task_uuid
            for claim in resolver.claims
            if claim.source_scope == namespace.ref
            and claim.alias == legacy_task_id
            and claim.strength == "authoritative_legacy"
        }
        if authoritative_claims and task_uuid not in authoritative_claims:
            conflict_candidates = tuple(
                sorted((*authoritative_claims, task_uuid), key=str)
            )
            if reviewed_task_uuid not in conflict_candidates:
                return None, _snapshot_blocker(
                    source,
                    resolver,
                    "workspace_snapshot_owner_conflict",
                    (
                        "Run-reference owner conflicts with authoritative path "
                        "identity evidence."
                    ),
                    conflict_candidates,
                )
            task_uuid = reviewed_task_uuid
            basis = "operator_reviewed_layout_migration"
        else:
            basis = "unique_run_reference_owner"
    elif len(referenced_owners) > 1:
        authoritative_claims = {
            claim.task_uuid
            for claim in resolver.claims
            if claim.source_scope == namespace.ref
            and claim.alias == legacy_task_id
            and claim.strength == "authoritative_legacy"
        }
        authoritative_owners = tuple(
            owner for owner in referenced_owners if owner in authoritative_claims
        )
        if len(authoritative_claims) == 1 and len(authoritative_owners) == 1:
            task_uuid = authoritative_owners[0]
            basis = "authoritative_path_alias_and_run_references"
        elif authoritative_claims and not authoritative_owners:
            conflict_candidates = tuple(
                sorted((*referenced_owners, *authoritative_claims), key=str)
            )
            if reviewed_task_uuid not in conflict_candidates:
                return None, _snapshot_blocker(
                    source,
                    resolver,
                    "workspace_snapshot_owner_conflict",
                    (
                        "Authoritative path identity evidence conflicts with run "
                        "references."
                    ),
                    conflict_candidates,
                )
            task_uuid = reviewed_task_uuid
            basis = "operator_reviewed_layout_migration"
        else:
            if reviewed_task_uuid in referenced_owners:
                task_uuid = reviewed_task_uuid
                basis = "operator_reviewed_layout_migration"
            else:
                return None, _snapshot_blocker(
                    source,
                    resolver,
                    "ambiguous_workspace_snapshot_owner",
                    "Multiple run records identify credible snapshot owners.",
                    referenced_owners,
                )
    elif alias_resolution.status == "resolved":
        task_uuid = alias_resolution.task_uuid
        basis = "unique_path_alias"
    else:
        if (
            alias_resolution.status == "ambiguous"
            and reviewed_task_uuid in alias_candidates
        ):
            task_uuid = reviewed_task_uuid
            basis = "operator_reviewed_layout_migration"
        else:
            code = (
                "ambiguous_workspace_snapshot_owner"
                if alias_resolution.status == "ambiguous"
                else "unresolved_workspace_snapshot_owner"
            )
            reason = (
                "Path alias has multiple credible task UUID candidates."
                if alias_resolution.status == "ambiguous"
                else "No authoritative candidate exists for the snapshot path alias."
            )
            return None, _snapshot_blocker(
                source, resolver, code, reason, alias_candidates
            )

    if task_uuid is None or task_uuid not in aliases:
        return None, _snapshot_blocker(
            source,
            resolver,
            "unresolved_workspace_snapshot_owner",
            "Resolved snapshot owner has no target layout-7 identity.",
            (task_uuid,) if task_uuid is not None else (),
        )
    return Layout6ResolvedSnapshot(source, task_uuid, basis or ""), None


def assess_snapshots(
    namespaces: tuple[Layout6Namespace, ...],
    task_sources: tuple[Any, ...],
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
    reviewed_attributions: ReviewedLayout6Attributions | None = None,
) -> Layout6SnapshotAssessment:
    references_by_path = snapshot_reference_owners(task_sources)
    blockers: list[dict[str, object]] = []
    reviewed_snapshots = (
        {
            (
                item.source_ledger_ref,
                item.relative_path,
                item.source_sha256,
            ): item.task_uuid
            for item in reviewed_attributions.workspace_snapshots
        }
        if reviewed_attributions is not None
        else {}
    )
    deduplications: list[dict[str, object]] = []
    resolved_by_target: dict[tuple[UUID, str], Layout6ResolvedSnapshot] = {}
    resolution_counts: dict[str, int] = {}
    snapshot_count = 0

    for namespace in namespaces:
        root = namespace.workspace_snapshots_dir
        if root.is_symlink():
            blockers.append(
                {
                    "code": "symlink_source",
                    "source_ledger_ref": namespace.ref,
                    "path": str(root),
                }
            )
            continue
        if not root.exists():
            continue
        for path in sorted(root.rglob("*.json")):
            snapshot_count += 1
            if path.is_symlink():
                blockers.append(
                    {
                        "code": "symlink_source",
                        "source_ledger_ref": namespace.ref,
                        "path": str(path),
                    }
                )
                continue
            try:
                content = path.read_bytes()
                payload = json.loads(content)
                if not isinstance(payload, dict):
                    raise TypeError("snapshot must contain a JSON object")
            except (
                OSError,
                json.JSONDecodeError,
                UnicodeDecodeError,
                TypeError,
            ) as exc:
                blockers.append(
                    {
                        "code": "invalid_workspace_snapshot",
                        "source_ledger_ref": namespace.ref,
                        "path": str(path),
                        "message": str(exc),
                    }
                )
                continue

            relative_path = path.relative_to(root).as_posix()
            reviewed_task_uuid = reviewed_snapshots.get(
                (namespace.ref, relative_path, hashlib.sha256(content).hexdigest())
            )
            resolved, blocker = _assess_snapshot_source(
                namespace,
                path,
                content,
                payload,
                references_by_path,
                resolver,
                aliases,
                reviewed_task_uuid,
            )
            if blocker is not None:
                blockers.append(blocker)
                continue
            if resolved is None:
                continue
            resolution_counts[resolved.basis] = (
                resolution_counts.get(resolved.basis, 0) + 1
            )
            target_key = (resolved.task_uuid, path.name)
            previous = resolved_by_target.get(target_key)
            if previous is None:
                resolved_by_target[target_key] = resolved
                continue
            target = (
                Path("runtime")
                / "workspace-snapshots"
                / str(resolved.task_uuid)
                / path.name
            ).as_posix()
            if previous.source.content != resolved.source.content:
                blockers.append(
                    {
                        "code": "conflicting_workspace_snapshot",
                        "source_ledger_ref": namespace.ref,
                        "task_uuid": str(resolved.task_uuid),
                        "target": target,
                        "source_scopes": sorted(
                            (
                                previous.source.source_ledger_ref,
                                namespace.ref,
                            )
                        ),
                        "source_paths": sorted((str(previous.source.path), str(path))),
                        "source_sha256s": sorted(
                            (
                                previous.source.source_sha256,
                                resolved.source.source_sha256,
                            )
                        ),
                    }
                )
            else:
                deduplications.append(
                    {
                        "kind": "workspace_snapshot",
                        "task_uuid": str(resolved.task_uuid),
                        "target": target,
                        "canonical_source_scope": previous.source.source_ledger_ref,
                        "canonical_source_path": str(previous.source.path),
                        "source_scope": namespace.ref,
                        "source_path": str(path),
                    }
                )

    return Layout6SnapshotAssessment(
        resolved_snapshots=tuple(
            resolved_by_target[key]
            for key in sorted(
                resolved_by_target, key=lambda item: (str(item[0]), item[1])
            )
        ),
        blockers=tuple(blockers),
        deduplications=tuple(deduplications),
        snapshot_count=snapshot_count,
        resolution_counts=tuple(sorted(resolution_counts.items())),
    )


def _event_candidate_details(
    resolver: Layout6IdentityResolver,
    source_scope: str,
    task_id: str,
    candidates: tuple[UUID, ...],
) -> list[dict[str, object]]:
    details: list[dict[str, object]] = []
    for task_uuid in sorted(candidates, key=str):
        claims = [
            claim
            for claim in resolver.claims
            if claim.source_scope == source_scope
            and claim.alias == task_id
            and claim.task_uuid == task_uuid
        ]
        details.append(
            {
                "task_uuid": str(task_uuid),
                "legacy_alias": task_id,
                "claim_strengths": sorted({claim.strength for claim in claims}),
                "source_paths": sorted({str(claim.source_path) for claim in claims}),
            }
        )
    return details


def _validate_event_history(
    event: TaskEvent,
    resolution: TaskReferenceResolution,
    history_mapping: dict[str, object] | None,
    occurrences: list[Any],
    resolver: Layout6IdentityResolver,
) -> tuple[str | None, UUID | None]:
    if history_mapping is None:
        return None, None
    try:
        history_uuid = UUID(str(history_mapping.get("task_uuid")))
    except ValueError:
        return "Durable event identity history has an invalid task UUID.", None
    if history_uuid not in resolver.known_uuids:
        return (
            "Durable event identity history references an unknown task UUID.",
            history_uuid,
        )
    if history_mapping.get("source_legacy_task_id") != event.task_id:
        return (
            "Durable event identity history does not match the stored task alias.",
            history_uuid,
        )
    if any(other.event.to_dict() != event.to_dict() for other in occurrences):
        return (
            "Event ID occurs with differing source records across namespaces.",
            history_uuid,
        )
    if resolution.status == "uuid_alias_mismatch":
        return "Explicit task UUID conflicts with alias evidence.", history_uuid
    if history_uuid not in resolution.candidates:
        return (
            "Durable event identity history is outside the current candidate set.",
            history_uuid,
        )
    if event.task_uuid is not None and event.task_uuid != str(history_uuid):
        return (
            "Explicit task UUID conflicts with durable event identity history.",
            history_uuid,
        )
    return None, history_uuid


def _load_event_sources(
    namespaces: tuple[Layout6Namespace, ...],
) -> tuple[list[tuple[Layout6Namespace, EventLogRecord]], list[dict[str, object]], int]:
    sources: list[tuple[Layout6Namespace, EventLogRecord]] = []
    blockers: list[dict[str, object]] = []
    event_count = 0
    for namespace in namespaces:
        try:
            records = load_event_records(namespace.events_dir)
        except PlanError as exc:
            blockers.append(
                {
                    "code": "invalid_events",
                    "source_ledger_ref": namespace.ref,
                    "path": str(namespace.events_dir),
                    "message": str(exc),
                }
            )
            continue
        event_count += len(records)
        sources.extend((namespace, record) for record in records)
    return sources, blockers, event_count


def _assess_event_source(
    namespace: Layout6Namespace,
    record: EventLogRecord,
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
    history: Mapping[str, dict[str, object]],
    reviewed_attribution: ReviewedLayout6EventAttribution | None,
    occurrences: list[EventLogRecord],
) -> tuple[Layout6ResolvedEvent | None, dict[str, object] | None, bool]:
    event = record.event
    relative_path = record.path.relative_to(namespace.events_dir).as_posix()
    source = Layout6EventSource(
        source_ledger_ref=namespace.ref,
        path=record.path,
        relative_path=relative_path,
        line_number=record.line_number,
        raw_sha256=record.raw_sha256,
        event=event,
    )
    if event.task_id == "*":
        if event.task_uuid is not None:
            blocker = {
                "code": "global_event_uuid_conflict",
                "source_ledger_ref": namespace.ref,
                "path": str(record.path),
                "relative_path": relative_path,
                "line_number": record.line_number,
                "event_id": event.event_id,
                "task_id": event.task_id,
                "task_uuid": event.task_uuid,
                "raw_sha256": record.raw_sha256,
            }
            return None, blocker, False
        return (
            Layout6ResolvedEvent(
                source=source,
                normalized=event,
                basis="global_event_sentinel",
                task_uuid=None,
            ),
            None,
            True,
        )

    resolution = resolver.resolve(namespace.ref, event.task_id, event.task_uuid)
    if resolution.warning is not None:
        warning: dict[str, object] = {
            "code": resolution.warning,
            "source_ledger_ref": namespace.ref,
            "field": "task_id",
            "task_id": event.task_id,
            "task_uuid": event.task_uuid,
            "path": str(record.path),
        }
        if warning not in resolver.reference_warnings:
            resolver.reference_warnings.append(warning)

    candidates = resolution.candidates
    history_mapping = history.get(event.event_id)
    history_error, history_uuid = _validate_event_history(
        event,
        resolution,
        history_mapping,
        occurrences,
        resolver,
    )
    if history_error is not None:
        code = (
            "task_reference_uuid_alias_mismatch"
            if resolution.status == "uuid_alias_mismatch"
            else "event_identity_history_conflict"
        )
        blocker = {
            "code": code,
            "source_ledger_ref": namespace.ref,
            "path": str(record.path),
            "relative_path": relative_path,
            "field": "task_id",
            "line_number": record.line_number,
            "event_id": event.event_id,
            "timestamp": event.ts,
            "event": event.event,
            "task_id": event.task_id,
            "task_uuid": event.task_uuid,
            "stored_task_id": event.task_id,
            "stored_task_uuid": event.task_uuid,
            "raw_sha256": record.raw_sha256,
            "reason": history_error,
            "candidate_task_uuids": sorted(str(item) for item in candidates),
            "candidates": _event_candidate_details(
                resolver, namespace.ref, event.task_id, candidates
            ),
        }
        return None, blocker, False

    if history_uuid is not None and event.task_uuid is None:
        task_uuid = history_uuid
        basis = "durable_event_identity_history"
        history_basis = (
            str(history_mapping.get("basis")) if history_mapping is not None else None
        )
    elif (
        resolution.status == "ambiguous"
        and reviewed_attribution is not None
        and reviewed_attribution.task_uuid in candidates
    ):
        task_uuid = reviewed_attribution.task_uuid
        basis = "operator_reviewed_layout_migration"
        history_basis = None
    elif resolution.status == "resolved" and resolution.task_uuid is not None:
        task_uuid = resolution.task_uuid
        basis = (
            "explicit_task_uuid"
            if resolution.resolved_by == "task_uuid"
            else "unique_legacy_alias"
        )
        history_basis = None
    else:
        blocker = reference_blocker(
            resolution,
            source_scope=namespace.ref,
            path=record.path,
            field="task_id",
            task_id=event.task_id,
            task_uuid=event.task_uuid,
        )
        reason = {
            "ambiguous": "Multiple credible task UUID candidates exist.",
            "unknown": (
                "No authoritative candidate exists; reviewed attribution cannot "
                "safely resolve this record."
            ),
            "uuid_alias_mismatch": "Explicit task UUID conflicts with alias evidence.",
        }.get(resolution.status, "Event task identity could not be resolved.")
        blocker.update(
            {
                "relative_path": relative_path,
                "line_number": record.line_number,
                "event_id": event.event_id,
                "timestamp": event.ts,
                "event": event.event,
                "stored_task_id": event.task_id,
                "stored_task_uuid": event.task_uuid,
                "raw_sha256": record.raw_sha256,
                "reason": reason,
                "candidate_task_uuids": sorted(str(item) for item in candidates),
                "candidates": _event_candidate_details(
                    resolver, namespace.ref, event.task_id, candidates
                ),
            }
        )
        return None, blocker, False

    if task_uuid not in aliases:
        blocker = reference_blocker(
            resolver.resolve(namespace.ref, event.task_id, str(task_uuid)),
            source_scope=namespace.ref,
            path=record.path,
            field="task_id",
            task_id=event.task_id,
            task_uuid=str(task_uuid),
        )
        blocker.update(
            {
                "relative_path": relative_path,
                "line_number": record.line_number,
                "event_id": event.event_id,
                "timestamp": event.ts,
                "event": event.event,
                "stored_task_id": event.task_id,
                "stored_task_uuid": event.task_uuid,
                "raw_sha256": record.raw_sha256,
                "reason": "Resolved UUID has no target layout-7 alias.",
                "candidate_task_uuids": sorted(str(item) for item in candidates),
                "candidates": _event_candidate_details(
                    resolver, namespace.ref, event.task_id, candidates
                ),
            }
        )
        return None, blocker, False

    normalized = replace(event, task_id=aliases[task_uuid], task_uuid=str(task_uuid))
    return (
        Layout6ResolvedEvent(
            source=source,
            normalized=normalized,
            basis=basis,
            task_uuid=task_uuid,
            history_basis=history_basis,
            reviewed_event_map_sha256=(
                reviewed_attribution.event_map_sha256
                if reviewed_attribution is not None
                else None
            ),
            reviewed_event_map_schema_version=(
                reviewed_attribution.event_map_schema_version
                if reviewed_attribution is not None
                else None
            ),
            reviewed_group_id=(
                reviewed_attribution.group_id
                if reviewed_attribution is not None
                else None
            ),
        ),
        None,
        False,
    )


def _deduplicate_resolved_events(
    resolved: list[Layout6ResolvedEvent],
) -> tuple[tuple[TaskEvent, ...], list[dict[str, object]], list[dict[str, object]]]:
    events_by_id: dict[str, TaskEvent] = {}
    event_sources: dict[str, tuple[str, str]] = {}
    blockers: list[dict[str, object]] = []
    deduplications: list[dict[str, object]] = []
    for item in resolved:
        normalized = item.normalized
        previous = events_by_id.get(normalized.event_id)
        if previous is None:
            events_by_id[normalized.event_id] = normalized
            event_sources[normalized.event_id] = (
                item.source.source_ledger_ref,
                str(item.source.path),
            )
            continue
        previous_scope, previous_path = event_sources[normalized.event_id]
        if previous.to_dict() != normalized.to_dict():
            blockers.append(
                {
                    "code": "duplicate_event_id",
                    "event_id": normalized.event_id,
                    "source_ledger_ref": item.source.source_ledger_ref,
                    "source_scopes": sorted(
                        (previous_scope, item.source.source_ledger_ref)
                    ),
                    "source_paths": sorted((previous_path, str(item.source.path))),
                    "differing_fields": sorted(
                        key
                        for key in previous.to_dict()
                        if previous.to_dict()[key] != normalized.to_dict()[key]
                    ),
                }
            )
        else:
            deduplications.append(
                {
                    "kind": "event",
                    "event_id": normalized.event_id,
                    "task_uuid": normalized.task_uuid,
                    "canonical_source_scope": previous_scope,
                    "canonical_source_path": previous_path,
                    "source_scope": item.source.source_ledger_ref,
                    "source_path": str(item.source.path),
                }
            )
    return (
        tuple(
            sorted(events_by_id.values(), key=lambda event: (event.ts, event.event_id))
        ),
        deduplications,
        blockers,
    )


def assess_events(
    namespaces: tuple[Layout6Namespace, ...],
    resolver: Layout6IdentityResolver,
    aliases: dict[UUID, str],
    event_identity_history: Mapping[str, dict[str, object]] | None = None,
    reviewed_attributions: ReviewedLayout6Attributions | None = None,
) -> Layout6EventAssessment:
    reviewed_events = (
        {
            (
                item.source_ledger_ref,
                item.relative_path,
                item.event_id,
                item.raw_sha256,
            ): item
            for item in reviewed_attributions.events
        }
        if reviewed_attributions is not None
        else {}
    )
    sources, blockers, event_count = _load_event_sources(namespaces)
    history = event_identity_history or {}
    occurrences_by_id: dict[str, list[EventLogRecord]] = {}
    for _namespace, record in sources:
        occurrences_by_id.setdefault(record.event.event_id, []).append(record)

    resolved: list[Layout6ResolvedEvent] = []
    unresolved: list[dict[str, object]] = []
    global_event_count = 0
    resolution_counts: dict[str, int] = {}
    for namespace, record in sources:
        relative_path = record.path.relative_to(namespace.events_dir).as_posix()
        reviewed_attribution = reviewed_events.get(
            (namespace.ref, relative_path, record.event.event_id, record.raw_sha256)
        )
        item, blocker, is_global = _assess_event_source(
            namespace,
            record,
            resolver,
            aliases,
            history,
            reviewed_attribution,
            occurrences_by_id[record.event.event_id],
        )
        if blocker is not None:
            blockers.append(blocker)
            unresolved.append(blocker)
            continue
        assert item is not None
        resolved.append(item)
        global_event_count += is_global
        resolution_counts[item.basis] = resolution_counts.get(item.basis, 0) + 1

    events_to_write, deduplications, duplicate_blockers = _deduplicate_resolved_events(
        resolved
    )
    blockers.extend(duplicate_blockers)
    return Layout6EventAssessment(
        resolved_events=tuple(resolved),
        events_to_write=events_to_write,
        unresolved_events=tuple(unresolved),
        blockers=tuple(blockers),
        deduplications=tuple(deduplications),
        event_count=event_count,
        global_event_count=global_event_count,
        resolution_counts=tuple(sorted(resolution_counts.items())),
    )


def collect_repo_registry(
    namespaces: tuple[Any, ...],
) -> tuple[bytes | None, list[dict[str, object]], list[dict[str, object]]]:
    sources: list[tuple[str, Path, bytes]] = []
    blockers: list[dict[str, object]] = []
    for namespace in namespaces:
        path = namespace.repo_registry_path
        if path.is_symlink():
            blockers.append({"code": "symlink_source", "path": str(path)})
        elif path.exists() and not path.is_file():
            blockers.append({"code": "invalid_repo_registry", "path": str(path)})
        elif path.is_file():
            sources.append((namespace.ref, path, path.read_bytes()))
    if not sources:
        return None, blockers, []
    sources.sort(key=lambda source: (source[0], str(source[1])))
    content = sources[0][2]
    if any(candidate != content for _scope, _path, candidate in sources[1:]):
        blockers.append(
            {
                "code": "conflicting_repo_registry",
                "source_paths": sorted(str(path) for _scope, path, _content in sources),
                "source_scopes": sorted(scope for scope, _path, _content in sources),
            }
        )
        return None, blockers, []
    deduplications = (
        [
            {
                "kind": "repo_registry",
                "canonical_source_path": str(sources[0][1]),
                "duplicate_source_paths": [
                    str(path) for _scope, path, _candidate in sources[1:]
                ],
                "deduplicated_count": len(sources) - 1,
            }
        ]
        if len(sources) > 1
        else []
    )
    return content, blockers, deduplications


def _inspect_agent_logs(
    namespace: Layout6Namespace,
    agent_logs: dict[str, bytes],
    agent_log_sources: dict[str, tuple[str, str]],
) -> tuple[int, list[dict[str, object]], list[dict[str, object]]]:
    count = 0
    blockers: list[dict[str, object]] = []
    deduplications: list[dict[str, object]] = []
    for path in sorted(namespace.agent_logs_dir.rglob("*")):
        if path.is_symlink():
            blockers.append(
                {
                    "code": "symlink_source",
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                }
            )
            continue
        if not path.is_file():
            continue
        count += 1
        relative = path.relative_to(namespace.agent_logs_dir).as_posix()
        content = path.read_bytes()
        previous_log = agent_logs.get(relative)
        if previous_log is not None:
            previous_scope, previous_path = agent_log_sources[relative]
            if previous_log != content:
                blockers.append(
                    {
                        "code": "conflicting_agent_log",
                        "source_ledger_ref": namespace.ref,
                        "relative_path": relative,
                        "source_scopes": sorted((previous_scope, namespace.ref)),
                        "source_paths": sorted((previous_path, str(path))),
                    }
                )
            else:
                deduplications.append(
                    {
                        "kind": "agent_log",
                        "relative_path": relative,
                        "canonical_source_scope": previous_scope,
                        "canonical_source_path": previous_path,
                        "source_scope": namespace.ref,
                        "source_path": str(path),
                    }
                )
        else:
            agent_logs[relative] = content
            agent_log_sources[relative] = (namespace.ref, str(path))
    return count, blockers, deduplications


def _inspect_secondary_state(
    namespaces: tuple[Layout6Namespace, ...],
    task_sources: tuple[Any, ...],
    alias_to_uuid: Layout6IdentityResolver,
    aliases: dict[UUID, str],
    event_identity_history: Mapping[str, dict[str, object]] | None = None,
    reviewed_attributions: ReviewedLayout6Attributions | None = None,
) -> tuple[
    int,
    int,
    int,
    int,
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
    Layout6EventAssessment,
    Layout6SnapshotAssessment,
]:
    event_assessment = assess_events(
        namespaces,
        alias_to_uuid,
        aliases,
        event_identity_history,
        reviewed_attributions,
    )
    snapshot_assessment = assess_snapshots(
        namespaces, task_sources, alias_to_uuid, aliases, reviewed_attributions
    )
    blockers = [*event_assessment.blockers, *snapshot_assessment.blockers]
    agent_logs: dict[str, bytes] = {}
    agent_log_sources: dict[str, tuple[str, str]] = {}
    agent_log_deduplications: list[dict[str, object]] = []
    agent_log_count = 0

    for namespace in namespaces:
        namespace_agent_log_count, agent_log_blockers, deduplications = (
            _inspect_agent_logs(namespace, agent_logs, agent_log_sources)
        )
        agent_log_count += namespace_agent_log_count
        blockers.extend(agent_log_blockers)
        agent_log_deduplications.extend(deduplications)

    return (
        event_assessment.event_count,
        event_assessment.global_event_count,
        agent_log_count,
        snapshot_assessment.snapshot_count,
        blockers,
        list(event_assessment.deduplications),
        agent_log_deduplications,
        list(snapshot_assessment.deduplications),
        event_assessment,
        snapshot_assessment,
    )


def _write_events(assessment: Layout6EventAssessment, stage: Path) -> None:
    by_date: dict[str, list[TaskEvent]] = {}
    for event in assessment.events_to_write:
        by_date.setdefault(event.ts[:10], []).append(event)
    for date in sorted(by_date):
        events = by_date[date]
        target = stage / "events" / f"{date}.ndjson"
        target.parent.mkdir(parents=True, exist_ok=True)
        lines = [
            json.dumps(event.to_dict(), sort_keys=True)
            for event in sorted(events, key=lambda item: (item.ts, item.event_id))
        ]
        atomic_write_text(target, "\n".join((*lines, "")))


def _write_snapshots(
    assessment: Layout6SnapshotAssessment,
    stage: Path,
) -> None:
    for item in assessment.resolved_snapshots:
        target = stage / "workspace-snapshots" / str(item.task_uuid)
        target = target / item.source.path.name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(item.source.content)


def _merge_agent_logs(namespaces: tuple[Layout6Namespace, ...], stage: Path) -> None:
    for namespace in namespaces:
        _merge_tree(namespace.agent_logs_dir, stage / "agent-logs")
