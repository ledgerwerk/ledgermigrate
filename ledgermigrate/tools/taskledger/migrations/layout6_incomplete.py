from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml
from ledgercore.frontmatter import read_front_matter_document

from ....errors import PlanError
from .layout6_attribution import ReviewedLayout6IncompleteTaskIdentity
from .layout6_identity_resolution import AliasClaim, Layout6IdentityResolver
from .layout6_primary import (
    Layout6IdentitySource,
    Layout6PrimaryInventory,
    Layout6TaskSource,
    _json_hash,
    _validate_task_record,
)

_ALLOWED_EMPTY_SCAFFOLD_DIRS = {
    "audit",
    "handoffs",
    "questions",
    "requirements",
    "reviews",
}


def incomplete_identity_candidates(
    inventory: Layout6PrimaryInventory,
) -> list[dict[str, object]]:
    candidates: list[dict[str, object]] = []
    for identity in inventory.identities:
        if identity.state not in {"incomplete", "reserved"}:
            continue
        digest = hashlib.sha256()
        directories: list[str] = []
        file_count = 0
        unexpected_entries: list[str] = []
        for path in (identity.path, *sorted(identity.path.rglob("*"))):
            if path.is_symlink():
                raise PlanError(
                    f"Incomplete task bundle contains a symlink: {path}.",
                    code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
                )
            relative = (
                "."
                if path == identity.path
                else path.relative_to(identity.path).as_posix()
            )
            digest.update(relative.encode("utf-8"))
            digest.update(b"\0")
            if path.is_dir():
                digest.update(b"DIR\0")
                if path != identity.path:
                    directories.append(relative)
                    if (
                        len(Path(relative).parts) != 1
                        or path.name not in _ALLOWED_EMPTY_SCAFFOLD_DIRS
                    ):
                        unexpected_entries.append(relative)
            elif path.is_file():
                digest.update(b"FILE\0")
                digest.update(path.read_bytes())
                file_count += 1
            else:
                raise PlanError(
                    f"Incomplete task bundle contains an unsupported entry: {path}.",
                    code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
                )
        legacy_task_id = inventory.project_aliases.get(identity.task_uuid)
        candidates.append(
            {
                "source_ledger_ref": identity.namespace.ref,
                "task_uuid": str(identity.task_uuid),
                "legacy_task_id": legacy_task_id,
                "path": str(identity.path),
                "source_tree_sha256": digest.hexdigest(),
                "source_shape": {
                    "file_count": file_count,
                    "directories": sorted(directories),
                    "unexpected_entries": sorted(unexpected_entries),
                },
                "identity_state": identity.state,
                "classification": (
                    "partial_missing_record"
                    if file_count or unexpected_entries
                    else "proven_unused_reservation"
                    if identity.state == "reserved"
                    else "ambiguous_missing_record"
                ),
            }
        )
    return candidates


def resolve_incomplete_task_identities(
    inventory: Layout6PrimaryInventory,
    candidates: Sequence[dict[str, object]],
    decisions: Sequence[ReviewedLayout6IncompleteTaskIdentity],
) -> tuple[Layout6PrimaryInventory, list[dict[str, object]]]:
    candidate_by_key = {
        (row.get("source_ledger_ref"), row.get("task_uuid")): row for row in candidates
    }
    decision_by_key = {
        (item.source_ledger_ref, str(item.task_uuid)): item for item in decisions
    }
    identities: list[Layout6IdentitySource] = []
    recovered_tasks: list[Layout6TaskSource] = []
    unresolved: list[dict[str, object]] = []
    reviewed_claims: list[AliasClaim] = []
    for identity in inventory.identities:
        key = (identity.namespace.ref, str(identity.task_uuid))
        if (
            identity.state not in {"incomplete", "reserved"}
            or key not in candidate_by_key
        ):
            identities.append(identity)
            continue
        evidence = candidate_by_key[key]
        decision = decision_by_key.get(key)
        if decision is None or decision.decision is None:
            if identity.state == "incomplete":
                unresolved.append(evidence)
            identities.append(identity)
            continue
        if decision.source_tree_sha256 != evidence.get("source_tree_sha256"):
            raise PlanError(
                "Incomplete task identity source tree changed after review.",
                code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
            )
        reviewed_claims.append(
            AliasClaim(
                identity.namespace.ref,
                decision.legacy_task_id,
                identity.task_uuid,
                "authoritative_legacy",
                identity.path,
            )
        )
        if decision.decision == "preserve_nonlive":
            identities.append(
                replace(
                    identity,
                    state="tombstone",
                    legacy_task_id=decision.legacy_task_id,
                    tombstone={
                        "reason": decision.reason,
                        "created_at": "2000-01-01T00:00:00+00:00",
                    },
                )
            )
            continue
        if decision.decision != "restore_live":
            raise PlanError(
                "Incomplete task identity decision is unsupported.",
                code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
            )
        metadata = decision.task_record_metadata
        body = decision.task_record_body
        record_bytes = decision.task_record_bytes
        if metadata is None or body is None or record_bytes is None:
            raise PlanError(
                "Reviewed task record bytes are missing from the attribution decision.",
                code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
            )
        try:
            task_id, legacy_task_id = _validate_task_record(
                metadata, identity.task_uuid
            )
        except (TypeError, ValueError) as exc:
            raise PlanError(
                f"Reviewed task record is invalid: {exc}",
                code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
            ) from exc
        if (
            task_id != decision.legacy_task_id
            and legacy_task_id != decision.legacy_task_id
        ):
            raise PlanError(
                "Reviewed task record does not match the reviewed legacy alias.",
                code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
            )
        if task_id != decision.legacy_task_id:
            reviewed_claims.append(
                AliasClaim(
                    identity.namespace.ref,
                    task_id,
                    identity.task_uuid,
                    "display_alias",
                    identity.path,
                )
            )
        identities.append(
            replace(identity, state="live", legacy_task_id=decision.legacy_task_id)
        )
        recovered_tasks.append(
            Layout6TaskSource(
                identity.namespace,
                identity.task_uuid,
                task_id,
                identity.path,
                identity.path / "task.md",
                metadata,
                body,
                decision.legacy_task_id,
                record_bytes,
            )
        )
    resolver = Layout6IdentityResolver(
        (*inventory.resolver.claims, *reviewed_claims),
        inventory.resolver.uuid_alias_mappings,
    )
    blockers = list(inventory.blockers)
    blockers.extend(
        {"code": "authoritative_identity_collision", **collision}
        for collision in resolver.collisions()
        if collision["blocking"]
    )
    return (
        replace(
            inventory,
            identities=tuple(identities),
            tasks=(*inventory.tasks, *recovered_tasks),
            resolver=resolver,
            blockers=tuple(blockers),
        ),
        unresolved,
    )


_ReferenceEvidence = dict[tuple[object, object], dict[str, list[dict[str, object]]]]
_REFERENCE_KINDS = (
    "active_task",
    "events",
    "workspace_snapshots",
    "relationships",
    "releases",
)


def _reference_evidence(candidates: Sequence[dict[str, object]]) -> _ReferenceEvidence:
    return {
        (candidate.get("source_ledger_ref"), candidate.get("task_uuid")): {
            name: [] for name in _REFERENCE_KINDS
        }
        for candidate in candidates
    }


def _add_active_task_references(
    evidence: _ReferenceEvidence,
    candidates: Sequence[dict[str, object]],
    active_task_candidates: Sequence[dict[str, object]],
) -> None:
    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        for row in active_task_candidates:
            if row.get("task_uuid") == key[1]:
                evidence[key]["active_task"].append(
                    {
                        "source_ledger_ref": row.get("source_ledger_ref"),
                        "path": row.get("path"),
                        "task_id": row.get("task_id"),
                    }
                )


def _add_event_references(
    evidence: _ReferenceEvidence,
    candidates: Sequence[dict[str, object]],
    event_assessment: Any,
) -> None:
    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        for resolved in getattr(event_assessment, "resolved_events", ()):
            if str(getattr(resolved, "task_uuid", None)) != key[1]:
                continue
            source = getattr(resolved, "source", None)
            if source is None:
                continue
            event = getattr(source, "event", None)
            evidence[key]["events"].append(
                {
                    "source_ledger_ref": getattr(source, "source_ledger_ref", None),
                    "path": getattr(source, "relative_path", None),
                    "line_number": getattr(source, "line_number", None),
                    "event_id": getattr(event, "event_id", None),
                }
            )


def _add_snapshot_references(
    evidence: _ReferenceEvidence,
    candidates: Sequence[dict[str, object]],
    snapshot_assessment: Any,
) -> None:
    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        for resolved in getattr(snapshot_assessment, "resolved_snapshots", ()):
            if str(getattr(resolved, "task_uuid", None)) != key[1]:
                continue
            source = getattr(resolved, "source", None)
            if source is None:
                continue
            evidence[key]["workspace_snapshots"].append(
                {
                    "source_ledger_ref": getattr(source, "source_ledger_ref", None),
                    "path": getattr(source, "relative_path", None),
                    "source_sha256": getattr(source, "source_sha256", None),
                }
            )


def _add_relationship_references(
    evidence: _ReferenceEvidence,
    candidates: Sequence[dict[str, object]],
    inventory: Layout6PrimaryInventory,
) -> None:
    relation_fields = (
        "parent_task_id",
        "boundary_task_id",
        "required_task_id",
        "previous_task_id",
        "related_task_id",
    )
    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        for task in inventory.tasks:
            if task.path.is_symlink() or not task.path.is_dir():
                continue
            for path in sorted(task.path.rglob("*.md")):
                if path.is_symlink() or not path.is_file():
                    continue
                try:
                    metadata, _body = read_front_matter_document(path)
                except (OSError, ValueError, TypeError, UnicodeError, yaml.YAMLError):
                    continue
                for field in relation_fields:
                    uuid_field = field.removesuffix("_id") + "_uuid"
                    target_id = metadata.get(field)
                    target_uuid = metadata.get(uuid_field)
                    alias_match = task.namespace.ref == key[
                        0
                    ] and target_id == candidate.get("legacy_task_id")
                    if not alias_match and target_uuid != key[1]:
                        continue
                    evidence[key]["relationships"].append(
                        {
                            "source_ledger_ref": task.namespace.ref,
                            "path": str(path),
                            "field": field,
                            "task_id": target_id,
                            "task_uuid": target_uuid,
                        }
                    )


def _add_release_references(
    evidence: _ReferenceEvidence,
    candidates: Sequence[dict[str, object]],
    releases: Any,
) -> None:
    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        for release in getattr(releases, "summaries", ()):
            if release.get("boundary_task_uuid") == key[1]:
                evidence[key]["releases"].append(
                    {
                        "source_ledger_ref": release.get("source_ledger_ref"),
                        "path": release.get("path"),
                        "version": release.get("version"),
                    }
                )


def incomplete_identity_reference_summary(
    candidates: Sequence[dict[str, object]],
    *,
    active_task_candidates: Sequence[dict[str, object]],
    event_assessment: Any,
    snapshot_assessment: Any,
    inventory: Layout6PrimaryInventory,
    releases: Any,
) -> list[dict[str, object]]:
    evidence = _reference_evidence(candidates)
    _add_active_task_references(evidence, candidates, active_task_candidates)
    _add_event_references(evidence, candidates, event_assessment)
    _add_snapshot_references(evidence, candidates, snapshot_assessment)
    _add_relationship_references(evidence, candidates, inventory)
    _add_release_references(evidence, candidates, releases)
    rows: list[dict[str, object]] = []

    for candidate in candidates:
        key = (candidate.get("source_ledger_ref"), candidate.get("task_uuid"))
        references = evidence[key]
        reference_summary = {
            "active_task_count": len(references["active_task"]),
            "event_count": len(references["events"]),
            "workspace_snapshot_count": len(references["workspace_snapshots"]),
            "relationship_count": len(references["relationships"]),
            "release_count": len(references["releases"]),
        }
        has_references = any(reference_summary.values())
        source_shape = candidate.get("source_shape")
        shape = source_shape if isinstance(source_shape, dict) else {}
        classification = candidate.get("classification")
        if has_references:
            classification = "referenced_missing_record"
        elif shape.get("file_count") or shape.get("unexpected_entries"):
            classification = "partial_missing_record"
        elif classification != "partial_missing_record":
            classification = "proven_unused_reservation"
        examples = {name: items[:5] for name, items in references.items()}
        rows.append(
            {
                **candidate,
                "classification": classification,
                "reference_summary": reference_summary,
                "reference_evidence_sha256": _json_hash(references),
                "reference_examples": examples,
            }
        )
    return rows
