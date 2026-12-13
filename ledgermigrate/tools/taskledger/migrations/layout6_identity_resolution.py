"""Evidence-aware identity resolution for layout-6 migration references."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from uuid import UUID

from ledgercore import parse_uuid7

AliasStrength = Literal["authoritative_legacy", "inventory_alias", "display_alias"]
ResolutionStatus = Literal["resolved", "ambiguous", "unknown", "uuid_alias_mismatch"]


@dataclass(frozen=True, slots=True)
class AliasClaim:
    source_scope: str
    alias: str
    task_uuid: UUID
    strength: AliasStrength
    source_path: Path


@dataclass(frozen=True, slots=True)
class TaskReferenceResolution:
    status: ResolutionStatus
    task_uuid: UUID | None
    candidates: tuple[UUID, ...]
    resolved_by: str | None
    warning: str | None = None


class Layout6IdentityResolver:
    """Resolve legacy aliases without promoting native display IDs to identity."""

    def __init__(
        self,
        claims: tuple[AliasClaim, ...],
        uuid_alias_mappings: dict[tuple[str, UUID], UUID] | None = None,
    ) -> None:
        self.claims = tuple(
            sorted(
                claims,
                key=lambda claim: (
                    claim.source_scope,
                    claim.alias,
                    claim.task_uuid.int,
                    claim.strength,
                    claim.source_path.as_posix(),
                ),
            )
        )
        grouped: dict[tuple[str, str], list[AliasClaim]] = {}
        self.uuid_alias_mappings = dict(uuid_alias_mappings or {})
        for claim in self.claims:
            grouped.setdefault((claim.source_scope, claim.alias), []).append(claim)
        self._claims_by_alias = {
            key: tuple(value) for key, value in sorted(grouped.items())
        }
        self.known_uuids = frozenset(claim.task_uuid for claim in self.claims)
        self.reference_warnings: list[dict[str, object]] = []

    def candidates(self, source_scope: str, alias: str) -> tuple[UUID, ...]:
        return tuple(
            sorted(
                {
                    claim.task_uuid
                    for claim in self._claims_by_alias.get((source_scope, alias), ())
                },
                key=lambda task_uuid: task_uuid.int,
            )
        )

    def collisions(self) -> list[dict[str, object]]:
        result: list[dict[str, object]] = []
        for (source_scope, alias), claims in self._claims_by_alias.items():
            candidates = tuple(
                sorted({claim.task_uuid for claim in claims}, key=lambda item: item.int)
            )
            if len(candidates) < 2:
                continue
            authoritative = {
                claim.task_uuid
                for claim in claims
                if claim.strength == "authoritative_legacy"
            }
            result.append(
                {
                    "source_scope": source_scope,
                    "alias": alias,
                    "kind": "authoritative_legacy_collision"
                    if len(authoritative) > 1
                    else "display_alias_collision",
                    "candidate_task_uuids": [
                        str(task_uuid) for task_uuid in candidates
                    ],
                    "source_paths": sorted(
                        {str(claim.source_path) for claim in claims}
                    ),
                    "claim_strengths": sorted({claim.strength for claim in claims}),
                    "blocking": len(authoritative) > 1,
                }
            )
        return result

    def resolve(
        self,
        source_scope: str,
        task_id: str | None,
        task_uuid: str | None,
    ) -> TaskReferenceResolution:
        parsed_uuid: UUID | None = None
        candidate_reference = task_uuid if task_uuid is not None else task_id
        candidate_uuid: UUID | None = None
        if candidate_reference:
            try:
                candidate_uuid = parse_uuid7(candidate_reference)
            except ValueError:
                candidate_uuid = None
        if candidate_uuid is not None:
            resolved_uuid = self.uuid_alias_mappings.get(
                (source_scope, candidate_uuid), candidate_uuid
            )
            if resolved_uuid in self.known_uuids:
                parsed_uuid = resolved_uuid
        if parsed_uuid is not None:
            if not task_id:
                return TaskReferenceResolution(
                    "resolved", parsed_uuid, (parsed_uuid,), "task_uuid"
                )
            alias_candidates = self.candidates(source_scope, task_id)
            if not alias_candidates:
                return TaskReferenceResolution(
                    "resolved",
                    parsed_uuid,
                    (parsed_uuid,),
                    "task_uuid",
                    "unrecognized_alias",
                )
            if parsed_uuid in alias_candidates:
                return TaskReferenceResolution(
                    "resolved", parsed_uuid, alias_candidates, "task_uuid"
                )
            return TaskReferenceResolution(
                "uuid_alias_mismatch", None, alias_candidates, None
            )

        if task_uuid:
            return TaskReferenceResolution("unknown", None, (), None)
        if not task_id:
            return TaskReferenceResolution("unknown", None, (), None)
        candidates = self.candidates(source_scope, task_id)
        if not candidates:
            return TaskReferenceResolution("unknown", None, (), None)
        if len(candidates) > 1:
            return TaskReferenceResolution("ambiguous", None, candidates, None)
        return TaskReferenceResolution("resolved", candidates[0], candidates, "task_id")


def reference_blocker(
    resolution: TaskReferenceResolution,
    *,
    source_scope: str,
    path: Path,
    field: str,
    task_id: object,
    task_uuid: object,
) -> dict[str, object]:
    code = {
        "ambiguous": "ambiguous_task_alias_reference",
        "uuid_alias_mismatch": "task_reference_uuid_alias_mismatch",
        "unknown": "unresolved_task_reference",
    }.get(resolution.status, "unresolved_task_reference")
    return {
        "code": code,
        "source_ledger_ref": source_scope,
        "path": str(path),
        "field": field,
        "task_id": task_id,
        "task_uuid": task_uuid,
        "candidate_task_uuids": [str(candidate) for candidate in resolution.candidates],
    }


def resolve_task_uuid(
    source_scope: str,
    task_id: str | None,
    task_uuid: str | None,
    resolver: Layout6IdentityResolver,
    *,
    path: Path | None = None,
    field: str = "task_id",
    blockers: list[dict[str, object]] | None = None,
    warnings: list[dict[str, object]] | None = None,
) -> UUID | None:
    resolution = resolver.resolve(source_scope, task_id, task_uuid)
    if resolution.warning is not None:
        warning: dict[str, object] = {
            "code": resolution.warning,
            "source_ledger_ref": source_scope,
            "field": field,
            "task_id": task_id,
            "task_uuid": task_uuid,
        }
        if path is not None:
            warning["path"] = str(path)
        if warning not in resolver.reference_warnings:
            resolver.reference_warnings.append(warning)
        if warnings is not None and warning not in warnings:
            warnings.append(warning)
    if resolution.status != "resolved" and blockers is not None and path is not None:
        blocker = reference_blocker(
            resolution,
            source_scope=source_scope,
            path=path,
            field=field,
            task_id=task_id,
            task_uuid=task_uuid,
        )
        if blocker not in blockers:
            blockers.append(blocker)
    return resolution.task_uuid


def relation_alias(
    source_scope: str,
    task_id: object,
    task_uuid: object,
    resolver: Layout6IdentityResolver,
    new_aliases: dict[UUID, str],
    blockers: list[dict[str, object]],
    owner_uuid: UUID,
    path: Path,
    *,
    field: str = "task_id",
) -> tuple[str | None, str | None]:
    if task_id is None and task_uuid is None:
        return None, None
    task_id_value = task_id if isinstance(task_id, str) else None
    task_uuid_value = task_uuid if isinstance(task_uuid, str) else None
    resolved: UUID | None
    if (
        field == "task_id"
        and task_uuid_value is None
        and task_id_value is not None
        and owner_uuid in resolver.candidates(source_scope, task_id_value)
    ):
        resolved = owner_uuid
    else:
        resolved = resolve_task_uuid(
            source_scope,
            task_id_value,
            task_uuid_value,
            resolver,
            path=path,
            field=field,
            blockers=blockers,
        )
    if resolved is None or resolved not in new_aliases:
        return task_id_value, task_uuid_value
    return new_aliases[resolved], str(resolved)


def rewrite_snapshot_ref(
    value: str,
    source_scope: str,
    resolver: Layout6IdentityResolver,
    new_aliases: dict[UUID, str],
    blockers: list[dict[str, object]],
    path: Path,
    owner_uuid: UUID,
) -> str:
    parts = Path(value).parts
    if "workspace-snapshots" not in parts:
        return value
    index = parts.index("workspace-snapshots")
    if index + 1 >= len(parts):
        blockers.append(
            {"code": "unresolved_workspace_snapshot", "path": str(path), "ref": value}
        )
        return value
    suffix = parts[index + 2 :]
    if not suffix or any(part in {".", ".."} for part in suffix):
        blockers.append(
            {"code": "unsafe_workspace_snapshot_ref", "path": str(path), "ref": value}
        )
        return value
    task_ref = parts[index + 1]
    task_uuid: UUID | None = None
    if owner_uuid in resolver.candidates(source_scope, task_ref):
        task_uuid = owner_uuid
    else:
        blocker_count = len(blockers)
        task_uuid = resolve_task_uuid(
            source_scope,
            task_ref,
            None,
            resolver,
            path=path,
            field="workspace_snapshot_ref",
            blockers=blockers,
        )
        if task_uuid is None and len(blockers) == blocker_count:
            blockers.append(
                {
                    "code": "unresolved_workspace_snapshot",
                    "path": str(path),
                    "ref": value,
                }
            )
    if task_uuid is None or task_uuid not in new_aliases:
        return value
    return (
        Path("runtime") / "workspace-snapshots" / str(task_uuid) / Path(*suffix)
    ).as_posix()
