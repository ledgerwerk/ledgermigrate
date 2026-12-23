"""Standalone scanning and reconciliation for layout-6 primary records."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from uuid import UUID

import tomllib
from ledgercore import parse_uuid7
from ledgercore.frontmatter import read_front_matter_document

from .layout6_branch_layout import Layout6Namespace
from .layout6_identity_resolution import (
    AliasClaim,
    Layout6IdentityResolver,
    reference_blocker,
    relation_alias,
    rewrite_snapshot_ref,
)
from .layout6_mount_topology import path_digest

_LEGACY_UUID7_EPOCH_MS = 946_684_800_000
_LEGACY_TASK_ID_PATTERN = re.compile(r"^task-([0-9]{4,})$")

_TASK_STATUS_STAGES = {
    "draft",
    "planning",
    "plan_review",
    "approved",
    "implementing",
    "implemented",
    "validating",
    "done",
    "failed_validation",
    "cancelled",
}


@dataclass(frozen=True, slots=True)
class Layout6IdentitySource:
    namespace: Layout6Namespace
    task_uuid: UUID
    path: Path
    state: str
    legacy_task_id: str | None
    tombstone: dict[str, object] | None = None


@dataclass(frozen=True, slots=True)
class Layout6TaskSource:
    namespace: Layout6Namespace
    task_uuid: UUID
    task_id: str
    path: Path
    task_path: Path
    metadata: dict[str, object]
    body: str
    legacy_task_id: str | None
    recovered_task_record: bytes | None = None


@dataclass(frozen=True, slots=True)
class Layout6PrimaryInventory:
    identities: tuple[Layout6IdentitySource, ...]
    tasks: tuple[Layout6TaskSource, ...]
    resolver: Layout6IdentityResolver
    project_aliases: dict[UUID, str]
    blockers: tuple[dict[str, object], ...]


@dataclass(frozen=True, slots=True)
class Layout6IntroductionSource:
    namespace: Layout6Namespace
    path: Path
    record: dict[str, object]


@dataclass(frozen=True, slots=True)
class Layout6IntroductionAssessment:
    records: tuple[Layout6IntroductionSource, ...]
    id_map: dict[tuple[str, str], str]
    slug_map: dict[tuple[str, str], str]
    blockers: tuple[dict[str, object], ...]
    deduplications: tuple[dict[str, object], ...]


@dataclass(frozen=True, slots=True)
class Layout6ReleaseAssessment:
    summaries: tuple[dict[str, object], ...]
    blockers: tuple[dict[str, object], ...]
    deduplications: tuple[dict[str, object], ...]


def _json_hash(value: object) -> str:
    def normalize_date(value: object) -> str:
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError(f"Unsupported JSON value: {type(value).__name__}.")

    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            default=normalize_date,
        ).encode("utf-8")
    ).hexdigest()


def _legacy_task_number(value: object) -> int | None:
    if not isinstance(value, str):
        return None
    match = _LEGACY_TASK_ID_PATTERN.fullmatch(value)
    if match is None:
        return None
    number = int(match.group(1))
    return number if number > 0 and f"task-{number:04d}" == value else None


def _deterministic_legacy_task_uuid(
    project_uuid: str, ledger_ref: str, legacy_task_id: str, created_at: str
) -> UUID:
    number = _legacy_task_number(legacy_task_id)
    if number is None or not project_uuid or not ledger_ref or not created_at:
        raise ValueError("Invalid legacy task identity inputs.")
    timestamp_ms = _LEGACY_UUID7_EPOCH_MS + number
    entropy = int.from_bytes(
        hashlib.sha256(
            f"{UUID(project_uuid)!s}\0{ledger_ref}\0{legacy_task_id}\0{created_at}".encode()
        ).digest(),
        "big",
    ) & ((1 << 74) - 1)
    rand_a = entropy >> 62
    rand_b = entropy & ((1 << 62) - 1)
    value = (timestamp_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b
    return parse_uuid7(UUID(int=value))


def _legacy_id_for_record(metadata: dict[str, object], task_uuid: UUID) -> str | None:
    explicit = metadata.get("legacy_task_id")
    if explicit is not None:
        if _legacy_task_number(explicit) is None:
            raise ValueError("legacy_task_id is not a canonical task alias.")
        return str(explicit)
    task_id = metadata.get("id")
    number = _legacy_task_number(task_id)
    if number is not None and task_uuid.int >> 80 == _LEGACY_UUID7_EPOCH_MS + number:
        return str(task_id)
    return None


def _read_uuid_tombstone(path: Path) -> tuple[UUID, dict[str, object], str | None]:
    task_uuid = parse_uuid7(path.stem)
    if str(task_uuid) != path.stem:
        raise ValueError("Tombstone filename is not a canonical UUIDv7.")
    payload = tomllib.loads(path.read_text(encoding="utf-8"))
    if (
        payload.get("schema_version") != 2
        or payload.get("object_type") != "task_identity_tombstone"
        or payload.get("task_uuid") != str(task_uuid)
        or not isinstance(payload.get("reason"), str)
        or not isinstance(payload.get("created_at"), str)
    ):
        raise ValueError("Task identity tombstone has an invalid schema.")
    legacy_id = payload.get("legacy_task_id")
    if legacy_id is not None and _legacy_task_number(legacy_id) is None:
        raise ValueError("Task identity tombstone has an invalid legacy_task_id.")
    return task_uuid, payload, legacy_id if isinstance(legacy_id, str) else None


def _read_legacy_tombstone(
    path: Path, namespace: Layout6Namespace, project_uuid: str
) -> tuple[UUID, dict[str, object], str]:
    legacy_task_id = path.stem
    if _legacy_task_number(legacy_task_id) is None:
        raise ValueError("Legacy tombstone filename is not a canonical task alias.")
    payload = tomllib.loads(path.read_text(encoding="utf-8"))
    created_at = payload.get("created_at")
    if (
        payload.get("schema_version") != 1
        or payload.get("object_type") != "task_id_tombstone"
        or payload.get("id") != legacy_task_id
        or not isinstance(created_at, str)
    ):
        raise ValueError("Legacy task tombstone has an invalid schema.")
    task_uuid = _deterministic_legacy_task_uuid(
        project_uuid, namespace.ref, legacy_task_id, created_at
    )
    return task_uuid, payload, legacy_task_id


def _validate_task_record(
    metadata: dict[str, object], task_uuid: UUID
) -> tuple[str, str | None]:
    if metadata.get("object_type") != "task":
        raise ValueError("Task record object_type must be 'task'.")
    schema_version = metadata.get("schema_version")
    if not isinstance(schema_version, int) or schema_version > 1:
        raise ValueError("Task schema_version is missing or unsupported.")
    if "file_version" in metadata and metadata["file_version"] != "v2":
        raise ValueError("Task file_version is unsupported.")
    for field in ("slug", "title"):
        if not isinstance(metadata.get(field), str) or not metadata[field]:
            raise ValueError(f"Task {field} is missing or invalid.")
    status = metadata.get("status")
    if not isinstance(status, str) or not status:
        status = metadata.get("status_stage")
    if not isinstance(status, str) or status not in _TASK_STATUS_STAGES:
        raise ValueError("Task status is missing or unsupported.")
    task_id = metadata.get("id")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("Task record id is missing or invalid.")
    return task_id, _legacy_id_for_record(metadata, task_uuid)


def _scan_task_directories(
    namespace: Layout6Namespace,
    blockers: list[dict[str, object]],
    reallocated_task_uuids: dict[Path, UUID] | None = None,
    empty_receipt_path_fingerprints: dict[Path, str] | None = None,
) -> tuple[list[Layout6IdentitySource], list[Layout6TaskSource]]:
    identities: list[Layout6IdentitySource] = []
    tasks: list[Layout6TaskSource] = []
    tasks_dir = namespace.tasks_dir
    if not tasks_dir.exists():
        return identities, tasks
    if tasks_dir.is_symlink() or not tasks_dir.is_dir():
        blockers.append({"code": "invalid_tasks_path", "path": str(tasks_dir)})
        return identities, tasks

    for path in sorted(tasks_dir.iterdir(), key=lambda item: item.name):
        expected_empty_fingerprint = (empty_receipt_path_fingerprints or {}).get(path)
        if expected_empty_fingerprint is not None:
            actual_fingerprint = path_digest(path)
            if actual_fingerprint != expected_empty_fingerprint:
                blockers.append(
                    {
                        "code": "completed_receipt_empty_path_changed",
                        "source_ledger_ref": namespace.ref,
                        "path": str(path),
                        "expected_fingerprint": expected_empty_fingerprint,
                        "actual_fingerprint": actual_fingerprint,
                        "required_evidence": (
                            "regenerate the plan after inspecting this changed path"
                        ),
                    }
                )
            continue
        if path.is_symlink():
            blockers.append(
                {
                    "code": "symlink_source",
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                }
            )
            continue
        if not path.is_dir():
            continue
        reallocated_uuid = (reallocated_task_uuids or {}).get(path)
        if reallocated_uuid is None:
            try:
                task_uuid = parse_uuid7(path.name)
            except ValueError:
                blockers.append(
                    {
                        "code": "invalid_task_identity_path",
                        "source_ledger_ref": namespace.ref,
                        "path": str(path),
                    }
                )
                continue
        else:
            task_uuid = reallocated_uuid
        if reallocated_uuid is None and str(task_uuid) != path.name:
            blockers.append(
                {
                    "code": "invalid_task_identity_path",
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                }
            )
            continue
        for child in sorted(path.rglob("*")):
            if child.is_symlink():
                blockers.append(
                    {
                        "code": "symlink_source",
                        "source_ledger_ref": namespace.ref,
                        "path": str(child),
                    }
                )
        task_path = path / "task.md"
        if task_path.is_symlink():
            continue
        if not task_path.is_file():
            state = "reserved" if not any(path.iterdir()) else "incomplete"
            identities.append(
                Layout6IdentitySource(namespace, task_uuid, path, state, None)
            )
            continue
        try:
            metadata, body = read_front_matter_document(task_path)
            task_id, legacy_task_id = _validate_task_record(metadata, task_uuid)
        except Exception as exc:  # noqa: BLE001
            blockers.append(
                {
                    "code": "invalid_task_record",
                    "source_ledger_ref": namespace.ref,
                    "path": str(task_path),
                    "message": str(exc),
                }
            )
            continue
        identities.append(
            Layout6IdentitySource(namespace, task_uuid, path, "live", legacy_task_id)
        )
        tasks.append(
            Layout6TaskSource(
                namespace,
                task_uuid,
                task_id,
                path,
                task_path,
                metadata,
                body,
                legacy_task_id,
            )
        )
    return identities, tasks


def _scan_tombstones(
    namespace: Layout6Namespace,
    project_uuid: str,
    blockers: list[dict[str, object]],
) -> list[Layout6IdentitySource]:
    identities: list[Layout6IdentitySource] = []
    tombstones = namespace.tombstones_dir
    if not tombstones.exists():
        return identities
    if tombstones.is_symlink() or not tombstones.is_dir():
        blockers.append({"code": "invalid_tombstones_path", "path": str(tombstones)})
        return identities
    for path in sorted(tombstones.iterdir(), key=lambda item: item.name):
        if path.is_symlink():
            blockers.append({"code": "symlink_source", "path": str(path)})
            continue
        if not path.is_file() or path.suffix != ".toml":
            blockers.append({"code": "invalid_tombstone", "path": str(path)})
            continue
        try:
            legacy_id: str | None
            if path.stem.startswith("task-"):
                task_uuid, payload, legacy_id = _read_legacy_tombstone(
                    path, namespace, project_uuid
                )
            else:
                task_uuid, payload, legacy_id = _read_uuid_tombstone(path)
            identities.append(
                Layout6IdentitySource(
                    namespace, task_uuid, path, "tombstone", legacy_id, payload
                )
            )
        except (OSError, ValueError, tomllib.TOMLDecodeError) as exc:
            blockers.append(
                {
                    "code": "invalid_tombstone",
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                    "message": str(exc),
                }
            )
    return identities


def _claims_for_namespace(
    namespace: Layout6Namespace,
    identities: list[Layout6IdentitySource],
    tasks: list[Layout6TaskSource],
) -> list[AliasClaim]:
    ordered_identities = sorted(identities, key=lambda item: item.task_uuid.int)
    local_aliases = {
        (identity.task_uuid, identity.path): f"task-{number:04d}"
        for number, identity in enumerate(ordered_identities, start=1)
    }
    claims = [
        AliasClaim(
            namespace.ref,
            local_aliases[(identity.task_uuid, identity.path)],
            identity.task_uuid,
            "inventory_alias",
            identity.path,
        )
        for identity in identities
    ]
    claims.extend(
        AliasClaim(
            namespace.ref,
            identity.legacy_task_id,
            identity.task_uuid,
            "authoritative_legacy",
            identity.path,
        )
        for identity in identities
        if identity.legacy_task_id is not None
    )
    claims.extend(
        AliasClaim(
            namespace.ref,
            str(task.metadata["id"]),
            task.task_uuid,
            "authoritative_legacy"
            if task.legacy_task_id == task.metadata["id"]
            else "display_alias",
            task.task_path,
        )
        for task in tasks
        if isinstance(task.metadata.get("id"), str)
    )
    return claims


def scan_layout6_tasks(
    namespaces: tuple[Layout6Namespace, ...],
    project_uuid: str,
    reallocated_task_uuids: dict[Path, UUID] | None = None,
    uuid_alias_mappings: dict[tuple[str, UUID], UUID] | None = None,
    empty_receipt_path_fingerprints: dict[Path, str] | None = None,
) -> Layout6PrimaryInventory:
    identities: list[Layout6IdentitySource] = []
    tasks: list[Layout6TaskSource] = []
    blockers: list[dict[str, object]] = []
    claims: list[AliasClaim] = []
    for namespace in sorted(namespaces, key=lambda item: item.ref):
        namespace_identities, namespace_tasks = _scan_task_directories(
            namespace,
            blockers,
            reallocated_task_uuids,
            empty_receipt_path_fingerprints,
        )
        namespace_identities.extend(_scan_tombstones(namespace, project_uuid, blockers))
        claims.extend(
            _claims_for_namespace(namespace, namespace_identities, namespace_tasks)
        )
        identities.extend(namespace_identities)
        tasks.extend(namespace_tasks)

    resolver = Layout6IdentityResolver(tuple(claims), uuid_alias_mappings)
    ordered_uuids = sorted(
        {identity.task_uuid for identity in identities}, key=lambda item: item.int
    )
    project_aliases = {
        task_uuid: f"task-{number:04d}"
        for number, task_uuid in enumerate(ordered_uuids, start=1)
    }
    for conflict in resolver.collisions():
        if conflict["blocking"]:
            blockers.append({"code": "authoritative_identity_collision", **conflict})
    return Layout6PrimaryInventory(
        identities=tuple(identities),
        tasks=tuple(tasks),
        resolver=resolver,
        project_aliases=project_aliases,
        blockers=tuple(blockers),
    )


def reviewable_task_identity_groups(
    inventory: Layout6PrimaryInventory,
) -> list[dict[str, object]]:
    tasks_by_id: dict[str, list[Layout6TaskSource]] = {}
    for task in inventory.tasks:
        tasks_by_id.setdefault(task.task_id, []).append(task)

    groups: list[dict[str, object]] = []
    for task_id, tasks in sorted(tasks_by_id.items()):
        tasks = sorted(
            tasks,
            key=lambda item: (item.namespace.ref, item.task_uuid.int, str(item.path)),
        )
        source_counts: dict[str, int] = {}
        for task in tasks:
            source_counts[task.namespace.ref] = (
                source_counts.get(task.namespace.ref, 0) + 1
            )
        candidate_uuids = {task.task_uuid for task in tasks}
        if (
            len(source_counts) < 2
            or any(count != 1 for count in source_counts.values())
            or len(candidate_uuids) < 2
        ):
            continue
        groups.append(
            {
                "task_id": task_id,
                "candidate_sources": [
                    {
                        "source_ledger_ref": task.namespace.ref,
                        "task_uuid": str(task.task_uuid),
                    }
                    for task in tasks
                ],
                "candidate_task_uuids": sorted(
                    str(task_uuid) for task_uuid in candidate_uuids
                ),
                "candidates": [
                    {
                        "source_ledger_ref": task.namespace.ref,
                        "task_uuid": str(task.task_uuid),
                        "slug": task.metadata.get("slug"),
                        "title": task.metadata.get("title"),
                        "source_path": str(task.path),
                    }
                    for task in tasks
                ],
            }
        )
    return groups


def reviewed_task_identity_reallocations(
    inventory: Layout6PrimaryInventory,
    decisions: list[dict[str, object]],
) -> tuple[dict[Path, UUID], dict[tuple[str, UUID], UUID], dict[UUID, Path]]:
    reallocated: dict[Path, UUID] = {}
    uuid_alias_mappings: dict[tuple[str, UUID], UUID] = {}
    canonical_task_bundle_paths: dict[UUID, Path] = {}
    for decision in decisions:
        task_id = decision.get("task_id")
        raw_canonical = decision.get("canonical_task_uuid")
        raw_sources = decision.get("candidate_sources")
        raw_canonical_source = decision.get("canonical_source_ledger_ref")
        if (
            not isinstance(task_id, str)
            or not isinstance(raw_canonical, str)
            or not isinstance(raw_sources, list)
            or raw_canonical_source is not None
            and not isinstance(raw_canonical_source, str)
        ):
            raise TypeError("Reviewed task identity decision is malformed.")
        canonical_task_uuid = parse_uuid7(raw_canonical)
        canonical_source_ref = raw_canonical_source or None
        sources: set[tuple[str, UUID]] = set()
        for source in raw_sources:
            if not isinstance(source, dict):
                raise TypeError("Reviewed task identity source is malformed.")
            source_ref = source.get("source_ledger_ref")
            source_uuid = source.get("task_uuid")
            if not isinstance(source_ref, str) or not isinstance(source_uuid, str):
                raise TypeError("Reviewed task identity source is malformed.")
            sources.add((source_ref, parse_uuid7(source_uuid)))
        matched_sources: set[tuple[str, UUID]] = set()
        selected_paths: list[Path] = []
        for task in inventory.tasks:
            source_key = (task.namespace.ref, task.task_uuid)
            if task.task_id == task_id and source_key in sources:
                matched_sources.add(source_key)
                if task.task_uuid != canonical_task_uuid:
                    reallocated[task.path] = canonical_task_uuid
                    uuid_alias_mappings[source_key] = canonical_task_uuid
                if canonical_source_ref is not None and source_key == (
                    canonical_source_ref,
                    canonical_task_uuid,
                ):
                    selected_paths.append(task.path)
        if matched_sources != sources:
            raise TypeError("Reviewed task identity sources changed during planning.")
        if canonical_source_ref is not None:
            if len(selected_paths) != 1:
                raise TypeError("Reviewed canonical task bundle source is not unique.")
            prior_path = canonical_task_bundle_paths.get(canonical_task_uuid)
            if prior_path is not None and prior_path != selected_paths[0]:
                raise TypeError("Reviewed canonical task bundle source is ambiguous.")
            canonical_task_bundle_paths[canonical_task_uuid] = selected_paths[0]
    return reallocated, uuid_alias_mappings, canonical_task_bundle_paths


_RELATIONSHIP_FIELDS = {
    "parent_task_id",
    "boundary_task_id",
    "required_task_id",
    "previous_task_id",
    "related_task_id",
}
_REMOVED_TASK_FIELDS = {
    "ledger_ref",
    "source_ledger_ref",
    "legacy_task_id",
    "source_legacy_task_id",
}


def _rewrite_intro_ref(
    value: object,
    *,
    task: Layout6TaskSource,
    introduction_map: dict[tuple[str, str], str],
    blockers: list[dict[str, object]],
    path: Path,
) -> object:
    mapped = (
        introduction_map.get((task.namespace.ref, value))
        if isinstance(value, str)
        else None
    )
    if mapped is None:
        blockers.append(
            {
                "code": "unresolved_introduction_ref",
                "source_ledger_ref": task.namespace.ref,
                "path": str(path),
                "intro_ref": value,
            }
        )
        return value
    return mapped


def _rewrite_nested_value(
    value: object,
    key: str,
    *,
    task: Layout6TaskSource,
    aliases: dict[UUID, str],
    resolver: Layout6IdentityResolver,
    introduction_map: dict[tuple[str, str], str],
    blockers: list[dict[str, object]],
    path: Path,
) -> object:
    if isinstance(value, dict):
        return rewrite_task_metadata(
            value,
            task=task,
            aliases=aliases,
            resolver=resolver,
            introduction_map=introduction_map,
            blockers=blockers,
            path=path,
            is_task_record=False,
        )
    if isinstance(value, list):
        if key in {"intro_refs", "introduction_refs"}:
            return [
                _rewrite_intro_ref(
                    item,
                    task=task,
                    introduction_map=introduction_map,
                    blockers=blockers,
                    path=path,
                )
                for item in value
            ]
        if key.endswith("_task_ids"):
            return [
                relation_alias(
                    task.namespace.ref,
                    item,
                    None,
                    resolver,
                    aliases,
                    blockers,
                    task.task_uuid,
                    path,
                    field=key,
                )[0]
                or item
                for item in value
            ]
        return [
            _rewrite_nested_value(
                item,
                key,
                task=task,
                aliases=aliases,
                resolver=resolver,
                introduction_map=introduction_map,
                blockers=blockers,
                path=path,
            )
            for item in value
        ]
    if key in {"introduction_ref", "intro_ref"} and isinstance(value, str):
        return _rewrite_intro_ref(
            value,
            task=task,
            introduction_map=introduction_map,
            blockers=blockers,
            path=path,
        )
    if key in _RELATIONSHIP_FIELDS | {"task_id"} and isinstance(value, str):
        alias, _task_uuid = relation_alias(
            task.namespace.ref,
            value,
            None,
            resolver,
            aliases,
            blockers,
            task.task_uuid,
            path,
            field=key,
        )
        return alias if alias is not None else value
    return value


def rewrite_task_metadata(
    metadata: dict[str, object],
    *,
    task: Layout6TaskSource,
    aliases: dict[UUID, str],
    resolver: Layout6IdentityResolver,
    introduction_map: dict[tuple[str, str], str],
    blockers: list[dict[str, object]],
    path: Path | None = None,
    is_task_record: bool = True,
) -> dict[str, object]:
    source_path = task.task_path if path is None else path
    result: dict[str, object] = {}
    for key, value in metadata.items():
        if key in _REMOVED_TASK_FIELDS:
            continue
        if is_task_record and key == "id":
            result[key] = aliases[task.task_uuid]
            continue
        if is_task_record and key == "task_uuid":
            result[key] = str(task.task_uuid)
            continue
        if key in _RELATIONSHIP_FIELDS:
            uuid_key = key.removesuffix("_id") + "_uuid"
            alias, relation_uuid = relation_alias(
                task.namespace.ref,
                value,
                metadata.get(uuid_key),
                resolver,
                aliases,
                blockers,
                task.task_uuid,
                source_path,
                field=key,
            )
            if alias is not None:
                result[key] = alias
            if relation_uuid is not None:
                result[uuid_key] = relation_uuid
            continue
        if key == "task_id":
            stored_id = value if isinstance(value, str) else None
            relation_uuid_field = (
                "required_task_uuid"
                if metadata.get("object_type") == "requirement"
                else "task_uuid"
            )
            stored_uuid = metadata.get(relation_uuid_field)
            stored_task_uuid = stored_uuid if isinstance(stored_uuid, str) else None
            alias, relation_uuid = relation_alias(
                task.namespace.ref,
                stored_id,
                stored_task_uuid,
                resolver,
                aliases,
                blockers,
                task.task_uuid,
                source_path,
                field=key,
            )
            if alias is not None:
                result[key] = alias
            if relation_uuid is not None:
                result[relation_uuid_field] = relation_uuid
            continue
            result[key] = rewrite_snapshot_ref(
                value,
                task.namespace.ref,
                resolver,
                aliases,
                blockers,
                source_path,
                task.task_uuid,
            )
            continue
        result[key] = _rewrite_nested_value(
            value,
            key,
            task=task,
            aliases=aliases,
            resolver=resolver,
            introduction_map=introduction_map,
            blockers=blockers,
            path=source_path,
        )
    if is_task_record:
        result["id"] = aliases[task.task_uuid]
        result["task_uuid"] = str(task.task_uuid)
    return result


def task_bundle_fingerprint(
    task: Layout6TaskSource,
    aliases: dict[UUID, str],
    resolver: Layout6IdentityResolver,
    introduction_map: dict[tuple[str, str], str],
    metadata_overrides: dict[str, dict[str, object]] | None = None,
) -> tuple[dict[str, str], list[dict[str, object]]]:
    files: dict[str, str] = {}
    blockers: list[dict[str, object]] = []
    for path in sorted(task.path.rglob("*")):
        relative = path.relative_to(task.path).as_posix()
        if path.is_symlink():
            files[relative] = "symlink"
            blockers.append({"code": "symlink_source", "path": str(path)})
            continue
        if path.is_dir():
            continue
        if path.suffix.lower() == ".md":
            metadata, body = read_front_matter_document(path)
            override = (metadata_overrides or {}).get(str(path))
            if override is not None:
                metadata = {**metadata, **override}
            rewritten = rewrite_task_metadata(
                metadata,
                task=task,
                aliases=aliases,
                resolver=resolver,
                introduction_map=introduction_map,
                blockers=blockers,
                path=path,
                is_task_record=relative == "task.md",
            )
            files[relative] = _json_hash({"metadata": rewritten, "body": body})
        else:
            files[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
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
        files["task.md"] = _json_hash({"metadata": rewritten, "body": task.body})
    return files, blockers


def _raw_task_bundle_fingerprints(task: Layout6TaskSource) -> dict[str, str]:
    fingerprints: dict[str, str] = {}
    for path in sorted(task.path.rglob("*")):
        relative = path.relative_to(task.path).as_posix()
        if path.is_symlink():
            fingerprints[relative] = "symlink"
        elif path.is_file():
            fingerprints[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    if task.recovered_task_record is not None:
        fingerprints["task.md"] = hashlib.sha256(task.recovered_task_record).hexdigest()
    return fingerprints


def _task_bundle_source_evidence(
    task: Layout6TaskSource,
    source_fingerprints: dict[Path, dict[str, str]],
    migrated_fingerprints: dict[Path, dict[str, str]],
) -> dict[str, object]:
    raw_files = source_fingerprints[task.path]
    migrated_files = migrated_fingerprints[task.path]
    return {
        "source_ledger_ref": task.namespace.ref,
        "source_task_uuid": task.path.name,
        "source_path": str(task.path),
        "source_bundle_fingerprint": _json_hash(raw_files),
        "source_file_fingerprints": raw_files,
        "migrated_bundle_fingerprint": _json_hash(migrated_files),
        "migrated_file_fingerprints": migrated_files,
    }


def reconcile_duplicate_identities(
    inventory: Layout6PrimaryInventory,
    introduction_map: dict[tuple[str, str], str],
    selected_task_paths: dict[UUID, Path] | None = None,
) -> tuple[
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
]:
    selected_task_paths = selected_task_paths or {}
    by_uuid: dict[UUID, list[Layout6IdentitySource]] = {}
    tasks_by_uuid: dict[UUID, list[Layout6TaskSource]] = {}
    for identity in inventory.identities:
        by_uuid.setdefault(identity.task_uuid, []).append(identity)
    for task in inventory.tasks:
        tasks_by_uuid.setdefault(task.task_uuid, []).append(task)

    blockers: list[dict[str, object]] = []
    deduplications: list[dict[str, object]] = []
    tombstone_deduplications: list[dict[str, object]] = []
    bundle_selections: list[dict[str, object]] = []
    for task_uuid, duplicates in sorted(by_uuid.items(), key=lambda item: item[0].int):
        if len(duplicates) < 2:
            continue
        live_tasks = tasks_by_uuid.get(task_uuid, [])
        source_paths = sorted(str(item.path) for item in duplicates)
        if len(live_tasks) != len(duplicates):
            tombstone_fingerprints = {
                _json_hash(
                    {
                        "state": identity.state,
                        "payload": {
                            key: value
                            for key, value in (identity.tombstone or {}).items()
                            if key not in {"source_ledger_ref", "source_legacy_task_id"}
                        },
                    }
                )
                for identity in duplicates
            }
            identical_tombstones = (
                not live_tasks
                and all(
                    identity.state in {"tombstone", "reserved"}
                    for identity in duplicates
                )
                and len(tombstone_fingerprints) == 1
            )
            if identical_tombstones:
                tombstone_deduplications.append(
                    {
                        "kind": "tombstone",
                        "task_uuid": str(task_uuid),
                        "source_paths": source_paths,
                        "deduplicated_count": len(duplicates) - 1,
                    }
                )
            else:
                blockers.append(
                    {
                        "code": "task_uuid_live_tombstone_collision"
                        if live_tasks
                        else "duplicate_tombstone_uuid",
                        "task_uuid": str(task_uuid),
                        "sources": source_paths,
                    }
                )
            continue

        ordered_tasks = sorted(
            live_tasks, key=lambda item: (item.namespace.ref, str(item.path))
        )
        migrated_fingerprints: dict[Path, dict[str, str]] = {}
        source_fingerprints: dict[Path, dict[str, str]] = {}
        for task in ordered_tasks:
            migrated, task_blockers = task_bundle_fingerprint(
                task,
                inventory.project_aliases,
                inventory.resolver,
                introduction_map,
            )
            migrated_fingerprints[task.path] = migrated
            source_fingerprints[task.path] = _raw_task_bundle_fingerprints(task)
            blockers.extend(task_blockers)
        differing_files = sorted(
            relative
            for relative in {
                name for files in migrated_fingerprints.values() for name in files
            }
            if len({files.get(relative) for files in migrated_fingerprints.values()})
            > 1
        )
        selected_path = selected_task_paths.get(task_uuid)
        selected_task = None
        if selected_path is not None:
            selected_matches = [
                task for task in ordered_tasks if task.path == selected_path
            ]
            if len(selected_matches) != 1:
                blockers.append(
                    {
                        "code": "reviewed_canonical_task_bundle_not_found",
                        "task_uuid": str(task_uuid),
                        "selected_source_path": str(selected_path),
                        "sources": source_paths,
                    }
                )
                continue
            selected_task = selected_matches[0]

            selected_evidence = _task_bundle_source_evidence(
                selected_task, source_fingerprints, migrated_fingerprints
            )
            bundle_selections.append(
                {
                    "task_id": selected_task.task_id,
                    "canonical_task_uuid": str(task_uuid),
                    "canonical_source_ledger_ref": selected_task.namespace.ref,
                    "selected_source_task_uuid": selected_task.path.name,
                    "selected_source_path": str(selected_task.path),
                    "selected_source_bundle_fingerprint": selected_evidence[
                        "source_bundle_fingerprint"
                    ],
                    "selected_source_file_fingerprints": selected_evidence[
                        "source_file_fingerprints"
                    ],
                    "selected_migrated_bundle_fingerprint": selected_evidence[
                        "migrated_bundle_fingerprint"
                    ],
                    "selected_migrated_file_fingerprints": selected_evidence[
                        "migrated_file_fingerprints"
                    ],
                    "differing_files": differing_files,
                    "nonselected_sources": [
                        _task_bundle_source_evidence(
                            task, source_fingerprints, migrated_fingerprints
                        )
                        for task in ordered_tasks
                        if task.path != selected_path
                    ],
                }
            )
        if differing_files:
            if selected_task is None:
                blockers.append(
                    {
                        "code": "divergent_task_uuid",
                        "task_uuid": str(task_uuid),
                        "sources": source_paths,
                        "differing_files": differing_files,
                    }
                )
        else:
            deduplications.append(
                {
                    "kind": "task_bundle",
                    "task_uuid": str(task_uuid),
                    "source_paths": source_paths,
                    "source_scopes": sorted(
                        {item.namespace.ref for item in live_tasks}
                    ),
                    "deduplicated_count": len(live_tasks) - 1,
                }
            )
    return blockers, deduplications, tombstone_deduplications, bundle_selections


def _read_introduction(
    namespace: Layout6Namespace,
    path: Path,
    blockers: list[dict[str, object]],
) -> Layout6IntroductionSource | None:
    if path.is_symlink():
        blockers.append({"code": "symlink_source", "path": str(path)})
        return None
    try:
        metadata, body = read_front_matter_document(path)
        if metadata.get("object_type") != "intro":
            raise ValueError("Introduction object_type must be 'intro'.")
        schema_version = metadata.get("schema_version")
        if not isinstance(schema_version, int) or schema_version > 1:
            raise ValueError("Introduction schema_version is missing or unsupported.")
        if "file_version" in metadata and metadata["file_version"] != "v2":
            raise ValueError("Introduction file_version is unsupported.")
        for field in ("id", "slug", "title"):
            if not isinstance(metadata.get(field), str) or not metadata[field]:
                raise ValueError(f"Introduction {field} is missing or invalid.")
        created_at = metadata.get("created_at")
        updated_at = metadata.get("updated_at")
        if not isinstance(created_at, str) or not isinstance(updated_at, str):
            raise TypeError("Introduction timestamps are missing or invalid.")
        raw_labels = metadata.get("labels")
        labels = (
            [label for label in raw_labels if isinstance(label, str)]
            if isinstance(raw_labels, list)
            else []
        )
    except Exception as exc:  # noqa: BLE001
        blockers.append(
            {
                "code": "invalid_introduction",
                "path": str(path),
                "message": str(exc),
            }
        )
        return None
    record = {
        "id": metadata["id"],
        "slug": metadata["slug"],
        "title": metadata["title"],
        "body": body.rstrip("\n"),
        "labels": labels,
        "created_at": created_at,
        "updated_at": updated_at,
    }
    return Layout6IntroductionSource(namespace, path, record)


def collect_introductions(
    namespaces: tuple[Layout6Namespace, ...],
) -> Layout6IntroductionAssessment:
    records: list[Layout6IntroductionSource] = []
    blockers: list[dict[str, object]] = []
    deduplications: list[dict[str, object]] = []
    for namespace in sorted(namespaces, key=lambda item: item.ref):
        directory = namespace.introductions_dir
        if not directory.exists():
            continue
        if directory.is_symlink() or not directory.is_dir():
            blockers.append(
                {"code": "invalid_introductions_path", "path": str(directory)}
            )
            continue
        for path in sorted(directory.glob("*.md")):
            source = _read_introduction(namespace, path, blockers)
            if source is not None:
                records.append(source)

    records.sort(
        key=lambda item: (item.namespace.ref, str(item.record["id"]), item.path.name)
    )
    seen_refs: dict[tuple[str, str, str], tuple[str, str]] = {}
    canonical_paths: dict[str, str] = {}
    used_ids: set[str] = set()
    used_slugs: set[str] = set()
    id_map: dict[tuple[str, str], str] = {}
    slug_map: dict[tuple[str, str], str] = {}
    canonical_by_semantics: dict[str, tuple[str, str]] = {}
    next_id = 1

    for source in records:
        record = source.record
        semantic = _json_hash(
            {
                "title": record["title"],
                "body": record["body"],
                "labels": record["labels"],
                "created_at": record["created_at"],
                "updated_at": record["updated_at"],
            }
        )
        for kind in ("id", "slug"):
            value = str(record[kind])
            key = (source.namespace.ref, kind, value)
            previous = seen_refs.get(key)
            if previous is not None and previous[0] != semantic:
                blockers.append(
                    {
                        "code": "ambiguous_introduction_identity",
                        "source_ledger_ref": source.namespace.ref,
                        "kind": kind,
                        "value": value,
                        "source_paths": sorted((previous[1], str(source.path))),
                    }
                )
            seen_refs[key] = (semantic, str(source.path))

        duplicate = canonical_by_semantics.get(semantic)
        if duplicate is not None:
            target_id, target_slug = duplicate
            id_map[(source.namespace.ref, str(record["id"]))] = target_id
            id_map[(source.namespace.ref, str(record["slug"]))] = target_id
            slug_map[(source.namespace.ref, str(record["id"]))] = target_slug
            deduplications.append(
                {
                    "kind": "introduction",
                    "source_scope": source.namespace.ref,
                    "source_path": str(source.path),
                    "canonical_source_path": canonical_paths[semantic],
                    "target_id": target_id,
                    "target_slug": target_slug,
                }
            )
            continue

        target_id = str(record["id"])
        if target_id in used_ids:
            while f"intro-{next_id:04d}" in used_ids:
                next_id += 1
            target_id = f"intro-{next_id:04d}"
            next_id += 1
        target_slug = str(record["slug"])
        if target_slug in used_slugs:
            suffix = _json_hash((source.namespace.ref, record["id"], semantic))[:8]
            base_slug = f"{_slugify(target_slug)}-{suffix}"
            target_slug = base_slug
            suffix_number = 2
            while target_slug in used_slugs:
                target_slug = f"{base_slug}-{suffix_number}"
                suffix_number += 1
        used_ids.add(target_id)
        used_slugs.add(target_slug)
        id_map[(source.namespace.ref, str(record["id"]))] = target_id
        id_map[(source.namespace.ref, str(record["slug"]))] = target_id
        slug_map[(source.namespace.ref, str(record["id"]))] = target_slug
        canonical_by_semantics[semantic] = (target_id, target_slug)
        canonical_paths[semantic] = str(source.path)

    return Layout6IntroductionAssessment(
        records=tuple(records),
        id_map=id_map,
        slug_map=slug_map,
        blockers=tuple(blockers),
        deduplications=tuple(deduplications),
    )


def _canonical_release_actor(value: object) -> dict[str, object]:
    actor = value if isinstance(value, dict) else {}
    raw_actor_type = actor.get("actor_type")
    actor_type = raw_actor_type if isinstance(raw_actor_type, str) else "agent"
    actor_type = actor_type or "agent"
    raw_actor_name = actor.get("actor_name")
    actor_name = raw_actor_name if isinstance(raw_actor_name, str) else "taskledger"
    actor_name = actor_name or "taskledger"
    if actor_type not in {"agent", "user", "system"}:
        raise ValueError("Release actor_type is invalid.")
    if not isinstance(actor_name, str):
        actor_name = "taskledger"
    raw_role = actor.get("role")
    role = raw_role if isinstance(raw_role, str) else None
    if role is not None and role not in {
        "planner",
        "implementer",
        "validator",
        "reviewer",
        "operator",
    }:
        raise ValueError("Release actor role is invalid.")
    return {
        "actor_type": actor_type,
        "actor_name": actor_name,
        "tool": actor.get("tool") if isinstance(actor.get("tool"), str) else None,
        "session_id": actor.get("session_id")
        if isinstance(actor.get("session_id"), str)
        else None,
        "host": actor.get("host") if isinstance(actor.get("host"), str) else None,
        "pid": actor.get("pid") if isinstance(actor.get("pid"), int) else None,
        "actor_id": actor.get("actor_id")
        if isinstance(actor.get("actor_id"), str)
        else None,
        "role": role if isinstance(role, str) else None,
        "harness_id": actor.get("harness_id")
        if isinstance(actor.get("harness_id"), str)
        else None,
        "command_pid": actor.get("command_pid")
        if isinstance(actor.get("command_pid"), int)
        else None,
        "pid_scope": actor.get("pid_scope")
        if actor.get("pid_scope") in {"owner", "command", "unverifiable_harness"}
        else None,
    }


def collect_releases(
    namespaces: tuple[Layout6Namespace, ...],
    resolver: Layout6IdentityResolver,
) -> Layout6ReleaseAssessment:
    versions: dict[str, tuple[str, str, str, str]] = {}
    summaries: list[dict[str, object]] = []
    blockers: list[dict[str, object]] = []
    deduplications: list[dict[str, object]] = []

    for namespace in sorted(namespaces, key=lambda item: item.ref):
        directory = namespace.releases_dir
        if not directory.exists():
            continue
        if directory.is_symlink() or not directory.is_dir():
            blockers.append({"code": "invalid_releases_path", "path": str(directory)})
            continue
        for path in sorted(directory.glob("*.md")):
            if path.is_symlink():
                blockers.append({"code": "symlink_source", "path": str(path)})
                continue
            try:
                metadata, body = read_front_matter_document(path)
                version = metadata.get("version")
                boundary_task_id = metadata.get("boundary_task_id")
                schema_version = metadata.get("schema_version")
                created_at = metadata.get("created_at")
                if metadata.get("object_type") != "release":
                    raise ValueError("Release object_type must be 'release'.")
                if not isinstance(version, str) or not version:
                    raise ValueError("Release version is missing or invalid.")
                if not isinstance(boundary_task_id, str) or not boundary_task_id:
                    raise ValueError("Release boundary_task_id is missing or invalid.")
                if not isinstance(schema_version, int) or schema_version > 1:
                    raise TypeError("Release schema_version is missing or unsupported.")
                if "file_version" in metadata and metadata["file_version"] != "v2":
                    raise ValueError("Release file_version is unsupported.")
                if not isinstance(created_at, str):
                    raise TypeError("Release created_at is missing or invalid.")
                file_version = metadata.get("file_version")
                if not isinstance(file_version, str) or not file_version:
                    file_version = "v2"
                task_count = metadata.get("task_count")
                if not isinstance(task_count, int):
                    task_count = None
                actor = _canonical_release_actor(metadata.get("created_by"))
                note = metadata.get("note")
                previous_version = metadata.get("previous_version")
                note = note if isinstance(note, str) else None
                previous_version = (
                    previous_version if isinstance(previous_version, str) else None
                )
                boundary_task_uuid = metadata.get("boundary_task_uuid")
                boundary_task_uuid = (
                    boundary_task_uuid if isinstance(boundary_task_uuid, str) else None
                )
            except Exception as exc:  # noqa: BLE001
                blockers.append(
                    {
                        "code": "invalid_release",
                        "path": str(path),
                        "message": str(exc),
                    }
                )
                continue

            resolved = resolver.resolve(
                namespace.ref, boundary_task_id, boundary_task_uuid
            )
            if resolved.task_uuid is None:
                blockers.append(
                    reference_blocker(
                        resolved,
                        source_scope=namespace.ref,
                        path=path,
                        field="boundary_task_id",
                        task_id=boundary_task_id,
                        task_uuid=boundary_task_uuid,
                    )
                )
                continue
            normalized: dict[str, object] = {
                "schema_version": schema_version,
                "object_type": "release",
                "file_version": file_version,
                "version": version,
                "created_at": created_at,
                "created_by": actor,
                "note": note,
                "task_count": task_count,
                "previous_version": previous_version,
                "body": body,
                "boundary_task_uuid": str(resolved.task_uuid),
            }
            semantic = _json_hash(normalized)
            previous = versions.get(version)
            if previous is not None and previous[0] != semantic:
                blockers.append(
                    {
                        "code": "divergent_release_version",
                        "version": version,
                        "sources": sorted((previous[1], str(path))),
                        "source_scopes": sorted((previous[3], namespace.ref)),
                    }
                )
            else:
                if previous is not None:
                    deduplications.append(
                        {
                            "kind": "release",
                            "version": version,
                            "canonical_source_path": previous[1],
                            "source_path": str(path),
                        }
                    )
                versions[version] = (
                    semantic,
                    previous[1] if previous else str(path),
                    str(resolved.task_uuid),
                    previous[3] if previous else namespace.ref,
                )
            summaries.append(
                {
                    "version": version,
                    "source_ledger_ref": namespace.ref,
                    "path": str(path),
                    "boundary_task_uuid": str(resolved.task_uuid),
                }
            )

    return Layout6ReleaseAssessment(
        summaries=tuple(summaries),
        blockers=tuple(blockers),
        deduplications=tuple(deduplications),
    )


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return slug or "intro"
