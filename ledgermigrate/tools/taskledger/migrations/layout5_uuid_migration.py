from __future__ import annotations

import base64
import hashlib
import json
import re
import subprocess
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import tomlkit
import yaml
from filelock import FileLock
from ledgercore import parse_uuid7
from ledgercore.atomic import atomic_write_text
from ledgercore.frontmatter import read_front_matter_document, render_front_matter_text

from ....errors import ApplyError, PlanError
from ....models import MigrationContext, ProviderPlanResult, StepApplyResult
from ..context import (
    TaskledgerContext,
    fingerprint_mounts,
    load_taskledger_context,
)
from .layout5_lock_review import (
    active_lock_index_findings,
    build_layout5_resolution_actions,
    reviewed_lock_decisions,
    scan_legacy_locks,
)
from .layout6_mount_topology import (
    backup_physical_mount_groups,
    discover_physical_mount_groups,
)

_JOURNAL_RELATIVE_PATH = Path("migrations/taskledger-layout5-to-layout6.json")
_UUID7_EPOCH_MS = 946_684_800_000
_RESERVATION_SCAFFOLD_DIRS = {
    "audit",
    "handoffs",
    "questions",
    "requirements",
    "reviews",
}
_RESERVATION_REASON = "unrecorded legacy allocation preserved as a reviewed reservation"
_UUID7_RANDOM_BITS = 74
_GAP_CREATED_AT = "2000-01-01T00:00:00+00:00"
_GAP_REASON = "unrecorded legacy allocation slot preserved during migration"
_RELATION_FIELDS = (
    "parent_task_id",
    "boundary_task_id",
    "required_task_id",
    "previous_task_id",
    "related_task_id",
    "task_id",
)


def _legacy_task_number(value: object) -> int | None:
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"task-(\d{4,})", value)
    if match is None:
        return None
    number = int(match.group(1))
    return number if number > 0 and value == f"task-{number:04d}" else None


def _deterministic_legacy_task_uuid(
    *, project_uuid: str, ledger_ref: str, legacy_task_id: str, created_at: str
) -> str:
    number = _legacy_task_number(legacy_task_id)
    if number is None or not ledger_ref.strip() or not created_at.strip():
        raise ValueError(f"Invalid legacy task identity: {legacy_task_id!r}.")
    project = str(UUID(project_uuid))
    timestamp_ms = _UUID7_EPOCH_MS + number
    if timestamp_ms >= 1 << 48:
        raise ValueError("Legacy task number exceeds UUIDv7 timestamp capacity.")
    seed = f"{project}\0{ledger_ref}\0{legacy_task_id}\0{created_at}".encode()
    entropy = int.from_bytes(hashlib.sha256(seed).digest(), "big") & (
        (1 << _UUID7_RANDOM_BITS) - 1
    )
    rand_a = entropy >> 62
    rand_b = entropy & ((1 << 62) - 1)
    value = (timestamp_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b
    return str(parse_uuid7(UUID(int=value)))


def _timestamp(value: object) -> str:
    if isinstance(value, date):
        result = value.isoformat()
    elif isinstance(value, str):
        result = value
    else:
        raise TypeError("Task created_at is missing or invalid.")
    if not result.strip():
        raise ValueError("Task created_at is missing or invalid.")
    return result


def _tree_sha256(root: Path, replacements: dict[Path, bytes] | None = None) -> str:
    digest = hashlib.sha256()
    for path in (root, *sorted(root.rglob("*"))):
        if path.is_symlink():
            raise ValueError(f"Task bundle contains a symlink: {path}.")
        relative = "." if path == root else path.relative_to(root).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        if path.is_dir():
            digest.update(b"DIR\0")
        elif path.is_file():
            digest.update(b"FILE\0")
            digest.update(
                replacements[path]
                if replacements is not None and path in replacements
                else path.read_bytes()
            )
        else:
            raise ValueError(f"Unsupported task bundle entry: {path}.")
    return digest.hexdigest()


def _read_toml(path: Path) -> dict[str, Any]:
    document = tomlkit.parse(path.read_text(encoding="utf-8"))
    return dict(document)


def _tombstone_text(
    task_uuid: str, legacy_task_id: str, reason: str, created_at: str
) -> str:
    values = (task_uuid, legacy_task_id, reason, created_at)
    return (
        "schema_version = 2\n"
        'object_type = "task_identity_tombstone"\n'
        f"task_uuid = {json.dumps(values[0], ensure_ascii=False)}\n"
        f"legacy_task_id = {json.dumps(values[1], ensure_ascii=False)}\n"
        f"reason = {json.dumps(values[2], ensure_ascii=False)}\n"
        f"created_at = {json.dumps(values[3], ensure_ascii=False)}\n"
    )


def _relation_uuid(
    metadata: dict[str, Any],
    field: str,
    live_identities: dict[str, str],
    source_path: Path,
    blockers: list[dict[str, Any]],
) -> None:
    uuid_field = f"{field.removesuffix('_id')}_uuid"
    legacy_id = metadata.get(field)
    stored_uuid = metadata.get(uuid_field)
    if legacy_id is None and stored_uuid is None:
        return
    if legacy_id is not None:
        if not isinstance(legacy_id, str) or legacy_id not in live_identities:
            blockers.append(
                {
                    "code": "unresolved_task_relation",
                    "path": str(source_path),
                    "field": field,
                    "task_id": legacy_id,
                }
            )
            return
        expected_uuid = live_identities[legacy_id]
        if stored_uuid is not None and stored_uuid != expected_uuid:
            blockers.append(
                {
                    "code": "conflicting_task_relation_identity",
                    "path": str(source_path),
                    "field": uuid_field,
                    "task_id": legacy_id,
                    "task_uuid": stored_uuid,
                    "expected_task_uuid": expected_uuid,
                }
            )
            return
        metadata[uuid_field] = expected_uuid
        return
    for candidate_id, candidate_uuid in live_identities.items():
        if candidate_uuid == stored_uuid:
            metadata[field] = candidate_id
            return
    blockers.append(
        {
            "code": "unresolved_task_relation_uuid",
            "path": str(source_path),
            "field": uuid_field,
            "task_uuid": stored_uuid,
        }
    )


def _relation_update(
    path: Path,
    source_relative_path: str,
    target_relative_path: str,
    metadata: dict[str, Any],
    body: str,
) -> dict[str, str] | None:
    original = path.read_bytes()
    updated = render_front_matter_text(metadata, body).encode("utf-8")
    if original == updated:
        return None
    return {
        "source_path": source_relative_path,
        "path": target_relative_path,
        "original_contents_base64": base64.b64encode(original).decode("ascii"),
        "updated_contents_base64": base64.b64encode(updated).decode("ascii"),
    }


def _rewrite_task_relations(
    ledger_dir: Path,
    task_renames: list[dict[str, Any]],
    live_identities: dict[str, str],
    blockers: list[dict[str, Any]],
) -> list[dict[str, str]]:
    updates: list[dict[str, str]] = []
    for rename in task_renames:
        old_id = str(rename["legacy_task_id"])
        source_dir = ledger_dir / str(rename["old"])
        target_dir = ledger_dir / str(rename["new"])
        task_path = source_dir / "task.md"
        if not task_path.is_file():
            continue
        metadata, body = read_front_matter_document(task_path)
        task_metadata = dict(metadata)
        for field in _RELATION_FIELDS[:-1]:
            _relation_uuid(task_metadata, field, live_identities, task_path, blockers)
        update = _relation_update(
            task_path,
            task_path.relative_to(ledger_dir).as_posix(),
            (target_dir / "task.md").relative_to(ledger_dir).as_posix(),
            task_metadata,
            body,
        )
        if update is not None:
            updates.append(update)

        requirements_dir = source_dir / "requirements"
        if not requirements_dir.is_dir():
            continue
        for requirement_path in sorted(requirements_dir.glob("req-*.md")):
            if requirement_path.is_symlink() or not requirement_path.is_file():
                blockers.append(
                    {"code": "invalid_requirement_path", "path": str(requirement_path)}
                )
                continue
            requirement_metadata, requirement_body = read_front_matter_document(
                requirement_path
            )
            updated_requirement = dict(requirement_metadata)
            owner_id = updated_requirement.get("parent_task_id") or old_id
            if not isinstance(owner_id, str) or owner_id not in live_identities:
                blockers.append(
                    {
                        "code": "unresolved_requirement_owner",
                        "path": str(requirement_path),
                        "task_id": owner_id,
                    }
                )
            else:
                owner_uuid = live_identities[str(owner_id)]
                stored_owner_uuid = updated_requirement.get("parent_task_uuid")
                if stored_owner_uuid is not None and stored_owner_uuid != owner_uuid:
                    blockers.append(
                        {
                            "code": "conflicting_task_relation_identity",
                            "path": str(requirement_path),
                            "field": "parent_task_uuid",
                            "task_id": owner_id,
                            "task_uuid": stored_owner_uuid,
                            "expected_task_uuid": owner_uuid,
                        }
                    )
                updated_requirement["parent_task_id"] = str(owner_id)
                updated_requirement["parent_task_uuid"] = owner_uuid

            target_id = updated_requirement.get("required_task_id")
            if target_id is None:
                target_id = updated_requirement.get("task_id")
            if target_id is None:
                if (
                    updated_requirement.get("required_task_uuid") is None
                    and updated_requirement.get("task_uuid") is None
                ):
                    blockers.append(
                        {
                            "code": "missing_requirement_target",
                            "path": str(requirement_path),
                        }
                    )
                _relation_uuid(
                    updated_requirement,
                    "required_task_id",
                    live_identities,
                    requirement_path,
                    blockers,
                )
                _relation_uuid(
                    updated_requirement,
                    "task_id",
                    live_identities,
                    requirement_path,
                    blockers,
                )
            elif not isinstance(target_id, str) or target_id not in live_identities:
                blockers.append(
                    {
                        "code": "unresolved_task_relation",
                        "path": str(requirement_path),
                        "field": "required_task_id",
                        "task_id": target_id,
                    }
                )
            else:
                target_uuid = live_identities[target_id]
                for uuid_field in ("task_uuid", "required_task_uuid"):
                    stored_uuid = updated_requirement.get(uuid_field)
                    if stored_uuid is not None and stored_uuid != target_uuid:
                        blockers.append(
                            {
                                "code": "conflicting_task_relation_identity",
                                "path": str(requirement_path),
                                "field": uuid_field,
                                "task_id": target_id,
                                "task_uuid": stored_uuid,
                                "expected_task_uuid": target_uuid,
                            }
                        )
                updated_requirement["task_id"] = target_id
                updated_requirement["required_task_id"] = target_id
                updated_requirement["task_uuid"] = target_uuid
                updated_requirement["required_task_uuid"] = target_uuid
            for field in ("boundary_task_id", "previous_task_id", "related_task_id"):
                _relation_uuid(
                    updated_requirement,
                    field,
                    live_identities,
                    requirement_path,
                    blockers,
                )
            relative = (
                target_dir / requirement_path.relative_to(source_dir)
            ).relative_to(ledger_dir)
            update = _relation_update(
                requirement_path,
                requirement_path.relative_to(ledger_dir).as_posix(),
                relative.as_posix(),
                updated_requirement,
                requirement_body,
            )
            if update is not None:
                updates.append(update)
    return updates


def _empty_reservation_shape(source: Path) -> dict[str, Any] | None:
    directories: list[str] = []
    file_count = 0
    for path in sorted(source.rglob("*")):
        if path.is_symlink():
            return None
        relative = path.relative_to(source).as_posix()
        if path.is_file():
            file_count += 1
            continue
        if not path.is_dir():
            return None
        if (
            len(Path(relative).parts) != 1
            or path.name not in _RESERVATION_SCAFFOLD_DIRS
        ):
            return None
        if any(path.iterdir()):
            return None
        directories.append(relative)
    if file_count:
        return None
    return {"file_count": 0, "directories": directories}


def _durable_identity_references(
    context: TaskledgerContext, source: Path, legacy_task_id: str, task_uuid: str
) -> list[str]:
    references: set[str] = set()
    source_root = source.resolve(strict=False)
    tokens = (legacy_task_id.encode("utf-8"), task_uuid.encode("ascii"))
    seen_paths: set[Path] = set()
    for mount in context.mounts.values():
        root = mount.resolve(strict=False)
        if root in seen_paths or not root.is_dir():
            continue
        seen_paths.add(root)
        for path in root.rglob("*"):
            if path.is_symlink() or not path.is_file():
                continue
            resolved = path.resolve(strict=False)
            if resolved == source_root or source_root in resolved.parents:
                continue
            try:
                contents = path.read_bytes()
            except OSError:
                references.add(str(path))
                continue
            if any(token in contents for token in tokens):
                references.add(str(path))
    return sorted(references)


def _plan_task_renames(
    context: TaskledgerContext,
    ledger_ref: str,
    ledger_dir: Path,
    blockers: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, str], list[dict[str, Any]]]:
    tasks_dir = ledger_dir / "tasks"
    if tasks_dir.is_symlink() or (tasks_dir.exists() and not tasks_dir.is_dir()):
        blockers.append({"code": "invalid_tasks_path", "path": str(tasks_dir)})
        return [], {}, []
    entries = (
        sorted(tasks_dir.iterdir(), key=lambda item: item.name)
        if tasks_dir.exists()
        else []
    )
    numeric_dirs: list[Path] = []
    uuid_dirs: list[Path] = []
    for entry in entries:
        if entry.is_symlink() or not entry.is_dir():
            blockers.append({"code": "invalid_task_directory", "path": str(entry)})
            continue
        if _legacy_task_number(entry.name) is not None:
            numeric_dirs.append(entry)
            continue
        try:
            parsed_uuid = parse_uuid7(entry.name)
        except ValueError:
            blockers.append({"code": "unknown_task_directory", "path": str(entry)})
            continue
        if str(parsed_uuid) != entry.name:
            blockers.append(
                {"code": "noncanonical_task_uuid_directory", "path": str(entry)}
            )
        else:
            uuid_dirs.append(entry)
    if numeric_dirs and uuid_dirs:
        blockers.append(
            {
                "code": "mixed_task_directories_without_migration_journal",
                "ledger_ref": ledger_ref,
                "path": str(tasks_dir),
            }
        )
    elif uuid_dirs and not numeric_dirs:
        blockers.append(
            {
                "code": "uuid_task_directories_without_migration_journal",
                "ledger_ref": ledger_ref,
                "path": str(tasks_dir),
            }
        )

    task_renames: list[dict[str, Any]] = []
    reservation_conversions: list[dict[str, Any]] = []
    live_identities: dict[str, str] = {}
    used_uuids: set[str] = set()
    for source in numeric_dirs:
        legacy_id = source.name
        task_path = source / "task.md"
        if task_path.is_symlink():
            blockers.append({"code": "invalid_task_record", "path": str(task_path)})
            continue
        if not task_path.is_file():
            try:
                tree_digest = _tree_sha256(source)
                reservation_uuid = _deterministic_legacy_task_uuid(
                    project_uuid=context.project_uuid,
                    ledger_ref=ledger_ref,
                    legacy_task_id=legacy_id,
                    created_at="legacy-reservation",
                )
                shape = _empty_reservation_shape(source)
                references = _durable_identity_references(
                    context, source, legacy_id, reservation_uuid
                )
            except (OSError, ValueError) as exc:
                blockers.append(
                    {
                        "code": "invalid_task_directory",
                        "path": str(source),
                        "message": str(exc),
                    }
                )
                continue
            if shape is None or references:
                blockers.append(
                    {
                        "code": "incomplete_legacy_task_identity",
                        "ledger_ref": ledger_ref,
                        "legacy_task_id": legacy_id,
                        "task_uuid": reservation_uuid,
                        "path": str(source),
                        "classification": (
                            "partial_missing_record"
                            if shape is None
                            else "referenced_missing_record"
                        ),
                        "source_tree_sha256": tree_digest,
                        "references": references[:5],
                        "reference_count": len(references),
                        "review_required": True,
                    }
                )
                continue
            destination = ledger_dir / "tombstones" / f"{reservation_uuid}.toml"
            if (
                reservation_uuid in used_uuids
                or destination.exists()
                or destination.is_symlink()
            ):
                blockers.append(
                    {
                        "code": "reservation_conversion_uuid_collision",
                        "ledger_ref": ledger_ref,
                        "legacy_task_id": legacy_id,
                        "task_uuid": reservation_uuid,
                    }
                )
                continue
            target = _tombstone_text(
                reservation_uuid,
                legacy_id,
                _RESERVATION_REASON,
                _GAP_CREATED_AT,
            ).encode("utf-8")
            used_uuids.add(reservation_uuid)
            reservation_conversions.append(
                {
                    "old": (Path("tasks") / legacy_id).as_posix(),
                    "new": (Path("tombstones") / f"{reservation_uuid}.toml").as_posix(),
                    "legacy_task_id": legacy_id,
                    "task_uuid": reservation_uuid,
                    "source_tree_sha256": tree_digest,
                    "source_shape": shape,
                    "target_contents_base64": base64.b64encode(target).decode("ascii"),
                }
            )
            continue

        try:
            metadata, _body = read_front_matter_document(task_path)
            if metadata.get("object_type") != "task" or metadata.get("id") != legacy_id:
                raise ValueError("Task identity does not match its directory.")
            created_at = _timestamp(metadata.get("created_at"))
            task_uuid = _deterministic_legacy_task_uuid(
                project_uuid=context.project_uuid,
                ledger_ref=ledger_ref,
                legacy_task_id=legacy_id,
                created_at=created_at,
            )
            tree_digest = _tree_sha256(source)
        except (OSError, ValueError, TypeError) as exc:
            blockers.append(
                {
                    "code": "invalid_task_record",
                    "path": str(task_path),
                    "message": str(exc),
                }
            )
            continue
        destination = tasks_dir / task_uuid
        if legacy_id in live_identities or task_uuid in used_uuids:
            blockers.append(
                {
                    "code": "duplicate_task_identity",
                    "ledger_ref": ledger_ref,
                    "task_id": legacy_id,
                }
            )
            continue
        if destination.exists() or destination.is_symlink():
            blockers.append(
                {"code": "task_uuid_destination_exists", "path": str(destination)}
            )
            continue
        live_identities[legacy_id] = task_uuid
        used_uuids.add(task_uuid)
        task_renames.append(
            {
                "old": (Path("tasks") / source.name).as_posix(),
                "new": (Path("tasks") / task_uuid).as_posix(),
                "legacy_task_id": legacy_id,
                "task_uuid": task_uuid,
                "created_at": created_at,
                "source_tree_sha256": tree_digest,
            }
        )
    return task_renames, live_identities, reservation_conversions


def _plan_tombstone_renames(
    context: TaskledgerContext,
    ledger_ref: str,
    ledger_dir: Path,
    live_identities: dict[str, str],
    reservation_ids: set[str],
    used_uuids: set[str],
    blockers: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], set[str]]:
    tombstones_dir = ledger_dir / "tombstones"
    existing_ids = set(live_identities) | reservation_ids
    if tombstones_dir.is_symlink() or (
        tombstones_dir.exists() and not tombstones_dir.is_dir()
    ):
        blockers.append(
            {"code": "invalid_tombstones_path", "path": str(tombstones_dir)}
        )
        return [], existing_ids
    if not tombstones_dir.exists():
        return [], existing_ids

    tombstone_renames: list[dict[str, Any]] = []
    for source in sorted(tombstones_dir.iterdir(), key=lambda item: item.name):
        if source.is_symlink() or not source.is_file() or source.suffix != ".toml":
            blockers.append({"code": "invalid_legacy_tombstone", "path": str(source)})
            continue
        legacy_id = source.stem
        if _legacy_task_number(legacy_id) is None:
            blockers.append(
                {"code": "unexpected_tombstone_identity", "path": str(source)}
            )
            continue
        try:
            document = _read_toml(source)
            if (
                document.get("schema_version") != 1
                or document.get("object_type") != "task_id_tombstone"
                or document.get("id") != legacy_id
                or not isinstance(document.get("reason"), str)
                or not isinstance(document.get("created_at"), str)
            ):
                raise ValueError("Legacy task tombstone has invalid schema.")
            task_uuid = _deterministic_legacy_task_uuid(
                project_uuid=context.project_uuid,
                ledger_ref=ledger_ref,
                legacy_task_id=legacy_id,
                created_at=document["created_at"],
            )
            original = source.read_bytes()
            destination = tombstones_dir / f"{task_uuid}.toml"
            if legacy_id in existing_ids or task_uuid in used_uuids:
                raise ValueError("Duplicate legacy task allocation.")
            if destination.exists() or destination.is_symlink():
                raise ValueError("UUID tombstone destination already exists.")
            existing_ids.add(legacy_id)
            used_uuids.add(task_uuid)
            target_text = _tombstone_text(
                task_uuid, legacy_id, document["reason"], document["created_at"]
            )
            tombstone_renames.append(
                {
                    "old": (Path("tombstones") / source.name).as_posix(),
                    "new": (Path("tombstones") / destination.name).as_posix(),
                    "legacy_task_id": legacy_id,
                    "task_uuid": task_uuid,
                    "original_contents_base64": base64.b64encode(original).decode(
                        "ascii"
                    ),
                    "target_contents_base64": base64.b64encode(
                        target_text.encode("utf-8")
                    ).decode("ascii"),
                }
            )
        except (OSError, ValueError, TypeError, tomlkit.exceptions.ParseError) as exc:
            blockers.append(
                {
                    "code": "invalid_legacy_tombstone",
                    "path": str(source),
                    "message": str(exc),
                }
            )
    return tombstone_renames, existing_ids


def _plan_gap_reservations(
    context: TaskledgerContext,
    ledger_ref: str,
    ledger_dir: Path,
    existing_ids: set[str],
    used_uuids: set[str],
    blockers: list[dict[str, Any]],
) -> list[dict[str, str]]:
    numbers = {int(task_id[5:]) for task_id in existing_ids}
    if not numbers:
        return []
    highest = max(numbers)
    if highest - len(numbers) > 10_000:
        blockers.append(
            {"code": "legacy_allocation_gaps_exceed_limit", "ledger_ref": ledger_ref}
        )
        return []

    tombstones_dir = ledger_dir / "tombstones"
    reservations: list[dict[str, str]] = []
    for number in range(1, highest + 1):
        legacy_id = f"task-{number:04d}"
        if legacy_id in existing_ids:
            continue
        task_uuid = _deterministic_legacy_task_uuid(
            project_uuid=context.project_uuid,
            ledger_ref=ledger_ref,
            legacy_task_id=legacy_id,
            created_at=_GAP_CREATED_AT,
        )
        destination = tombstones_dir / f"{task_uuid}.toml"
        if task_uuid in used_uuids or destination.exists() or destination.is_symlink():
            blockers.append(
                {
                    "code": "legacy_gap_uuid_collision",
                    "ledger_ref": ledger_ref,
                    "task_id": legacy_id,
                }
            )
            continue
        used_uuids.add(task_uuid)
        existing_ids.add(legacy_id)
        content = _tombstone_text(task_uuid, legacy_id, _GAP_REASON, _GAP_CREATED_AT)
        reservations.append(
            {
                "new": (Path("tombstones") / destination.name).as_posix(),
                "legacy_task_id": legacy_id,
                "task_uuid": task_uuid,
                "target_contents_base64": base64.b64encode(
                    content.encode("utf-8")
                ).decode("ascii"),
            }
        )
    return reservations


def _plan_ledger(
    context: TaskledgerContext,
    ledger_ref: str,
    ledger_relative: str,
    blockers: list[dict[str, Any]],
) -> dict[str, Any]:
    ledger_dir = context.mounts["data"] / ledger_relative
    blockers.extend(_task_bundle_lock_blockers(ledger_dir, ledger_ref))
    task_renames, live_identities, reservation_conversions = _plan_task_renames(
        context, ledger_ref, ledger_dir, blockers
    )
    reservation_ids = {item["legacy_task_id"] for item in reservation_conversions}
    used_uuids = {
        *live_identities.values(),
        *(item["task_uuid"] for item in reservation_conversions),
    }
    tombstone_renames, existing_ids = _plan_tombstone_renames(
        context,
        ledger_ref,
        ledger_dir,
        live_identities,
        reservation_ids,
        used_uuids,
        blockers,
    )
    reservations = _plan_gap_reservations(
        context, ledger_ref, ledger_dir, existing_ids, used_uuids, blockers
    )
    try:
        relation_updates = _rewrite_task_relations(
            ledger_dir, task_renames, live_identities, blockers
        )
    except (OSError, ValueError, TypeError, yaml.YAMLError) as exc:
        blockers.append(
            {
                "code": "invalid_task_relation",
                "ledger_ref": ledger_ref,
                "message": str(exc),
            }
        )
        relation_updates = []
    return {
        "ledger_ref": ledger_ref,
        "ledger_relative_path": ledger_relative,
        "task_renames": task_renames,
        "tombstone_renames": tombstone_renames,
        "reservation_creates": reservations,
        "reservation_conversions": reservation_conversions,
        "relation_updates": relation_updates,
    }


def _build_migration_plan(
    context: TaskledgerContext, *, source_layout_version: int
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    blockers: list[dict[str, Any]] = []
    blockers.extend(_git_conflict_blockers(context.project_root))
    data_root = context.mounts["data"]
    ledgers_root = data_root / "ledgers"
    ledger_plans: list[dict[str, Any]] = []
    if ledgers_root.is_symlink():
        blockers.append({"code": "symlink_ledger_root", "path": str(ledgers_root)})
    elif ledgers_root.exists():
        for ledger_dir in sorted(ledgers_root.iterdir(), key=lambda item: item.name):
            if ledger_dir.is_symlink() or not ledger_dir.is_dir():
                blockers.append(
                    {"code": "invalid_ledger_directory", "path": str(ledger_dir)}
                )
                continue
            ledger_relative = (Path("ledgers") / ledger_dir.name).as_posix()
            ledger_plans.append(
                _plan_ledger(context, ledger_dir.name, ledger_relative, blockers)
            )

    storage_path = context.storage_path
    try:
        original_storage = storage_path.read_bytes()
        storage_document = yaml.safe_load(original_storage)
        if (
            not isinstance(storage_document, dict)
            or storage_document.get("storage_layout_version") != source_layout_version
        ):
            raise ValueError(
                f"Taskledger storage metadata is not layout {source_layout_version}."
            )
        updated_storage = dict(storage_document)
        updated_storage["storage_layout_version"] = 6
        target_storage = yaml.safe_dump(
            updated_storage, sort_keys=False, allow_unicode=True
        ).encode("utf-8")
    except (OSError, ValueError, yaml.YAMLError) as exc:
        blockers.append(
            {
                "code": "invalid_storage_metadata",
                "path": str(storage_path),
                "message": str(exc),
            }
        )
        original_storage = b""
        target_storage = b""

    plan = {
        "schema_version": 1,
        "project_uuid": context.project_uuid,
        "storage_path": "storage.yaml",
        "source_layout_version": source_layout_version,
        "storage_source_base64": base64.b64encode(original_storage).decode("ascii"),
        "storage_target_base64": base64.b64encode(target_storage).decode("ascii"),
        "ledgers": ledger_plans,
    }
    return plan, blockers


def _journal_path(context: TaskledgerContext) -> Path:
    return context.mounts["data"] / _JOURNAL_RELATIVE_PATH


def _read_journal(context: TaskledgerContext) -> dict[str, Any] | None:
    path = _journal_path(context)
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file():
        raise PlanError(
            f"Taskledger layout-5 migration journal is unsafe: {path}.",
            code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
        )
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PlanError(
            f"Taskledger layout-5 migration journal is unreadable: {path}.",
            code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
        ) from exc
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        raise PlanError(
            f"Taskledger layout-5 migration journal is invalid: {path}.",
            code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
        )
    return value


def _journal_text(value: dict[str, Any]) -> str:
    return json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def _write_journal(context: TaskledgerContext, journal: dict[str, Any]) -> None:
    path = _journal_path(context)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, _journal_text(journal))


def _resume_provider_result(journal: dict[str, Any]) -> ProviderPlanResult | None:
    if journal.get("status") == "rolled_back":
        return None
    raw = journal.get("provider_plan")
    if not isinstance(raw, dict):
        raise PlanError(
            "Interrupted Taskledger layout-5 migration has no original plan.",
            code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
        )
    fingerprint = raw.get("source_fingerprint")
    provider_data = raw.get("provider_data")
    blockers = raw.get("blockers", [])
    warnings = raw.get("warnings", [])
    if (
        not isinstance(fingerprint, str)
        or not isinstance(provider_data, dict)
        or not isinstance(blockers, list)
        or not isinstance(warnings, list)
    ):
        raise PlanError(
            "Interrupted Taskledger layout-5 migration has invalid plan state.",
            code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
        )
    return ProviderPlanResult(
        source_fingerprint=fingerprint,
        blockers=tuple(item for item in blockers if isinstance(item, dict)),
        warnings=tuple(item for item in warnings if isinstance(item, str)),
        provider_data=provider_data,
        backup_mode="provider",
    )


def _active_lock_index_findings(
    index_root: Path,
) -> tuple[list[dict[str, Any]], list[str]]:
    return active_lock_index_findings(index_root)


def _task_bundle_lock_blockers(
    ledger_dir: Path, ledger_ref: str
) -> list[dict[str, Any]]:
    tasks_root = ledger_dir / "tasks"
    if not tasks_root.is_dir() or tasks_root.is_symlink():
        return []
    blockers: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    for path in sorted(tasks_root.glob("*/lock.yaml")):
        if path.is_symlink():
            blockers.append(
                {
                    "code": "invalid_task_lock",
                    "ledger_ref": ledger_ref,
                    "path": str(path),
                }
            )
            continue
        try:
            document = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError):
            blockers.append(
                {
                    "code": "invalid_task_lock",
                    "ledger_ref": ledger_ref,
                    "path": str(path),
                }
            )
            continue
        if not isinstance(document, dict) or document.get("object_type") != "lock":
            blockers.append(
                {
                    "code": "invalid_task_lock",
                    "ledger_ref": ledger_ref,
                    "path": str(path),
                }
            )
            continue
        schema_version = document.get("schema_version")
        required_strings = (
            "lock_id",
            "task_id",
            "stage",
            "run_id",
            "created_at",
            "reason",
        )
        holder = document.get("holder")
        if (
            not isinstance(schema_version, int)
            or schema_version > 1
            or any(
                not isinstance(document.get(key), str) or not document[key]
                for key in required_strings
            )
            or not isinstance(holder, dict)
        ):
            blockers.append(
                {
                    "code": "invalid_task_lock",
                    "ledger_ref": ledger_ref,
                    "path": str(path),
                }
            )
            continue
        expires_at = document.get("expires_at")
        if expires_at is not None:
            if not isinstance(expires_at, str):
                blockers.append(
                    {
                        "code": "invalid_task_lock",
                        "ledger_ref": ledger_ref,
                        "path": str(path),
                    }
                )
                continue
            try:
                expiration = datetime.fromisoformat(expires_at)
            except ValueError:
                blockers.append(
                    {
                        "code": "invalid_task_lock",
                        "ledger_ref": ledger_ref,
                        "path": str(path),
                    }
                )
                continue
            if expiration.tzinfo is None:
                blockers.append(
                    {
                        "code": "invalid_task_lock",
                        "ledger_ref": ledger_ref,
                        "path": str(path),
                    }
                )
                continue
            if expiration <= now:
                continue
        blockers.append(
            {"code": "active_task_lock", "ledger_ref": ledger_ref, "path": str(path)}
        )
    return blockers


def _git_conflict_blockers(project_root: Path) -> list[dict[str, Any]]:
    try:
        probe = subprocess.run(
            ["git", "rev-parse", "--is-inside-work-tree"],
            cwd=project_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return []
    if probe.returncode != 0 or probe.stdout.strip() != "true":
        return []
    try:
        result = subprocess.run(
            ["git", "diff", "--name-only", "--diff-filter=U"],
            cwd=project_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        return [
            {
                "code": "git_conflict_probe_failed",
                "path": str(project_root),
                "message": str(exc),
            }
        ]
    if result.returncode != 0:
        return [
            {
                "code": "git_conflict_probe_failed",
                "path": str(project_root),
                "message": result.stderr.strip(),
            }
        ]
    conflicts = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not conflicts:
        return []
    return [
        {
            "code": "unresolved_git_conflicts",
            "path": str(project_root),
            "paths": conflicts,
        }
    ]


def build_layout5_provider_plan(
    context: TaskledgerContext,
    *,
    expected_layout_version: int = 5,
    lock_resolution_content: str | None = None,
) -> ProviderPlanResult:
    if (
        expected_layout_version not in (4, 5)
        or context.layout_version != expected_layout_version
    ):
        raise PlanError(
            "Taskledger UUID migration planning received an unexpected layout.",
            code="TASKLEDGER_LAYOUT5_SOURCE_INVALID",
            details={
                "expected_layout_version": expected_layout_version,
                "layout_version": context.layout_version,
            },
        )
    journal = _read_journal(context)
    if journal is not None:
        resumed = _resume_provider_result(journal)
        if resumed is not None:
            return resumed
    layout_plan, blockers = _build_migration_plan(
        context, source_layout_version=expected_layout_version
    )
    groups, topology_blockers = discover_physical_mount_groups(
        tuple(context.mounts.items())
    )
    blockers.extend(topology_blockers)
    for group in groups:
        if group.root.is_symlink():
            blockers.append({"code": "symlink_source", "path": str(group.root)})
        if group.root.exists():
            for path in group.root.rglob("*"):
                if path.is_symlink():
                    blockers.append({"code": "symlink_source", "path": str(path)})
    lock_root = context.mounts["runtime"] / "locks"
    if lock_root.exists() and any(lock_root.rglob("*")):
        blockers.append({"code": "active_or_unverified_locks", "path": str(lock_root)})

    lock_blockers, lock_candidates = scan_legacy_locks(context)
    blockers.extend(lock_blockers)
    index_blockers, index_warnings = _active_lock_index_findings(
        context.mounts["indexes"]
    )
    blockers.extend(index_blockers)
    decisions = reviewed_lock_decisions(
        context, lock_candidates, lock_resolution_content
    )
    decided = {
        (item["ledger_ref"], item["task_id"], item["run_id"]) for item in decisions
    }
    for candidate in lock_candidates:
        key = (candidate["ledger_ref"], candidate["task_id"], candidate["run_id"])
        if key not in decided:
            blockers.append(
                {
                    "code": "legacy_lock_resolution_required",
                    "ledger_ref": candidate["ledger_ref"],
                    "task_id": candidate["task_id"],
                    "run_id": candidate["run_id"],
                    "lock_id": candidate["lock_id"],
                    "path": str(candidate["lock_path"]),
                }
            )
    resolution_actions = build_layout5_resolution_actions(
        context, layout_plan, decisions
    )
    layout_plan["reviewed_lock_resolutions"] = resolution_actions
    provider_data = {
        "ledger_project_uuid": context.project_uuid,
        "mounts": {name: str(path) for name, path in context.mounts.items()},
        "storage_meta": str(context.storage_path),
        "layout5_migration_plan": layout_plan,
        "plan_inputs": {
            "lock_resolution_content": lock_resolution_content,
            "lock_resolution_sha256": (
                None
                if lock_resolution_content is None
                else hashlib.sha256(lock_resolution_content.encode("utf-8")).hexdigest()
            ),
        },
    }
    return ProviderPlanResult(
        source_fingerprint=fingerprint_mounts(context.mounts),
        blockers=tuple(blockers),
        warnings=tuple(index_warnings),
        provider_data=provider_data,
        backup_mode="provider",
    )


def _decode_base64(value: object, label: str) -> bytes:
    if not isinstance(value, str):
        raise ApplyError(
            f"Taskledger layout-5 migration plan has invalid {label}.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    try:
        return base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise ApplyError(
            f"Taskledger layout-5 migration plan has invalid {label}.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        ) from exc


def _safe_ledger_path(ledger_dir: Path, relative: object) -> Path:
    if not isinstance(relative, str):
        raise ApplyError(
            "Taskledger layout-5 migration plan contains an invalid relative path.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    relative_path = Path(relative)
    if (
        relative_path.is_absolute()
        or not relative_path.parts
        or ".." in relative_path.parts
    ):
        raise ApplyError(
            "Taskledger layout-5 migration plan contains an unsafe relative path.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            details={"path": relative},
        )
    current = ledger_dir
    if current.is_symlink():
        raise ApplyError(
            f"Taskledger ledger path is a symlink: {current}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    for part in relative_path.parts:
        current = current / part
        if current.is_symlink():
            raise ApplyError(
                f"Taskledger migration path contains a symlink: {current}.",
                code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
            )
    return current


def _apply_rename(ledger_dir: Path, item: dict[str, Any]) -> None:
    source = _safe_ledger_path(ledger_dir, item.get("old"))
    destination = _safe_ledger_path(ledger_dir, item.get("new"))
    source_exists = source.exists() or source.is_symlink()
    destination_exists = destination.exists() or destination.is_symlink()
    if source_exists and destination_exists:
        raise ApplyError(
            f"Taskledger task migration found both paths: {source}, {destination}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    actual = source if source_exists else destination
    if actual.is_symlink() or not actual.is_dir():
        raise ApplyError(
            f"Taskledger task bundle is missing or unsafe: {actual}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    if source_exists:
        try:
            source_digest = _tree_sha256(source)
        except (OSError, ValueError) as exc:
            raise ApplyError(
                f"Taskledger task bundle changed after planning: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            ) from exc
        if source_digest != item.get("source_tree_sha256"):
            raise ApplyError(
                f"Taskledger task bundle changed after planning: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.rename(destination)


def _apply_tombstone_rename(ledger_dir: Path, item: dict[str, Any]) -> None:
    source = _safe_ledger_path(ledger_dir, item.get("old"))
    destination = _safe_ledger_path(ledger_dir, item.get("new"))
    original = _decode_base64(item.get("original_contents_base64"), "tombstone backup")
    target = _decode_base64(item.get("target_contents_base64"), "tombstone target")
    source_exists = source.exists()
    destination_exists = destination.exists()
    if (source_exists and not source.is_file()) or (
        destination_exists and not destination.is_file()
    ):
        raise ApplyError(
            "Taskledger tombstone path is not a regular file.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    if source_exists and destination_exists:
        if source.read_bytes() != original or destination.read_bytes() != target:
            raise ApplyError(
                "Taskledger tombstone paths conflict during recovery.",
                code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
            )
        source.unlink()
        return
    if source_exists:
        if source.read_bytes() != original:
            raise ApplyError(
                f"Taskledger tombstone changed after planning: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        destination.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_text(destination, target.decode("utf-8"))
        source.unlink()
    elif not destination.is_file() or destination.read_bytes() != target:
        raise ApplyError(
            f"Taskledger tombstone migration destination is missing or changed: "
            f"{destination}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )


def _validate_reservation_conversion(ledger_dir: Path, item: dict[str, Any]) -> None:
    source = _safe_ledger_path(ledger_dir, item.get("old"))
    destination = _safe_ledger_path(ledger_dir, item.get("new"))
    target = _decode_base64(
        item.get("target_contents_base64"), "reservation conversion target"
    )
    expected_digest = item.get("source_tree_sha256")
    expected_shape = item.get("source_shape")
    if not isinstance(expected_digest, str) or not isinstance(expected_shape, dict):
        raise ApplyError(
            "Taskledger reservation conversion evidence is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    destination_exists = destination.exists() or destination.is_symlink()
    if destination_exists and (
        destination.is_symlink()
        or not destination.is_file()
        or destination.read_bytes() != target
    ):
        raise ApplyError(
            f"Taskledger reservation tombstone conflicts with {destination}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    if source.is_symlink():
        raise ApplyError(
            f"Taskledger reservation source is unsafe: {source}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    if not source.exists():
        if destination_exists:
            return
        raise ApplyError(
            f"Taskledger reservation source is missing: {source}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    if not source.is_dir():
        raise ApplyError(
            f"Taskledger reservation source is not a directory: {source}.",
            code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
        )
    actual_shape = _empty_reservation_shape(source)
    if actual_shape is None:
        raise ApplyError(
            f"Taskledger reservation source contains unexpected content: {source}.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    expected_directories = expected_shape.get("directories")
    actual_directories = actual_shape.get("directories")
    if not isinstance(expected_directories, list) or not all(
        isinstance(path, str) for path in expected_directories
    ):
        raise ApplyError(
            "Taskledger reservation conversion shape is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    if not isinstance(actual_directories, list) or not all(
        isinstance(path, str) for path in actual_directories
    ):
        raise ApplyError(
            f"Taskledger reservation source shape changed: {source}.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    if (
        set(expected_shape) != {"file_count", "directories"}
        or expected_shape.get("file_count") != 0
        or expected_directories != sorted(set(expected_directories))
        or not set(expected_directories).issubset(_RESERVATION_SCAFFOLD_DIRS)
        or len(expected_digest) != 64
        or any(character not in "0123456789abcdef" for character in expected_digest)
    ):
        raise ApplyError(
            "Taskledger reservation conversion shape or digest is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    if destination_exists:
        if not set(actual_directories).issubset(expected_directories):
            raise ApplyError(
                f"Taskledger reservation source shape changed: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
    elif _tree_sha256(source) != expected_digest or actual_shape != expected_shape:
        raise ApplyError(
            f"Taskledger reservation source changed after planning: {source}.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )


def _apply_reservation_conversion(
    context: TaskledgerContext,
    ledger_dir: Path,
    item: dict[str, Any],
    journal: dict[str, Any],
    ledger_ref: object,
    index: int,
) -> None:
    _validate_reservation_conversion(ledger_dir, item)
    source = _safe_ledger_path(ledger_dir, item.get("old"))
    destination = _safe_ledger_path(ledger_dir, item.get("new"))
    target = _decode_base64(
        item.get("target_contents_base64"), "reservation conversion target"
    )

    def record_phase(phase: str) -> None:
        history = journal.setdefault("operation_history", [])
        if not isinstance(history, list):
            raise ApplyError(
                "Taskledger migration journal operation history is invalid.",
                code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
            )
        history.append(
            {
                "ledger_ref": ledger_ref,
                "kind": "reservation_conversions",
                "index": index,
                "phase": phase,
            }
        )
        journal["last_operation"] = {
            "ledger_ref": ledger_ref,
            "kind": "reservation_conversions",
            "index": index,
            "phase": phase,
        }
        _write_journal(context, journal)

    if not destination.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_text(destination, target.decode("utf-8"))
        record_phase("tombstone_published")
    if source.exists():
        actual_shape = _empty_reservation_shape(source)
        if actual_shape is None:
            raise ApplyError(
                f"Taskledger reservation source changed during cleanup: {source}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        expected_shape = item.get("source_shape")
        if not isinstance(expected_shape, dict):
            raise ApplyError(
                "Taskledger reservation conversion shape is invalid.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            )
        for relative in expected_shape.get("directories", []):
            child = source / relative
            if child.exists():
                child.rmdir()
                record_phase(f"scaffold_removed:{relative}")
        source.rmdir()
        record_phase("source_removed")


def _apply_reservation(ledger_dir: Path, item: dict[str, Any]) -> None:
    destination = _safe_ledger_path(ledger_dir, item.get("new"))
    target = _decode_base64(item.get("target_contents_base64"), "reservation target")
    if destination.exists():
        if not destination.is_file() or destination.read_bytes() != target:
            raise ApplyError(
                f"Taskledger allocation reservation conflicts with {destination}.",
                code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
            )
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(destination, target.decode("utf-8"))


def _apply_relation_update(ledger_dir: Path, item: dict[str, Any]) -> None:
    path = _safe_ledger_path(ledger_dir, item.get("path"))
    original = _decode_base64(item.get("original_contents_base64"), "relation backup")
    updated = _decode_base64(item.get("updated_contents_base64"), "relation target")
    if path.is_symlink() or not path.is_file():
        raise ApplyError(
            f"Taskledger relation source is missing or unsafe: {path}.",
            code="TASKLEDGER_LAYOUT5_RELATION_INVALID",
        )
    current = path.read_bytes()
    if current == updated:
        return
    if current != original:
        raise ApplyError(
            f"Taskledger relation source changed after planning: {path}.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(path)},
        )
    atomic_write_text(path, updated.decode("utf-8"))


def _update_storage_metadata(context: TaskledgerContext, plan: dict[str, Any]) -> None:
    path = context.storage_path
    original = _decode_base64(plan.get("storage_source_base64"), "storage backup")
    target = _decode_base64(plan.get("storage_target_base64"), "storage target")
    if path.is_symlink() or not path.is_file():
        raise ApplyError(
            f"Taskledger storage metadata is missing or unsafe: {path}.",
            code="TASKLEDGER_LAYOUT5_STORAGE_INVALID",
        )
    current = path.read_bytes()
    if current == target:
        return
    if current != original:
        raise ApplyError(
            "Taskledger storage metadata changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(path)},
        )
    atomic_write_text(path, target.decode("utf-8"))


def _reviewed_lock_archive_state(
    context: TaskledgerContext, action: dict[str, Any]
) -> tuple[Path, Path, bytes]:
    lock_path = _safe_ledger_path(context.mounts["runtime"], action.get("lock_path"))
    archive_path = _safe_ledger_path(
        context.mounts["data"], action.get("lock_archive_path")
    )
    expected = _decode_base64(action.get("lock_original_base64"), "original lock")
    if hashlib.sha256(expected).hexdigest() != action.get("lock_sha256"):
        raise ApplyError(
            "Reviewed Taskledger lock receipt is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    lock_exists = lock_path.exists()
    archive_exists = archive_path.exists()
    if lock_path.is_symlink() or archive_path.is_symlink():
        raise ApplyError(
            "Reviewed Taskledger lock or archive is a symlink.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    if lock_exists and (not lock_path.is_file() or lock_path.read_bytes() != expected):
        raise ApplyError(
            "Reviewed Taskledger lock changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(lock_path)},
        )
    if archive_exists and (
        not archive_path.is_file() or archive_path.read_bytes() != expected
    ):
        raise ApplyError(
            "Reviewed Taskledger lock archive changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(archive_path)},
        )
    if not lock_exists and not archive_exists:
        raise ApplyError(
            "Reviewed Taskledger lock and its archive are both missing.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(lock_path)},
        )
    return lock_path, archive_path, expected


def _apply_reviewed_lock_resolutions(
    context: TaskledgerContext,
    plan: dict[str, Any],
    journal: dict[str, Any],
) -> None:
    actions = plan.get("reviewed_lock_resolutions", [])
    if not isinstance(actions, list):
        raise ApplyError(
            "Taskledger reviewed lock resolutions are invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    for index, action in enumerate(actions):
        if not isinstance(action, dict):
            raise ApplyError(
                "Taskledger reviewed lock resolution entry is invalid.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            )
        lock_path, archive_path, lock_original = _reviewed_lock_archive_state(
            context, action
        )
        task_path = _safe_ledger_path(context.mounts["data"], action.get("task_path"))
        run_path = _safe_ledger_path(context.mounts["data"], action.get("run_path"))
        task_allowed = {
            _decode_base64(action.get("task_original_base64"), "original task"),
            _decode_base64(
                action.get("task_before_resolution_base64"), "task before resolution"
            ),
            _decode_base64(action.get("task_target_base64"), "resolved task"),
        }
        run_original = _decode_base64(action.get("run_original_base64"), "original run")
        run_target = _decode_base64(action.get("run_target_base64"), "resolved run")
        if not task_path.is_file() or task_path.read_bytes() not in task_allowed:
            raise ApplyError(
                "Reviewed Taskledger task changed after planning.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"path": str(task_path)},
            )
        if not run_path.is_file() or run_path.read_bytes() not in {
            run_original,
            run_target,
        }:
            raise ApplyError(
                "Reviewed Taskledger run changed after planning.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"path": str(run_path)},
            )

        history = journal.setdefault("operation_history", [])
        if not isinstance(history, list):
            raise ApplyError(
                "Taskledger migration journal operation history is invalid.",
                code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
            )
        for kind, path, target in (
            (
                "reviewed_lock_task",
                task_path,
                _decode_base64(action.get("task_target_base64"), "resolved task"),
            ),
            ("reviewed_lock_run", run_path, run_target),
        ):
            if path.read_bytes() != target:
                atomic_write_text(path, target.decode("utf-8"))
                history.append(
                    {
                        "kind": kind,
                        "index": index,
                        "phase": "reviewed_resolution_applied",
                        "reviewed_by": action.get("reviewed_by"),
                        "reason": action.get("reason"),
                    }
                )
                journal["last_operation"] = {
                    "kind": kind,
                    "index": index,
                    "phase": "reviewed_resolution_applied",
                }
                _write_journal(context, journal)
        if not archive_path.exists():
            archive_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(archive_path, lock_original.decode("utf-8"))
            history.append(
                {
                    "kind": "reviewed_lock_archived",
                    "index": index,
                    "phase": "reviewed_resolution_applied",
                    "reviewed_by": action.get("reviewed_by"),
                }
            )
            journal["last_operation"] = {
                "kind": "reviewed_lock_archived",
                "index": index,
                "phase": "reviewed_resolution_applied",
            }
            _write_journal(context, journal)
        if lock_path.exists():
            if lock_path.is_symlink() or lock_path.read_bytes() != lock_original:
                raise ApplyError(
                    "Reviewed Taskledger lock changed before archival.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                    details={"path": str(lock_path)},
                )
            lock_path.unlink()
            history.append(
                {
                    "kind": "reviewed_lock_removed_from_runtime",
                    "index": index,
                    "phase": "reviewed_resolution_applied",
                    "reviewed_by": action.get("reviewed_by"),
                }
            )
            journal["last_operation"] = {
                "kind": "reviewed_lock_removed_from_runtime",
                "index": index,
                "phase": "reviewed_resolution_applied",
            }
            _write_journal(context, journal)


def _reviewed_task_targets(
    ledger: dict[str, Any], plan: dict[str, Any]
) -> dict[str, bytes]:
    actions = plan.get("reviewed_lock_resolutions", [])
    if not isinstance(actions, list):
        raise ApplyError(
            "Taskledger reviewed lock resolutions are invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    ledger_relative = Path(str(ledger.get("ledger_relative_path")))
    targets: dict[str, bytes] = {}
    for action in actions:
        if not isinstance(action, dict) or action.get("ledger_ref") != ledger.get(
            "ledger_ref"
        ):
            continue
        raw_path = action.get("task_path")
        if not isinstance(raw_path, str):
            raise ApplyError(
                "Reviewed Taskledger task path is invalid.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            )
        try:
            relative_path = Path(raw_path).relative_to(ledger_relative).as_posix()
        except ValueError as exc:
            raise ApplyError(
                "Reviewed Taskledger task path escaped its ledger.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            ) from exc
        targets[relative_path] = _decode_base64(
            action.get("task_target_base64"), "resolved task"
        )
    return targets


def _apply_plan_operations(
    context: TaskledgerContext,
    plan: dict[str, Any],
    journal: dict[str, Any],
) -> None:
    ledgers = plan.get("ledgers")
    if not isinstance(ledgers, list):
        raise ApplyError(
            "Taskledger layout-5 migration plan has invalid ledgers.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    for ledger in ledgers:
        if not isinstance(ledger, dict):
            raise ApplyError(
                "Taskledger layout-5 migration plan has an invalid ledger.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            )
        ledger_dir = _safe_ledger_path(
            context.mounts["data"], ledger.get("ledger_relative_path")
        )
        reviewed_task_targets = _reviewed_task_targets(ledger, plan)
        for key, operation in (
            ("task_renames", _apply_rename),
            ("tombstone_renames", _apply_tombstone_rename),
            ("reservation_creates", _apply_reservation),
            ("reservation_conversions", None),
            ("relation_updates", _apply_relation_update),
        ):
            entries = ledger.get(key)
            if not isinstance(entries, list):
                raise ApplyError(
                    f"Taskledger layout-5 migration plan field {key!r} is invalid.",
                    code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
                )
            for index, item in enumerate(entries):
                if not isinstance(item, dict):
                    raise ApplyError(
                        f"Taskledger layout-5 migration plan entry "
                        f"{key}[{index}] is invalid.",
                        code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
                    )
                if key == "reservation_conversions":
                    _apply_reservation_conversion(
                        context,
                        ledger_dir,
                        item,
                        journal,
                        ledger.get("ledger_ref"),
                        index,
                    )
                else:
                    assert operation is not None
                    if key == "relation_updates":
                        target = reviewed_task_targets.get(str(item.get("path")))
                        path = _safe_ledger_path(ledger_dir, item.get("path"))
                        if (
                            path.is_file()
                            and target is not None
                            and path.read_bytes() == target
                        ):
                            continue
                    operation(ledger_dir, item)
                journal["last_operation"] = {
                    "ledger_ref": ledger.get("ledger_ref"),
                    "kind": key,
                    "index": index,
                }
                _write_journal(context, journal)
    _apply_reviewed_lock_resolutions(context, plan, journal)
    _update_storage_metadata(context, plan)
    journal["last_operation"] = {"kind": "storage_metadata"}
    _write_journal(context, journal)


def _migration_entries(ledger: dict[str, Any], key: str) -> list[dict[str, Any]]:
    entries = ledger.get(key, [])
    if not isinstance(entries, list) or not all(
        isinstance(item, dict) for item in entries
    ):
        raise ApplyError(
            f"Taskledger layout-5 migration plan field {key!r} is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    return entries


def _validate_task_renames(
    ledger_dir: Path,
    renames: list[dict[str, Any]],
    relations: list[dict[str, Any]],
    reviewed_actions: list[dict[str, Any]] | None = None,
) -> None:
    for item in renames:
        source = _safe_ledger_path(ledger_dir, item.get("old"))
        destination = _safe_ledger_path(ledger_dir, item.get("new"))
        source_exists = source.exists()
        destination_exists = destination.exists()
        if source_exists == destination_exists:
            raise ApplyError(
                "Taskledger task paths are ambiguous during recovery.",
                code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
                details={"source": str(source), "destination": str(destination)},
            )
        actual = source if source_exists else destination
        resolution_contents: dict[Path, tuple[bytes, bytes]] = {}
        for action in reviewed_actions or []:
            for source_key, target_key, original_key, resolved_key, label in (
                (
                    "task_source_path",
                    "task_path",
                    "task_original_base64",
                    "task_target_base64",
                    "resolved task",
                ),
                (
                    "run_source_path",
                    "run_path",
                    "run_original_base64",
                    "run_target_base64",
                    "resolved run",
                ),
            ):
                relative = (
                    action.get(source_key) if source_exists else action.get(target_key)
                )
                path = _safe_ledger_path(ledger_dir, relative)
                try:
                    path.relative_to(actual)
                except ValueError:
                    continue
                resolution_contents[path] = (
                    _decode_base64(action.get(original_key), f"original {label}"),
                    _decode_base64(action.get(resolved_key), label),
                )

        replacements: dict[Path, bytes] = {}
        for relation in relations:
            relation_source = _safe_ledger_path(ledger_dir, relation.get("source_path"))
            relation_target = _safe_ledger_path(ledger_dir, relation.get("path"))
            relation_path = relation_source if source_exists else relation_target
            try:
                relation_path.relative_to(actual)
            except ValueError:
                continue
            original = _decode_base64(
                relation.get("original_contents_base64"), "relation backup"
            )
            updated = _decode_base64(
                relation.get("updated_contents_base64"), "relation target"
            )
            allowed = {original} if source_exists else {original, updated}
            if not source_exists and relation_path in resolution_contents:
                allowed.add(resolution_contents[relation_path][1])
            if not relation_path.is_file() or relation_path.read_bytes() not in allowed:
                raise ApplyError(
                    "Taskledger relation source changed after planning: "
                    f"{relation_path}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
            replacements[relation_path] = original

        for path, (original, resolved) in resolution_contents.items():
            if path in replacements:
                continue
            allowed = {original} if source_exists else {original, resolved}
            if not path.is_file() or path.read_bytes() not in allowed:
                raise ApplyError(
                    f"Reviewed Taskledger record changed during recovery: {path}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
            replacements[path] = original
        try:
            actual_digest = _tree_sha256(actual, replacements)
        except (OSError, ValueError) as exc:
            raise ApplyError(
                f"Taskledger task bundle changed after planning: {actual}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            ) from exc
        if not actual.is_dir() or actual_digest != item.get("source_tree_sha256"):
            raise ApplyError(
                f"Taskledger task bundle changed after planning: {actual}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )


def _validate_tombstone_renames(
    ledger_dir: Path, tombstones: list[dict[str, Any]]
) -> None:
    for item in tombstones:
        source = _safe_ledger_path(ledger_dir, item.get("old"))
        destination = _safe_ledger_path(ledger_dir, item.get("new"))
        source_exists = source.exists()
        destination_exists = destination.exists()
        original = _decode_base64(
            item.get("original_contents_base64"), "tombstone backup"
        )
        target = _decode_base64(item.get("target_contents_base64"), "tombstone target")
        if not source_exists and not destination_exists:
            raise ApplyError(
                "Taskledger tombstone paths are missing during recovery.",
                code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
            )
        if source_exists and destination_exists:
            if (
                not source.is_file()
                or not destination.is_file()
                or source.read_bytes() != original
                or destination.read_bytes() != target
            ):
                raise ApplyError(
                    "Taskledger tombstone paths conflict during recovery.",
                    code="TASKLEDGER_LAYOUT5_PATH_CONFLICT",
                )
            continue
        actual = source if source_exists else destination
        expected = original if source_exists else target
        if not actual.is_file() or actual.read_bytes() != expected:
            raise ApplyError(
                f"Taskledger tombstone changed after planning: {actual}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )


def _validate_reservations(
    ledger_dir: Path, reservations: list[dict[str, Any]]
) -> None:
    for item in reservations:
        destination = _safe_ledger_path(ledger_dir, item.get("new"))
        if destination.exists():
            target = _decode_base64(
                item.get("target_contents_base64"), "reservation target"
            )
            if not destination.is_file() or destination.read_bytes() != target:
                raise ApplyError(
                    f"Taskledger allocation reservation changed after planning: "
                    f"{destination}.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )


def _validate_reservation_conversions(
    ledger_dir: Path, conversions: list[dict[str, Any]]
) -> None:
    for item in conversions:
        _validate_reservation_conversion(ledger_dir, item)


def _validate_relation_updates(
    ledger_dir: Path, relations: list[dict[str, Any]]
) -> None:
    for item in relations:
        source = _safe_ledger_path(ledger_dir, item.get("source_path"))
        destination = _safe_ledger_path(ledger_dir, item.get("path"))
        original = _decode_base64(
            item.get("original_contents_base64"), "relation backup"
        )
        updated = _decode_base64(item.get("updated_contents_base64"), "relation target")
        candidates = ((source, {original}), (destination, {original, updated}))
        if not any(
            path.is_file() and path.read_bytes() in allowed
            for path, allowed in candidates
        ):
            raise ApplyError(
                f"Taskledger relation source changed after planning: {destination}.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )


def _validate_storage_state(context: TaskledgerContext, plan: dict[str, Any]) -> None:
    source = _decode_base64(plan.get("storage_source_base64"), "storage backup")
    target = _decode_base64(plan.get("storage_target_base64"), "storage target")
    if context.storage_path.is_symlink() or not context.storage_path.is_file():
        raise ApplyError(
            f"Taskledger storage metadata is missing or unsafe: "
            f"{context.storage_path}.",
            code="TASKLEDGER_LAYOUT5_STORAGE_INVALID",
        )
    if context.storage_path.read_bytes() not in {source, target}:
        raise ApplyError(
            "Taskledger storage metadata changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(context.storage_path)},
        )


def _validate_reviewed_lock_resolution_state(
    context: TaskledgerContext, plan: dict[str, Any]
) -> None:
    actions = plan.get("reviewed_lock_resolutions", [])
    if not isinstance(actions, list):
        raise ApplyError(
            "Taskledger reviewed lock resolutions are invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    for action in actions:
        if not isinstance(action, dict):
            raise ApplyError(
                "Taskledger reviewed lock resolution entry is invalid.",
                code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
            )
        _reviewed_lock_archive_state(context, action)
        task_paths = (
            _safe_ledger_path(context.mounts["data"], action.get("task_source_path")),
            _safe_ledger_path(context.mounts["data"], action.get("task_path")),
        )
        run_paths = (
            _safe_ledger_path(context.mounts["data"], action.get("run_source_path")),
            _safe_ledger_path(context.mounts["data"], action.get("run_path")),
        )
        task_allowed = {
            _decode_base64(action.get("task_original_base64"), "original task"),
            _decode_base64(
                action.get("task_before_resolution_base64"), "task before resolution"
            ),
            _decode_base64(action.get("task_target_base64"), "resolved task"),
        }
        run_allowed = {
            _decode_base64(action.get("run_original_base64"), "original run"),
            _decode_base64(action.get("run_target_base64"), "resolved run"),
        }
        if not any(
            path.is_file() and path.read_bytes() in task_allowed for path in task_paths
        ):
            raise ApplyError(
                "Reviewed Taskledger task changed during migration recovery.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"paths": [str(path) for path in task_paths]},
            )
        if not any(
            path.is_file() and path.read_bytes() in run_allowed for path in run_paths
        ):
            raise ApplyError(
                "Reviewed Taskledger run changed during migration recovery.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"paths": [str(path) for path in run_paths]},
            )


def _validate_resume_state(context: TaskledgerContext, plan: dict[str, Any]) -> None:
    ledgers = plan.get("ledgers")
    if not isinstance(ledgers, list) or not all(
        isinstance(ledger, dict) for ledger in ledgers
    ):
        raise ApplyError(
            "Taskledger layout-5 migration plan has invalid ledgers.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    reviewed_lock_resolutions = plan.get("reviewed_lock_resolutions", [])
    if not isinstance(reviewed_lock_resolutions, list):
        raise ApplyError(
            "Taskledger reviewed lock resolutions are invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    for ledger in ledgers:
        ledger_dir = _safe_ledger_path(
            context.mounts["data"], ledger.get("ledger_relative_path")
        )
        renames = _migration_entries(ledger, "task_renames")
        tombstones = _migration_entries(ledger, "tombstone_renames")
        reservations = _migration_entries(ledger, "reservation_creates")
        conversions = _migration_entries(ledger, "reservation_conversions")
        relations = _migration_entries(ledger, "relation_updates")
        reviewed_actions: list[dict[str, Any]] = []
        ledger_relative = Path(str(ledger.get("ledger_relative_path")))
        for action in reviewed_lock_resolutions:
            if not isinstance(action, dict) or action.get("ledger_ref") != ledger.get(
                "ledger_ref"
            ):
                continue
            projected = dict(action)
            for path_key in (
                "task_source_path",
                "task_path",
                "run_source_path",
                "run_path",
            ):
                raw_path = action.get(path_key)
                if not isinstance(raw_path, str):
                    raise ApplyError(
                        "Reviewed Taskledger resolution paths are invalid.",
                        code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
                    )
                try:
                    projected[path_key] = (
                        Path(raw_path).relative_to(ledger_relative).as_posix()
                    )
                except ValueError as exc:
                    raise ApplyError(
                        "Reviewed Taskledger resolution path escaped its ledger.",
                        code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
                    ) from exc
            reviewed_actions.append(projected)
        _validate_task_renames(ledger_dir, renames, relations, reviewed_actions)
        _validate_tombstone_renames(ledger_dir, tombstones)
        _validate_reservations(ledger_dir, reservations)
        _validate_reservation_conversions(ledger_dir, conversions)
        reviewed_task_targets = _reviewed_task_targets(ledger, plan)
        pending_relations = []
        for relation in relations:
            path = _safe_ledger_path(ledger_dir, relation.get("path"))
            target = reviewed_task_targets.get(str(relation.get("path")))
            if path.is_file() and target is not None and path.read_bytes() == target:
                continue
            pending_relations.append(relation)
        _validate_relation_updates(ledger_dir, pending_relations)
    _validate_reviewed_lock_resolution_state(context, plan)
    _validate_storage_state(context, plan)


def apply_layout5_to_layout6(context: MigrationContext) -> StepApplyResult:
    raw_mounts = context.plan.provider_data.get("mounts")
    if not isinstance(raw_mounts, dict) or not isinstance(raw_mounts.get("data"), str):
        raise ApplyError(
            "Taskledger layout-5 migration data mount is invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    data_mount = Path(raw_mounts["data"])
    lock_path = data_mount.with_name(f"{data_mount.name}.layout5-to-layout6.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(lock_path)):
        return _apply_layout5_to_layout6_locked(context)


def _apply_layout5_to_layout6_locked(context: MigrationContext) -> StepApplyResult:
    provider_data = context.plan.provider_data
    plan = provider_data.get("layout5_migration_plan")
    raw_mounts = provider_data.get("mounts")
    if not isinstance(plan, dict) or not isinstance(raw_mounts, dict):
        raise ApplyError(
            "Taskledger layout-5 migration plan is incomplete.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    if set(raw_mounts) != {"data", "logs", "runtime", "indexes"} or not all(
        isinstance(value, str) for value in raw_mounts.values()
    ):
        raise ApplyError(
            "Taskledger layout-5 migration mounts are invalid.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    taskledger_context = load_taskledger_context(context.project_root)
    if (
        taskledger_context is None
        or taskledger_context.project_uuid != provider_data.get("ledger_project_uuid")
        or {name: str(path) for name, path in taskledger_context.mounts.items()}
        != raw_mounts
        or str(taskledger_context.storage_path) != provider_data.get("storage_meta")
    ):
        raise ApplyError(
            "Taskledger project mounts changed after layout-5 planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    journal_path = _journal_path(taskledger_context)
    prior = _read_journal(taskledger_context)
    if prior is not None and prior.get("status") == "rolled_back":
        prior = None

    if prior is None:
        if (
            fingerprint_mounts(taskledger_context.mounts)
            != context.plan.source_fingerprint
        ):
            raise ApplyError(
                "Taskledger sources changed before layout-5 migration began.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        git_blockers = _git_conflict_blockers(taskledger_context.project_root)
        if git_blockers:
            raise ApplyError(
                "Git merge state changed after layout-5 planning.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"blockers": git_blockers},
            )
        groups, blockers = discover_physical_mount_groups(
            tuple(taskledger_context.mounts.items())
        )
        if blockers:
            raise ApplyError(
                "Taskledger physical mount topology changed after planning.",
                code="TASKLEDGER_LAYOUT5_MOUNT_INVALID",
                details={"blockers": blockers},
            )
        try:
            backup_paths, physical_backups = backup_physical_mount_groups(
                groups, context.plan.source_fingerprint
            )
        except PlanError as exc:
            raise ApplyError(str(exc), code=exc.code, details=exc.details) from exc
        if (
            fingerprint_mounts(taskledger_context.mounts)
            != context.plan.source_fingerprint
        ):
            raise ApplyError(
                "Taskledger sources changed after backup and before "
                "layout-5 migration.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"backup_paths": backup_paths},
            )
        journal: dict[str, Any] = {
            "schema_version": 1,
            "object_type": "taskledger_layout5_to_layout6",
            "plan_id": context.plan.plan_id,
            "source_fingerprint": context.plan.source_fingerprint,
            "status": "prepared",
            "provider_plan": {
                "source_fingerprint": context.plan.source_fingerprint,
                "provider_data": context.plan.provider_data,
                "blockers": list(context.plan.blockers),
                "warnings": list(context.plan.warnings),
            },
            "migration_plan": plan,
            "backup_paths": backup_paths,
            "physical_backups": physical_backups,
            "last_operation": None,
        }
        _write_journal(taskledger_context, journal)
    else:
        if (
            prior.get("plan_id") != context.plan.plan_id
            or prior.get("migration_plan") != plan
        ):
            raise ApplyError(
                "A different Taskledger layout-5 migration journal is active.",
                code="TASKLEDGER_LAYOUT5_JOURNAL_CONFLICT",
                details={"journal": str(journal_path)},
            )
        journal = prior
        raw_backups = journal.get("backup_paths")
        raw_physical_backups = journal.get("physical_backups")
        if not isinstance(raw_backups, dict) or not isinstance(
            raw_physical_backups, list
        ):
            raise ApplyError(
                "Taskledger layout-5 migration journal has invalid backup state.",
                code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
            )
        backup_paths = {str(key): str(value) for key, value in raw_backups.items()}
        physical_backups = raw_physical_backups
        if journal.get("status") not in {
            "prepared",
            "in_progress",
            "interrupted",
            "complete",
        }:
            raise ApplyError(
                "Taskledger layout-5 migration journal has an unsupported status.",
                code="TASKLEDGER_LAYOUT5_JOURNAL_INVALID",
            )
        for entry in physical_backups:
            if (
                not isinstance(entry, dict)
                or not Path(str(entry.get("backup", ""))).exists()
            ):
                raise ApplyError(
                    "Taskledger layout-5 migration backup is missing.",
                    code="TASKLEDGER_LAYOUT5_BACKUP_MISSING",
                    details={"journal": str(journal_path)},
                )
        _validate_resume_state(taskledger_context, plan)
        if journal.get("status") == "complete":
            return StepApplyResult(
                status="already_applied",
                backup_paths=tuple(dict.fromkeys(backup_paths.values())),
                provider_receipt_path=str(journal_path),
                details={"recovered": True, "physical_backups": physical_backups},
            )

    journal["status"] = "in_progress"
    _write_journal(taskledger_context, journal)
    try:
        _apply_plan_operations(taskledger_context, plan, journal)
        journal["status"] = "complete"
        _write_journal(taskledger_context, journal)
    except (OSError, ValueError, TypeError, KeyError, ApplyError) as exc:
        journal["status"] = "interrupted"
        journal["last_error"] = str(exc)
        _write_journal(taskledger_context, journal)
        if isinstance(exc, ApplyError):
            details = {**exc.details, "backup_paths": list(backup_paths.values())}
            raise ApplyError(
                str(exc), code=exc.code, details=details, remediation=exc.remediation
            ) from exc
        raise ApplyError(
            f"Taskledger layout-5 migration was interrupted: {exc}.",
            code="TASKLEDGER_LAYOUT5_MIGRATION_INTERRUPTED",
            details={
                "backup_paths": list(backup_paths.values()),
                "journal": str(journal_path),
            },
        ) from exc
    return StepApplyResult(
        status="applied",
        backup_paths=tuple(dict.fromkeys(backup_paths.values())),
        provider_receipt_path=str(journal_path),
        details={
            "source_layout_version": plan.get("source_layout_version"),
            "target_layout_version": 6,
            "physical_backups": physical_backups,
            "journal": str(journal_path),
            "recovered": prior is not None,
        },
    )
