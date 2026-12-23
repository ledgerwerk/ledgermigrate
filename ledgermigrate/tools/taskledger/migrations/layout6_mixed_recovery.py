"""Completed layout-5 receipt recovery for mixed layout-6 task directories."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from uuid import UUID

from ledgercore import parse_uuid7
from ledgercore.errors import FrontMatterError
from ledgercore.frontmatter import read_front_matter_document

from .layout6_branch_layout import Layout6Namespace
from .layout6_mount_topology import path_digest

_LEGACY_TASK_ID = re.compile(r"task-(\d{4,})\Z")
_REUSE_RECEIPT = "task-directory-migration-v5-to-v6.json"
_UUID7_RANDOM_BITS = 74


@dataclass(frozen=True, slots=True)
class ReallocatedTask:
    namespace: Layout6Namespace
    path: Path
    task_uuid: UUID
    legacy_task_id: str
    historical_task_uuid: UUID
    candidate_fingerprint: str
    receipt_path: Path
    receipt_sha256: str
    completed_at: str
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "source_ledger_ref": self.namespace.ref,
            "source_path": self.path.relative_to(self.namespace.data_dir).as_posix(),
            "legacy_task_id": self.legacy_task_id,
            "task_uuid": str(self.task_uuid),
            "historical_owner": {
                "path": f"tasks/{self.historical_task_uuid}",
                "task_uuid": str(self.historical_task_uuid),
            },
            "candidate_fingerprint": self.candidate_fingerprint,
            "receipt_path": self.receipt_path.relative_to(
                self.namespace.data_dir
            ).as_posix(),
            "receipt_sha256": self.receipt_sha256,
            "completed_at": self.completed_at,
            "created_at": self.created_at,
        }


@dataclass(frozen=True, slots=True)
class EmptyReappearedTaskPath:
    namespace: Layout6Namespace
    path: Path
    legacy_task_id: str
    historical_task_uuid: UUID
    candidate_fingerprint: str
    owner_record_sha256: str
    receipt_path: Path
    receipt_sha256: str
    completed_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "action": "exclude_empty_path_from_layout7_target",
            "source_ledger_ref": self.namespace.ref,
            "source_path": self.path.relative_to(self.namespace.data_dir).as_posix(),
            "legacy_task_id": self.legacy_task_id,
            "candidate_fingerprint": self.candidate_fingerprint,
            "historical_owner": {
                "path": f"tasks/{self.historical_task_uuid}",
                "task_uuid": str(self.historical_task_uuid),
                "task_record_sha256": self.owner_record_sha256,
            },
            "receipt_path": self.receipt_path.relative_to(
                self.namespace.data_dir
            ).as_posix(),
            "receipt_sha256": self.receipt_sha256,
            "completed_at": self.completed_at,
        }


@dataclass(frozen=True, slots=True)
class CompletedReceiptRecovery:
    reallocated: tuple[ReallocatedTask, ...]
    empty_paths: tuple[EmptyReappearedTaskPath, ...]
    blockers: tuple[dict[str, object], ...]

    @property
    def task_uuids_by_path(self) -> dict[Path, UUID]:
        return {item.path: item.task_uuid for item in self.reallocated}

    @property
    def empty_path_fingerprints(self) -> dict[Path, str]:
        return {item.path: item.candidate_fingerprint for item in self.empty_paths}

    def plan_rows(self) -> list[dict[str, object]]:
        return [item.to_dict() for item in self.reallocated]

    def empty_path_plan_rows(self) -> list[dict[str, object]]:
        return [item.to_dict() for item in self.empty_paths]


def _timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _legacy_number(value: object) -> int | None:
    if not isinstance(value, str):
        return None
    match = _LEGACY_TASK_ID.fullmatch(value)
    if match is None:
        return None
    number = int(match.group(1))
    return number if number > 0 and f"task-{number:04d}" == value else None


def _receipt_claims(payload: object) -> dict[str, dict[str, str]] | None:
    if not isinstance(payload, dict):
        return None
    if (
        payload.get("schema_version") != 1
        or payload.get("object_type") != "task_directory_migration"
        or payload.get("from_layout") != 5
        or payload.get("to_layout") != 6
        or payload.get("status") != "complete"
        or _timestamp(payload.get("completed_at")) is None
    ):
        return None
    rows = payload.get("task_renames")
    if not isinstance(rows, list):
        return None
    claims: dict[str, dict[str, str]] = {}
    seen_uuids: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            return None
        alias = row.get("legacy_task_id")
        task_uuid = row.get("task_uuid")
        if (
            not isinstance(alias, str)
            or _legacy_number(alias) is None
            or not isinstance(task_uuid, str)
            or row.get("old") != f"tasks/{alias}"
            or row.get("new") != f"tasks/{task_uuid}"
        ):
            return None
        try:
            parsed_uuid = parse_uuid7(task_uuid)
        except ValueError:
            return None
        if str(parsed_uuid) != task_uuid or alias in claims or task_uuid in seen_uuids:
            return None
        claims[alias] = row
        seen_uuids.add(task_uuid)
    return claims


def _task_metadata(path: Path) -> tuple[dict[str, object], str] | None:
    if path.is_symlink() or not path.is_file():
        return None
    try:
        metadata, body = read_front_matter_document(path)
    except (FrontMatterError, OSError, ValueError, TypeError):
        return None
    if not isinstance(metadata, dict) or not isinstance(body, str):
        return None
    return metadata, body


def _reallocated_uuid(
    *,
    project_uuid: str,
    ledger_ref: str,
    alias: str,
    source_path: str,
    source_fingerprint: str,
    timestamp_ms: int,
) -> UUID:
    seed = (
        f"{project_uuid}\0{ledger_ref}\0{alias}\0{source_path}\0{source_fingerprint}"
    ).encode()
    entropy = int.from_bytes(hashlib.sha256(seed).digest(), "big")
    entropy &= (1 << _UUID7_RANDOM_BITS) - 1
    rand_a = entropy >> 62
    rand_b = entropy & ((1 << 62) - 1)
    value = (timestamp_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b
    return parse_uuid7(UUID(int=value))


@dataclass(frozen=True, slots=True)
class _Candidate:
    namespace: Layout6Namespace
    path: Path
    legacy_task_id: str
    historical_task_uuid: UUID
    candidate_fingerprint: str
    receipt_path: Path
    receipt_sha256: str
    completed_at: str
    created_at: str


def _read_completed_receipt(
    namespace: Layout6Namespace,
) -> (
    tuple[dict[str, object], dict[str, dict[str, str]], tuple[UUID, ...], str, str]
    | dict[str, object]
):
    receipt_path = namespace.data_dir / _REUSE_RECEIPT
    if receipt_path.is_symlink() or not receipt_path.is_file():
        return {
            "code": "completed_receipt_missing",
            "source_ledger_ref": namespace.ref,
            "path": str(receipt_path),
        }
    try:
        receipt_bytes = receipt_path.read_bytes()
        payload = json.loads(receipt_bytes)
    except (OSError, json.JSONDecodeError):
        return {
            "code": "completed_receipt_invalid",
            "source_ledger_ref": namespace.ref,
            "path": str(receipt_path),
        }
    claims = _receipt_claims(payload)
    if claims is None or not isinstance(payload, dict):
        return {
            "code": "completed_receipt_invalid",
            "source_ledger_ref": namespace.ref,
            "path": str(receipt_path),
        }
    identity_uuids = [UUID(row["task_uuid"]) for row in claims.values()]
    for key in ("tombstone_renames", "reservation_creates"):
        rows = payload.get(key, [])
        if not isinstance(rows, list):
            return {
                "code": "completed_receipt_invalid",
                "source_ledger_ref": namespace.ref,
                "path": str(receipt_path),
            }
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("task_uuid"), str):
                return {
                    "code": "completed_receipt_invalid",
                    "source_ledger_ref": namespace.ref,
                    "path": str(receipt_path),
                }
            try:
                task_uuid = parse_uuid7(row["task_uuid"])
            except ValueError:
                return {
                    "code": "completed_receipt_invalid",
                    "source_ledger_ref": namespace.ref,
                    "path": str(receipt_path),
                }
            if str(task_uuid) != row["task_uuid"]:
                return {
                    "code": "completed_receipt_invalid",
                    "source_ledger_ref": namespace.ref,
                    "path": str(receipt_path),
                }
            identity_uuids.append(task_uuid)
    completed_at = payload["completed_at"]
    assert isinstance(completed_at, str)
    return (
        payload,
        claims,
        tuple(identity_uuids),
        completed_at,
        hashlib.sha256(receipt_bytes).hexdigest(),
    )


def _empty_directory_tree(path: Path) -> bool:
    if path.is_symlink() or not path.is_dir():
        return False
    return all(child.is_dir() and not child.is_symlink() for child in path.rglob("*"))


def _candidate_from_receipt(
    namespace: Layout6Namespace,
    candidate_path: Path,
    claims: dict[str, dict[str, str]],
    receipt_path: Path,
    receipt_sha256: str,
    completed_at: str,
) -> _Candidate | EmptyReappearedTaskPath | dict[str, object]:
    alias = candidate_path.name
    if (
        _legacy_number(alias) is None
        or candidate_path.is_symlink()
        or not candidate_path.is_dir()
    ):
        return {
            "code": "invalid_reappeared_task_path",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
        }
    row = claims.get(alias)
    if row is None:
        return {
            "code": "completed_receipt_mismatch",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
            "legacy_task_id": alias,
            "required_evidence": (
                "a complete receipt claim for this exact legacy task ID"
            ),
        }
    historical_uuid = UUID(row["task_uuid"])
    historical_path = namespace.tasks_dir / str(historical_uuid)
    historical_task_path = historical_path / "task.md"
    if historical_path.is_symlink():
        owner_failure = "owner_directory_is_symlink"
    elif not historical_path.is_dir():
        owner_failure = "owner_directory_missing_or_not_directory"
    elif historical_task_path.is_symlink():
        owner_failure = "owner_task_record_is_symlink"
    elif not historical_task_path.is_file():
        owner_failure = "owner_task_record_missing_or_not_file"
    else:
        owner_failure = None
    historical_record = (
        _task_metadata(historical_task_path) if owner_failure is None else None
    )
    if owner_failure is None and historical_record is None:
        owner_failure = "owner_task_record_unreadable_or_invalid"
    if owner_failure is not None:
        return {
            "code": "completed_receipt_owner_invalid",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
            "legacy_task_id": alias,
            "historical_owner": str(historical_path),
            "historical_task_path": str(historical_task_path),
            "owner_failure": owner_failure,
            "receipt_path": str(receipt_path),
            "receipt_sha256": receipt_sha256,
            "required_evidence": (
                "a regular, readable historical task.md at the receipt's UUID owner"
            ),
        }
    assert historical_record is not None
    historical_metadata, _ = historical_record
    owner_mismatches = {
        "object_type": {
            "expected": "task",
            "actual": historical_metadata.get("object_type"),
        },
        "id": {"expected": alias, "actual": historical_metadata.get("id")},
        "task_uuid": {
            "expected": str(historical_uuid),
            "actual": historical_metadata.get("task_uuid"),
        },
        "legacy_task_id": {
            "expected": alias,
            "actual": historical_metadata.get("legacy_task_id"),
        },
    }
    owner_mismatches = {
        field: values
        for field, values in owner_mismatches.items()
        if values["actual"] != values["expected"]
        and not (field in {"task_uuid", "legacy_task_id"} and values["actual"] is None)
    }
    if owner_mismatches:
        return {
            "code": "completed_receipt_owner_identity_invalid",
            "source_ledger_ref": namespace.ref,
            "path": str(historical_task_path),
            "candidate_path": str(candidate_path),
            "legacy_task_id": alias,
            "historical_task_uuid": str(historical_uuid),
            "field_mismatches": owner_mismatches,
            "receipt_path": str(receipt_path),
            "receipt_sha256": receipt_sha256,
        }

    task_path = candidate_path / "task.md"
    if task_path.is_symlink():
        return {
            "code": "unsafe_reappeared_task_path",
            "source_ledger_ref": namespace.ref,
            "path": str(task_path),
            "legacy_task_id": alias,
            "reason": "candidate_task_record_is_symlink",
        }
    candidate_record = _task_metadata(task_path)
    if candidate_record is None:
        fingerprint = path_digest(candidate_path)
        if fingerprint is None:
            return {
                "code": "unsafe_reappeared_task_path",
                "source_ledger_ref": namespace.ref,
                "path": str(candidate_path),
                "legacy_task_id": alias,
                "reason": "candidate_tree_contains_symlink_or_unsupported_entry",
            }
        if task_path.exists():
            return {
                "code": "completed_receipt_candidate_record_invalid",
                "source_ledger_ref": namespace.ref,
                "path": str(task_path),
                "candidate_path": str(candidate_path),
                "legacy_task_id": alias,
                "historical_owner": str(historical_path),
                "candidate_fingerprint": fingerprint,
                "required_evidence": (
                    "a readable candidate task.md with matching identity fields"
                ),
            }
        if not task_path.exists() and _empty_directory_tree(candidate_path):
            return EmptyReappearedTaskPath(
                namespace=namespace,
                path=candidate_path,
                legacy_task_id=alias,
                historical_task_uuid=historical_uuid,
                candidate_fingerprint=fingerprint,
                owner_record_sha256=hashlib.sha256(
                    historical_task_path.read_bytes()
                ).hexdigest(),
                receipt_path=receipt_path,
                receipt_sha256=receipt_sha256,
                completed_at=completed_at,
            )
        return {
            "code": "completed_receipt_candidate_record_missing",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
            "candidate_task_path": str(task_path),
            "legacy_task_id": alias,
            "historical_owner": str(historical_path),
            "candidate_fingerprint": fingerprint,
            "candidate_entries": [
                {
                    "path": child.relative_to(candidate_path).as_posix(),
                    "kind": "directory" if child.is_dir() else "file",
                }
                for child in sorted(candidate_path.rglob("*"))
            ],
            "required_evidence": (
                "an empty directory tree with no payload, or a valid candidate task.md"
            ),
        }
    metadata, _ = candidate_record
    candidate_mismatches = {
        "object_type": {"expected": "task", "actual": metadata.get("object_type")},
        "id": {"expected": alias, "actual": metadata.get("id")},
        "task_uuid": {"expected": None, "actual": metadata.get("task_uuid")},
        "legacy_task_id": {
            "expected": alias,
            "actual": metadata.get("legacy_task_id"),
        },
    }
    candidate_mismatches = {
        field: values
        for field, values in candidate_mismatches.items()
        if values["actual"] != values["expected"]
        and not (field == "legacy_task_id" and values["actual"] is None)
    }
    if candidate_mismatches:
        return {
            "code": "completed_receipt_identity_invalid",
            "source_ledger_ref": namespace.ref,
            "path": str(task_path),
            "legacy_task_id": alias,
            "historical_owner": str(historical_path),
            "record_role": "candidate",
            "field_mismatches": candidate_mismatches,
        }
    candidate_created = _timestamp(metadata.get("created_at"))
    historical_created = _timestamp(historical_metadata.get("created_at"))
    receipt_boundary = _timestamp(completed_at)
    if (
        candidate_created is None
        or historical_created is None
        or receipt_boundary is None
        or candidate_created <= receipt_boundary
        or candidate_created <= historical_created
        or task_path.read_bytes() == historical_task_path.read_bytes()
    ):
        return {
            "code": "completed_receipt_stale_candidate",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
            "legacy_task_id": alias,
            "candidate_created_at": metadata.get("created_at"),
            "receipt_completed_at": completed_at,
            "historical_created_at": historical_metadata.get("created_at"),
        }
    fingerprint = path_digest(candidate_path)
    created_at = metadata.get("created_at")
    if fingerprint is None or not isinstance(created_at, str):
        return {
            "code": "unsafe_reappeared_task_path",
            "source_ledger_ref": namespace.ref,
            "path": str(candidate_path),
            "legacy_task_id": alias,
            "reason": "candidate_tree_contains_symlink_or_unsupported_entry",
        }
    return _Candidate(
        namespace=namespace,
        path=candidate_path,
        legacy_task_id=alias,
        historical_task_uuid=historical_uuid,
        candidate_fingerprint=fingerprint,
        receipt_path=receipt_path,
        receipt_sha256=receipt_sha256,
        completed_at=completed_at,
        created_at=created_at,
    )


def _existing_uuid_timestamps(namespaces: tuple[Layout6Namespace, ...]) -> list[int]:
    timestamps: list[int] = []
    for namespace in namespaces:
        tasks_dir = namespace.tasks_dir
        if tasks_dir.is_dir() and not tasks_dir.is_symlink():
            for entry in tasks_dir.iterdir():
                try:
                    task_uuid = parse_uuid7(entry.name)
                except ValueError:
                    continue
                timestamps.append(task_uuid.int >> 80)
        tombstones_dir = namespace.tombstones_dir
        if tombstones_dir.is_dir() and not tombstones_dir.is_symlink():
            for entry in tombstones_dir.iterdir():
                if entry.is_symlink() or not entry.is_file() or entry.suffix != ".toml":
                    continue
                try:
                    task_uuid = parse_uuid7(entry.stem)
                except ValueError:
                    continue
                timestamps.append(task_uuid.int >> 80)
    return timestamps


def _git_conflict_blockers(project_root: Path) -> list[dict[str, object]]:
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


def plan_completed_receipt_recovery(
    namespaces: tuple[Layout6Namespace, ...],
    project_uuid: str,
    project_root: Path | None = None,
) -> CompletedReceiptRecovery:
    candidates: list[_Candidate] = []
    empty_paths: list[EmptyReappearedTaskPath] = []
    blockers: list[dict[str, object]] = []
    receipt_uuids: list[UUID] = []
    for namespace in namespaces:
        tasks_dir = namespace.tasks_dir
        if not tasks_dir.exists() or tasks_dir.is_symlink() or not tasks_dir.is_dir():
            continue
        numeric_paths = [
            path
            for path in sorted(tasks_dir.iterdir(), key=lambda item: item.name)
            if path.name.startswith("task-")
        ]
        if not numeric_paths:
            continue
        receipt = _read_completed_receipt(namespace)
        if isinstance(receipt, dict):
            blockers.append(receipt)
            continue
        _payload, claims, identities, completed_at, receipt_sha256 = receipt
        receipt_uuids.extend(identities)
        receipt_path = namespace.data_dir / _REUSE_RECEIPT
        for candidate_path in numeric_paths:
            candidate = _candidate_from_receipt(
                namespace,
                candidate_path,
                claims,
                receipt_path,
                receipt_sha256,
                completed_at,
            )
            if isinstance(candidate, EmptyReappearedTaskPath):
                empty_paths.append(candidate)
            elif isinstance(candidate, dict):
                blockers.append(candidate)
            else:
                candidates.append(candidate)
    if (candidates or empty_paths) and project_root is not None:
        blockers.extend(_git_conflict_blockers(project_root))
    if not candidates:
        return CompletedReceiptRecovery((), tuple(empty_paths), tuple(blockers))
    try:
        project = str(UUID(project_uuid))
    except ValueError:
        return CompletedReceiptRecovery(
            (),
            tuple(empty_paths),
            (*blockers, {"code": "invalid_project_uuid", "value": project_uuid}),
        )
    timestamp_ms = (
        max(
            [uuid.int >> 80 for uuid in receipt_uuids]
            + _existing_uuid_timestamps(namespaces),
            default=0,
        )
        + 1
    )
    existing_uuids = set(receipt_uuids)
    reallocated: list[ReallocatedTask] = []
    for candidate in sorted(
        candidates, key=lambda item: (item.namespace.ref, item.legacy_task_id)
    ):
        relative = candidate.path.relative_to(candidate.namespace.data_dir).as_posix()
        task_uuid = _reallocated_uuid(
            project_uuid=project,
            ledger_ref=candidate.namespace.ref,
            alias=candidate.legacy_task_id,
            source_path=relative,
            source_fingerprint=candidate.candidate_fingerprint,
            timestamp_ms=timestamp_ms,
        )
        timestamp_ms += 1
        if task_uuid in existing_uuids:
            blockers.append(
                {
                    "code": "completed_receipt_uuid_collision",
                    "source_ledger_ref": candidate.namespace.ref,
                    "path": str(candidate.path),
                    "task_uuid": str(task_uuid),
                }
            )
            continue
        existing_uuids.add(task_uuid)
        reallocated.append(
            ReallocatedTask(
                namespace=candidate.namespace,
                path=candidate.path,
                task_uuid=task_uuid,
                legacy_task_id=candidate.legacy_task_id,
                historical_task_uuid=candidate.historical_task_uuid,
                candidate_fingerprint=candidate.candidate_fingerprint,
                receipt_path=candidate.receipt_path,
                receipt_sha256=candidate.receipt_sha256,
                completed_at=candidate.completed_at,
                created_at=candidate.created_at,
            )
        )
    return CompletedReceiptRecovery(
        tuple(reallocated), tuple(empty_paths), tuple(blockers)
    )


def _metadata_created_at(path: Path) -> str | None:
    record = _task_metadata(path / "task.md")
    if record is None:
        return None
    created_at = record[0].get("created_at")
    return created_at if isinstance(created_at, str) else None
