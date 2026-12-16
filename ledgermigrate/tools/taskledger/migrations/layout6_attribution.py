from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import cast
from uuid import UUID

import yaml
from ledgercore import parse_uuid7
from ledgercore.atomic import atomic_create_text
from ledgercore.errors import AtomicWriteError

from ....errors import PlanError


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _is_source_fingerprint(value: object) -> bool:
    return _is_sha256(value) or (
        isinstance(value, str)
        and value.startswith("sha256:")
        and _is_sha256(value.removeprefix("sha256:"))
    )


def _load_yaml_object_bytes(
    contents: bytes, label: str, source: Path | str
) -> dict[str, object]:
    try:
        text = contents.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Invalid {label} {source}: expected UTF-8 YAML.") from exc
    if not text.strip():
        raise ValueError(f"Invalid {label} {source}: YAML document is empty.")
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid {label} {source}: {exc}") from exc
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise TypeError(
            f"Invalid {label} {source}: expected YAML mapping, "
            f"got {type(data).__name__}."
        )
    return data


_SCHEMA_VERSION = 3
_KIND = "taskledger_layout6_to_layout7_attribution"
_TOP_LEVEL_KEYS_V1 = {
    "schema_version",
    "kind",
    "source_fingerprint",
    "events",
    "workspace_snapshots",
}
_TOP_LEVEL_KEYS_V2 = _TOP_LEVEL_KEYS_V1 | {"task_identity_groups"}
_TOP_LEVEL_KEYS_V2_WITH_EVENT_GROUPS = _TOP_LEVEL_KEYS_V2 | {"event_groups"}
_TOP_LEVEL_KEYS_V3 = _TOP_LEVEL_KEYS_V2_WITH_EVENT_GROUPS
_EVENT_KEYS = {
    "source_ledger_ref",
    "relative_path",
    "event_id",
    "raw_sha256",
    "task_uuid",
}
_EVENT_GROUP_KEYS = {
    "group_id",
    "source_ledger_ref",
    "relative_path",
    "stored_task_id",
    "event_ids",
    "event_count",
    "event_ids_sha256",
    "events_sha256",
    "candidate_task_uuids",
    "task_uuid",
}
_SNAPSHOT_KEYS = {
    "source_ledger_ref",
    "relative_path",
    "source_sha256",
    "task_uuid",
}
_TASK_IDENTITY_KEYS_V2 = {"task_id", "candidate_sources", "canonical_task_uuid"}
_TASK_IDENTITY_KEYS_V3 = _TASK_IDENTITY_KEYS_V2 | {"canonical_source_ledger_ref"}
_CANDIDATE_SOURCE_KEYS = {"source_ledger_ref", "task_uuid"}


@dataclass(frozen=True, slots=True)
class ReviewedLayout6EventAttribution:
    source_ledger_ref: str
    relative_path: str
    event_id: str
    raw_sha256: str
    task_uuid: UUID
    event_map_sha256: str | None = None
    event_map_schema_version: int | None = None
    group_id: str | None = None

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            "source_ledger_ref": self.source_ledger_ref,
            "relative_path": self.relative_path,
            "event_id": self.event_id,
            "raw_sha256": self.raw_sha256,
            "task_uuid": str(self.task_uuid),
        }
        if self.event_map_sha256 is not None:
            result["event_map_sha256"] = self.event_map_sha256
            result["event_map_schema_version"] = self.event_map_schema_version
        if self.group_id is not None:
            result["group_id"] = self.group_id
        return result


@dataclass(frozen=True, slots=True)
class ReviewedLayout6EventGroupAttribution:
    group_id: str
    source_ledger_ref: str
    relative_path: str
    stored_task_id: str
    event_ids: tuple[str, ...]
    event_count: int
    event_ids_sha256: str
    events_sha256: str
    candidate_task_uuids: tuple[UUID, ...]
    task_uuid: UUID
    event_map_sha256: str
    event_map_schema_version: int

    def to_dict(self) -> dict[str, object]:
        return {
            "group_id": self.group_id,
            "source_ledger_ref": self.source_ledger_ref,
            "relative_path": self.relative_path,
            "stored_task_id": self.stored_task_id,
            "event_ids": list(self.event_ids),
            "event_count": self.event_count,
            "event_ids_sha256": self.event_ids_sha256,
            "events_sha256": self.events_sha256,
            "candidate_task_uuids": [str(item) for item in self.candidate_task_uuids],
            "task_uuid": str(self.task_uuid),
            "event_map_sha256": self.event_map_sha256,
            "event_map_schema_version": self.event_map_schema_version,
        }


@dataclass(frozen=True, slots=True)
class ReviewedLayout6SnapshotAttribution:
    source_ledger_ref: str
    relative_path: str
    source_sha256: str
    task_uuid: UUID

    def to_dict(self) -> dict[str, str]:
        return {
            "source_ledger_ref": self.source_ledger_ref,
            "relative_path": self.relative_path,
            "source_sha256": self.source_sha256,
            "task_uuid": str(self.task_uuid),
        }


@dataclass(frozen=True, slots=True)
class ReviewedLayout6TaskIdentityGroup:
    task_id: str
    candidate_sources: tuple[tuple[str, UUID], ...]
    canonical_task_uuid: UUID
    canonical_source_ledger_ref: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "task_id": self.task_id,
            "candidate_sources": [
                {"source_ledger_ref": source_ref, "task_uuid": str(task_uuid)}
                for source_ref, task_uuid in self.candidate_sources
            ],
            "canonical_task_uuid": str(self.canonical_task_uuid),
            "canonical_source_ledger_ref": self.canonical_source_ledger_ref,
        }


@dataclass(frozen=True, slots=True)
class ReviewedLayout6Attributions:
    schema_version: int
    source_fingerprint: str
    content_sha256: str
    events: tuple[ReviewedLayout6EventAttribution, ...]
    workspace_snapshots: tuple[ReviewedLayout6SnapshotAttribution, ...]
    task_identity_groups: tuple[ReviewedLayout6TaskIdentityGroup, ...]
    event_groups: tuple[ReviewedLayout6EventGroupAttribution, ...] = ()

    def summary(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "content_sha256": self.content_sha256,
            "source_fingerprint": self.source_fingerprint,
            "event_decision_count": len(self.events),
            "snapshot_decision_count": len(self.workspace_snapshots),
            "task_identity_decision_count": len(self.task_identity_groups),
            "event_group_decision_count": len(self.event_groups),
            "events": [item.to_dict() for item in self.events],
            "workspace_snapshots": [
                item.to_dict() for item in self.workspace_snapshots
            ],
            "task_identity_groups": [
                item.to_dict() for item in self.task_identity_groups
            ],
            "event_groups": [item.to_dict() for item in self.event_groups],
        }


def layout_attribution_error(
    message: str, *, details: dict[str, object] | None = None
) -> PlanError:
    return PlanError(
        message,
        code="TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID",
        details=details,
    )


def _valid_relative_path(value: object) -> bool:
    if not isinstance(value, str) or not value or "\\" in value:
        return False
    path = PurePosixPath(value)
    windows_path = PureWindowsPath(value)
    return (
        not path.is_absolute()
        and not windows_path.is_absolute()
        and not windows_path.drive
        and bool(path.parts)
        and path.as_posix() == value
        and all(part not in {"", ".", ".."} for part in path.parts)
    )


def _require_relative_path(value: object, field: str) -> str:
    if not isinstance(value, str) or not _valid_relative_path(value):
        raise layout_attribution_error(
            f"Attribution {field} must be a canonical relative path."
        )
    return value


def _require_sha256(value: object, field: str) -> str:
    if not isinstance(value, str) or not _is_sha256(value):
        raise layout_attribution_error(f"Attribution {field} must be a SHA-256 hash.")
    return value


def _parse_uuid7(value: object, field: str) -> UUID:
    if not isinstance(value, str):
        raise layout_attribution_error(f"Attribution {field} must be a UUIDv7 string.")
    try:
        return parse_uuid7(value)
    except ValueError as exc:
        raise layout_attribution_error(
            f"Attribution {field} must be a UUIDv7 string."
        ) from exc


def _require_source_ref(value: object) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise layout_attribution_error(
            "Attribution source_ledger_ref must be a non-empty string."
        )
    return value


def _unresolved_event_index(
    unresolved_events: Sequence[dict[str, object]],
) -> dict[tuple[str, str, str, str], dict[str, object]]:
    index: dict[tuple[str, str, str, str], dict[str, object]] = {}
    for row in unresolved_events:
        if row.get("code") != "ambiguous_task_alias_reference":
            continue
        source_ref = row.get("source_ledger_ref")
        relative_path = row.get("relative_path")
        event_id = row.get("event_id")
        raw_sha256 = row.get("raw_sha256")
        if (
            isinstance(source_ref, str)
            and isinstance(relative_path, str)
            and isinstance(event_id, str)
            and isinstance(raw_sha256, str)
        ):
            index[(source_ref, relative_path, event_id, raw_sha256)] = row
    return index


def _unresolved_snapshot_index(
    unresolved_snapshots: Sequence[dict[str, object]],
) -> dict[tuple[str, str, str], dict[str, object]]:
    index: dict[tuple[str, str, str], dict[str, object]] = {}
    for row in unresolved_snapshots:
        if row.get("code") != "ambiguous_workspace_snapshot_owner":
            continue
        source_ref = row.get("source_ledger_ref")
        relative_path = row.get("relative_path")
        source_sha256 = row.get("source_sha256")
        if (
            isinstance(source_ref, str)
            and isinstance(relative_path, str)
            and isinstance(source_sha256, str)
        ):
            index[(source_ref, relative_path, source_sha256)] = row
    return index


def _candidate_uuids(row: dict[str, object], label: str) -> set[UUID]:
    raw_candidates = row.get("candidate_task_uuids")
    if not isinstance(raw_candidates, list):
        raise layout_attribution_error(f"Current {label} candidates are malformed.")
    candidates: set[UUID] = set()
    for value in raw_candidates:
        candidates.add(_parse_uuid7(value, f"{label} candidate"))
    return candidates


def reviewable_event_groups(
    unresolved_events: Sequence[dict[str, object]],
) -> list[dict[str, object]]:
    rows = [
        row
        for row in unresolved_events
        if row.get("code") == "ambiguous_task_alias_reference"
        and isinstance(row.get("source_ledger_ref"), str)
        and isinstance(row.get("relative_path"), str)
        and isinstance(row.get("stored_task_id"), str)
        and isinstance(row.get("event_id"), str)
        and isinstance(row.get("raw_sha256"), str)
        and isinstance(row.get("line_number"), int)
        and not isinstance(row.get("line_number"), bool)
    ]
    rows.sort(
        key=lambda row: (
            str(row["source_ledger_ref"]),
            str(row["relative_path"]),
            cast(int, row["line_number"]),
            str(row["event_id"]),
        )
    )

    groups: list[dict[str, object]] = []
    current: list[dict[str, object]] = []
    current_identity: tuple[object, ...] | None = None

    def flush() -> None:
        if not current:
            return
        first = current[0]
        event_ids = [str(row["event_id"]) for row in current]
        event_rows = [
            {
                "event_id": str(row["event_id"]),
                "line_number": cast(int, row["line_number"]),
                "raw_sha256": str(row["raw_sha256"]),
            }
            for row in current
        ]
        raw_candidates = first.get("candidates")
        candidates: list[dict[str, object]] = []
        if isinstance(raw_candidates, list):
            for candidate in raw_candidates:
                if not isinstance(candidate, dict):
                    continue
                source_paths = candidate.get("source_paths")
                strengths = candidate.get("claim_strengths")
                candidates.append(
                    {
                        "task_uuid": str(candidate.get("task_uuid", "")),
                        "source_paths": sorted(
                            value for value in source_paths if isinstance(value, str)
                        )
                        if isinstance(source_paths, list)
                        else [],
                        "claim_strengths": sorted(
                            value for value in strengths if isinstance(value, str)
                        )
                        if isinstance(strengths, list)
                        else [],
                    }
                )
        raw_candidate_uuids = first.get("candidate_task_uuids")
        candidate_task_uuids = (
            [str(value) for value in raw_candidate_uuids]
            if isinstance(raw_candidate_uuids, list)
            else []
        )
        event_ids_sha256 = hashlib.sha256(
            json.dumps(event_ids, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        events_sha256 = hashlib.sha256(
            json.dumps(event_rows, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
        ).hexdigest()
        identity = {
            "source_ledger_ref": first["source_ledger_ref"],
            "relative_path": first["relative_path"],
            "stored_task_id": first["stored_task_id"],
            "event_rows": event_rows,
            "candidate_task_uuids": candidate_task_uuids,
            "candidates": candidates,
        }
        group_id = hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        groups.append(
            {
                "group_id": group_id,
                "source_ledger_ref": first["source_ledger_ref"],
                "relative_path": first["relative_path"],
                "stored_task_id": first["stored_task_id"],
                "event_ids": event_ids,
                "event_count": len(event_ids),
                "event_ids_sha256": event_ids_sha256,
                "events_sha256": events_sha256,
                "candidate_task_uuids": candidate_task_uuids,
                "candidates": candidates,
            }
        )
        current.clear()

    for row in rows:
        raw_candidates = row.get("candidate_task_uuids")
        candidates = (
            tuple(str(value) for value in raw_candidates)
            if isinstance(raw_candidates, list)
            else ()
        )
        candidate_details = row.get("candidates")
        details_key = json.dumps(
            candidate_details, sort_keys=True, separators=(",", ":")
        )
        identity = (
            row["source_ledger_ref"],
            row["relative_path"],
            row["stored_task_id"],
            candidates,
            details_key,
        )
        if current and (
            identity != current_identity
            or cast(int, row["line_number"])
            != cast(int, current[-1]["line_number"]) + 1
        ):
            flush()
        if not current:
            current_identity = identity
        current.append(row)
    flush()
    return groups


def _load_event_group_decisions(
    raw_groups: object,
    unresolved_groups: Sequence[dict[str, object]],
    events: Sequence[ReviewedLayout6EventAttribution],
    unresolved_events: Sequence[dict[str, object]],
    *,
    content_sha256: str,
) -> tuple[
    list[ReviewedLayout6EventAttribution],
    list[ReviewedLayout6EventGroupAttribution],
]:
    if not isinstance(raw_groups, list):
        raise layout_attribution_error("Attribution event_groups must be a list.")
    current_by_id: dict[str, list[dict[str, object]]] = {}
    for group in unresolved_groups:
        group_id = group.get("group_id")
        if isinstance(group_id, str):
            current_by_id.setdefault(group_id, []).append(group)
    seen_group_ids: set[str] = set()
    seen_event_keys = {
        (item.source_ledger_ref, item.relative_path, item.event_id) for item in events
    }
    expanded_events: list[ReviewedLayout6EventAttribution] = []
    decisions: list[ReviewedLayout6EventGroupAttribution] = []
    for row in raw_groups:
        if not isinstance(row, dict) or set(row) != _EVENT_GROUP_KEYS:
            raise layout_attribution_error(
                "Each event group attribution must contain only current group evidence "
                "and task_uuid."
            )
        group_id = _require_sha256(row.get("group_id"), "event group_id")
        if group_id in seen_group_ids:
            raise layout_attribution_error(
                f"Reviewed layout-6 attribution map repeats event group {group_id!r}."
            )
        seen_group_ids.add(group_id)
        matches = current_by_id.get(group_id, [])
        if len(matches) != 1:
            raise layout_attribution_error(
                f"Reviewed event group {group_id!r} is stale or unknown."
            )
        current = matches[0]
        raw_group_candidates = current.get("candidate_task_uuids")
        event_count = current.get("event_count")
        if (
            not isinstance(raw_group_candidates, list)
            or not all(isinstance(value, str) for value in raw_group_candidates)
            or not isinstance(event_count, int)
            or isinstance(event_count, bool)
        ):
            raise layout_attribution_error(
                "Current unresolved event group is malformed."
            )
        evidence_keys = (
            "source_ledger_ref",
            "relative_path",
            "stored_task_id",
            "event_ids",
            "event_count",
            "event_ids_sha256",
            "events_sha256",
            "candidate_task_uuids",
        )
        if any(row.get(key) != current.get(key) for key in evidence_keys):
            raise layout_attribution_error(
                f"Reviewed event group {group_id!r} has stale event coverage "
                "or source evidence."
            )
        raw_task_uuid = row.get("task_uuid")
        if raw_task_uuid is None or raw_task_uuid == "":
            continue
        task_uuid = _parse_uuid7(raw_task_uuid, "event group task_uuid")
        candidate_uuids = _candidate_uuids(current, "event group")
        if task_uuid not in candidate_uuids:
            raise layout_attribution_error(
                "Event group task_uuid is not a current candidate.",
                details={
                    "group_id": group_id,
                    "task_uuid": str(task_uuid),
                    "candidate_task_uuids": current.get("candidate_task_uuids", []),
                },
            )
        event_ids = current.get("event_ids")
        if not isinstance(event_ids, list) or not all(
            isinstance(event_id, str) for event_id in event_ids
        ):
            raise layout_attribution_error(
                "Current unresolved event group is malformed."
            )
        event_keys = {
            (str(current["source_ledger_ref"]), str(current["relative_path"]), event_id)
            for event_id in event_ids
        }
        overlap = seen_event_keys.intersection(event_keys)
        if overlap:
            raise layout_attribution_error(
                "Reviewed event group covers an event more than once.",
                details={"event_ids": sorted(key[2] for key in overlap)},
            )
        seen_event_keys.update(event_keys)
        for event_id in event_ids:
            source_event = next(
                (
                    item
                    for item in unresolved_events
                    if item.get("event_id") == event_id
                    and item.get("source_ledger_ref") == current["source_ledger_ref"]
                    and item.get("relative_path") == current["relative_path"]
                ),
                None,
            )
            if source_event is None:
                raise layout_attribution_error(
                    f"Reviewed event group {group_id!r} has stale event coverage."
                )
            raw_sha256 = source_event.get("raw_sha256")
            if not isinstance(raw_sha256, str):
                raise layout_attribution_error(
                    "Current unresolved event hash is invalid."
                )
            expanded_events.append(
                ReviewedLayout6EventAttribution(
                    source_ledger_ref=str(current["source_ledger_ref"]),
                    relative_path=str(current["relative_path"]),
                    event_id=event_id,
                    raw_sha256=raw_sha256,
                    task_uuid=task_uuid,
                    event_map_sha256=content_sha256,
                    event_map_schema_version=2,
                    group_id=group_id,
                )
            )
        decisions.append(
            ReviewedLayout6EventGroupAttribution(
                group_id=group_id,
                source_ledger_ref=str(current["source_ledger_ref"]),
                relative_path=str(current["relative_path"]),
                stored_task_id=str(current["stored_task_id"]),
                event_ids=tuple(event_ids),
                event_count=event_count,
                event_ids_sha256=str(current["event_ids_sha256"]),
                events_sha256=str(current["events_sha256"]),
                candidate_task_uuids=tuple(
                    _parse_uuid7(value, "event group candidate")
                    for value in raw_group_candidates
                ),
                task_uuid=task_uuid,
                event_map_sha256=content_sha256,
                event_map_schema_version=2,
            )
        )
    return expanded_events, decisions


def _load_event_decisions(
    raw_events: list[object],
    event_index: dict[tuple[str, str, str, str], dict[str, object]],
    *,
    content_sha256: str,
    schema_version: int,
) -> list[ReviewedLayout6EventAttribution]:
    events: list[ReviewedLayout6EventAttribution] = []
    seen_event_keys: set[tuple[str, str, str]] = set()
    for row in raw_events:
        if not isinstance(row, dict) or set(row) != _EVENT_KEYS:
            raise layout_attribution_error(
                "Each event attribution must contain only source_ledger_ref, "
                "relative_path, event_id, raw_sha256, and task_uuid."
            )
        source_ref = _require_source_ref(row.get("source_ledger_ref"))
        relative_path = _require_relative_path(
            row.get("relative_path"), "event relative_path"
        )
        event_id = row.get("event_id")
        raw_sha256 = _require_sha256(row.get("raw_sha256"), "event raw_sha256")
        if not isinstance(event_id, str) or not event_id.strip():
            raise layout_attribution_error("Event attribution event_id is invalid.")
        event_key = (source_ref, relative_path, event_id)
        if event_key in seen_event_keys:
            raise layout_attribution_error(
                f"Reviewed layout-6 attribution map repeats event {event_id!r}."
            )
        seen_event_keys.add(event_key)
        unresolved = event_index.get((source_ref, relative_path, event_id, raw_sha256))
        raw_task_uuid = row.get("task_uuid")
        if raw_task_uuid is None or raw_task_uuid == "":
            continue
        if unresolved is None:
            raise layout_attribution_error(
                "Event attribution does not match a currently unresolved event.",
                details={
                    "source_ledger_ref": source_ref,
                    "relative_path": relative_path,
                    "event_id": event_id,
                    "raw_sha256": raw_sha256,
                },
            )
        task_uuid = _parse_uuid7(raw_task_uuid, "event task_uuid")
        if task_uuid not in _candidate_uuids(unresolved, "event"):
            raise layout_attribution_error(
                "Event attribution task_uuid is not a current candidate.",
                details={
                    "event_id": event_id,
                    "task_uuid": str(task_uuid),
                    "candidate_task_uuids": unresolved.get("candidate_task_uuids", []),
                },
            )
        events.append(
            ReviewedLayout6EventAttribution(
                source_ledger_ref=source_ref,
                relative_path=relative_path,
                event_id=event_id,
                raw_sha256=raw_sha256,
                task_uuid=task_uuid,
                event_map_sha256=content_sha256,
                event_map_schema_version=schema_version,
            )
        )
    return events


def _load_snapshot_decisions(
    raw_snapshots: list[object],
    snapshot_index: dict[tuple[str, str, str], dict[str, object]],
) -> list[ReviewedLayout6SnapshotAttribution]:
    snapshots: list[ReviewedLayout6SnapshotAttribution] = []
    seen_snapshot_keys: set[tuple[str, str]] = set()
    for row in raw_snapshots:
        if not isinstance(row, dict) or set(row) != _SNAPSHOT_KEYS:
            raise layout_attribution_error(
                "Each workspace snapshot attribution must contain only "
                "source_ledger_ref, relative_path, source_sha256, and task_uuid."
            )
        source_ref = _require_source_ref(row.get("source_ledger_ref"))
        relative_path = _require_relative_path(
            row.get("relative_path"), "snapshot relative_path"
        )
        source_sha256 = _require_sha256(
            row.get("source_sha256"), "snapshot source_sha256"
        )
        snapshot_key = (source_ref, relative_path)
        if snapshot_key in seen_snapshot_keys:
            raise layout_attribution_error(
                "Reviewed layout-6 attribution map repeats a workspace snapshot."
            )
        seen_snapshot_keys.add(snapshot_key)
        unresolved = snapshot_index.get((source_ref, relative_path, source_sha256))
        raw_task_uuid = row.get("task_uuid")
        if raw_task_uuid is None or raw_task_uuid == "":
            continue
        if unresolved is None:
            raise layout_attribution_error(
                "Snapshot attribution does not match a currently unresolved snapshot.",
                details={
                    "source_ledger_ref": source_ref,
                    "relative_path": relative_path,
                    "source_sha256": source_sha256,
                },
            )
        task_uuid = _parse_uuid7(raw_task_uuid, "snapshot task_uuid")
        if task_uuid not in _candidate_uuids(unresolved, "snapshot"):
            raise layout_attribution_error(
                "Snapshot attribution task_uuid is not a current candidate.",
                details={
                    "relative_path": relative_path,
                    "task_uuid": str(task_uuid),
                    "candidate_task_uuids": unresolved.get("candidate_task_uuids", []),
                },
            )
        snapshots.append(
            ReviewedLayout6SnapshotAttribution(
                source_ledger_ref=source_ref,
                relative_path=relative_path,
                source_sha256=source_sha256,
                task_uuid=task_uuid,
            )
        )
    return snapshots


def _parse_task_identity_sources(
    raw_sources: object, field: str
) -> tuple[tuple[str, UUID], ...]:
    if not isinstance(raw_sources, list):
        raise layout_attribution_error(f"Attribution {field} must be a list.")
    sources: list[tuple[str, UUID]] = []
    for raw_source in raw_sources:
        if (
            not isinstance(raw_source, dict)
            or set(raw_source) != _CANDIDATE_SOURCE_KEYS
        ):
            raise layout_attribution_error(
                f"Each {field} entry must contain only source_ledger_ref and task_uuid."
            )
        sources.append(
            (
                _require_source_ref(raw_source.get("source_ledger_ref")),
                _parse_uuid7(raw_source.get("task_uuid"), f"{field} task_uuid"),
            )
        )
    if len(set(sources)) != len(sources):
        raise layout_attribution_error(
            f"Attribution {field} repeats a source identity."
        )
    return tuple(sorted(sources, key=lambda item: (item[0], item[1].int)))


def _load_task_identity_groups(
    raw_groups: object,
    task_identity_candidates: Sequence[dict[str, object]],
    *,
    schema_version: int,
) -> list[ReviewedLayout6TaskIdentityGroup]:
    if not isinstance(raw_groups, list):
        raise layout_attribution_error(
            "Attribution task_identity_groups must be a list."
        )
    candidates_by_task_id: dict[str, tuple[tuple[str, UUID], ...]] = {}
    for candidate in task_identity_candidates:
        task_id = candidate.get("task_id")
        if not isinstance(task_id, str):
            raise layout_attribution_error(
                "Current task identity candidates are malformed."
            )
        sources = _parse_task_identity_sources(
            candidate.get("candidate_sources"), "current candidate_sources"
        )
        candidates_by_task_id[task_id] = sources

    expected_group_keys = (
        _TASK_IDENTITY_KEYS_V3 if schema_version >= 3 else _TASK_IDENTITY_KEYS_V2
    )
    decisions: list[ReviewedLayout6TaskIdentityGroup] = []
    seen_task_ids: set[str] = set()
    for raw_group in raw_groups:
        if not isinstance(raw_group, dict) or set(raw_group) != expected_group_keys:
            raise layout_attribution_error(
                "Each task identity group must contain only the fields supported by "
                "its attribution schema."
            )
        task_id = raw_group.get("task_id")
        if not isinstance(task_id, str) or not task_id or task_id.strip() != task_id:
            raise layout_attribution_error(
                "Attribution task identity task_id is invalid."
            )
        if task_id in seen_task_ids:
            raise layout_attribution_error(
                f"Reviewed layout-6 attribution map repeats task identity {task_id!r}."
            )
        seen_task_ids.add(task_id)
        current_sources = candidates_by_task_id.get(task_id)
        if current_sources is None:
            raise layout_attribution_error(
                "Task identity group does not match a current candidate group.",
                details={"task_id": task_id},
            )
        sources = _parse_task_identity_sources(
            raw_group.get("candidate_sources"), "task identity candidate_sources"
        )
        if sources != current_sources:
            raise layout_attribution_error(
                "Task identity candidates do not match the current source inventory.",
                details={"task_id": task_id},
            )
        raw_canonical = raw_group.get("canonical_task_uuid")
        raw_source_ref = raw_group.get("canonical_source_ledger_ref", "")
        if schema_version >= 3 and not isinstance(raw_source_ref, str):
            raise layout_attribution_error(
                "Attribution canonical_source_ledger_ref must be a string."
            )
        if raw_canonical is None or raw_canonical == "":
            if raw_source_ref not in (None, ""):
                raise layout_attribution_error(
                    "A canonical bundle source requires canonical_task_uuid."
                )
            continue
        canonical_task_uuid = _parse_uuid7(
            raw_canonical, "task identity canonical_task_uuid"
        )
        if canonical_task_uuid not in {task_uuid for _, task_uuid in sources}:
            raise layout_attribution_error(
                "Task identity canonical_task_uuid is not a current candidate.",
                details={
                    "task_id": task_id,
                    "canonical_task_uuid": str(canonical_task_uuid),
                },
            )
        canonical_source_ledger_ref = None
        if raw_source_ref not in (None, ""):
            canonical_source_ledger_ref = _require_source_ref(raw_source_ref)
            if (canonical_source_ledger_ref, canonical_task_uuid) not in sources:
                raise layout_attribution_error(
                    "Attribution canonical_source_ledger_ref must identify the source "
                    "candidate for canonical_task_uuid.",
                    details={
                        "task_id": task_id,
                        "canonical_task_uuid": str(canonical_task_uuid),
                        "canonical_source_ledger_ref": canonical_source_ledger_ref,
                    },
                )
        decisions.append(
            ReviewedLayout6TaskIdentityGroup(
                task_id=task_id,
                candidate_sources=sources,
                canonical_task_uuid=canonical_task_uuid,
                canonical_source_ledger_ref=canonical_source_ledger_ref,
            )
        )
    return sorted(decisions, key=lambda item: item.task_id)


def _load_attribution_payload(
    contents: bytes,
    *,
    source_label: str,
    source_fingerprint: str,
) -> tuple[dict[str, object], int]:
    try:
        payload = _load_yaml_object_bytes(
            contents, "reviewed layout-6 attribution map", source_label
        )
    except (TypeError, ValueError) as exc:
        raise layout_attribution_error(
            f"Reviewed layout-6 attribution map is invalid YAML: {source_label}."
        ) from exc
    version = payload.get("schema_version")
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version not in {1, 2, 3}
    ):
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map schema_version is unsupported."
        )
    actual_keys = set(payload)
    if version == 1:
        expected_keys = _TOP_LEVEL_KEYS_V1
    elif version == 2:
        expected_keys = _TOP_LEVEL_KEYS_V2
        if actual_keys == _TOP_LEVEL_KEYS_V2_WITH_EVENT_GROUPS:
            expected_keys = _TOP_LEVEL_KEYS_V2_WITH_EVENT_GROUPS
    else:
        expected_keys = _TOP_LEVEL_KEYS_V3
    if set(payload) != expected_keys:
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map fields do not match its schema."
        )
    if payload.get("kind") != _KIND:
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map kind is invalid."
        )
    map_fingerprint = payload.get("source_fingerprint")
    if not _is_source_fingerprint(map_fingerprint):
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map source_fingerprint is invalid."
        )
    if (
        not _is_source_fingerprint(source_fingerprint)
        or map_fingerprint != source_fingerprint
    ):
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map source fingerprint is stale.",
            details={
                "expected_source_fingerprint": source_fingerprint,
                "map_source_fingerprint": map_fingerprint,
            },
        )
    return payload, version


def load_layout6_task_identity_groups_bytes(
    contents: bytes,
    *,
    source_label: str,
    source_fingerprint: str,
    task_identity_candidates: Sequence[dict[str, object]],
) -> tuple[ReviewedLayout6TaskIdentityGroup, ...]:
    payload, version = _load_attribution_payload(
        contents,
        source_label=source_label,
        source_fingerprint=source_fingerprint,
    )
    if version == 1:
        return ()
    return tuple(
        _load_task_identity_groups(
            payload.get("task_identity_groups"),
            task_identity_candidates,
            schema_version=version,
        )
    )


def load_layout6_attribution_map(
    path: Path,
    *,
    source_fingerprint: str,
    unresolved_events: Sequence[dict[str, object]],
    unresolved_snapshots: Sequence[dict[str, object]],
    task_identity_candidates: Sequence[dict[str, object]] = (),
) -> ReviewedLayout6Attributions:
    if path.is_symlink() or not path.is_file():
        raise layout_attribution_error(
            f"Reviewed layout-6 attribution map must be a regular file: {path}."
        )
    try:
        contents = path.read_bytes()
    except OSError as exc:
        raise layout_attribution_error(
            f"Cannot read reviewed layout-6 attribution map {path}: {exc}."
        ) from exc
    return load_layout6_attribution_map_bytes(
        contents,
        source_label=str(path),
        source_fingerprint=source_fingerprint,
        unresolved_events=unresolved_events,
        unresolved_snapshots=unresolved_snapshots,
        task_identity_candidates=task_identity_candidates,
    )


def load_layout6_attribution_map_bytes(
    contents: bytes,
    *,
    source_label: str,
    source_fingerprint: str,
    unresolved_events: Sequence[dict[str, object]],
    unresolved_snapshots: Sequence[dict[str, object]],
    task_identity_candidates: Sequence[dict[str, object]] = (),
) -> ReviewedLayout6Attributions:
    payload, version = _load_attribution_payload(
        contents,
        source_label=source_label,
        source_fingerprint=source_fingerprint,
    )
    raw_events = payload.get("events")
    raw_snapshots = payload.get("workspace_snapshots")
    if not isinstance(raw_events, list) or not isinstance(raw_snapshots, list):
        raise layout_attribution_error(
            "Attribution events and workspace_snapshots must be lists."
        )
    event_index = _unresolved_event_index(unresolved_events)
    snapshot_index = _unresolved_snapshot_index(unresolved_snapshots)
    content_sha256 = hashlib.sha256(contents).hexdigest()
    events = _load_event_decisions(
        raw_events,
        event_index,
        content_sha256=content_sha256,
        schema_version=version,
    )
    expanded_events, event_groups = _load_event_group_decisions(
        payload.get("event_groups", []),
        reviewable_event_groups(unresolved_events),
        events,
        unresolved_events,
        content_sha256=content_sha256,
    )
    events.extend(expanded_events)
    snapshots = _load_snapshot_decisions(raw_snapshots, snapshot_index)
    task_identity_groups = (
        _load_task_identity_groups(
            payload.get("task_identity_groups"),
            task_identity_candidates,
            schema_version=version,
        )
        if version in {2, 3}
        else []
    )
    return ReviewedLayout6Attributions(
        schema_version=version,
        source_fingerprint=source_fingerprint,
        content_sha256=content_sha256,
        events=tuple(
            sorted(
                events,
                key=lambda item: (
                    item.source_ledger_ref,
                    item.relative_path,
                    item.event_id,
                    item.raw_sha256,
                ),
            )
        ),
        workspace_snapshots=tuple(
            sorted(
                snapshots,
                key=lambda item: (
                    item.source_ledger_ref,
                    item.relative_path,
                    item.source_sha256,
                ),
            )
        ),
        task_identity_groups=tuple(task_identity_groups),
        event_groups=tuple(event_groups),
    )


def _comment(value: object) -> str:
    return " ".join(str(value if value is not None else "").split())


def _yaml_string(value: object) -> str:
    return json.dumps(str(value), ensure_ascii=False)


def _render_task_identity_groups(
    task_identity_candidates: Sequence[dict[str, object]],
) -> list[str]:
    groups = sorted(
        task_identity_candidates,
        key=lambda group: _comment(group.get("task_id")),
    )
    if not groups:
        return ["  []"]
    lines: list[str] = []
    for group in groups:
        lines.extend(
            [
                f"  - task_id: {_yaml_string(group.get('task_id', ''))}",
                "    candidate_sources:",
            ]
        )
        sources = group.get("candidate_sources")
        if isinstance(sources, list):
            for source in sources:
                if not isinstance(source, dict):
                    continue
                source_ref = _yaml_string(source.get("source_ledger_ref", ""))
                source_uuid = _yaml_string(source.get("task_uuid", ""))
                lines.extend(
                    [
                        f"      - source_ledger_ref: {source_ref}",
                        f"        task_uuid: {source_uuid}",
                    ]
                )
        lines.append('    canonical_task_uuid: ""')
        lines.append('    canonical_source_ledger_ref: ""')
        lines.append("    # candidate task records:")
        candidates = group.get("candidates")
        if isinstance(candidates, list):
            for candidate in candidates:
                if not isinstance(candidate, dict):
                    continue
                lines.append(
                    "    # - source: "
                    f"{_comment(candidate.get('source_ledger_ref'))}; task_uuid: "
                    f"{_comment(candidate.get('task_uuid'))}; slug: "
                    f"{_comment(candidate.get('slug'))}; title: "
                    f"{_comment(candidate.get('title'))}; path: "
                    f"{_comment(candidate.get('source_path'))}"
                )
    return lines


def _render_event_groups(
    unresolved_events: Sequence[dict[str, object]],
) -> list[str]:
    groups = reviewable_event_groups(unresolved_events)
    if not groups:
        return ["  []"]
    lines: list[str] = []
    for group in groups:
        lines.extend(
            [
                f"  - group_id: {_yaml_string(group['group_id'])}",
                f"    source_ledger_ref: {_yaml_string(group['source_ledger_ref'])}",
                f"    relative_path: {_yaml_string(group['relative_path'])}",
                f"    stored_task_id: {_yaml_string(group['stored_task_id'])}",
                "    event_ids:",
            ]
        )
        event_ids = group.get("event_ids")
        if isinstance(event_ids, list):
            lines.extend(f"      - {_yaml_string(event_id)}" for event_id in event_ids)
        lines.extend(
            [
                f"    event_count: {group['event_count']}",
                f"    event_ids_sha256: {_yaml_string(group['event_ids_sha256'])}",
                f"    events_sha256: {_yaml_string(group['events_sha256'])}",
                "    candidate_task_uuids:",
            ]
        )
        candidate_uuids = group.get("candidate_task_uuids")
        if isinstance(candidate_uuids, list):
            lines.extend(
                f"      - {_yaml_string(task_uuid)}" for task_uuid in candidate_uuids
            )
        lines.append('    task_uuid: ""')
        candidates = group.get("candidates")
        if isinstance(candidates, list):
            for candidate in candidates:
                if isinstance(candidate, dict):
                    lines.append(
                        "    # candidate "
                        f"{_comment(candidate.get('task_uuid'))}: "
                        f"strengths={_comment(candidate.get('claim_strengths'))}; "
                        f"sources={_comment(candidate.get('source_paths'))}"
                    )
    return lines


def render_layout6_attribution_template(
    source_fingerprint: str,
    unresolved_events: Sequence[dict[str, object]],
    unresolved_snapshots: Sequence[dict[str, object]],
    task_identity_candidates: Sequence[dict[str, object]] = (),
) -> str:
    if not _is_source_fingerprint(source_fingerprint):
        raise layout_attribution_error("Source fingerprint is invalid.")
    lines = [
        f"schema_version: {_SCHEMA_VERSION}",
        f"kind: {_yaml_string(_KIND)}",
        f"source_fingerprint: {_yaml_string(source_fingerprint)}",
        "task_identity_groups:",
    ]
    lines.extend(_render_task_identity_groups(task_identity_candidates))
    lines.extend(["event_groups:", *_render_event_groups(unresolved_events)])
    lines.append("events:")
    events = sorted(
        (
            row
            for row in unresolved_events
            if row.get("code") == "ambiguous_task_alias_reference"
        ),
        key=lambda row: (
            _comment(row.get("source_ledger_ref")),
            _comment(row.get("relative_path")),
            _comment(row.get("event_id")),
        ),
    )
    if not events:
        lines.append("  []")
    for row in events:
        lines.extend(
            [
                (
                    "  - source_ledger_ref: "
                    f"{_yaml_string(row.get('source_ledger_ref', ''))}"
                ),
                f"    relative_path: {_yaml_string(row.get('relative_path', ''))}",
                f"    event_id: {_yaml_string(row.get('event_id', ''))}",
                f"    raw_sha256: {_yaml_string(row.get('raw_sha256', ''))}",
                '    task_uuid: ""',
                (
                    "    # line: "
                    f"{_comment(row.get('line_number'))}; timestamp: "
                    f"{_comment(row.get('timestamp'))}; event: "
                    f"{_comment(row.get('event'))}"
                ),
                f"    # stored_task_id: {_comment(row.get('stored_task_id'))}",
                "    # candidates:",
            ]
        )
        candidates = row.get("candidates")
        if isinstance(candidates, list):
            for candidate in candidates:
                if not isinstance(candidate, dict):
                    continue
                lines.append(
                    "    # - task_uuid: "
                    f"{_comment(candidate.get('task_uuid'))}; claim_strengths: "
                    f"{_comment(candidate.get('claim_strengths'))}; source_paths: "
                    f"{_comment(candidate.get('source_paths'))}"
                )

    lines.append("workspace_snapshots:")
    snapshots = sorted(
        (
            row
            for row in unresolved_snapshots
            if row.get("code") == "ambiguous_workspace_snapshot_owner"
        ),
        key=lambda row: (
            _comment(row.get("source_ledger_ref")),
            _comment(row.get("relative_path")),
        ),
    )
    if not snapshots:
        lines.append("  []")
    for row in snapshots:
        lines.extend(
            [
                (
                    "  - source_ledger_ref: "
                    f"{_yaml_string(row.get('source_ledger_ref', ''))}"
                ),
                f"    relative_path: {_yaml_string(row.get('relative_path', ''))}",
                f"    source_sha256: {_yaml_string(row.get('source_sha256', ''))}",
                '    task_uuid: ""',
                f"    # legacy_task_id: {_comment(row.get('legacy_task_id'))}",
                "    # referenced_by:",
            ]
        )
        references = row.get("referenced_by")
        if isinstance(references, list):
            for reference in references:
                if not isinstance(reference, dict):
                    continue
                lines.append(
                    "    # - task_uuid: "
                    f"{_comment(reference.get('owner_task_uuid'))}; run_path: "
                    f"{_comment(reference.get('run_path'))}; ref: "
                    f"{_comment(reference.get('workspace_snapshot_ref'))}"
                )
        lines.append("    # candidates:")
        candidates = row.get("candidates")
        if isinstance(candidates, list):
            for candidate in candidates:
                if not isinstance(candidate, dict):
                    continue
                lines.append(
                    "    # - task_uuid: "
                    f"{_comment(candidate.get('task_uuid'))}; claim_strengths: "
                    f"{_comment(candidate.get('claim_strengths'))}; source_paths: "
                    f"{_comment(candidate.get('source_paths'))}"
                )
    return "\n".join(lines) + "\n"


def write_layout6_attribution_template(path: Path, contents: str) -> None:

    if path.exists() or path.is_symlink():
        raise PlanError(f"Layout-6 attribution template already exists: {path}.")
    try:
        atomic_create_text(path, contents)
    except AtomicWriteError as exc:
        if path.exists() or path.is_symlink():
            raise PlanError(
                f"Layout-6 attribution template already exists: {path}."
            ) from exc
        raise PlanError(
            f"Unable to write layout-6 attribution template {path}: {exc}",
            code="TASKLEDGER_LAYOUT7_ATTRIBUTION_TEMPLATE_WRITE_FAILED",
            details={"path": str(path)},
        ) from exc
