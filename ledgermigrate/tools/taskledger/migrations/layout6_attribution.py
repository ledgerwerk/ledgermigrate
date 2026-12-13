from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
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


_SCHEMA_VERSION = 2
_KIND = "taskledger_layout6_to_layout7_attribution"
_TOP_LEVEL_KEYS_V1 = {
    "schema_version",
    "kind",
    "source_fingerprint",
    "events",
    "workspace_snapshots",
}
_TOP_LEVEL_KEYS_V2 = _TOP_LEVEL_KEYS_V1 | {"task_identity_groups"}
_EVENT_KEYS = {
    "source_ledger_ref",
    "relative_path",
    "event_id",
    "raw_sha256",
    "task_uuid",
}
_SNAPSHOT_KEYS = {
    "source_ledger_ref",
    "relative_path",
    "source_sha256",
    "task_uuid",
}
_TASK_IDENTITY_KEYS = {"task_id", "candidate_sources", "canonical_task_uuid"}
_CANDIDATE_SOURCE_KEYS = {"source_ledger_ref", "task_uuid"}


@dataclass(frozen=True, slots=True)
class ReviewedLayout6EventAttribution:
    source_ledger_ref: str
    relative_path: str
    event_id: str
    raw_sha256: str
    task_uuid: UUID

    def to_dict(self) -> dict[str, str]:
        return {
            "source_ledger_ref": self.source_ledger_ref,
            "relative_path": self.relative_path,
            "event_id": self.event_id,
            "raw_sha256": self.raw_sha256,
            "task_uuid": str(self.task_uuid),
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

    def to_dict(self) -> dict[str, object]:
        return {
            "task_id": self.task_id,
            "candidate_sources": [
                {"source_ledger_ref": source_ref, "task_uuid": str(task_uuid)}
                for source_ref, task_uuid in self.candidate_sources
            ],
            "canonical_task_uuid": str(self.canonical_task_uuid),
        }


@dataclass(frozen=True, slots=True)
class ReviewedLayout6Attributions:
    schema_version: int
    source_fingerprint: str
    content_sha256: str
    events: tuple[ReviewedLayout6EventAttribution, ...]
    workspace_snapshots: tuple[ReviewedLayout6SnapshotAttribution, ...]
    task_identity_groups: tuple[ReviewedLayout6TaskIdentityGroup, ...]

    def summary(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "content_sha256": self.content_sha256,
            "source_fingerprint": self.source_fingerprint,
            "event_decision_count": len(self.events),
            "snapshot_decision_count": len(self.workspace_snapshots),
            "task_identity_decision_count": len(self.task_identity_groups),
            "events": [item.to_dict() for item in self.events],
            "workspace_snapshots": [
                item.to_dict() for item in self.workspace_snapshots
            ],
            "task_identity_groups": [
                item.to_dict() for item in self.task_identity_groups
            ],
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


def _load_event_decisions(
    raw_events: list[object],
    event_index: dict[tuple[str, str, str, str], dict[str, object]],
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

    decisions: list[ReviewedLayout6TaskIdentityGroup] = []
    seen_task_ids: set[str] = set()
    for raw_group in raw_groups:
        if not isinstance(raw_group, dict) or set(raw_group) != _TASK_IDENTITY_KEYS:
            raise layout_attribution_error(
                "Each task identity group must contain only task_id, "
                "candidate_sources, and canonical_task_uuid."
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
        if raw_canonical is None or raw_canonical == "":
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
        decisions.append(
            ReviewedLayout6TaskIdentityGroup(
                task_id=task_id,
                candidate_sources=sources,
                canonical_task_uuid=canonical_task_uuid,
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
        or version not in {1, 2}
    ):
        raise layout_attribution_error(
            "Reviewed layout-6 attribution map schema_version is unsupported."
        )
    expected_keys = _TOP_LEVEL_KEYS_V1 if version == 1 else _TOP_LEVEL_KEYS_V2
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
            payload.get("task_identity_groups"), task_identity_candidates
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
    events = _load_event_decisions(raw_events, event_index)
    snapshots = _load_snapshot_decisions(raw_snapshots, snapshot_index)
    task_identity_groups = (
        _load_task_identity_groups(
            payload.get("task_identity_groups"), task_identity_candidates
        )
        if version == 2
        else []
    )
    return ReviewedLayout6Attributions(
        schema_version=version,
        source_fingerprint=source_fingerprint,
        content_sha256=hashlib.sha256(contents).hexdigest(),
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


def render_layout6_attribution_template(
    source_fingerprint: str,
    unresolved_events: Sequence[dict[str, object]],
    unresolved_snapshots: Sequence[dict[str, object]],
    task_identity_candidates: Sequence[dict[str, object]] = (),
) -> str:
    if not _is_source_fingerprint(source_fingerprint):
        raise layout_attribution_error("Source fingerprint is invalid.")
    lines = [
        "schema_version: 2",
        f"kind: {_yaml_string(_KIND)}",
        f"source_fingerprint: {_yaml_string(source_fingerprint)}",
        "task_identity_groups:",
    ]
    lines.extend(_render_task_identity_groups(task_identity_candidates))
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
