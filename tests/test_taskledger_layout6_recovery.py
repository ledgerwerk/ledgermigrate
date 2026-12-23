from __future__ import annotations

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from ledgercore import uuid7

from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    Layout6Namespace,
)
from ledgermigrate.tools.taskledger.migrations.layout6_mixed_recovery import (
    plan_completed_receipt_recovery,
)
from ledgermigrate.tools.taskledger.migrations.layout6_mount_topology import path_digest

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"
_ALIAS = "task-0001"
_COMPLETED_AT = "2025-01-02T00:00:00+00:00"


def _namespace(tmp_path: Path) -> Layout6Namespace:
    data = tmp_path / "data" / "ledgers" / "main"
    logs = tmp_path / "logs" / "ledgers" / "main"
    indexes = tmp_path / "indexes" / "ledgers" / "main"
    runtime = tmp_path / "runtime" / "ledgers" / "main"
    for path in (data, logs, indexes, runtime):
        path.mkdir(parents=True, exist_ok=True)
    return Layout6Namespace("main", data, logs, indexes, runtime)


def _write_task(
    path: Path,
    *,
    task_id: str,
    created_at: str,
    title: str,
    task_uuid: str | None = None,
    legacy_task_id: str | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "schema_version: 1",
        "object_type: task",
        f"id: {task_id}",
        f"title: {title}",
        f"slug: {title.lower().replace(' ', '-')}",
        "status_stage: draft",
        f'created_at: "{created_at}"',
    ]
    if task_uuid is not None:
        fields.append(f"task_uuid: {task_uuid}")
    if legacy_task_id is not None:
        fields.append(f"legacy_task_id: {legacy_task_id}")
    path.write_text("---\n" + "\n".join(fields) + "\n---\n" + title + "\n")


def _completed_reuse_fixture(tmp_path: Path) -> tuple[Layout6Namespace, Path, UUID]:
    namespace = _namespace(tmp_path)
    historical_uuid = uuid7()
    _write_task(
        namespace.tasks_dir / str(historical_uuid) / "task.md",
        task_id=_ALIAS,
        created_at="2024-01-01T00:00:00+00:00",
        title="Historical owner",
        task_uuid=str(historical_uuid),
        legacy_task_id=_ALIAS,
    )
    candidate_path = namespace.tasks_dir / _ALIAS
    _write_task(
        candidate_path / "task.md",
        task_id=_ALIAS,
        created_at="2026-01-03T00:00:00+00:00",
        title="Later task",
    )
    receipt = {
        "schema_version": 1,
        "object_type": "task_directory_migration",
        "from_layout": 5,
        "to_layout": 6,
        "status": "complete",
        "completed_at": _COMPLETED_AT,
        "task_renames": [
            {
                "old": f"tasks/{_ALIAS}",
                "new": f"tasks/{historical_uuid}",
                "legacy_task_id": _ALIAS,
                "task_uuid": str(historical_uuid),
            }
        ],
        "tombstone_renames": [],
        "reservation_creates": [],
    }
    (namespace.data_dir / "task-directory-migration-v5-to-v6.json").write_text(
        json.dumps(receipt, sort_keys=True) + "\n"
    )
    return namespace, candidate_path, historical_uuid


def _snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_completed_receipt_reallocation_plan_is_deterministic_and_read_only(
    tmp_path: Path,
) -> None:
    namespace, candidate_path, historical_uuid = _completed_reuse_fixture(tmp_path)
    before = _snapshot(tmp_path)

    first = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)
    second = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert not first.blockers
    assert len(first.reallocated) == 1
    planned = first.reallocated[0]
    assert planned.path == candidate_path
    assert planned.legacy_task_id == _ALIAS
    assert planned.historical_task_uuid == historical_uuid
    assert planned.task_uuid.version == 7
    assert planned.task_uuid > historical_uuid
    assert planned.task_uuid == second.reallocated[0].task_uuid
    assert first.plan_rows() == second.plan_rows()
    assert planned.candidate_fingerprint == path_digest(candidate_path)
    assert _snapshot(tmp_path) == before


def test_completed_receipt_reallocation_blocks_stale_candidate(tmp_path: Path) -> None:
    namespace, candidate_path, _historical_uuid = _completed_reuse_fixture(tmp_path)
    _write_task(
        candidate_path / "task.md",
        task_id=_ALIAS,
        created_at=_COMPLETED_AT,
        title="Not later than receipt",
    )

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert not result.reallocated
    assert result.blockers[0]["code"] == "completed_receipt_stale_candidate"


def test_completed_receipt_reallocation_requires_matching_receipt_owner(
    tmp_path: Path,
) -> None:
    namespace, _candidate_path, _historical_uuid = _completed_reuse_fixture(tmp_path)
    receipt_path = namespace.data_dir / "task-directory-migration-v5-to-v6.json"
    receipt = json.loads(receipt_path.read_text())
    receipt["task_renames"] = []
    receipt_path.write_text(json.dumps(receipt))

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert not result.reallocated
    assert result.blockers[0]["code"] == "completed_receipt_mismatch"


def test_completed_receipt_recovery_blocks_unmerged_git_paths(
    tmp_path: Path, monkeypatch: Any
) -> None:
    namespace, _candidate_path, _historical_uuid = _completed_reuse_fixture(tmp_path)
    results = iter(
        (
            SimpleNamespace(returncode=0, stdout="true\n", stderr=""),
            SimpleNamespace(returncode=0, stdout="conflicted.md\n", stderr=""),
        )
    )
    monkeypatch.setattr(subprocess, "run", lambda *_args, **_kwargs: next(results))

    result = plan_completed_receipt_recovery(
        (namespace,), _PROJECT_UUID, project_root=tmp_path
    )

    assert result.blockers[0]["code"] == "unresolved_git_conflicts"
    assert result.blockers[0]["paths"] == ["conflicted.md"]


def test_reallocation_uuid_timestamp_includes_existing_tombstones(
    tmp_path: Path,
) -> None:
    namespace, _candidate_path, historical_uuid = _completed_reuse_fixture(tmp_path)
    tombstone_timestamp = (historical_uuid.int >> 80) + 1000
    tombstone_uuid = UUID(
        int=(tombstone_timestamp << 80) | (0x7 << 76) | (0b10 << 62) | 1
    )
    tombstone_path = namespace.tombstones_dir / f"{tombstone_uuid}.toml"
    tombstone_path.parent.mkdir(parents=True, exist_ok=True)
    tombstone_path.write_text(
        "schema_version = 2\n"
        'object_type = "task_identity_tombstone"\n'
        f'task_uuid = "{tombstone_uuid}"\n'
        'reason = "test reservation"\n'
        'created_at = "2026-01-03T00:00:00+00:00"\n',
        encoding="utf-8",
    )

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert result.reallocated[0].task_uuid.int >> 80 > tombstone_timestamp


def test_completed_receipt_empty_reappeared_path_is_content_bound_and_read_only(
    tmp_path: Path,
) -> None:
    """Synthetic because the producer of these post-receipt shells is unknown."""
    namespace, candidate_path, historical_uuid = _completed_reuse_fixture(tmp_path)
    (candidate_path / "task.md").unlink()
    for name in ("audit", "handoffs", "links", "questions", "requirements", "reviews"):
        (candidate_path / name).mkdir()
    before_files = _snapshot(tmp_path)
    before_directories = {
        path.relative_to(tmp_path).as_posix()
        for path in (tmp_path, *tmp_path.rglob("*"))
        if path.is_dir()
    }

    first = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)
    second = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert first.blockers == ()
    assert first.reallocated == ()
    assert len(first.empty_paths) == 1
    planned = first.empty_path_plan_rows()[0]
    assert planned["action"] == "exclude_empty_path_from_layout7_target"
    assert planned["legacy_task_id"] == _ALIAS
    assert planned["historical_owner"]["task_uuid"] == str(historical_uuid)
    assert planned["candidate_fingerprint"] == path_digest(candidate_path)
    assert planned == second.empty_path_plan_rows()[0]
    assert first.empty_path_fingerprints == second.empty_path_fingerprints
    assert _snapshot(tmp_path) == before_files
    assert before_directories == {
        path.relative_to(tmp_path).as_posix()
        for path in (tmp_path, *tmp_path.rglob("*"))
        if path.is_dir()
    }


def test_completed_receipt_missing_candidate_record_with_payload_blocks_actionably(
    tmp_path: Path,
) -> None:
    namespace, candidate_path, _historical_uuid = _completed_reuse_fixture(tmp_path)
    (candidate_path / "task.md").unlink()
    payload = candidate_path / "audit" / "event.md"
    payload.parent.mkdir()
    payload.write_text("unattributed historical payload\n", encoding="utf-8")

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    assert not result.empty_paths
    blocker = result.blockers[0]
    assert blocker["code"] == "completed_receipt_candidate_record_missing"
    assert blocker["candidate_entries"] == [
        {"path": "audit", "kind": "directory"},
        {"path": "audit/event.md", "kind": "file"},
    ]
    assert "valid candidate task.md" in blocker["required_evidence"]


def test_completed_receipt_missing_owner_reports_owner_specific_failure(
    tmp_path: Path,
) -> None:
    namespace, candidate_path, historical_uuid = _completed_reuse_fixture(tmp_path)
    owner_task_path = namespace.tasks_dir / str(historical_uuid) / "task.md"
    owner_task_path.unlink()

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    blocker = result.blockers[0]
    assert blocker["code"] == "completed_receipt_owner_invalid"
    assert blocker["path"] == str(candidate_path)
    assert blocker["historical_task_path"] == str(owner_task_path)
    assert blocker["owner_failure"] == "owner_task_record_missing_or_not_file"
    assert "regular, readable historical task.md" in blocker["required_evidence"]


def test_completed_receipt_owner_identity_mismatch_reports_expected_and_actual_fields(
    tmp_path: Path,
) -> None:
    namespace, candidate_path, historical_uuid = _completed_reuse_fixture(tmp_path)
    owner_task_path = namespace.tasks_dir / str(historical_uuid) / "task.md"
    owner_task_path.write_text(
        owner_task_path.read_text(encoding="utf-8").replace(
            f"id: {_ALIAS}", "id: task-0002"
        ),
        encoding="utf-8",
    )

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    blocker = result.blockers[0]
    assert blocker["code"] == "completed_receipt_owner_identity_invalid"
    assert blocker["path"] == str(owner_task_path)
    assert blocker["candidate_path"] == str(candidate_path)
    assert blocker["field_mismatches"]["id"] == {
        "expected": _ALIAS,
        "actual": "task-0002",
    }


def test_completed_receipt_invalid_candidate_record_has_specific_diagnostic(
    tmp_path: Path,
) -> None:
    namespace, candidate_path, _historical_uuid = _completed_reuse_fixture(tmp_path)
    task_path = candidate_path / "task.md"
    task_path.write_text("not a frontmatter task record\n", encoding="utf-8")

    result = plan_completed_receipt_recovery((namespace,), _PROJECT_UUID)

    blocker = result.blockers[0]
    assert blocker["code"] == "completed_receipt_candidate_record_invalid"
    assert blocker["path"] == str(task_path)
    assert blocker["candidate_path"] == str(candidate_path)
    assert "readable candidate task.md" in blocker["required_evidence"]
