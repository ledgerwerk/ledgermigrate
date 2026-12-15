from __future__ import annotations

from pathlib import Path

import pytest

from ledgermigrate.errors import PlanError
from ledgermigrate.tools.taskledger.migrations.layout6_mount_topology import (
    backup_physical_mount_groups,
    compose_physical_mount_stages,
    discover_physical_mount_groups,
    fingerprint_physical_mount_groups,
    managed_replacement_candidates,
)


def test_co_located_mounts_group_once_and_compose_one_publish_tree(
    tmp_path: Path,
) -> None:
    persistent = tmp_path / "data"
    indexes = tmp_path / "indexes"
    persistent.mkdir()
    indexes.mkdir()
    groups, blockers = discover_physical_mount_groups(
        (
            ("data", persistent),
            ("logs", persistent),
            ("runtime", persistent),
            ("indexes", indexes),
        )
    )

    assert blockers == []
    assert len(groups) == 2
    shared = next(group for group in groups if "data" in group.logical_roles)
    assert shared.logical_roles == ("data", "logs", "runtime")

    stage_base = tmp_path / "stage"
    (stage_base / "data" / "tasks").mkdir(parents=True)
    (stage_base / "data" / "tasks" / "task.md").write_text("task", encoding="utf-8")
    (stage_base / "logs" / "events").mkdir(parents=True)
    (stage_base / "logs" / "events" / "day.ndjson").write_text(
        "event", encoding="utf-8"
    )
    (stage_base / "runtime" / "workspace-snapshots").mkdir(parents=True)
    (stage_base / "runtime" / "workspace-snapshots" / "snapshot.json").write_text(
        "snapshot", encoding="utf-8"
    )
    (stage_base / "indexes").mkdir(parents=True)
    stages = compose_physical_mount_stages(groups, stage_base)

    assert len(stages) == 2
    shared_stage = next(
        stage for group, stage in stages if "data" in group.logical_roles
    )
    assert (shared_stage / "tasks" / "task.md").read_text(encoding="utf-8") == "task"
    assert (shared_stage / "events" / "day.ndjson").read_text(
        encoding="utf-8"
    ) == "event"
    assert (shared_stage / "workspace-snapshots" / "snapshot.json").read_text(
        encoding="utf-8"
    ) == "snapshot"


def test_topology_blocks_nested_and_cache_overlaps(tmp_path: Path) -> None:
    data = tmp_path / "data"
    logs = tmp_path / "data" / "logs"
    runtime = tmp_path / "runtime"
    indexes = tmp_path / "indexes"

    _groups, blockers = discover_physical_mount_groups(
        (("data", data), ("logs", logs), ("runtime", runtime), ("indexes", indexes))
    )
    assert blockers[0]["code"] == "unsupported_mount_overlap"

    _groups, blockers = discover_physical_mount_groups(
        (("data", data), ("logs", logs), ("runtime", runtime), ("indexes", data))
    )
    assert blockers[0]["code"] == "invalid_mount_binding"

    nested_indexes = data / "indexes"
    _groups, blockers = discover_physical_mount_groups(
        (
            ("data", data),
            ("logs", tmp_path / "logs"),
            ("runtime", runtime),
            ("indexes", nested_indexes),
        )
    )
    assert blockers[0]["code"] == "invalid_mount_binding"


def test_unique_backup_and_managed_replacement_evidence(tmp_path: Path) -> None:
    root = tmp_path / "data"
    root.mkdir()
    for name in ("plans", "questions", "runs", "changes", "workspace-snapshots"):
        (root / name).mkdir()
    (root / "events").mkdir()
    (root / "events" / "day.ndjson").write_text("old", encoding="utf-8")
    indexes = tmp_path / "indexes"
    indexes.mkdir()
    groups, blockers = discover_physical_mount_groups(
        (("data", root), ("logs", root), ("runtime", root), ("indexes", indexes))
    )
    assert blockers == []

    fingerprint = fingerprint_physical_mount_groups(groups, blockers)
    assert fingerprint == fingerprint_physical_mount_groups(tuple(reversed(groups)), [])
    backup_paths, backups = backup_physical_mount_groups(groups, fingerprint)
    assert backup_paths["data"] == backup_paths["logs"] == backup_paths["runtime"]
    assert len(backups) == 2
    assert Path(backup_paths["data"]).is_dir()

    managed = managed_replacement_candidates(groups)
    event_entry = next(
        item for item in managed if Path(item["managed_path"]).name == "events"
    )
    assert event_entry["replacement_allowed"] is True
    assert event_entry["source_sha256"]

    reserved = {Path(item["managed_path"]).name: item for item in managed}
    for name in ("plans", "questions", "runs", "changes"):
        assert reserved[name]["source_roles"] == ["data"]
    assert reserved["workspace-snapshots"]["source_roles"] == ["runtime"]

    repeated_paths, repeated_backups = backup_physical_mount_groups(groups, fingerprint)
    assert repeated_paths == backup_paths
    assert repeated_backups == backups

    (root / "events" / "day.ndjson").write_text("changed", encoding="utf-8")
    with pytest.raises(PlanError) as conflict:
        backup_physical_mount_groups(groups, fingerprint)
    assert conflict.value.code == "TASKLEDGER_LAYOUT7_BACKUP_CONFLICT"


def test_source_fingerprint_and_backup_bind_file_modes(tmp_path: Path) -> None:
    root = tmp_path / "data"
    root.mkdir()
    payload = root / "task.md"
    payload.write_text("source", encoding="utf-8")
    payload.chmod(0o644)
    logs = tmp_path / "logs"
    logs.mkdir()
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    groups, blockers = discover_physical_mount_groups(
        (("data", root), ("logs", logs), ("runtime", runtime))
    )
    assert blockers == []
    fingerprint = fingerprint_physical_mount_groups(groups, blockers)
    backup_paths, _backups = backup_physical_mount_groups(groups, fingerprint)
    original_digest = fingerprint_physical_mount_groups(groups, [])

    payload.chmod(0o444)

    assert fingerprint_physical_mount_groups(groups, []) != original_digest
    with pytest.raises(PlanError) as changed_mode:
        backup_physical_mount_groups(groups, fingerprint)
    assert changed_mode.value.code == "TASKLEDGER_LAYOUT7_BACKUP_CONFLICT"
    assert Path(backup_paths["data"]).exists()
