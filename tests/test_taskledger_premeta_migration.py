from __future__ import annotations

import json
import shutil
from pathlib import Path

import platformdirs
import pytest
import yaml
from ledgercore import read_ledger_manifest
from ledgercore.frontmatter import read_front_matter_document
from ledgercore.storage_binding import read_storage_binding

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError
from ledgermigrate.tools.taskledger import provider as provider_module
from ledgermigrate.tools.taskledger.migrations import (
    layout5_uuid_migration,
    premeta_migration,
)
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"


def _legacy_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Path]:
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.setattr(
        platformdirs, "user_data_path", lambda *_args, **_kwargs: tmp_path / "user-data"
    )
    monkeypatch.setattr(
        platformdirs,
        "user_cache_path",
        lambda *_args, **_kwargs: tmp_path / "user-cache",
    )
    config = project / ".taskledger.toml"
    config.write_text(
        f'project_uuid = "{_PROJECT_UUID}"\n'
        'taskledger_dir = ".taskledger"\n'
        '\n[ledger]\nref = "main"\n',
        encoding="utf-8",
    )
    source = project / ".taskledger"
    source.mkdir()
    (source / "storage.yaml").write_text(
        yaml.safe_dump(
            {
                "storage_layout_version": 3,
                "record_schema_version": 1,
                "created_with_taskledger": "historical",
                "created_at": "2020-01-01T00:00:00+00:00",
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    task_path = source / "tasks" / "task-0001" / "task.md"
    task_path.parent.mkdir(parents=True)
    task_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        "id: task-0001\n"
        "title: Legacy task\n"
        "slug: legacy-task\n"
        "status_stage: draft\n"
        "created_at: '2020-01-01T00:00:00+00:00'\n"
        "---\n"
        "Legacy task body.\n",
        encoding="utf-8",
    )
    return project, task_path


def test_premeta_plan_is_deterministic_and_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, task_path = _legacy_project(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    task_bytes = task_path.read_bytes()
    storage_bytes = (project / ".taskledger" / "storage.yaml").read_bytes()

    first = build_plan(provider, project)
    second = build_plan(provider, project)

    assert first.plan_id == second.plan_id
    assert first.source_format == "taskledger:pre-storage-meta"
    assert first.target_format == "taskledger:layout-7"
    assert [step.status for step in first.steps] == ["implemented"] * 4
    assert first.blockers == ()
    assert first.provider_data["premeta"]["project_uuid"] == _PROJECT_UUID
    runtime = Path(first.provider_data["premeta"]["target_mounts"]["runtime"])
    assert runtime.is_relative_to(tmp_path)
    assert task_path.read_bytes() == task_bytes
    assert (project / ".taskledger" / "storage.yaml").read_bytes() == storage_bytes
    assert not (project / ".ledger" / "ledger.toml").exists()


def test_premeta_migration_reaches_layout7_and_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, task_path = _legacy_project(tmp_path, monkeypatch)
    task_bytes = task_path.read_bytes()
    provider = TaskledgerProvider()
    plan = build_plan(provider, project)

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert provider.verify_local(project).status == "current"
    manifest = read_ledger_manifest(project / ".ledger" / "ledger.toml")
    assert manifest.project_uuid == _PROJECT_UUID
    context = provider_module._context_for_plan(project)
    assert context.layout_version == 7
    task_files = list((context.mounts["data"] / "tasks").glob("*/*.md"))
    assert len(task_files) == 1
    task_metadata, task_body = read_front_matter_document(task_files[0])
    assert task_metadata["title"] == "Legacy task"
    assert task_body == "Legacy task body.\n"
    assert task_files[0].read_bytes() != task_bytes
    assert read_storage_binding(context.mounts["data"]).project_uuid == _PROJECT_UUID
    assert read_storage_binding(context.mounts["logs"]).mount == "logs"
    config_binding = read_storage_binding(project / ".ledger" / "taskledger")
    assert config_binding.project_uuid == _PROJECT_UUID
    assert config_binding.tool == "taskledger"
    assert config_binding.mount == "config"
    assert config_binding.storage == "project"
    assert (project / ".ledger" / "taskledger" / "config.toml").is_file()
    backup = Path(result.backup_path or "")
    assert (backup / "manifest.json").is_file()
    backup_manifest = json.loads((backup / "manifest.json").read_text(encoding="utf-8"))
    assert any(
        entry["source"] == str(project / ".taskledger")
        and (backup / entry["backup"] / "tasks" / "task-0001" / "task.md").read_bytes()
        == task_bytes
        for entry in backup_manifest["sources"]
    )
    repeated = apply_plan(provider, plan)
    assert repeated.status == "already_applied"


def test_premeta_recovers_after_partial_mount_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, project)
    original_publish = premeta_migration._publish_staged_mount
    interrupted = False

    def publish_data_then_fail(
        stage: Path,
        target: Path,
        expected_fingerprint: str,
        project_uuid: str,
        mount: str,
    ) -> None:
        nonlocal interrupted
        original_publish(stage, target, expected_fingerprint, project_uuid, mount)
        if mount == "data" and not interrupted:
            interrupted = True
            raise OSError("injected interruption after publishing data")

    monkeypatch.setattr(
        premeta_migration, "_publish_staged_mount", publish_data_then_fail
    )
    with pytest.raises((ApplyError, OSError)):
        apply_plan(provider, plan)

    monkeypatch.setattr(premeta_migration, "_publish_staged_mount", original_publish)
    resumed = apply_plan(provider, plan)

    assert interrupted
    assert resumed.status == "already_applied"
    assert provider.verify_local(project).status == "current"


def test_premeta_recovers_an_interrupted_nested_layout5_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, project)
    original_apply = layout5_uuid_migration._apply_plan_operations

    def fail_operations(*_args: object, **_kwargs: object) -> None:
        raise OSError("injected nested layout-5 interruption")

    monkeypatch.setattr(
        layout5_uuid_migration, "_apply_plan_operations", fail_operations
    )
    with pytest.raises(ApplyError):
        apply_plan(provider, plan)
    journal_path = next(
        (project / ".ledgermigrate" / "journals").glob("taskledger-premeta-*.json")
    )
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert journal["status"] == "nested"

    monkeypatch.setattr(
        layout5_uuid_migration, "_apply_plan_operations", original_apply
    )
    resumed = apply_plan(provider, plan)

    assert resumed.status == "already_applied"
    assert provider.verify_local(project).status == "current"


def test_premeta_blocks_an_unbound_canonical_config_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    config_dir = project / ".ledger" / "taskledger"
    config_dir.mkdir(parents=True)
    (config_dir / "config.toml").write_text(
        premeta_migration._CANONICAL_CONFIG, encoding="utf-8"
    )

    plan = build_plan(TaskledgerProvider(), project)

    assert any(blocker["code"] == "target_config_unbound" for blocker in plan.blockers)


def test_premeta_blocks_ambiguous_source_and_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    duplicate = tmp_path / "duplicate-data"
    duplicate.mkdir()
    original = project / ".taskledger"
    for path in original.iterdir():
        if path.is_dir():
            shutil.copytree(path, duplicate / path.name)
        else:
            (duplicate / path.name).write_bytes(path.read_bytes())
    config = project / "taskledger.toml"
    config.write_text(
        f'project_uuid = "{_PROJECT_UUID}"\n'
        f'taskledger_dir = "{duplicate.as_posix()}"\n',
        encoding="utf-8",
    )

    plan = build_plan(TaskledgerProvider(), project)

    assert any(
        blocker["code"] == "legacy_source_ambiguous" for blocker in plan.blockers
    )


def test_premeta_rejects_conflicting_project_uuids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    config = project / "taskledger.toml"
    config.write_text(
        'project_uuid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"\n'
        'taskledger_dir = ".taskledger"\n',
        encoding="utf-8",
    )

    plan = build_plan(TaskledgerProvider(), project)

    assert any(blocker["code"] == "project_uuid_ambiguous" for blocker in plan.blockers)


def test_premeta_requires_reviewed_uuid_when_legacy_identity_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, _ = _legacy_project(tmp_path, monkeypatch)
    (project / ".taskledger.toml").write_text(
        'taskledger_dir = ".taskledger"\n', encoding="utf-8"
    )
    provider = TaskledgerProvider()

    blocked = build_plan(provider, project)
    reviewed = build_plan(provider, project, {"project_uuid": _PROJECT_UUID})

    assert any(
        blocker["code"] == "project_uuid_required" for blocker in blocked.blockers
    )
    assert reviewed.blockers == ()
    assert reviewed.provider_data["premeta"]["identity_transition"] == "explicit"


def test_premeta_rejects_stale_legacy_source_before_backing_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, task_path = _legacy_project(tmp_path, monkeypatch)
    provider = TaskledgerProvider()
    plan = build_plan(provider, project)
    task_path.write_text(
        task_path.read_text(encoding="utf-8") + "Changed.\n", encoding="utf-8"
    )

    with pytest.raises(ApplyError) as error:
        apply_plan(provider, plan)

    assert error.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not list((project / ".ledgermigrate" / "backups").glob("**/manifest.json"))
