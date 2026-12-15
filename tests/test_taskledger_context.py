from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from ledgercore import (
    StorageBinding,
    initialize_config_binding,
    initialize_storage_binding,
    parse_ledger_manifest_v3,
    write_ledger_manifest,
    write_storage_binding,
)

from ledgermigrate.engine import build_plan
from ledgermigrate.tools.taskledger import provider as provider_module
from ledgermigrate.tools.taskledger.context import (
    TaskledgerContext,
    load_taskledger_context,
)
from ledgermigrate.tools.taskledger.migrations.layout6_apply import (
    verify_taskledger_layout7,
)
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider


def _write_canonical_project(project_root: Path) -> None:
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {
                "uuid": "081c7c05-2d10-42b7-9b37-3d814c2f400a",
                "name": "migration-fixture",
            },
            "ledgers": {
                "taskledger": {
                    "mounts": {
                        "data": {"storage": "external", "root": "../external-data"},
                        "logs": {"storage": "external", "root": "../external-logs"},
                        "runtime": {
                            "storage": "external",
                            "root": "../external-runtime",
                        },
                        "indexes": {
                            "storage": "external",
                            "root": "../external-indexes",
                        },
                    }
                }
            },
        }
    )
    write_ledger_manifest(project_root / ".ledger" / "ledger.toml", manifest)


def test_ledgercore_resolved_external_mounts_detect_layouts(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    _write_canonical_project(project)

    context = load_taskledger_context(project)

    assert context is not None
    assert context.project_uuid == "081c7c05-2d10-42b7-9b37-3d814c2f400a"
    assert context.config_path == project / ".ledger" / "taskledger" / "config.toml"
    assert context.mounts["data"] != project / ".ledger" / "taskledger" / "data"
    assert len(set(context.mounts.values())) == 4
    assert not (project / ".ledger" / "ledger.local.toml").exists()

    context.mounts["data"].mkdir(parents=True)
    storage = context.storage_path
    provider = TaskledgerProvider()
    for version, expected_status in ((6, "migration_required"), (7, "current")):
        storage.write_text(
            yaml.safe_dump(
                {
                    "storage_layout_version": version,
                    "record_schema_version": 1,
                }
            ),
            encoding="utf-8",
        )
        detection = provider.detect(project)
        assert detection.status == expected_status
        assert detection.format_id == f"taskledger:layout-{version}"
        assert detection.details["mounts"]["data"] == str(context.mounts["data"])
        assert detection.details["storage_meta"] == str(storage)
        plan = build_plan(provider, project)
        assert plan.source_fingerprint.startswith("sha256:")
        if version == 6:
            assert plan.backup_mode == "provider"
            assert plan.blockers
        else:
            assert plan.backup_mode == "engine"
            assert plan.steps == ()


def test_data_indexes_only_mounts_use_historical_log_and_runtime_fallback(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {
                "uuid": "081c7c05-2d10-42b7-9b37-3d814c2f400a",
                "name": "migration-fixture",
            },
            "ledgers": {
                "taskledger": {
                    "mounts": {
                        "data": {"storage": "external", "root": "../external-data"},
                        "indexes": {"storage": "cache"},
                    }
                }
            },
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)

    context = load_taskledger_context(project)

    assert context is not None
    assert context.mounts["data"] == context.mounts["logs"]
    assert context.mounts["data"] == context.mounts["runtime"]
    assert context.mounts["data"] != context.mounts["indexes"]
    context.mounts["data"].mkdir(parents=True)
    context.storage_path.write_text(
        yaml.safe_dump({"storage_layout_version": 5, "record_schema_version": 1}),
        encoding="utf-8",
    )

    plan = build_plan(TaskledgerProvider(), project)

    assert plan.source_format == "taskledger:layout-5"
    assert not plan.blockers


def test_detection_retains_colocated_mount_roles(
    tmp_path: Path, monkeypatch: Any
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    shared = tmp_path / "shared"
    shared.mkdir()
    storage = shared / "storage.yaml"
    storage.write_text(
        "storage_layout_version: 6\nrecord_schema_version: 1\n",
        encoding="utf-8",
    )
    context = TaskledgerContext(
        project_root=project,
        project_uuid="081c7c05-2d10-42b7-9b37-3d814c2f400a",
        config_path=project / ".ledger" / "taskledger" / "config.toml",
        mounts={name: shared for name in ("data", "logs", "runtime", "indexes")},
        storage_path=storage,
        storage_metadata={"storage_layout_version": 6, "record_schema_version": 1},
        layout_version=6,
    )
    monkeypatch.setattr(
        provider_module, "load_taskledger_context", lambda root: context
    )

    detection = TaskledgerProvider().detect(project)

    assert detection.status == "migration_required"
    assert detection.details["mounts"] == {
        name: str(shared) for name in ("data", "logs", "runtime", "indexes")
    }
    assert detection.source_paths == (str(shared),) * 4


def test_canonical_project_without_taskledger_registration_is_not_taskledger(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {"uuid": "081c7c05-2d10-42b7-9b37-3d814c2f400a"},
            "ledgers": {},
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)

    assert load_taskledger_context(project) is None
    assert TaskledgerProvider().detect(project).status == "not_found"


def test_layout7_verification_reports_nonempty_unbound_mount(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {
                "uuid": "081c7c05-2d10-42b7-9b37-3d814c2f400a",
                "name": "migration-fixture",
            },
            "ledgers": {
                "taskledger": {
                    "mounts": {
                        name: {"storage": "project"}
                        for name in ("data", "logs", "runtime", "indexes")
                    }
                }
            },
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)

    context = load_taskledger_context(project)
    assert context is not None
    context.mounts["data"].mkdir(parents=True)
    context.storage_path.write_text(
        yaml.safe_dump({"storage_layout_version": 7, "record_schema_version": 1}),
        encoding="utf-8",
    )
    context = load_taskledger_context(project)
    assert context is not None
    runtime = context.mounts["runtime"]
    runtime.mkdir(parents=True)
    (runtime / "legacy-runtime.log").write_text("history\n", encoding="utf-8")

    errors = verify_taskledger_layout7(context)

    assert any(
        "unbound non-empty storage directory" in error and str(runtime) in error
        for error in errors
    )
    assert not (runtime / ".ledger-project.toml").exists()


def test_layout7_binding_validation_allows_missing_valid_and_rejects_mismatch(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {
                "uuid": "081c7c05-2d10-42b7-9b37-3d814c2f400a",
                "name": "migration-fixture",
            },
            "ledgers": {
                "taskledger": {
                    "mounts": {
                        name: {"storage": "project"}
                        for name in ("data", "logs", "runtime", "indexes")
                    }
                }
            },
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)
    context = load_taskledger_context(project)
    assert context is not None
    assert context.ledger_layout is not None

    errors = verify_taskledger_layout7(context)
    assert not any("Ledgercore storage binding invalid" in error for error in errors)
    assert not any(
        (mount / ".ledger-project.toml").exists() for mount in context.mounts.values()
    )

    runtime = context.ledger_layout.mounts["runtime"]
    initialize_storage_binding(runtime)
    initialize_config_binding(context.ledger_layout)
    (runtime.path / "runtime.log").write_text("history\n", encoding="utf-8")
    errors = verify_taskledger_layout7(context)
    assert not any("Ledgercore storage binding invalid" in error for error in errors), (
        errors
    )

    write_storage_binding(
        runtime.path,
        StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid="7cc6cf89-8f5b-4d15-b098-45da12b08a42",
            project_name="other-project",
            tool="taskledger",
            mount="runtime",
            storage="project",
        ),
    )
    errors = verify_taskledger_layout7(context)
    assert any("binding mismatch" in error and "runtime" in error for error in errors)
