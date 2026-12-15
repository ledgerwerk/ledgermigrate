from __future__ import annotations

import json
import os
import shutil
import stat
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO
from unittest.mock import patch

import yaml
from ledgercore import (
    load_ledger_project,
    resolve_ledger_layout,
    uuid7,
    validate_ledger_layout_storage,
    write_ledger_manifest,
)
from ledgercore.layout import ResolvedLedgerLayout
from ledgercore.manifest import parse_ledger_manifest_v3
from ledgercore.storage_binding import (
    initialize_config_binding,
    initialize_external_store,
    initialize_storage_binding,
)

from ..engine import apply_plan, build_plan
from ..errors import LedgerMigrateError
from ..io import write_json
from ..models import MigrationPlan
from ..registry import get_provider
from ..tools.taskledger.context import (
    TaskledgerContext,
    fingerprint_mounts,
    load_taskledger_context,
)
from ..tools.taskledger.migrations import layout6_apply
from ..tools.taskledger.migrations.layout6_mount_topology import path_digest
from ..tools.taskledger.provider import TaskledgerProvider
from .models import BenchmarkResult, RecoveryFixture
from .recipes import load_recovery_fixtures
from .runner import (
    _case_environment,
    _make_venv,
    _pip_install_command,
    _run,
    _run_doctor,
)

_PROJECT_UUID = "081c7c05-2d10-42b7-9b37-3d814c2f400a"
_TASKLEDGER_ROLES = ("data", "logs", "runtime", "indexes")


@dataclass(slots=True)
class _FixtureState:
    root: Path
    context: TaskledgerContext
    inputs: dict[str, object] = field(default_factory=dict)
    expected_task_uuid: str | None = None
    historical_task_uuid: str | None = None
    requirement_path: Path | None = None
    active_pointer_path: Path | None = None
    event_path: Path | None = None
    event_ids: tuple[str, ...] = ()
    event_task_uuid: str | None = None


def _workspace(root: Path) -> TaskledgerContext:
    project = root / "workspace"
    project.mkdir(parents=True)
    mount_definitions: dict[str, dict[str, str]] = {}
    for role in _TASKLEDGER_ROLES:
        if role == "runtime":
            mount_definitions[role] = {"storage": "user-data"}
        elif role == "indexes":
            mount_definitions[role] = {"storage": "cache"}
        else:
            mount_definitions[role] = {
                "storage": "external",
                "root": f"../external-{role}",
            }
    manifest = parse_ledger_manifest_v3(
        {
            "schema_version": 3,
            "project": {"uuid": _PROJECT_UUID, "name": "recovery-benchmark"},
            "ledgers": {"taskledger": {"mounts": mount_definitions}},
        }
    )
    write_ledger_manifest(project / ".ledger" / "ledger.toml", manifest)
    config_path = project / ".ledger" / "taskledger" / "config.toml"
    config_path.parent.mkdir(parents=True)
    config_path.write_text(
        "# Project-local Taskledger configuration.\n"
        "# Storage topology belongs to Ledgercore.\n"
        "config_version = 3\n",
        encoding="utf-8",
    )
    context = load_taskledger_context(project)
    if context is None:
        raise RuntimeError("Recovery fixture manifest did not load.")
    ledger_project = load_ledger_project(project)
    layout = resolve_ledger_layout(
        ledger_project.locator,
        ledger_project.manifest,
        "taskledger",
        local_overrides=ledger_project.local_overrides,
    )
    initialize_config_binding(layout)
    for role, mount in layout.mounts.items():
        initialize_storage_binding(mount)
        if role in {"data", "logs"} and mount.root is not None:
            initialize_external_store(mount.root)
    context.storage_path.write_text(
        "storage_layout_version: 6\n"
        "record_schema_version: 1\n"
        "created_with_taskledger: recovery-benchmark\n"
        "created_at: '2026-01-01T00:00:00+00:00'\n",
        encoding="utf-8",
    )
    context = load_taskledger_context(project)
    if context is None or context.layout_version != 6:
        raise RuntimeError(
            "Recovery fixture did not load as a Taskledger layout-6 project."
        )
    return context


def _write_task(
    context: TaskledgerContext,
    task_id: str,
    *,
    task_uuid: str | None = None,
    directory_name: str | None = None,
    title: str = "Recovery benchmark task",
    created_at: str = "2026-01-03T00:00:00+00:00",
) -> Path:
    task_path = context.mounts["data"] / "ledgers" / "main" / "tasks"
    task_path = task_path / (directory_name or task_uuid or task_id) / "task.md"
    task_path.parent.mkdir(parents=True, exist_ok=True)
    identity = (
        f"task_uuid: {task_uuid}\nlegacy_task_id: {task_id}\n"
        if task_uuid is not None
        else ""
    )
    task_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        f"id: {task_id}\n"
        f"title: {title}\n"
        f"slug: {title.lower().replace(' ', '-')}\n"
        "status_stage: draft\n"
        f'created_at: "{created_at}"\n'
        f"{identity}"
        "---\n"
        f"{title} body.\n",
        encoding="utf-8",
    )
    return task_path


def _write_reallocation_fixture(
    root: Path,
    *,
    relationship_uuid: bool = True,
    active_pointer: bool = True,
) -> _FixtureState:
    context = _workspace(root)
    historical_uuid = str(uuid7())
    tasks = context.mounts["data"] / "ledgers" / "main" / "tasks"
    _write_task(
        context,
        "task-0001",
        task_uuid=historical_uuid,
        title="Historical owner",
        created_at="2024-01-01T00:00:00+00:00",
    )
    _write_task(
        context,
        "task-0001",
        title="Later task",
        created_at="2026-01-03T00:00:00+00:00",
    )
    receipt = {
        "schema_version": 1,
        "object_type": "task_directory_migration",
        "from_layout": 5,
        "to_layout": 6,
        "status": "complete",
        "completed_at": "2025-01-02T00:00:00+00:00",
        "task_renames": [
            {
                "old": "tasks/task-0001",
                "new": f"tasks/{historical_uuid}",
                "legacy_task_id": "task-0001",
                "task_uuid": historical_uuid,
            }
        ],
        "tombstone_renames": [],
        "reservation_creates": [],
    }
    receipt_path = tasks.parent / "task-directory-migration-v5-to-v6.json"
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    requirement_path = tasks / "task-0001" / "requirements" / "req-0001.md"
    requirement_path.parent.mkdir(parents=True, exist_ok=True)
    required_uuid = (
        f"required_task_uuid: {historical_uuid}\n" if relationship_uuid else ""
    )
    required_id = "task-0001"
    requirement_path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: requirement\n"
        "id: req-0001\n"
        f"task_id: {required_id}\n"
        f"required_task_id: {required_id}\n"
        "parent_task_id: task-0001\n"
        f"{required_uuid}"
        "---\n"
        "Requirement body.\n",
        encoding="utf-8",
    )

    active_path: Path | None = None
    if active_pointer:
        active_path = (
            context.mounts["runtime"] / "checkouts" / "main" / "active-task.yaml"
        )
        active_path.parent.mkdir(parents=True, exist_ok=True)
        active_path.write_text(
            yaml.safe_dump(
                {
                    "object_type": "active_task",
                    "schema_version": 1,
                    "activated_at": "2025-01-03T00:00:00+00:00",
                    "task_id": "task-0001",
                }
            ),
            encoding="utf-8",
        )
    return _FixtureState(
        root=root,
        context=context,
        historical_task_uuid=historical_uuid,
        requirement_path=requirement_path,
        active_pointer_path=active_path,
    )


def _write_grouped_event_fixture(root: Path) -> _FixtureState:
    context = _workspace(root)
    task_uuids = (
        str(uuid7()),
        str(uuid7()),
    )
    for index, task_uuid in enumerate(task_uuids, 1):
        _write_task(
            context,
            "task-0042",
            directory_name=task_uuid,
            title=f"Event candidate {index}",
        )
    event_path = (
        context.mounts["logs"] / "ledgers" / "main" / "events" / "2026-11-13.ndjson"
    )
    event_path.parent.mkdir(parents=True, exist_ok=True)
    events = [
        {
            "schema_version": 1,
            "object_type": "event",
            "file_version": "v2",
            "event_id": f"evt-grouped-{index}",
            "ts": f"2026-11-13T04:05:0{index}+00:00",
            "event": "task.updated",
            "task_id": "task-0042",
            "actor": {"actor_type": "agent", "actor_name": "recovery-benchmark"},
            "harness": None,
            "data": {},
        }
        for index in (1, 2)
    ]
    event_bytes = b"".join(
        (json.dumps(event, sort_keys=True) + "\n").encode("utf-8") for event in events
    )
    event_path.write_bytes(event_bytes)
    reviewed_path = root / "reviewed-event-map.yaml"
    provider = TaskledgerProvider()
    provider.write_attribution_template(context.project_root, reviewed_path)
    template = yaml.safe_load(reviewed_path.read_text(encoding="utf-8"))
    groups = template.get("event_groups")
    if not isinstance(groups, list) or not groups:
        raise RuntimeError(
            "Grouped event fixture did not produce an attribution group."
        )
    group = groups[0]
    group["task_uuid"] = group["candidate_task_uuids"][0]
    reviewed_path.write_text(
        yaml.safe_dump(template, sort_keys=False), encoding="utf-8"
    )
    return _FixtureState(
        root=root,
        context=context,
        inputs={"attribution_map": str(reviewed_path)},
        event_path=event_path,
        event_ids=("evt-grouped-1", "evt-grouped-2"),
        event_task_uuid=str(group["task_uuid"]),
    )


def _prepare_fixture(root: Path, fixture: RecoveryFixture) -> _FixtureState:
    if fixture.scenario in {
        "receipt_rebind",
        "receipt_clear",
        "ambiguous_relationship",
        "running_run",
        "protected_path",
        "resume_interruption",
        "rollback_then_apply",
        "completed_binding_repair",
    }:
        state = _write_reallocation_fixture(
            root,
            relationship_uuid=fixture.scenario != "ambiguous_relationship",
            active_pointer=fixture.scenario
            in {
                "receipt_rebind",
                "receipt_clear",
                "running_run",
                "protected_path",
                "resume_interruption",
                "rollback_then_apply",
                "completed_binding_repair",
            },
        )
        if fixture.scenario in {"receipt_clear", "running_run", "protected_path"}:
            state.inputs["active_task"] = "clear"
        if fixture.scenario == "ambiguous_relationship":
            return state
        if fixture.scenario == "running_run":
            assert state.context.mounts["data"]
            run_path = (
                state.context.mounts["data"]
                / "ledgers"
                / "main"
                / "tasks"
                / "task-0001"
                / "runs"
                / "run-active-recovery.md"
            )
            run_path.parent.mkdir(parents=True)
            run_path.write_text(
                "---\n"
                "schema_version: 1\n"
                "object_type: run\n"
                "run_id: run-active-recovery\n"
                "task_id: task-0001\n"
                "run_type: implementation\n"
                "status: running\n"
                "started_at: '2026-01-03T00:00:00+00:00'\n"
                "---\n",
                encoding="utf-8",
            )
        elif fixture.scenario == "protected_path":
            run_path = (
                state.context.mounts["data"]
                / "ledgers"
                / "main"
                / "tasks"
                / "task-0001"
                / "runs"
            )
            outside = root / "outside-runs"
            outside.mkdir()
            run_path.parent.mkdir(parents=True, exist_ok=True)
            run_path.symlink_to(outside, target_is_directory=True)
        return state

    if fixture.scenario in {"grouped_events", "stale_event_map"}:
        state = _write_grouped_event_fixture(root)
        if fixture.scenario == "stale_event_map":
            assert state.event_path is not None
            state.event_path.write_bytes(state.event_path.read_bytes() + b"\n")
        return state

    if fixture.scenario == "corrupted_backup":
        context = _workspace(root)
        _write_task(context, "task-0001", task_uuid=str(uuid7()))
        return _FixtureState(root=root, context=context)

    raise ValueError(
        f"Unknown Taskledger recovery fixture scenario: {fixture.scenario!r}."
    )


def _source_files(context: TaskledgerContext) -> dict[Path, bytes]:
    result: dict[Path, bytes] = {}
    for root in sorted(set(context.mounts.values())):
        for path in sorted(root.rglob("*")):
            if path.is_file() and not path.is_symlink():
                result[path] = path.read_bytes()
    return result


def _source_modes(files: dict[Path, bytes]) -> dict[Path, int]:
    return {path: stat.S_IMODE(path.stat().st_mode) for path in files}


def _plan_for_fixture(
    provider: TaskledgerProvider,
    fixture: RecoveryFixture,
    state: _FixtureState,
) -> MigrationPlan:
    if fixture.scenario in {
        "receipt_rebind",
        "resume_interruption",
        "rollback_then_apply",
        "completed_binding_repair",
    }:
        discovery_plan = build_plan(provider, state.context.project_root)
        source = discovery_plan.provider_data["migration_plan"]["source"]
        action = source["completed_receipt_reallocations"][0]
        state.expected_task_uuid = str(action["task_uuid"])
        return build_plan(
            provider,
            state.context.project_root,
            inputs={"active_task": state.expected_task_uuid},
        )
    return build_plan(provider, state.context.project_root, inputs=state.inputs)


def _assert_sources_in_backups(
    context: TaskledgerContext,
    files: dict[Path, bytes],
    result: Any,
) -> None:
    if result.provider_receipt_path is None:
        raise RuntimeError("Applied recovery fixture has no provider receipt.")
    receipt = json.loads(Path(result.provider_receipt_path).read_text(encoding="utf-8"))
    backups = receipt.get("backup_paths")
    if not isinstance(backups, dict):
        raise TypeError("Migration receipt does not list physical mount backups.")
    for source_path, contents in files.items():
        role = next(
            (
                name
                for name, root in context.mounts.items()
                if source_path.is_relative_to(root)
            ),
            None,
        )
        if role is None or role not in backups:
            raise RuntimeError(f"No migration backup is recorded for {source_path}.")
        original = Path(str(backups[role])) / source_path.relative_to(
            context.mounts[role]
        )
        if not original.is_file() or original.read_bytes() != contents:
            raise RuntimeError(
                f"Migration backup did not preserve source bytes: {source_path}."
            )


def _assert_applied_semantics(
    fixture: RecoveryFixture,
    state: _FixtureState,
    plan: Any,
    result: Any,
    source_files: dict[Path, bytes],
) -> None:
    migration = plan.provider_data["migration_plan"]
    source = migration["source"]
    if fixture.scenario in {
        "receipt_rebind",
        "receipt_clear",
        "resume_interruption",
        "rollback_then_apply",
    }:
        actions = source["completed_receipt_reallocations"]
        if len(actions) != 1:
            raise RuntimeError("Expected one completed-receipt task identity recovery.")
        action = actions[0]
        target_uuid = str(action["task_uuid"])
        historical_uuid = str(action["historical_owner"]["task_uuid"])
        task_path = state.context.mounts["data"] / "tasks" / target_uuid / "task.md"
        task_contents = (
            task_path.read_text(encoding="utf-8") if task_path.is_file() else ""
        )
        if f"task_uuid: {target_uuid}" not in task_contents:
            raise RuntimeError(
                "Migrated task identity does not match the reviewed UUID."
            )
        requirement_path = (
            state.context.mounts["data"]
            / "tasks"
            / target_uuid
            / "requirements"
            / "req-0001.md"
        )
        requirement = requirement_path.read_text(encoding="utf-8")
        if (
            f"parent_task_uuid: {target_uuid}" not in requirement
            or f"required_task_uuid: {historical_uuid}" not in requirement
        ):
            raise RuntimeError(
                "Migrated relationship UUIDs do not match reviewed ownership."
            )
        active_path = state.context.mounts["runtime"] / "active-task.yaml"
        if fixture.scenario == "receipt_clear":
            if active_path.exists():
                raise RuntimeError(
                    "Reviewed clear decision left an active-task pointer."
                )
        else:
            active = yaml.safe_load(active_path.read_text(encoding="utf-8"))
            if active.get("task_uuid") != target_uuid:
                raise RuntimeError(
                    "Migrated active-task pointer does not match the reviewed UUID."
                )
    elif fixture.scenario == "grouped_events":
        receipt = json.loads(
            Path(result.provider_receipt_path).read_text(encoding="utf-8")
        )
        attribution = receipt["reviewed_attribution"]
        groups = attribution["event_groups"]
        if len(groups) != 1 or groups[0]["event_ids"] != list(state.event_ids):
            raise RuntimeError(
                "Receipt does not preserve exact grouped event coverage."
            )
        rows = [
            row
            for row in receipt["event_resolutions"]
            if row["event_id"] in state.event_ids
        ]
        if len(rows) != len(state.event_ids):
            raise RuntimeError("Migration receipt does not expand all reviewed events.")
        if any(
            row.get("event_map_schema_version") != 2
            or row.get("task_uuid") != state.event_task_uuid
            or row.get("reviewed_group_id") != groups[0]["group_id"]
            for row in rows
        ):
            raise RuntimeError(
                "Event attribution history lost schema-2 group provenance."
            )
    _assert_sources_in_backups(state.context, source_files, result)


def _assert_blocked(
    fixture: RecoveryFixture,
    provider: TaskledgerProvider,
    state: _FixtureState,
) -> None:
    before = fingerprint_mounts(state.context.mounts)
    try:
        plan = _plan_for_fixture(provider, fixture, state)
    except LedgerMigrateError as exc:
        if fixture.blocker != exc.code:
            raise RuntimeError(
                f"Expected blocker {fixture.blocker!r}, received {exc.code!r}."
            ) from exc
    else:
        blockers = plan.provider_data["migration_plan"]["blockers"]
        codes = {str(item.get("code")) for item in blockers}
        if fixture.blocker not in codes:
            raise RuntimeError(
                f"Expected blocker {fixture.blocker!r}; observed {sorted(codes)}."
            )
    if fingerprint_mounts(state.context.mounts) != before:
        raise RuntimeError(
            "Blocked recovery fixture mutated source mounts during planning."
        )


def _resume_interrupted(
    provider: TaskledgerProvider, plan: Any, context: TaskledgerContext
) -> Any:
    original_publish = layout6_apply._publish_stage
    runtime_root = context.mounts["runtime"].resolve()
    interrupted = False

    def publish_runtime_then_interrupt(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal interrupted
        original_publish(stage, root, managed)
        if root.resolve() == runtime_root and not interrupted:
            interrupted = True
            raise KeyboardInterrupt("injected interruption after runtime publication")

    with patch.object(layout6_apply, "_publish_stage", publish_runtime_then_interrupt):
        try:
            apply_plan(provider, plan)
        except KeyboardInterrupt as exc:
            if "runtime publication" not in str(exc):
                raise
        else:
            raise RuntimeError("Runtime publication interruption was not injected.")

    original_atomic_write = layout6_apply.__dict__["atomic_write_text"]
    metadata_interrupted = False

    def write_metadata_then_interrupt(path: Path, content: str) -> None:
        nonlocal metadata_interrupted
        original_atomic_write(path, content)
        if path == context.storage_path and not metadata_interrupted:
            metadata_interrupted = True
            raise KeyboardInterrupt("injected interruption after metadata write")

    with patch.dict(
        layout6_apply.__dict__,
        {"atomic_write_text": write_metadata_then_interrupt},
    ):
        try:
            apply_plan(provider, plan)
        except KeyboardInterrupt as exc:
            if "metadata write" not in str(exc):
                raise
        else:
            raise RuntimeError("Storage metadata interruption was not injected.")
    return apply_plan(provider, plan)


def _rollback_then_apply(
    provider: TaskledgerProvider,
    plan: Any,
    state: _FixtureState,
    source_files: dict[Path, bytes],
    source_modes: dict[Path, int],
    source_fingerprint: str,
) -> Any:
    original_atomic_write = layout6_apply.__dict__["atomic_write_text"]
    failed = False

    def write_metadata_then_fail(path: Path, content: str) -> None:
        nonlocal failed
        original_atomic_write(path, content)
        if path == state.context.storage_path and not failed:
            failed = True
            raise OSError("injected failure after storage metadata write")

    try:
        with patch.dict(
            layout6_apply.__dict__, {"atomic_write_text": write_metadata_then_fail}
        ):
            apply_plan(provider, plan)
    except OSError as exc:
        if "injected failure" not in str(exc):
            raise
    else:
        raise RuntimeError("Storage metadata failure was not injected.")

    for path, contents in source_files.items():
        mode = stat.S_IMODE(path.stat().st_mode)
        if path.read_bytes() != contents or mode != source_modes[path]:
            raise RuntimeError(f"Automatic rollback did not restore {path} exactly.")
    if fingerprint_mounts(state.context.mounts) != source_fingerprint:
        raise RuntimeError(
            "Automatic rollback did not restore the original mount state."
        )
    return apply_plan(provider, plan)


def _run_successful_fixture(
    fixture: RecoveryFixture,
    state: _FixtureState,
    provider: TaskledgerProvider,
    *,
    validator_python: Path,
    case_env: dict[str, str],
    log: TextIO,
) -> None:
    source_files = _source_files(state.context)
    source_modes = _source_modes(source_files)
    source_fingerprint = fingerprint_mounts(state.context.mounts)
    plan = _plan_for_fixture(provider, fixture, state)
    blockers = plan.provider_data["migration_plan"]["blockers"]
    if blockers:
        raise RuntimeError(f"Successful recovery fixture has blockers: {blockers!r}.")
    if fixture.scenario == "completed_binding_repair":
        _run_completed_binding_repair(
            state,
            provider,
            plan,
            source_files,
            validator_python=validator_python,
            case_env=case_env,
            log=log,
        )
        return

    if fixture.scenario == "resume_interruption":
        result = _resume_interrupted(provider, plan, state.context)
    elif fixture.scenario == "rollback_then_apply":
        result = _rollback_then_apply(
            provider, plan, state, source_files, source_modes, source_fingerprint
        )
    else:
        result = apply_plan(provider, plan)

    if result.status != "applied":
        raise RuntimeError(f"Expected a fresh apply, received {result.status!r}.")
    _assert_applied_semantics(fixture, state, plan, result, source_files)
    env = case_env.copy()
    env["PATH"] = f"{validator_python.parent}{os.pathsep}{env.get('PATH', '')}"
    _run_doctor(provider, cwd=state.context.project_root, env=env, log=log)


def _run_ledgermigrate_cli(
    action: str,
    arguments: tuple[str, ...],
    *,
    project_root: Path,
    env: dict[str, str],
    log: TextIO,
) -> dict[str, Any]:
    completed = _run(
        (sys.executable, "-m", "ledgermigrate", action, *arguments),
        cwd=project_root,
        env=env,
        log=log,
    )
    result = json.loads(completed.stdout)
    if not isinstance(result, dict):
        raise TypeError(f"ledgermigrate {action} returned a non-object result.")
    return result


def _binding_repair_from_apply_result(
    result: dict[str, Any], plan_id: str
) -> tuple[dict[str, Any], dict[str, Any], Path]:
    if result.get("status") != "applied":
        raise RuntimeError(
            "Same-plan CLI apply did not recover the completed migration."
        )
    if result.get("plan_id") != plan_id:
        raise RuntimeError("Completed-receipt repair applied a different plan ID.")
    details = result.get("details")
    if not isinstance(details, dict):
        raise TypeError("Same-plan CLI apply omitted migration details.")
    repair = details.get("binding_repair")
    if not isinstance(repair, dict):
        raise TypeError("Same-plan CLI apply omitted binding-repair evidence.")
    repaired_mounts = repair.get("repaired_mounts")
    if not isinstance(repaired_mounts, list) or set(repaired_mounts) != {
        "logs",
        "runtime",
    }:
        raise RuntimeError(
            "Same-plan CLI apply did not repair the missing mounts only."
        )
    if details.get("recovered") is not True:
        raise RuntimeError("Binding repair was not reported as completed recovery.")
    repair_path = repair.get("repair_journal_path")
    if not isinstance(repair_path, str):
        raise TypeError("Binding repair did not record its recovery journal.")
    return repair, details, Path(repair_path)


def _assert_idempotent_repair(
    result: dict[str, Any],
    context: TaskledgerContext,
    repair_path: Path,
    repair_journal_bytes: bytes,
    mount_files: dict[Path, bytes],
) -> None:
    if result.get("status") != "already_applied":
        raise RuntimeError("Repeated same-plan apply was not an already-applied no-op.")
    details = result.get("details")
    repair = details.get("binding_repair") if isinstance(details, dict) else None
    if not isinstance(repair, dict) or repair.get("repair_performed") is not False:
        raise RuntimeError("Repeated same-plan apply attempted another binding repair.")
    if _source_files(context) != mount_files:
        raise RuntimeError("Repeated same-plan apply changed mount files.")
    if repair_path.read_bytes() != repair_journal_bytes:
        raise RuntimeError("Repeated same-plan apply rewrote the repair journal.")


def _verify_recovered_bindings(
    context: TaskledgerContext,
    layout: ResolvedLedgerLayout,
    env: dict[str, str],
    log: TextIO,
) -> None:
    root = context.project_root
    verification = _run_ledgermigrate_cli(
        "verify",
        ("--tool", "taskledger", "--project", str(root), "--json"),
        project_root=root,
        env=env,
        log=log,
    )
    if verification.get("status") != "current":
        raise RuntimeError("ledgermigrate verify did not report current layout 7.")
    storage_validation = _run(
        ("taskledger", "--json", "storage", "validate", "--strict"),
        cwd=root,
        env=env,
        log=log,
    )
    result = json.loads(storage_validation.stdout)
    report = result.get("result") if isinstance(result, dict) else None
    if not isinstance(report, dict) or report.get("valid") is not True:
        raise RuntimeError("taskledger storage validate did not report valid storage.")
    if not validate_ledger_layout_storage(layout).valid:
        raise RuntimeError("Ledgercore reports an invalid mount binding after repair.")


def _run_completed_binding_repair(
    state: _FixtureState,
    provider: TaskledgerProvider,
    plan: MigrationPlan,
    source_files: dict[Path, bytes],
    *,
    validator_python: Path,
    case_env: dict[str, str],
    log: TextIO,
) -> None:
    initial = apply_plan(provider, plan)
    if initial.status != "applied":
        raise RuntimeError(f"Expected initial migration, received {initial.status!r}.")
    if initial.provider_receipt_path is None or initial.receipt_path is None:
        raise RuntimeError("Initial migration did not produce both receipts.")
    layout = state.context.ledger_layout
    if layout is None or not validate_ledger_layout_storage(layout).valid:
        raise RuntimeError("Initial migration did not publish valid mount bindings.")

    provider_receipt = Path(initial.provider_receipt_path)
    top_level_receipt = Path(initial.receipt_path)
    journal_path = layout6_apply._layout7_journal_path(state.context, plan)
    historical_evidence = {
        provider_receipt: provider_receipt.read_bytes(),
        top_level_receipt: top_level_receipt.read_bytes(),
        journal_path: journal_path.read_bytes(),
    }
    before_repair = {
        path: contents
        for path, contents in _source_files(state.context).items()
        if path.name != ".ledger-project.toml"
    }
    for name in ("logs", "runtime"):
        (layout.mounts[name].path / ".ledger-project.toml").unlink()

    plan_path = state.root / "reviewed-layout7-plan.json"
    write_json(plan_path, plan.to_dict())
    env = case_env.copy()
    env["PATH"] = f"{validator_python.parent}{os.pathsep}{env.get('PATH', '')}"
    apply_result = _run_ledgermigrate_cli(
        "apply",
        ("--plan", str(plan_path), "--json"),
        project_root=state.context.project_root,
        env=env,
        log=log,
    )
    _, _, repair_path = _binding_repair_from_apply_result(apply_result, plan.plan_id)
    repair_journal_bytes = repair_path.read_bytes()
    mount_files_before_repeat = _source_files(state.context)
    repeated_result = _run_ledgermigrate_cli(
        "apply",
        ("--plan", str(plan_path), "--json"),
        project_root=state.context.project_root,
        env=env,
        log=log,
    )
    _assert_idempotent_repair(
        repeated_result,
        state.context,
        repair_path,
        repair_journal_bytes,
        mount_files_before_repeat,
    )

    _verify_recovered_bindings(state.context, layout, env, log)
    task_files = list((layout.mounts["data"].path / "tasks").rglob("task.md"))
    task_texts = [path.read_text(encoding="utf-8") for path in task_files]
    if (
        len(task_texts) != 2
        or not any("Historical owner body." in contents for contents in task_texts)
        or not any("Later task body." in contents for contents in task_texts)
    ):
        raise RuntimeError("Binding repair changed or lost migrated task content.")
    after_repair = {
        path: contents
        for path, contents in _source_files(state.context).items()
        if path.name != ".ledger-project.toml"
    }
    if after_repair != before_repair:
        raise RuntimeError("Binding repair changed non-binding mount contents.")
    if any(
        path.read_bytes() != contents for path, contents in historical_evidence.items()
    ):
        raise RuntimeError(
            "Binding repair rewrote historical receipt or journal evidence."
        )
    _assert_sources_in_backups(state.context, source_files, initial)
    _run_doctor(provider, cwd=state.context.project_root, env=env, log=log)


def _run_corrupted_backup_fixture(
    fixture: RecoveryFixture,
    state: _FixtureState,
    provider: TaskledgerProvider,
) -> None:
    plan = _plan_for_fixture(provider, fixture, state)
    original_publish = layout6_apply._publish_stage
    corrupted = False
    corrupted_backup: Path | None = None

    def publish_then_corrupt_backup(
        stage: Path, root: Path, managed: dict[Path, str]
    ) -> None:
        nonlocal corrupted, corrupted_backup
        original_publish(stage, root, managed)
        if not corrupted:
            corrupted = True
            backup = root.with_name(
                f"{root.name}.layout6-backup-"
                f"{plan.source_fingerprint.removeprefix('sha256:')[:12]}"
            )
            corrupted_backup = backup
            (backup / "tampered-after-backup").write_text("changed", encoding="utf-8")
            raise OSError("injected failure with corrupted backup")

    try:
        with patch.object(layout6_apply, "_publish_stage", publish_then_corrupt_backup):
            apply_plan(provider, plan)
    except LedgerMigrateError as exc:
        if exc.code != fixture.blocker:
            raise RuntimeError(
                f"Unexpected corrupted-backup error: {exc.code}."
            ) from exc
    else:
        raise RuntimeError("Corrupted backup did not block automatic rollback.")
    if (
        corrupted_backup is None
        or not (corrupted_backup / "tampered-after-backup").is_file()
    ):
        raise RuntimeError("The recovery fixture did not corrupt its migration backup.")

    live_digests = {
        str(root): path_digest(root) for root in set(state.context.mounts.values())
    }
    try:
        apply_plan(provider, plan)
    except LedgerMigrateError as exc:
        if exc.code != fixture.blocker:
            raise RuntimeError(f"Unexpected recovery retry error: {exc.code}.") from exc
    else:
        raise RuntimeError("Corrupted backup did not block recovery retry.")
    if {
        str(root): path_digest(root) for root in set(state.context.mounts.values())
    } != live_digests:
        raise RuntimeError("Blocked retry mutated live mounts after backup corruption.")


def _install_validator(
    suite_root: Path,
    validator_repo: Path,
    wheelhouse: Path,
    log: TextIO,
) -> Path:
    if not validator_repo.is_dir():
        raise ValueError(f"Validator repository is not a directory: {validator_repo}")
    if not wheelhouse.is_dir():
        raise ValueError(f"Benchmark wheelhouse is not a directory: {wheelhouse}")
    python = _make_venv(suite_root / "validator-venv")
    environment_root = suite_root / "validator-environment"
    if environment_root.exists():
        shutil.rmtree(environment_root)
    env = _case_environment(suite_root / "validator-environment")
    env["PATH"] = f"{python.parent}{os.pathsep}{env.get('PATH', '')}"
    _run(
        _pip_install_command(python, validator_repo, wheelhouse),
        cwd=validator_repo,
        env=env,
        log=log,
    )
    return python


def run_recovery_suite(
    *,
    tool: str,
    validator_repo: Path,
    work_root: Path,
    wheelhouse: Path,
    keep: bool,
) -> tuple[BenchmarkResult, ...]:
    fixtures = load_recovery_fixtures(tool)
    suite_root = work_root / tool / "recovery"
    suite_root.mkdir(parents=True, exist_ok=True)
    install_log_path = suite_root / "validator-install.log"
    with install_log_path.open("w", encoding="utf-8") as install_log:
        validator_python = _install_validator(
            suite_root,
            validator_repo.resolve(),
            wheelhouse.resolve(),
            install_log,
        )

    provider = get_provider(tool)
    if not isinstance(provider, TaskledgerProvider):
        raise TypeError(
            "Taskledger recovery fixtures require the built-in Taskledger provider."
        )
    results: list[BenchmarkResult] = []
    for fixture in fixtures:
        case_root = suite_root / fixture.name
        if case_root.exists():
            shutil.rmtree(case_root)
        case_root.mkdir(parents=True)
        log_path = suite_root / f"{fixture.name}.log"
        workspace = case_root / "workspace"
        message = ""
        status = "passed"
        case_env = _case_environment(case_root)
        try:
            with patch.dict(os.environ, case_env):
                state = _prepare_fixture(workspace.parent, fixture)
                with log_path.open("w", encoding="utf-8") as log:
                    log.write(
                        f"fixture: {fixture.name}\n"
                        f"scenario: {fixture.scenario}\n"
                        f"synthetic_reason: {fixture.synthetic_reason}\n"
                        f"assertions: {', '.join(fixture.assertions)}\n"
                    )
                    if fixture.scenario == "corrupted_backup":
                        _run_corrupted_backup_fixture(fixture, state, provider)
                    elif fixture.expected == "block":
                        _assert_blocked(fixture, provider, state)
                    else:
                        _run_successful_fixture(
                            fixture,
                            state,
                            provider,
                            validator_python=validator_python,
                            case_env=case_env,
                            log=log,
                        )
                message = "recovery fixture passed"
        except (
            AssertionError,
            KeyError,
            LedgerMigrateError,
            OSError,
            RuntimeError,
            TypeError,
            ValueError,
        ) as exc:
            status = "failed"
            message = str(exc)
        results.append(
            BenchmarkResult(
                tool=tool,
                tag=fixture.name,
                status=status,
                workspace=str(workspace),
                message=message,
                log_path=str(log_path),
            )
        )
        if status == "passed" and not keep and case_root.exists():
            shutil.rmtree(case_root)
    return tuple(results)
