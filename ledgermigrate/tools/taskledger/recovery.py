"""Reviewed recovery plans for completed layout-7 migrations."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import stat
from pathlib import Path
from typing import Any
from uuid import uuid4

import tomllib
from ledgercore.atomic import atomic_write_text
from ledgercore.storage_binding import (
    initialize_storage_binding,
    validate_storage_binding,
)

from ...errors import ApplyError, PlanError
from ...models import MigrationPlan
from .context import TaskledgerContext
from .migrations.layout6_apply import (
    _completed_layout7_repair_state,
    _current_layout7_binding_evidence,
    _json_text,
    matching_layout7_receipt,
    verify_taskledger_layout7,
)
from .migrations.layout6_mount_topology import path_digest

_EMPTY_TREE_DIGEST = hashlib.sha256(b"[]").hexdigest()
_RECOVERY_ROOT = ".ledgermigrate/recovery"


def _canonical_digest(payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _plan_id(plan: dict[str, Any]) -> str:
    unsigned = {key: value for key, value in plan.items() if key != "plan_id"}
    return _canonical_digest(unsigned)


def _validate_original_plan(plan: MigrationPlan) -> None:
    from ...engine import _stored_plan_id

    if (
        plan.tool != "taskledger"
        or plan.source_format != "taskledger:layout-6"
        or plan.target_format != "taskledger:layout-7"
        or _stored_plan_id(plan) != plan.plan_id
    ):
        raise PlanError(
            "Recovery requires the exact reviewed Taskledger layout migration plan.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
        )


def _top_level_receipt_path(
    context: TaskledgerContext,
    migration_plan: MigrationPlan,
    provider_receipt: Path,
) -> Path:
    receipt_dir = context.project_root / ".ledgermigrate" / "receipts"
    if receipt_dir.is_symlink() or not receipt_dir.is_dir():
        raise PlanError(
            "The top-level Ledgermigrate receipt directory is missing or unsafe.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    matches: list[Path] = []
    for path in sorted(receipt_dir.glob("*.toml")):
        if path.is_symlink() or not path.is_file():
            raise PlanError(
                f"A top-level migration receipt is unsafe: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            )
        try:
            receipt = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
            raise PlanError(
                f"A top-level migration receipt is unreadable: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            ) from exc
        if (
            receipt.get("tool") != migration_plan.tool
            or receipt.get("plan_id") != migration_plan.plan_id
        ):
            continue
        if (
            receipt.get("status") != "applied"
            or receipt.get("source_fingerprint") != migration_plan.source_fingerprint
            or receipt.get("provider_receipt_path") != str(provider_receipt)
        ):
            raise PlanError(
                f"Top-level receipt conflicts with the completed migration: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            )
        matches.append(path)
    if len(matches) != 1:
        raise PlanError(
            "Recovery requires exactly one matching top-level Ledgermigrate receipt.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            details={"matches": [str(path) for path in matches]},
        )
    return matches[0]


def _immutable_evidence(
    context: TaskledgerContext,
    migration_plan: MigrationPlan,
    provider_receipt: Path,
    migration_journal: Path,
) -> list[dict[str, str]]:
    top_level_receipt = _top_level_receipt_path(
        context, migration_plan, provider_receipt
    )
    paths = (
        ("top_level_receipt", top_level_receipt),
        ("provider_receipt", provider_receipt),
        ("migration_journal", migration_journal),
    )
    evidence: list[dict[str, str]] = []
    for kind, path in paths:
        if path.is_symlink() or not path.is_file():
            raise PlanError(
                f"Migration evidence is missing or unsafe: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            )
        evidence.append(
            {
                "kind": kind,
                "path": str(path),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    return evidence


def _backup_evidence(state: dict[str, Any]) -> list[dict[str, Any]]:
    journal = state["journal"]
    digests = journal["backup_digests"]
    evidence: list[dict[str, Any]] = []
    for item in state["physical_backups"]:
        backup = Path(str(item["backup"]))
        root = str(item["root"])
        expected = digests[root]
        if backup.is_symlink():
            status = "unsafe"
            actual = None
        elif not backup.exists() and expected == _EMPTY_TREE_DIGEST:
            status = "missing_empty"
            actual = _EMPTY_TREE_DIGEST
        else:
            actual = path_digest(backup)
            status = "verified" if actual == expected else "drifted"
        evidence.append(
            {
                "root": root,
                "backup": str(backup),
                "expected_digest": expected,
                "actual_digest": actual,
                "status": status,
            }
        )
    return evidence


def _task_index_mtime_patch(
    context: TaskledgerContext,
) -> tuple[dict[str, Any] | None, set[str], list[str]]:
    index_path = context.mounts["indexes"] / "tasks.json"
    try:
        original = index_path.read_bytes()
        index = json.loads(original.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, set(), [f"Task index is unreadable: {index_path}: {exc}"]
    if not isinstance(index, dict) or not isinstance(index.get("entries"), list):
        return None, set(), [f"Task index has an invalid shape: {index_path}"]

    data_root = context.mounts["data"].resolve()
    tasks_root = (data_root / "tasks").resolve()
    seen: set[str] = set()
    changes: list[dict[str, Any]] = []
    stale_errors: set[str] = set()
    blockers: list[str] = []
    for entry in index["entries"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            blockers.append("Task index contains an invalid entry.")
            continue
        relative = entry["path"]
        if relative in seen:
            blockers.append(f"Task index contains duplicate path {relative!r}.")
            continue
        seen.add(relative)
        candidate = data_root / relative
        if candidate.is_symlink():
            blockers.append(f"Task index points through a symlink: {candidate}")
            continue
        task_path = candidate.resolve()
        if not task_path.is_relative_to(tasks_root) or not task_path.is_file():
            blockers.append(f"Task index path is invalid: {task_path}")
            continue
        file_stat = task_path.stat()
        if entry.get("size") != file_stat.st_size:
            blockers.append(f"Task index size differs from its task file: {task_path}")
            continue
        old_mtime = entry.get("mtime_ns")
        if not isinstance(old_mtime, int):
            blockers.append(f"Task index mtime is invalid for {task_path}")
            continue
        if old_mtime != file_stat.st_mtime_ns:
            entry["mtime_ns"] = file_stat.st_mtime_ns
            changes.append(
                {
                    "path": str(task_path),
                    "relative_path": relative,
                    "size": file_stat.st_size,
                    "before_mtime_ns": old_mtime,
                    "after_mtime_ns": file_stat.st_mtime_ns,
                }
            )
            stale_errors.add(f"task index entry is stale: {task_path}")
    if blockers or not changes:
        return None, stale_errors, blockers

    updated_text = json.dumps(index, indent=2, sort_keys=True, ensure_ascii=False)
    updated = (updated_text + "\n").encode("utf-8")
    patch = {
        "path": str(index_path),
        "before_sha256": hashlib.sha256(original).hexdigest(),
        "after_sha256": hashlib.sha256(updated).hexdigest(),
        "after_content_base64": base64.b64encode(updated).decode("ascii"),
        "updated_entries": changes,
    }
    return patch, stale_errors, []


def _safe_recovery_parent(project_root: Path, relative: str) -> Path:
    path = project_root / relative
    current = project_root
    for part in Path(relative).parts:
        current = current / part
        if current.is_symlink():
            raise ApplyError(
                f"Recovery evidence path is unsafe: {current}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PATH_UNSAFE",
            )
    return path


def build_layout7_recovery_plan(
    context: TaskledgerContext, migration_plan: MigrationPlan
) -> dict[str, Any]:
    _validate_original_plan(migration_plan)
    if context.layout_version != 7 or context.ledger_layout is None:
        raise PlanError(
            "Completed layout-7 recovery requires the current resolved "
            "Taskledger layout.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )

    provider_receipt = matching_layout7_receipt(context, migration_plan)
    if provider_receipt is None:
        raise PlanError(
            "No matching completed Taskledger migration receipt was found.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    state = _completed_layout7_repair_state(
        context, migration_plan, provider_receipt, validate_backups=False
    )
    immutable_evidence = _immutable_evidence(
        context,
        migration_plan,
        provider_receipt,
        Path(state["journal_path"]),
    )
    project_root = Path(migration_plan.project_root).resolve()
    journal_parent_path = _safe_recovery_parent(
        project_root, f"{_RECOVERY_ROOT}/journals/taskledger-layout7"
    )
    existing = _find_recovery_journal(journal_parent_path, migration_plan, project_root)
    if existing is not None and existing[1]["status"] == "prepared":
        previous_plan = existing[1].get("plan")
        if not isinstance(previous_plan, dict):
            raise PlanError(
                "Prepared recovery journal has no valid plan.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            )
        return previous_plan
    index_patch, stale_index_errors, index_blockers = _task_index_mtime_patch(context)
    bindings = _current_layout7_binding_evidence(
        context, state, extra_allowed_errors=stale_index_errors
    )
    blockers = list(index_blockers)
    backup_evidence = _backup_evidence(state)
    published_roots = set(state["published_roots"])
    snapshots: dict[str, dict[str, Any]] = {}
    for name, mount in context.ledger_layout.mounts.items():
        root = str(mount.path)
        if root in published_roots:
            snapshots.setdefault(root, {"root": root, "mounts": []})["mounts"].append(
                name
            )
    if set(snapshots) != published_roots:
        blockers.append("Published roots differ from resolved Ledgercore mounts.")
    snapshot_roots: list[dict[str, Any]] = []
    for root, item in sorted(snapshots.items()):
        digest = path_digest(Path(root))
        if digest is None:
            blockers.append(f"Recovery snapshot root is unsafe: {root}")
        snapshot_roots.append({**item, "before_digest": digest})
    errors = verify_taskledger_layout7(context)
    allowed = set(stale_index_errors)
    for row in bindings:
        if row["action"] == "initialize":
            mount = context.ledger_layout.mounts[row["mount"]]
            validation = validate_storage_binding(mount)
            if validation.reason == f"unbound non-empty storage directory {mount.path}":
                owner = f"mount {row['mount']}"
                allowed.add(
                    f"Ledgercore storage binding invalid for {owner} at {mount.path}: "
                    f"{validation.reason}"
                )
    blockers.extend(error for error in errors if error not in allowed)
    snapshot_parent = str(
        _safe_recovery_parent(
            project_root, f"{_RECOVERY_ROOT}/snapshots/taskledger-layout7"
        )
    )
    journal_parent = str(journal_parent_path)
    mount_digests = {
        name: path_digest(mount.path)
        for name, mount in context.ledger_layout.mounts.items()
    }
    if any(value is None for value in mount_digests.values()):
        blockers.append("A Taskledger mount is unsafe or cannot be fingerprinted.")
    completed = existing is not None and existing[1]["status"] == "complete"
    previous_plan = existing[1]["plan"] if completed and existing is not None else {}
    already_current = (
        completed
        and not blockers
        and not any(row["action"] == "initialize" for row in bindings)
        and index_patch is None
        and immutable_evidence == previous_plan.get("immutable_evidence")
        and backup_evidence == previous_plan.get("backup_evidence")
    )
    if (
        not already_current
        and not any(row["action"] == "initialize" for row in bindings)
        and index_patch is None
    ):
        blockers.append("No repairable binding or task-index metadata drift was found.")
    unsigned: dict[str, Any] = {
        "schema_version": 1,
        "object_type": "taskledger_layout7_recovery_plan",
        "tool": "taskledger",
        "status": "current" if already_current else "ready",
        "completed_recovery_plan_id": (
            previous_plan.get("plan_id") if already_current else None
        ),
        "completed_recovery_journal": (
            str(existing[0]) if already_current and existing is not None else None
        ),
        "project_root": str(project_root),
        "migration_plan_id": migration_plan.plan_id,
        "source_fingerprint": migration_plan.source_fingerprint,
        "provider_receipt": str(provider_receipt),
        "immutable_evidence": immutable_evidence,
        "migration_journal": str(state["journal_path"]),
        "published_physical_roots": state["published_roots"],
        "backup_evidence": backup_evidence,
        "current_mount_digests": mount_digests,
        "bindings": bindings,
        "task_index_patch": index_patch,
        "snapshot_roots": snapshot_roots,
        "snapshot_parent": snapshot_parent,
        "journal_parent": journal_parent,
        "blockers": sorted(set(blockers)),
        "warnings": [
            f"Original backup evidence is {row['status']} for {row['root']}."
            for row in backup_evidence
            if row["status"] not in {"verified", "missing_empty"}
        ],
    }
    return {**unsigned, "plan_id": _canonical_digest(unsigned)}


def build_layout6_preflight_recovery_plan(
    context: TaskledgerContext, migration_plan: MigrationPlan
) -> dict[str, Any]:
    _validate_original_plan(migration_plan)
    if context.layout_version != 6:
        raise PlanError(
            "Pre-layout-7 remediation requires the current Taskledger layout 6.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    matching_steps = [
        step
        for step in migration_plan.steps
        if step.source_format == "taskledger:layout-6"
        and step.target_format == "taskledger:layout-7"
    ]
    if len(matching_steps) != 1:
        raise PlanError(
            "Pre-layout-7 remediation requires an exact layout-6 to layout-7 plan.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    from .provider import TaskledgerProvider

    provider = TaskledgerProvider()
    detection = provider.detect(context.project_root)
    if detection.format_id != "taskledger:layout-6":
        raise PlanError(
            "The layout-6 source changed; create a fresh migration plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"detected_format": detection.format_id},
        )
    current = provider.revalidate_step_plan(
        project_root=context.project_root,
        detection=detection,
        route=(matching_steps[0],),
        provider_data=migration_plan.provider_data,
    )
    if current.source_fingerprint != migration_plan.source_fingerprint:
        raise PlanError(
            "The layout-6 source changed; create a fresh migration plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={
                "expected_source_fingerprint": migration_plan.source_fingerprint,
                "current_source_fingerprint": current.source_fingerprint,
            },
        )
    blockers = [dict(item) for item in current.blockers]
    reviewable = [
        item
        for item in blockers
        if item.get("code") == "incomplete_task_bundle"
        and item.get("review_required") is True
    ]
    if not reviewable:
        non_reviewable_codes = sorted(
            {
                str(item["code"])
                for item in blockers
                if isinstance(item.get("code"), str)
            }
        )
        raise PlanError(
            "This blocked migration has no reviewable incomplete identity for "
            "pre-layout-7 remediation. Inspect the blocker-specific evidence; "
            "this recovery path cannot resolve those blocker types.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
            details={
                "blockers": blockers,
                "non_reviewable_blocker_codes": non_reviewable_codes,
            },
            remediation=[
                (
                    "Do not apply the blocked plan or manually delete or rewrite "
                    "historical paths."
                ),
                (
                    "Inspect each blocker path, completed receipt, historical owner, "
                    "and required_evidence field without changing the source."
                ),
                (
                    "An empty attribution template cannot resolve blockers that have "
                    "no reviewable identity group. Obtain a supported, source-bound "
                    "resolution for the listed evidence or keep the migration blocked."
                ),
                (
                    "After an approved resolution, regenerate the migration plan and "
                    "review its new plan ID before applying."
                ),
            ],
        )
    plan: dict[str, Any] = {
        "kind": "taskledger_layout6_preflight_recovery",
        "status": "review_required",
        "migration_plan_id": migration_plan.plan_id,
        "source_fingerprint": migration_plan.source_fingerprint,
        "blockers": blockers,
        "reviewable_incomplete_identity_count": len(reviewable),
        "next_commands": [
            (
                "ledgermigrate attribution-template --tool taskledger "
                + "--project PROJECT --output PATH"
            ),
            (
                "ledgermigrate plan --tool taskledger --project PROJECT "
                + "--input-file attribution_map=PATH"
            ),
        ],
    }
    plan["plan_id"] = _plan_id(plan)
    return plan


def _read_recovery_journal(path: Path, plan: dict[str, Any]) -> dict[str, Any] | None:
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file():
        raise ApplyError(
            f"Recovery journal is unsafe: {path}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    try:
        journal = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Recovery journal is unreadable: {path}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        ) from exc
    if (
        not isinstance(journal, dict)
        or journal.get("schema_version") != 1
        or journal.get("object_type") != "taskledger_layout7_recovery"
        or journal.get("plan_id") != plan["plan_id"]
        or journal.get("migration_plan_id") != plan["migration_plan_id"]
        or journal.get("source_fingerprint") != plan["source_fingerprint"]
        or journal.get("status") not in {"prepared", "complete"}
        or journal.get("plan") != plan
    ):
        raise ApplyError(
            "Recovery journal does not match the reviewed recovery plan.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    return journal


def _find_recovery_journal(
    journal_parent: Path,
    migration_plan: MigrationPlan,
    project_root: Path,
) -> tuple[Path, dict[str, Any]] | None:
    if not journal_parent.exists():
        return None
    if journal_parent.is_symlink() or not journal_parent.is_dir():
        raise PlanError(
            f"Recovery journal directory is unsafe: {journal_parent}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    matches: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted(journal_parent.glob("*.json")):
        if path.is_symlink() or not path.is_file():
            raise PlanError(
                f"Recovery journal is unsafe: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            )
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PlanError(
                f"Recovery journal is unreadable: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            ) from exc
        if not isinstance(raw, dict):
            raise PlanError(
                f"Recovery journal is invalid: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            )
        if raw.get("migration_plan_id") != migration_plan.plan_id:
            continue
        plan = raw.get("plan")
        if (
            not isinstance(plan, dict)
            or plan.get("project_root") != str(project_root)
            or plan.get("source_fingerprint") != migration_plan.source_fingerprint
        ):
            raise PlanError(
                f"Recovery journal conflicts with the completed migration: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            )
        journal = _read_recovery_journal(path, plan)
        if journal is None:
            raise PlanError(
                f"Recovery journal disappeared while reading: {path}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
            )
        matches.append((path, journal))
    if len(matches) > 1:
        raise PlanError(
            "Multiple recovery journals match this completed migration.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_AMBIGUOUS",
            details={"journals": [str(path) for path, _ in matches]},
        )
    return matches[0] if matches else None


def _snapshot_recovery_roots(plan: dict[str, Any]) -> list[dict[str, Any]]:
    project_root = Path(plan["project_root"])
    snapshot_root = Path(plan["snapshot_parent"]) / plan["plan_id"]
    _assert_recovery_path(project_root, snapshot_root)
    snapshot_root.mkdir(parents=True, exist_ok=True)
    result: list[dict[str, Any]] = []
    for item in plan["snapshot_roots"]:
        root = Path(item["root"])
        source_digest = item["before_digest"]
        mount_name = item["mounts"][0]
        destination = snapshot_root / mount_name
        _assert_recovery_path(project_root, destination)
        if not isinstance(source_digest, str) or path_digest(root) != source_digest:
            raise ApplyError(
                f"Taskledger mount changed after recovery planning: {root}",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        if destination.exists():
            snapshot_digest = path_digest(destination)
        else:
            staging = snapshot_root / f".{mount_name}.{uuid4().hex}.partial"
            _assert_recovery_path(project_root, staging)
            shutil.copytree(root, staging)
            if path_digest(staging) != source_digest:
                raise ApplyError(
                    f"Recovery snapshot does not match its source: {staging}",
                    code="TASKLEDGER_LAYOUT7_RECOVERY_SNAPSHOT_INVALID",
                )
            os.replace(staging, destination)
            snapshot_digest = path_digest(destination)
        if snapshot_digest != source_digest:
            raise ApplyError(
                f"Recovery snapshot does not match its source: {destination}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_SNAPSHOT_INVALID",
            )
        result.append(
            {
                "root": str(root),
                "snapshot": str(destination),
                "digest": snapshot_digest,
                "mounts": item["mounts"],
            }
        )
    return result


def _filtered_digest(root: Path, excluded: set[str]) -> str | None:
    if root.is_symlink() or not root.is_dir():
        return None
    records: list[dict[str, Any]] = []
    for entry in (root, *sorted(root.rglob("*"))):
        relative = "." if entry == root else entry.relative_to(root).as_posix()
        if relative in excluded:
            continue
        if entry.is_symlink():
            return None
        mode = stat.S_IMODE(entry.stat().st_mode)
        record: dict[str, Any] = {
            "path": relative,
            "kind": "directory" if entry.is_dir() else "file",
            "mode": format(mode, "04o"),
        }
        if entry.is_file():
            record["sha256"] = hashlib.sha256(entry.read_bytes()).hexdigest()
        elif not entry.is_dir():
            return None
        records.append(record)
    encoded = json.dumps(records, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _validate_recovery_snapshot_state(
    context: TaskledgerContext, plan: dict[str, Any], journal: dict[str, Any]
) -> None:
    snapshots = journal.get("snapshots")
    if not isinstance(snapshots, list):
        raise ApplyError(
            "Recovery journal has invalid snapshot evidence.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    if not all(
        isinstance(item, dict) and isinstance(item.get("root"), str)
        for item in snapshots
    ):
        raise ApplyError(
            "Recovery journal has invalid snapshot entries.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    snapshot_by_root = {item["root"]: item for item in snapshots}
    if len(snapshot_by_root) != len(snapshots):
        raise ApplyError(
            "Recovery journal has duplicate snapshot roots.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_JOURNAL_INVALID",
        )
    for item in plan["snapshot_roots"]:
        root = Path(item["root"])
        saved = snapshot_by_root.get(str(root))
        expected_snapshot = (
            Path(plan["snapshot_parent"]) / plan["plan_id"] / item["mounts"][0]
        )
        if (
            saved is None
            or not isinstance(saved.get("snapshot"), str)
            or Path(saved["snapshot"]) != expected_snapshot
            or saved.get("digest") != item["before_digest"]
            or path_digest(expected_snapshot) != item["before_digest"]
        ):
            raise ApplyError(
                f"Recovery snapshot is missing or changed for {root}.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_SNAPSHOT_INVALID",
            )
        excluded: set[str] = set()
        if item["root"] == str(context.mounts["indexes"]) and plan["task_index_patch"]:
            excluded.add("tasks.json")
        for binding in plan["bindings"]:
            if binding["action"] == "initialize" and binding["root"] == item["root"]:
                excluded.add(".ledger-project.toml")
        if _filtered_digest(root, excluded) != _filtered_digest(
            Path(saved["snapshot"]), excluded
        ):
            raise ApplyError(
                f"Unexpected content changed during Taskledger recovery: {root}.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_CONFLICT",
            )
    snapshotted_roots = {item["root"] for item in plan["snapshot_roots"]}
    layout = context.ledger_layout
    if layout is None:
        raise ApplyError(
            "Taskledger layout is unavailable during recovery.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    for name, expected_digest in plan["current_mount_digests"].items():
        mount_root = str(layout.mounts[name].path)
        if (
            mount_root not in snapshotted_roots
            and path_digest(Path(mount_root)) != expected_digest
        ):
            raise ApplyError(
                f"Taskledger mount changed during recovery: {mount_root}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_CONFLICT",
            )


def _assert_recovery_path(project_root: Path, path: Path) -> None:
    normalized = Path(os.path.abspath(path))
    if not normalized.is_relative_to(project_root):
        raise ApplyError(
            f"Recovery evidence path is outside the project: {path}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_PATH_UNSAFE",
        )
    _safe_recovery_parent(project_root, normalized.relative_to(project_root).as_posix())


def _validate_recovery_request(
    context: TaskledgerContext,
    recovery_plan: dict[str, Any],
    migration_plan: MigrationPlan,
    *,
    accept_backup_drift: bool,
) -> tuple[Path, list[dict[str, Any]]]:
    _validate_original_plan(migration_plan)
    project_root = Path(migration_plan.project_root).resolve()
    if (
        recovery_plan.get("object_type") != "taskledger_layout7_recovery_plan"
        or recovery_plan.get("tool") != "taskledger"
        or recovery_plan.get("plan_id") != _plan_id(recovery_plan)
        or recovery_plan.get("migration_plan_id") != migration_plan.plan_id
        or recovery_plan.get("source_fingerprint") != migration_plan.source_fingerprint
        or recovery_plan.get("project_root") != str(project_root)
        or context.project_root.resolve() != project_root
    ):
        raise ApplyError(
            "Recovery plan contents do not match its reviewed plan ID and project.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
        )
    blockers = recovery_plan.get("blockers")
    if not isinstance(blockers, list) or blockers:
        raise ApplyError(
            "Taskledger recovery plan contains blockers.",
            code="LEDGERMIGRATE_MIGRATION_BLOCKED",
            details={"blockers": blockers},
        )
    provider_receipt = matching_layout7_receipt(context, migration_plan)
    if provider_receipt is None:
        raise ApplyError(
            "The completed Taskledger receipt changed after recovery planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    state = _completed_layout7_repair_state(
        context, migration_plan, provider_receipt, validate_backups=False
    )
    immutable_evidence = _immutable_evidence(
        context,
        migration_plan,
        provider_receipt,
        Path(state["journal_path"]),
    )
    if (
        str(state["journal_path"]) != recovery_plan.get("migration_journal")
        or state["published_roots"] != recovery_plan.get("published_physical_roots")
        or _backup_evidence(state) != recovery_plan.get("backup_evidence")
        or immutable_evidence != recovery_plan.get("immutable_evidence")
    ):
        raise ApplyError(
            "Migration or backup evidence changed after recovery planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    drifted = [
        item
        for item in recovery_plan["backup_evidence"]
        if item["status"] not in {"verified", "missing_empty"}
    ]
    if drifted and not accept_backup_drift and recovery_plan.get("status") != "current":
        raise ApplyError(
            "Recovery requires explicit acceptance of drifted backup evidence.",
            code="TASKLEDGER_LAYOUT7_BACKUP_DRIFT_REVIEW_REQUIRED",
            details={"backup_evidence": drifted},
        )
    journal_parent = Path(recovery_plan["journal_parent"])
    snapshot_parent = Path(recovery_plan["snapshot_parent"])
    _assert_recovery_path(project_root, journal_parent)
    _assert_recovery_path(project_root, snapshot_parent)
    journal_path = journal_parent / f"{recovery_plan['plan_id']}.json"
    _assert_recovery_path(project_root, journal_path)
    if recovery_plan.get("status") == "current":
        current = build_layout7_recovery_plan(context, migration_plan)
        if current["plan_id"] != recovery_plan["plan_id"]:
            raise ApplyError(
                "Current recovery plan changed after inspection.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
    return journal_path, drifted


def _prepare_recovery_journal(
    context: TaskledgerContext,
    recovery_plan: dict[str, Any],
    migration_plan: MigrationPlan,
    journal_path: Path,
    drifted_backups: list[dict[str, Any]],
    accept_backup_drift: bool,
) -> dict[str, Any]:
    journal = _read_recovery_journal(journal_path, recovery_plan)
    if journal is not None:
        return journal
    current = build_layout7_recovery_plan(context, migration_plan)
    if current["plan_id"] != recovery_plan["plan_id"]:
        raise ApplyError(
            "Taskledger recovery plan is stale. Regenerate and review it.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    snapshots = _snapshot_recovery_roots(recovery_plan)
    journal = {
        "schema_version": 1,
        "object_type": "taskledger_layout7_recovery",
        "status": "prepared",
        "plan_id": recovery_plan["plan_id"],
        "migration_plan_id": migration_plan.plan_id,
        "source_fingerprint": migration_plan.source_fingerprint,
        "plan": recovery_plan,
        "snapshots": snapshots,
        "index_repair_applied": False,
        "repaired_mounts": [],
        "accepted_backup_drift": bool(drifted_backups and accept_backup_drift),
    }
    journal_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(journal_path, _json_text(journal))
    return journal


def _apply_task_index_patch(
    patch: dict[str, Any], journal: dict[str, Any], journal_path: Path
) -> None:
    index_path = Path(patch["path"])
    if index_path.is_symlink() or not index_path.is_file():
        raise ApplyError(
            f"Recovery task index is missing or unsafe: {index_path}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_CONFLICT",
        )
    current_digest = hashlib.sha256(index_path.read_bytes()).hexdigest()
    if current_digest == patch["before_sha256"]:
        try:
            content = base64.b64decode(patch["after_content_base64"], validate=True)
            text = content.decode("utf-8")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ApplyError(
                "Recovery task-index patch is not valid UTF-8 base64 content.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
            ) from exc
        if hashlib.sha256(content).hexdigest() != patch["after_sha256"]:
            raise ApplyError(
                "Recovery task-index patch failed its content hash.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
            )
        atomic_write_text(index_path, text)
    elif current_digest != patch["after_sha256"]:
        raise ApplyError(
            f"Task index changed after recovery planning: {index_path}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_CONFLICT",
        )
    journal["index_repair_applied"] = True
    atomic_write_text(journal_path, _json_text(journal))


def _apply_binding_repairs(
    context: TaskledgerContext,
    recovery_plan: dict[str, Any],
    journal: dict[str, Any],
    journal_path: Path,
) -> None:
    layout = context.ledger_layout
    if layout is None:
        raise ApplyError(
            "Taskledger layout is unavailable during recovery.",
            code="TASKLEDGER_LAYOUT7_RECOVERY_UNAVAILABLE",
        )
    for row in recovery_plan["bindings"]:
        name = row["mount"]
        if name not in layout.mounts:
            raise ApplyError(
                f"Recovery plan names an unknown mount: {name}",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
            )
        mount = layout.mounts[name]
        marker = mount.path / ".ledger-project.toml"
        if row["action"] == "preserve":
            validation = validate_storage_binding(mount)
            if (
                not validation.valid
                or not marker.is_file()
                or hashlib.sha256(marker.read_bytes()).hexdigest()
                != row["before_sha256"]
                or stat.S_IMODE(marker.stat().st_mode) != row["before_mode"]
            ):
                raise ApplyError(
                    f"Existing binding changed after recovery planning for {name!r}.",
                    code="TASKLEDGER_LAYOUT7_RECOVERY_CONFLICT",
                )
            continue
        if row["action"] != "initialize":
            raise ApplyError(
                f"Recovery plan has an unknown binding action for {name!r}.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
            )
        if not marker.exists():
            initialize_storage_binding(mount, require_empty=False)
        validation = validate_storage_binding(mount)
        if not validation.valid:
            raise ApplyError(
                f"Binding recovery failed for mount {name!r}: {validation.reason}",
                code="TASKLEDGER_LAYOUT7_BINDING_CONFLICT",
            )
        if name not in journal["repaired_mounts"]:
            journal["repaired_mounts"].append(name)
            atomic_write_text(journal_path, _json_text(journal))


def _recovery_result(
    status: str, plan: dict[str, Any], journal_path: Path, journal: dict[str, Any]
) -> dict[str, Any]:
    return {
        "status": status,
        "plan_id": plan["plan_id"],
        "recovery_journal": str(journal_path),
        "snapshots": journal["snapshots"],
        "repaired_mounts": journal["repaired_mounts"],
        "accepted_backup_drift": journal["accepted_backup_drift"],
        "index_repair_applied": journal["index_repair_applied"],
    }


def apply_layout7_recovery_plan(
    context: TaskledgerContext,
    recovery_plan: dict[str, Any],
    migration_plan: MigrationPlan,
    *,
    accept_backup_drift: bool = False,
) -> dict[str, Any]:
    if recovery_plan.get("kind") == "taskledger_layout6_preflight_recovery":
        raise ApplyError(
            "Pre-layout-7 remediation does not edit layout 6. "
            "Create a fresh migration plan with reviewed attribution, "
            "then use normal apply.",
            code="TASKLEDGER_LAYOUT6_RECOVERY_REQUIRES_NEW_MIGRATION_PLAN",
            details={
                "migration_plan_id": migration_plan.plan_id,
                "expected_command": (
                    "ledgermigrate plan --tool taskledger --input-file "
                    "attribution_map=PATH"
                ),
            },
        )
    journal_path, drifted_backups = _validate_recovery_request(
        context,
        recovery_plan,
        migration_plan,
        accept_backup_drift=accept_backup_drift,
    )
    if recovery_plan.get("status") == "current":
        return {
            "status": "already_recovered",
            "plan_id": recovery_plan["plan_id"],
            "completed_recovery_plan_id": recovery_plan["completed_recovery_plan_id"],
            "recovery_journal": recovery_plan["completed_recovery_journal"],
            "snapshots": [],
            "repaired_mounts": [],
            "accepted_backup_drift": False,
            "index_repair_applied": False,
        }
    journal = _prepare_recovery_journal(
        context,
        recovery_plan,
        migration_plan,
        journal_path,
        drifted_backups,
        accept_backup_drift,
    )
    _validate_recovery_snapshot_state(context, recovery_plan, journal)
    if journal["status"] == "complete":
        errors = verify_taskledger_layout7(context)
        if errors:
            raise ApplyError(
                "Completed recovery no longer verifies.",
                code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
                details={"errors": errors},
            )
        return _recovery_result(
            "already_recovered", recovery_plan, journal_path, journal
        )
    patch = recovery_plan.get("task_index_patch")
    if isinstance(patch, dict):
        _apply_task_index_patch(patch, journal, journal_path)
    _apply_binding_repairs(context, recovery_plan, journal, journal_path)
    errors = verify_taskledger_layout7(context)
    if errors:
        raise ApplyError(
            "Taskledger recovery did not produce a healthy layout-7 project.",
            code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
            details={"errors": errors},
        )
    journal["status"] = "complete"
    atomic_write_text(journal_path, _json_text(journal))
    return _recovery_result("recovered", recovery_plan, journal_path, journal)
