from __future__ import annotations

import base64
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from ledgercore.frontmatter import (
    read_front_matter_document,
    render_front_matter_text,
    split_front_matter_text,
)

from ....errors import PlanError
from ..context import TaskledgerContext, fingerprint_mounts


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _read_record(path: Path, object_type: str) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"missing or unsafe {object_type} record")
    metadata, _body = read_front_matter_document(path)
    if not isinstance(metadata, dict) or metadata.get("object_type") != object_type:
        raise ValueError(f"invalid {object_type} record")
    return dict(metadata)


def _lock_paths(context: TaskledgerContext) -> list[tuple[str, Path]]:
    checkouts = context.mounts["runtime"] / "checkouts"
    if not checkouts.is_dir() or checkouts.is_symlink():
        return []
    return sorted(
        ((path.parents[1].name, path) for path in checkouts.glob("*/locks/*.yaml")),
        key=lambda item: str(item[1]),
    )


def scan_legacy_locks(
    context: TaskledgerContext,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    blockers: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)

    for ledger_ref, lock_path in _lock_paths(context):
        if lock_path.is_symlink():
            blockers.append(
                {"code": "invalid_legacy_task_lock", "path": str(lock_path)}
            )
            continue
        try:
            lock = yaml.safe_load(lock_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, yaml.YAMLError):
            blockers.append(
                {"code": "invalid_legacy_task_lock", "path": str(lock_path)}
            )
            continue
        required = ("lock_id", "task_id", "run_id", "stage", "created_at", "reason")
        holder = lock.get("holder") if isinstance(lock, dict) else None
        if (
            not isinstance(lock, dict)
            or lock.get("object_type") != "lock"
            or lock.get("schema_version") not in (1, 2)
            or any(
                not isinstance(lock.get(key), str) or not lock[key] for key in required
            )
            or not isinstance(holder, dict)
        ):
            blockers.append(
                {"code": "invalid_legacy_task_lock", "path": str(lock_path)}
            )
            continue

        task_id = lock["task_id"]
        run_id = lock["run_id"]
        if (
            lock_path.parent.name == "locks"
            and lock_path.stem.startswith("task-")
            and lock_path.stem != task_id
        ):
            blockers.append(
                {
                    "code": "legacy_task_lock_identity_mismatch",
                    "path": str(lock_path),
                    "task_id": task_id,
                }
            )
            continue
        task_path = (
            context.mounts["data"]
            / "ledgers"
            / ledger_ref
            / "tasks"
            / task_id
            / "task.md"
        )
        run_path = task_path.parent / "runs" / f"{run_id}.md"
        try:
            task = _read_record(task_path, "task")
            run = _read_record(run_path, "run")
        except (OSError, ValueError, TypeError, UnicodeError, yaml.YAMLError) as exc:
            blockers.append(
                {
                    "code": "legacy_task_lock_record_unverifiable",
                    "ledger_ref": ledger_ref,
                    "path": str(lock_path),
                    "task_id": task_id,
                    "run_id": run_id,
                    "message": str(exc),
                }
            )
            continue
        if (
            task.get("id") != task_id
            or run.get("task_id") != task_id
            or run.get("run_id") != run_id
            or run.get("run_type") != lock.get("run_type")
        ):
            blockers.append(
                {
                    "code": "legacy_task_lock_run_identity_mismatch",
                    "ledger_ref": ledger_ref,
                    "path": str(lock_path),
                    "task_id": task_id,
                    "run_id": run_id,
                }
            )
            continue

        expires_at = lock.get("expires_at")
        if not isinstance(expires_at, str):
            blockers.append(
                {"code": "unverifiable_legacy_task_lock", "path": str(lock_path)}
            )
            continue
        try:
            expiration = datetime.fromisoformat(expires_at)
        except ValueError:
            blockers.append(
                {"code": "invalid_legacy_task_lock", "path": str(lock_path)}
            )
            continue
        if expiration.tzinfo is None:
            blockers.append(
                {"code": "invalid_legacy_task_lock", "path": str(lock_path)}
            )
            continue
        if expiration > now:
            blockers.append(
                {
                    "code": "active_legacy_task_lock",
                    "ledger_ref": ledger_ref,
                    "path": str(lock_path),
                    "task_id": task_id,
                    "run_id": run_id,
                    "lock_id": lock["lock_id"],
                }
            )
            continue

        if run.get("status") == "running":
            if (
                lock.get("stage") != "implementing"
                or run.get("run_type") != "implementation"
                or task.get("status_stage") != "implementing"
                or task.get("latest_implementation_run") != run_id
            ):
                blockers.append(
                    {
                        "code": "legacy_task_lock_run_state_mismatch",
                        "ledger_ref": ledger_ref,
                        "path": str(lock_path),
                        "task_id": task_id,
                        "run_id": run_id,
                    }
                )
                continue
            candidates.append(
                {
                    "ledger_ref": ledger_ref,
                    "task_id": task_id,
                    "run_id": run_id,
                    "lock_id": lock["lock_id"],
                    "lock_path": lock_path,
                    "task_path": task_path,
                    "run_path": run_path,
                    "lock_sha256": _sha256(lock_path),
                    "task_sha256": _sha256(task_path),
                    "run_sha256": _sha256(run_path),
                }
            )
        elif task.get("status_stage") == "implementing":
            blockers.append(
                {
                    "code": "legacy_task_lock_run_state_mismatch",
                    "ledger_ref": ledger_ref,
                    "path": str(lock_path),
                    "task_id": task_id,
                    "run_id": run_id,
                }
            )

    return blockers, candidates


def active_lock_index_findings(
    index_root: Path,
) -> tuple[list[dict[str, Any]], list[str]]:
    blockers: list[dict[str, Any]] = []
    warnings: list[str] = []
    if not index_root.exists():
        return blockers, warnings
    for path in sorted(index_root.rglob("active_locks.json")):
        if path.is_symlink():
            blockers.append({"code": "symlink_active_lock_index", "path": str(path)})
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            blockers.append({"code": "invalid_active_lock_index", "path": str(path)})
            continue
        entries = (
            value
            if isinstance(value, list)
            else value.get("locks")
            if isinstance(value, dict)
            else None
        )
        if not isinstance(entries, list):
            blockers.append({"code": "invalid_active_lock_index", "path": str(path)})
        elif entries:
            warnings.append(
                f"Derived active-lock index {path} contains {len(entries)} entries; "
                "authoritative lock records were inspected; the index will be rebuilt."
            )
    return blockers, warnings


def lock_resolution_template(context: TaskledgerContext) -> dict[str, Any]:
    blockers, candidates = scan_legacy_locks(context)
    index_blockers, index_warnings = active_lock_index_findings(
        context.mounts["indexes"]
    )
    blockers.extend(index_blockers)
    return {
        "schema_version": 1,
        "object_type": "taskledger_layout5_lock_resolution",
        "project_uuid": context.project_uuid,
        "source_fingerprint": fingerprint_mounts(context.mounts),
        "review_instructions": (
            "Only expired locks paired with the latest running implementation can be "
            "reviewed. Expiry alone does not prove that the worker is inactive. Verify "
            "the exact holder/process state and confirm implementation completion. "
            "Active or malformed locks cannot be overridden. Provide reviewer, time, "
            "evidence, and reason for the decision."
        ),
        "blockers": blockers,
        "warnings": index_warnings,
        "decisions": [
            {
                "ledger_ref": item["ledger_ref"],
                "task_id": item["task_id"],
                "run_id": item["run_id"],
                "lock_id": item["lock_id"],
                "lock_sha256": item["lock_sha256"],
                "task_sha256": item["task_sha256"],
                "run_sha256": item["run_sha256"],
                "action": "finish_implementation",
                "implementation_complete": False,
                "holder_inactive_confirmed": False,
                "activity_check_evidence": "",
                "reviewed_by": "",
                "reviewed_at": "",
                "reason": "",
            }
            for item in candidates
        ],
    }


def reviewed_lock_decisions(
    context: TaskledgerContext,
    candidates: list[dict[str, Any]],
    content: str | None,
) -> list[dict[str, Any]]:
    if content is None:
        return []
    try:
        document = json.loads(content)
    except json.JSONDecodeError as exc:
        raise PlanError(
            "Taskledger legacy lock resolution must be valid JSON.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
        ) from exc
    if (
        not isinstance(document, dict)
        or set(document)
        != {
            "schema_version",
            "object_type",
            "project_uuid",
            "source_fingerprint",
            "review_instructions",
            "blockers",
            "warnings",
            "decisions",
        }
        or document.get("schema_version") != 1
        or document.get("object_type") != "taskledger_layout5_lock_resolution"
        or document.get("project_uuid") != context.project_uuid
        or document.get("source_fingerprint") != fingerprint_mounts(context.mounts)
        or not isinstance(document.get("blockers"), list)
        or not isinstance(document.get("warnings"), list)
        or not isinstance(document.get("decisions"), list)
    ):
        raise PlanError(
            "Taskledger legacy lock resolution is invalid or stale. "
            "Regenerate its template.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
        )
    decisions = document["decisions"]
    expected = {
        (item["ledger_ref"], item["task_id"], item["run_id"]): item
        for item in candidates
    }
    decision_keys = {
        "ledger_ref",
        "task_id",
        "run_id",
        "lock_id",
        "lock_sha256",
        "task_sha256",
        "run_sha256",
        "action",
        "implementation_complete",
        "holder_inactive_confirmed",
        "activity_check_evidence",
        "reviewed_by",
        "reviewed_at",
        "reason",
    }
    received: dict[tuple[str, str, str], dict[str, Any]] = {}
    for decision in decisions:
        if not isinstance(decision, dict) or set(decision) != decision_keys:
            raise PlanError(
                "Taskledger legacy lock resolution contains an invalid decision.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            )
        key = (
            decision.get("ledger_ref"),
            decision.get("task_id"),
            decision.get("run_id"),
        )
        if key in received or key not in expected:
            raise PlanError(
                "Taskledger legacy lock resolution does not match the current "
                "lock/run records.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        candidate = expected[key]
        if any(
            decision.get(field) != candidate[field]
            for field in ("lock_id", "lock_sha256", "task_sha256", "run_sha256")
        ):
            raise PlanError(
                "Taskledger legacy lock resolution does not match the current "
                "source bytes.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        reviewed_by = decision.get("reviewed_by")
        reviewed_at = decision.get("reviewed_at")
        reason = decision.get("reason")
        activity_check_evidence = decision.get("activity_check_evidence")
        if (
            decision.get("action") != "finish_implementation"
            or decision.get("implementation_complete") is not True
            or decision.get("holder_inactive_confirmed") is not True
            or not isinstance(activity_check_evidence, str)
            or not activity_check_evidence.strip()
            or not isinstance(reviewed_by, str)
            or not reviewed_by.strip()
            or not isinstance(reason, str)
            or not reason.strip()
            or not isinstance(reviewed_at, str)
        ):
            raise PlanError(
                "Each decision requires confirmed completion and inactive holder, "
                "reviewer, time, activity evidence, and reason.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            )
        try:
            timestamp = datetime.fromisoformat(reviewed_at)
        except ValueError as exc:
            raise PlanError(
                "Legacy lock review timestamp must be an ISO-8601 timestamp "
                "with timezone.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            ) from exc
        if timestamp.tzinfo is None:
            raise PlanError(
                "Legacy lock review timestamp must include a timezone.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            )
        received[key] = {
            "implementation_complete": True,
            "holder_inactive_confirmed": True,
            "activity_check_evidence": activity_check_evidence.strip(),
            **candidate,
            "reviewed_by": reviewed_by.strip(),
            "reviewed_at": timestamp.isoformat(),
            "reason": reason.strip(),
        }
    if set(received) != set(expected):
        raise PlanError(
            "Taskledger legacy lock resolution must decide every "
            "reviewable lock/run pair.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            details={"missing": sorted(set(expected) - set(received))},
        )
    return [received[key] for key in sorted(received)]


def build_layout5_resolution_actions(
    context: TaskledgerContext,
    migration_plan: dict[str, Any],
    decisions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []
    ledgers = migration_plan.get("ledgers")
    if not isinstance(ledgers, list):
        raise PlanError(
            "Taskledger layout-5 migration plan has invalid ledgers.",
            code="TASKLEDGER_LAYOUT5_PLAN_INVALID",
        )
    for decision in decisions:
        ledger = next(
            (
                item
                for item in ledgers
                if isinstance(item, dict)
                and item.get("ledger_ref") == decision["ledger_ref"]
            ),
            None,
        )
        if ledger is None or not isinstance(ledger.get("task_renames"), list):
            raise PlanError(
                "Reviewed Taskledger lock task is missing from the migration plan.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        rename = next(
            (
                item
                for item in ledger["task_renames"]
                if isinstance(item, dict)
                and item.get("legacy_task_id") == decision["task_id"]
            ),
            None,
        )
        if rename is None:
            raise PlanError(
                "Reviewed Taskledger lock task is missing from the migration plan.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        ledger_relative = Path(str(ledger["ledger_relative_path"]))
        old_task = str(rename["old"])
        new_task = str(rename["new"])
        task_path = context.mounts["data"] / ledger_relative / old_task / "task.md"
        run_path = task_path.parent / "runs" / f"{decision['run_id']}.md"
        task_original = task_path.read_bytes()
        run_original = run_path.read_bytes()
        if (
            hashlib.sha256(task_original).hexdigest() != decision["task_sha256"]
            or hashlib.sha256(run_original).hexdigest() != decision["run_sha256"]
        ):
            raise PlanError(
                "Reviewed Taskledger task or run changed while building the plan.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        task_new_relative = Path(new_task) / "task.md"
        relation_updates = ledger.get("relation_updates", [])
        task_before_resolution = task_original
        if isinstance(relation_updates, list):
            update = next(
                (
                    item
                    for item in relation_updates
                    if isinstance(item, dict)
                    and item.get("path") == task_new_relative.as_posix()
                ),
                None,
            )
            if update is not None:
                task_before_resolution = base64.b64decode(
                    str(update["updated_contents_base64"]), validate=True
                )
        task_metadata, task_body = split_front_matter_text(
            task_before_resolution.decode("utf-8")
        )
        run_metadata, run_body = split_front_matter_text(run_original.decode("utf-8"))
        task_metadata = dict(task_metadata)
        run_metadata = dict(run_metadata)
        task_metadata["status_stage"] = "implemented"
        if "status" in task_metadata:
            task_metadata["status"] = "implemented"
        task_metadata["updated_at"] = decision["reviewed_at"]
        run_metadata["status"] = "finished"
        run_metadata["finished_at"] = decision["reviewed_at"]
        run_metadata["summary"] = (
            "Implementation marked complete by reviewed layout migration: "
            + decision["reason"]
        )
        task_target = render_front_matter_text(task_metadata, task_body).encode("utf-8")
        run_target = render_front_matter_text(run_metadata, run_body).encode("utf-8")
        lock_relative = (
            Path(decision["lock_path"])
            .relative_to(context.mounts["runtime"])
            .as_posix()
        )
        lock_path = Path(decision["lock_path"])
        lock_bytes = lock_path.read_bytes()
        if hashlib.sha256(lock_bytes).hexdigest() != decision["lock_sha256"]:
            raise PlanError(
                "Reviewed Taskledger lock changed while building the migration plan.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE",
            )
        archive_identity = "/".join(
            (
                decision["ledger_ref"],
                decision["task_id"],
                decision["lock_id"],
                decision["lock_sha256"],
            )
        )
        archive_name = hashlib.sha256(archive_identity.encode("utf-8")).hexdigest()
        lock_archive_relative = (
            Path("migrations")
            / "taskledger-layout5-lock-review"
            / f"{archive_name}.yaml"
        )
        actions.append(
            {
                **{
                    key: decision[key]
                    for key in (
                        "ledger_ref",
                        "task_id",
                        "run_id",
                        "lock_id",
                        "reviewed_by",
                        "reviewed_at",
                        "reason",
                        "implementation_complete",
                        "holder_inactive_confirmed",
                        "activity_check_evidence",
                        "lock_sha256",
                    )
                },
                "lock_path": lock_relative,
                "lock_archive_path": lock_archive_relative.as_posix(),
                "lock_original_base64": base64.b64encode(lock_bytes).decode("ascii"),
                "task_source_path": (ledger_relative / old_task / "task.md").as_posix(),
                "run_source_path": (
                    ledger_relative / old_task / "runs" / f"{decision['run_id']}.md"
                ).as_posix(),
                "task_path": (ledger_relative / new_task / "task.md").as_posix(),
                "run_path": (
                    ledger_relative / new_task / "runs" / f"{decision['run_id']}.md"
                ).as_posix(),
                "task_original_base64": base64.b64encode(task_original).decode("ascii"),
                "task_before_resolution_base64": base64.b64encode(
                    task_before_resolution
                ).decode("ascii"),
                "task_target_base64": base64.b64encode(task_target).decode("ascii"),
                "run_original_base64": base64.b64encode(run_original).decode("ascii"),
                "run_target_base64": base64.b64encode(run_target).decode("ascii"),
            }
        )
    return actions
