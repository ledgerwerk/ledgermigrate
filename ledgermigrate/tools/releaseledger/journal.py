from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml
from ledgercore.errors import StorageBindingError, StorageMigrationError
from ledgercore.migration import (
    MigrationLock,
    StorageMigrationJournal,
    inspect_storage_migration,
)
from ledgercore.storage_binding import read_storage_binding, storage_bindings_match

from ...errors import ApplyError, PlanError
from ...fingerprints import fingerprint_paths
from .context import discover_releaseledger_context

JOURNAL_PLAN_SCHEMA = "ledgermigrate.releaseledger.journal-recovery.v1"
ROOT_MAP_SCHEMA = "ledgermigrate.root-map.v1"


def _hash_path(path: Path) -> str | None:
    if path.is_symlink() or not path.exists():
        return None
    digest = hashlib.sha256()
    if path.is_file():
        digest.update(path.read_bytes())
    elif path.is_dir():
        for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
            if child.is_symlink():
                return None
            relative = child.relative_to(path).as_posix().encode("utf-8")
            digest.update(relative + b"\0")
            if child.is_file():
                digest.update(child.read_bytes())
    else:
        return None
    return "sha256:" + digest.hexdigest()


def _mapping_fields(binding: object) -> dict[str, object] | None:
    if binding is None:
        return None
    return {
        "schema_version": getattr(binding, "schema_version", None),
        "layout_version": getattr(binding, "layout_version", None),
        "project_uuid": getattr(binding, "project_uuid", None),
        "tool": getattr(binding, "tool", None),
        "mount": getattr(binding, "mount", None),
        "storage": getattr(binding, "storage", None),
    }


def _load_root_map(
    path_value: object, project_root: Path, project_uuid: str | None
) -> dict[str, Any] | None:
    if path_value is None:
        return None
    if not isinstance(path_value, str) or not path_value:
        raise PlanError(
            "Root map path must be a non-empty path.",
            code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
        )
    path = Path(path_value).expanduser().absolute()
    if path.is_symlink() or not path.is_file():
        raise PlanError(
            "Root map is missing or unsafe.",
            code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
            details={"path": str(path)},
        )
    raw_bytes = path.read_bytes()
    try:
        payload = yaml.safe_load(raw_bytes)
    except yaml.YAMLError as exc:
        raise PlanError(
            f"Root map is invalid YAML: {exc}",
            code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
        ) from exc
    if not isinstance(payload, Mapping) or payload.get("schema") != ROOT_MAP_SCHEMA:
        raise PlanError(
            "Root map has an unsupported schema.",
            code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
        )
    mappings = payload.get("mappings")
    if not isinstance(mappings, list):
        raise PlanError(
            "Root map mappings must be a list.",
            code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
        )
    normalized: list[dict[str, str]] = []
    for mapping in mappings:
        if not isinstance(mapping, Mapping):
            raise PlanError(
                "Each root map entry must be an object.",
                code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
            )
        historical = mapping.get("historical_root")
        current = mapping.get("current_root")
        uuid = mapping.get("project_uuid")
        reason = mapping.get("reason")
        if (
            not isinstance(historical, str)
            or not historical
            or not isinstance(current, str)
            or not current
            or not isinstance(uuid, str)
            or not uuid
            or not isinstance(reason, str)
            or not reason
        ):
            raise PlanError(
                "Root map entries require historical_root, current_root, "
                "project_uuid and reason.",
                code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
            )
        historical_path = Path(historical).expanduser()
        current_path = Path(current).expanduser()
        if not historical_path.is_absolute() or not current_path.is_absolute():
            raise PlanError(
                "Root map roots must be absolute paths.",
                code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
            )
        if current_path.resolve(strict=False) != project_root:
            raise PlanError(
                "Root map current_root does not identify this project.",
                code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
                details={
                    "current_root": str(current_path),
                    "project_root": str(project_root),
                },
            )
        if project_uuid is not None and uuid != project_uuid:
            raise PlanError(
                "Root map project UUID does not match the canonical "
                "Ledgercore project.",
                code="RELEASELEDGER_JOURNAL_ROOT_MAP_INVALID",
                details={"mapped_uuid": uuid, "project_uuid": project_uuid},
            )
        normalized.append(
            {
                "historical_root": str(historical_path.resolve(strict=False)),
                "current_root": str(current_path.resolve(strict=False)),
                "project_uuid": uuid,
                "reason": reason,
            }
        )
    return {
        "path": str(path),
        "sha256": "sha256:" + hashlib.sha256(raw_bytes).hexdigest(),
        "mappings": normalized,
    }


def _root_mapping(
    root_map: Mapping[str, Any] | None, historical_root: Path
) -> Mapping[str, str] | None:
    if root_map is None:
        return None
    matches = [
        item
        for item in root_map["mappings"]
        if item["historical_root"] == str(historical_root.resolve(strict=False))
    ]
    return matches[0] if len(matches) == 1 else None


def _resolve_evidence_path(
    raw_path: Path,
    historical_root: Path,
    project_root: Path,
    mapping: Mapping[str, str] | None,
) -> tuple[Path | None, bool]:
    if raw_path.is_absolute():
        absolute = raw_path.resolve(strict=False)
        try:
            relative = absolute.relative_to(historical_root.resolve(strict=False))
        except ValueError:
            return absolute, False
    else:
        relative = raw_path
    if historical_root.resolve(strict=False) == project_root:
        return (project_root / relative).resolve(strict=False), False
    if mapping is None:
        return None, True
    return (Path(mapping["current_root"]) / relative).resolve(strict=False), False


def _destination_binding_matches(path: Path, item: object) -> bool:
    expected = getattr(item, "destination_binding", None)
    if expected is None:
        return False
    component = getattr(item, "component", None)
    binding_path = path.parent if component == "config" else path
    try:
        actual = read_storage_binding(binding_path)
    except StorageBindingError:
        return False
    return storage_bindings_match(actual, expected)


def _inspect_one(
    path: Path, project_root: Path, project_uuid: str | None
) -> dict[str, Any]:
    raw = path.read_bytes()
    sha256 = hashlib.sha256(raw).hexdigest()
    finding: dict[str, Any] = {
        "path": path.relative_to(project_root).as_posix(),
        "sha256": sha256,
        "size": len(raw),
    }
    try:
        journal = inspect_storage_migration(path)
    except (StorageMigrationError, OSError) as exc:
        finding.update(
            {
                "classification": "unknown/malformed",
                "state": "invalid",
                "error": str(exc),
            }
        )
        return finding
    try:
        current_raw = path.read_bytes()
    except OSError:
        current_raw = None
    if current_raw != raw:
        finding.update(
            {
                "classification": "unknown/malformed",
                "state": "invalid",
                "error": "journal bytes changed during inspection",
            }
        )
        return finding
    if not isinstance(journal, StorageMigrationJournal):
        finding.update(
            {
                "classification": "unknown/malformed",
                "state": "manual-intervention",
                "schema_version": 3,
            }
        )
        return finding

    tools = sorted({str(item.tool_name) for item in journal.items})
    ownership_errors: list[str] = []
    for item in journal.items:
        for field in ("source_binding", "destination_binding"):
            binding = getattr(item, field)
            if (
                binding is None
                or binding.tool != item.tool_name
                or binding.project_uuid != journal.project_uuid
            ):
                ownership_errors.append(
                    f"item {item.item_id} {field} disagrees with journal identity"
                )
    if not journal.items or ownership_errors:
        ownership = "unknown/malformed"
    elif len(tools) > 1:
        ownership = "mixed"
    elif tools == ["releaseledger"]:
        ownership = "releaseledger-only"
    else:
        ownership = "foreign-only"

    item_rows: list[dict[str, Any]] = []
    any_destination = False
    historical_root = journal.project_root or Path()
    for index, item in enumerate(journal.items):
        source = Path(item.source)
        destination = Path(item.destination)
        any_destination = any_destination or destination.exists()
        stage_path = getattr(item, "stage_path", None)
        backup_path = getattr(item, "backup_path", None)
        source_binding = getattr(item, "source_binding", None)
        destination_binding = getattr(item, "destination_binding", None)
        root_map_required = historical_root.resolve(
            strict=False
        ) != project_root.resolve(strict=False) and any(
            candidate.is_absolute()
            and candidate.is_relative_to(historical_root.resolve(strict=False))
            for candidate in (source, destination)
        )
        item_rows.append(
            {
                "item_index": index,
                "item_id": item.item_id,
                "component": item.component,
                "tool": item.tool_name,
                "mount": item.mount_name,
                "storage": getattr(source_binding, "storage", None),
                "strategy": item.strategy,
                "source": str(source),
                "destination": str(destination),
                "source_binding": _mapping_fields(source_binding),
                "destination_binding": _mapping_fields(destination_binding),
                "source_evidence": _hash_path(source),
                "destination_evidence": _hash_path(destination),
                "source_exists": source.exists(),
                "destination_exists": destination.exists(),
                "source_under_historical_root": not source.is_absolute()
                or source.is_relative_to(historical_root),
                "destination_under_historical_root": not destination.is_absolute()
                or destination.is_relative_to(historical_root),
                "root_map_required": root_map_required,
                "stage_path": None if stage_path is None else str(stage_path),
                "stage_evidence": None
                if stage_path is None
                else _hash_path(stage_path),
                "backup_path": None if backup_path is None else str(backup_path),
                "backup_evidence": None
                if backup_path is None
                else _hash_path(backup_path),
            }
        )

    phase = journal.phase
    if ownership == "unknown/malformed":
        state = "manual-intervention"
    elif phase == "complete":
        state = "completed"
    elif phase == "rolled-back":
        state = "rolled-back"
    elif phase == "failed" or phase in {
        "planned",
        "staging",
        "copying",
        "activating",
        "rolling-back",
    }:
        state = (
            "failed-partial"
            if (journal.items_completed or 0) > 0 or any_destination
            else "failed-not-started"
        )
    else:
        state = "manual-intervention"
    if ownership == "mixed":
        state = "manual-intervention"

    finding.update(
        {
            "classification": ownership,
            "state": state,
            "schema_version": journal.schema_version,
            "migration_id": journal.migration_id,
            "phase": journal.phase,
            "project_uuid": journal.project_uuid,
            "historical_project_root": str(journal.project_root or ""),
            "mode": journal.mode,
            "verify": journal.verify,
            "error": journal.error,
            "items_completed": journal.items_completed,
            "source_removed": journal.source_removed,
            "item_count": len(journal.items),
            "tools": tools,
            "ownership_errors": ownership_errors,
            "items": item_rows,
        }
    )
    if project_uuid is not None and journal.project_uuid != project_uuid:
        finding["identity_mismatch"] = True
    return finding


def inspect_journals(project_root: Path) -> dict[str, Any]:
    root = project_root.resolve()
    context = discover_releaseledger_context(root)
    findings: list[dict[str, Any]] = []
    journal_root = root / ".ledger" / "migrations"
    if journal_root.is_symlink() or (
        journal_root.exists() and not journal_root.is_dir()
    ):
        evidence = (
            str(journal_root.readlink()).encode()
            if journal_root.is_symlink()
            else journal_root.read_bytes()
            if journal_root.is_file()
            else b""
        )
        findings.append(
            {
                "path": journal_root.relative_to(root).as_posix(),
                "classification": "unknown/malformed",
                "state": "invalid",
                "error": "migration journal root is a symlink or non-directory",
                "sha256": hashlib.sha256(evidence).hexdigest(),
            }
        )
    else:
        for path in context.journal_paths:
            if path.is_symlink():
                findings.append(
                    {
                        "path": path.relative_to(root).as_posix(),
                        "classification": "unknown/malformed",
                        "state": "invalid",
                        "error": "journal path is a symlink",
                        "sha256": hashlib.sha256(
                            str(path.readlink()).encode()
                        ).hexdigest(),
                    }
                )
            elif path.is_file():
                findings.append(
                    _inspect_one(
                        path,
                        root,
                        context.manifest.project_uuid if context.manifest else None,
                    )
                )
            else:
                try:
                    metadata = str(path.lstat().st_mode).encode()
                except OSError:
                    metadata = b"missing"
                findings.append(
                    {
                        "path": path.relative_to(root).as_posix(),
                        "classification": "unknown/malformed",
                        "state": "invalid",
                        "error": "journal path is not a regular file",
                        "sha256": hashlib.sha256(metadata).hexdigest(),
                    }
                )
    digest_payload = [
        {"path": row["path"], "sha256": row.get("sha256")} for row in findings
    ]
    digest = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(digest_payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )
    failed = [
        row
        for row in findings
        if row.get("state")
        in {"failed-not-started", "failed-partial", "manual-intervention", "invalid"}
    ]
    return {
        "tool": "releaseledger",
        "project_root": str(root),
        "journal_count": len(findings),
        "failed_journal_count": len(failed),
        "journal_state": "failed-history-present" if failed else "no-failed-history",
        "journal_set_sha256": digest,
        "journals": findings,
    }


def _already_satisfied(
    journal: object, mapping: Mapping[str, str] | None, root: Path
) -> tuple[bool, list[dict[str, Any]], bool]:
    historical_root = getattr(journal, "project_root", None) or root
    items = getattr(journal, "items", ())
    evidence: list[dict[str, Any]] = []
    map_needed = False
    all_satisfied = bool(items)
    for item in items:
        source, source_needs_map = _resolve_evidence_path(
            Path(item.source), historical_root, root, mapping
        )
        destination, dest_needs_map = _resolve_evidence_path(
            Path(item.destination), historical_root, root, mapping
        )
        map_needed = map_needed or source_needs_map or dest_needs_map
        matched = False
        source_hash = _hash_path(source) if source is not None else None
        destination_hash = _hash_path(destination) if destination is not None else None
        if (
            item.strategy == "copy"
            and source is not None
            and destination is not None
            and source_hash is not None
            and source_hash == destination_hash
            and _destination_binding_matches(destination, item)
        ):
            matched = True
        all_satisfied = all_satisfied and matched
        evidence.append(
            {
                "item_id": item.item_id,
                "source_path": None if source is None else str(source),
                "destination_path": None if destination is None else str(destination),
                "source_fingerprint": source_hash,
                "destination_fingerprint": destination_hash,
                "binding_matches": bool(
                    destination is not None
                    and _destination_binding_matches(destination, item)
                ),
                "already_satisfied": matched,
                "root_map_required": source_needs_map or dest_needs_map,
            }
        )
    return all_satisfied, evidence, map_needed


def build_journal_recovery_plan(
    project_root: Path, inputs: Mapping[str, object]
) -> dict[str, Any]:
    root = project_root.resolve()
    unknown = set(inputs) - {"root_map"}
    if unknown:
        raise PlanError(
            "Unknown journal plan inputs.",
            code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
            details={"keys": sorted(unknown)},
        )
    context = discover_releaseledger_context(root)
    project_uuid = (
        context.manifest.project_uuid if context.manifest is not None else None
    )
    root_map = _load_root_map(inputs.get("root_map"), root, project_uuid)
    findings = inspect_journals(root)["journals"]
    plan_rows: list[dict[str, Any]] = []
    blockers: list[dict[str, Any]] = []
    warnings: list[str] = []
    for finding in findings:
        path = root / str(finding["path"])
        try:
            journal = inspect_storage_migration(path)
        except (StorageMigrationError, OSError) as exc:
            blockers.append(
                {
                    "code": "RELEASELEDGER_JOURNAL_INVALID",
                    "path": finding["path"],
                    "message": str(exc),
                }
            )
            plan_rows.append(
                {
                    "path": finding["path"],
                    "sha256": finding.get("sha256"),
                    "action": "manual-intervention",
                    "evidence": [],
                }
            )
            continue
        if not isinstance(journal, StorageMigrationJournal):
            blockers.append(
                {
                    "code": "RELEASELEDGER_JOURNAL_MANUAL_INTERVENTION",
                    "path": finding["path"],
                    "message": (
                        "Schema-3 recovery is outside the Releaseledger legacy "
                        "journal planner."
                    ),
                }
            )
            plan_rows.append(
                {
                    "path": finding["path"],
                    "sha256": finding.get("sha256"),
                    "action": "manual-intervention",
                    "evidence": [],
                }
            )
            continue
        historical_root = journal.project_root or root
        mapping = _root_mapping(root_map, historical_root)
        satisfied, evidence, map_needed = _already_satisfied(journal, mapping, root)
        if finding.get("classification") == "foreign-only" or finding.get("state") in {
            "completed",
            "rolled-back",
        }:
            action = "preserve"
        elif finding.get("classification") != "releaseledger-only":
            action = "manual-intervention"
        elif map_needed:
            action = "manual-intervention"
            finding["root_map_required"] = True
            finding["manual_reason"] = (
                "historical absolute root requires an explicit reviewed root map"
            )
        elif satisfied:
            action = "already-satisfied"
        else:
            action = "manual-intervention"
        if action == "manual-intervention":
            warnings.append(
                f"{finding['path']}: schema-2 journal requires manual intervention"
            )
        plan_rows.append(
            {
                "path": finding["path"],
                "sha256": finding.get("sha256"),
                "migration_id": finding.get("migration_id"),
                "classification": finding.get("classification"),
                "state": finding.get("state"),
                "action": action,
                "root_map_required": map_needed,
                "evidence": evidence,
            }
        )
    manifest_fingerprint = fingerprint_paths(root, (context.manifest_path,))
    unsigned: dict[str, Any] = {
        "schema": JOURNAL_PLAN_SCHEMA,
        "tool": "releaseledger",
        "project_root": str(root),
        "project_uuid": project_uuid,
        "manifest_fingerprint": manifest_fingerprint,
        "root_map": root_map,
        "root_map_path": None if root_map is None else root_map["path"],
        "journal_set_sha256": inspect_journals(root)["journal_set_sha256"],
        "journals": plan_rows,
        "blockers": blockers,
        "warnings": sorted(set(warnings)),
        "requested_policy": "preserve-or-proven-already-satisfied",
    }
    plan_id = hashlib.sha256(
        json.dumps(
            unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
    ).hexdigest()
    return {**unsigned, "plan_id": plan_id}


def apply_journal_recovery_plan(recovery_plan: Mapping[str, Any]) -> dict[str, Any]:
    root = Path(str(recovery_plan.get("project_root", ""))).resolve()
    plan_id = recovery_plan.get("plan_id")
    if not isinstance(plan_id, str):
        raise ApplyError(
            "Journal plan has no plan ID.", code="RELEASELEDGER_JOURNAL_INVALID"
        )
    try:
        with MigrationLock(root, plan_id):
            return _apply_journal_recovery_plan_locked(recovery_plan)
    except StorageMigrationError as exc:
        raise ApplyError(str(exc), code=exc.code) from exc


def _apply_journal_recovery_plan_locked(
    recovery_plan: Mapping[str, Any],
) -> dict[str, Any]:
    if recovery_plan.get("schema") != JOURNAL_PLAN_SCHEMA:
        raise ApplyError(
            "Unsupported Releaseledger journal plan.",
            code="RELEASELEDGER_JOURNAL_INVALID",
        )
    root = Path(str(recovery_plan.get("project_root", ""))).resolve()
    plan_id = recovery_plan.get("plan_id")
    if not isinstance(plan_id, str):
        raise ApplyError(
            "Journal plan has no plan ID.", code="RELEASELEDGER_JOURNAL_INVALID"
        )
    unsigned = {key: value for key, value in recovery_plan.items() if key != "plan_id"}
    expected_id = hashlib.sha256(
        json.dumps(
            unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
    ).hexdigest()
    if expected_id != plan_id:
        raise ApplyError(
            "Journal plan contents do not match its ID.",
            code="RELEASELEDGER_JOURNAL_INVALID",
        )
    if recovery_plan.get("blockers"):
        raise ApplyError(
            "Journal recovery plan contains blockers.",
            code="RELEASELEDGER_JOURNAL_MANUAL_INTERVENTION",
        )
    rebuilt = build_journal_recovery_plan(
        root,
        {"root_map": recovery_plan.get("root_map_path")}
        if recovery_plan.get("root_map_path")
        else {},
    )
    if rebuilt.get("plan_id") != plan_id:
        raise ApplyError(
            "Journal evidence changed after planning.",
            code="RELEASELEDGER_JOURNAL_EVIDENCE_STALE",
            details={"planned_id": plan_id, "current_id": rebuilt.get("plan_id")},
        )

    receipt_dir = (
        root / ".ledgermigrate" / "providers" / "releaseledger" / "journal-recovery"
    )
    receipt_path = receipt_dir / f"{plan_id}.json"
    receipt: dict[str, Any] = {
        "schema": "ledgermigrate.releaseledger.journal-recovery-receipt.v1",
        "plan_id": plan_id,
        "project_uuid": recovery_plan.get("project_uuid"),
        "journal_set_sha256": recovery_plan.get("journal_set_sha256"),
        "root_map": recovery_plan.get("root_map"),
        "actions": recovery_plan.get("journals", []),
        "original_journals_modified": False,
        "unresolved": [
            row
            for row in recovery_plan.get("journals", [])
            if isinstance(row, Mapping) and row.get("action") == "manual-intervention"
        ],
    }
    serialized = (
        json.dumps(receipt, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    )
    if receipt_path.exists():
        if (
            receipt_path.is_symlink()
            or receipt_path.read_text(encoding="utf-8") != serialized
        ):
            raise ApplyError(
                "Journal recovery receipt conflicts with existing evidence.",
                code="RELEASELEDGER_RECEIPT_CONFLICT",
            )
        return {
            "status": "already_applied",
            "plan_id": plan_id,
            "receipt_path": str(receipt_path),
            "original_journals_modified": False,
        }
    receipt_dir.mkdir(parents=True, exist_ok=True)
    from ledgercore.atomic import atomic_create_text

    atomic_create_text(receipt_path, serialized)
    return {
        "status": "applied",
        "plan_id": plan_id,
        "receipt_path": str(receipt_path),
        "original_journals_modified": False,
        "unresolved_count": len(receipt["unresolved"]),
    }


def verify_journal_recovery(project_root: Path) -> dict[str, Any]:
    report = inspect_journals(project_root)
    root = Path(project_root).resolve()
    receipt_dir = (
        root / ".ledgermigrate" / "providers" / "releaseledger" / "journal-recovery"
    )
    receipts: list[str] = []
    stale: list[str] = []
    covered_paths: set[str] = set()
    if receipt_dir.is_dir() and not receipt_dir.is_symlink():
        for path in sorted(receipt_dir.glob("*.json")):
            try:
                receipt = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                stale.append(path.name)
                continue
            if (
                not isinstance(receipt, dict)
                or receipt.get("schema")
                != "ledgermigrate.releaseledger.journal-recovery-receipt.v1"
                or path.stem != receipt.get("plan_id")
            ):
                stale.append(path.name)
                continue
            receipts.append(path.name)
            if receipt.get("journal_set_sha256") != report["journal_set_sha256"]:
                stale.append(path.name)
                continue
            for row in receipt.get("actions", []):
                if (
                    isinstance(row, Mapping)
                    and row.get("action") == "already-satisfied"
                    and isinstance(row.get("path"), str)
                ):
                    covered_paths.add(row["path"])

    relevant_failed = [
        row
        for row in report["journals"]
        if row.get("state")
        in {"failed-not-started", "failed-partial", "manual-intervention", "invalid"}
        and row.get("classification") != "foreign-only"
    ]
    unresolved = [
        row
        for row in relevant_failed
        if row.get("classification") != "releaseledger-only"
        or row.get("path") not in covered_paths
    ]
    return {
        **report,
        "recovery_receipts": receipts,
        "stale_recovery_receipts": stale,
        "unresolved_relevant_journals": [row.get("path") for row in unresolved],
        "recovery_resolved": not unresolved and not stale,
    }
