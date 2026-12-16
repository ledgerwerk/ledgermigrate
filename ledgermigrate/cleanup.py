from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import tomllib
from ledgercore.atomic import atomic_create_text, atomic_write_text
from ledgercore.errors import StorageMigrationError
from ledgercore.migration import MigrationLock

from .errors import ApplyError, PlanError
from .fingerprints import fingerprint_paths

CLEANUP_PLAN_SCHEMA = "ledgermigrate.cleanup-plan.v1"
CLEANUP_RECEIPT_SCHEMA = "ledgermigrate.cleanup-receipt.v1"


def _content_fingerprint(path: Path) -> str:
    if path.is_symlink():
        raise PlanError(
            f"Cleanup refuses a symbolic link: {path}",
            code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
        )
    if not path.exists():
        return "missing"
    digest = hashlib.sha256()
    if path.is_file():
        digest.update(path.read_bytes())
    elif path.is_dir():
        for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
            if child.is_symlink():
                raise PlanError(
                    f"Cleanup refuses a symbolic link: {child}",
                    code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                )
            digest.update(child.relative_to(path).as_posix().encode())
            digest.update(b"\0")
            if child.is_file():
                digest.update(child.read_bytes())
    else:
        raise PlanError(
            f"Cleanup path is not a regular file or directory: {path}",
            code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
        )
    return "sha256:" + digest.hexdigest()


def bound_fingerprint(project_root: Path, paths: Sequence[Path]) -> str:
    root = project_root.resolve()
    internal: list[Path] = []
    external: list[Path] = []
    for path in paths:
        resolved = path.resolve(strict=False)
        try:
            resolved.relative_to(root)
        except ValueError:
            external.append(resolved)
        else:
            internal.append(resolved)
    project_fingerprint = fingerprint_paths(root, internal)
    if not external:
        return project_fingerprint
    payload = {
        "project": project_fingerprint,
        "external": {
            str(path): _content_fingerprint(path)
            for path in sorted(external, key=lambda item: item.as_posix())
        },
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return "sha256:" + digest


def _json_file(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    if path.is_symlink() or not path.is_file():
        return None, None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None, None
    return (
        (payload, hashlib.sha256(path.read_bytes()).hexdigest())
        if isinstance(payload, dict)
        else (None, None)
    )


def _generic_migration_receipt(
    root: Path, provider_receipt_path: Path, tool: str, plan_id: object
) -> tuple[Path | None, str | None]:
    receipt_dir = root / ".ledgermigrate" / "receipts"
    if receipt_dir.is_symlink() or not receipt_dir.is_dir():
        return None, None
    for path in sorted(receipt_dir.glob("*.toml")):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            receipt = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
            continue
        linked_path = receipt.get("provider_receipt_path")
        if (
            receipt.get("tool") == tool
            and receipt.get("status") == "applied"
            and receipt.get("plan_id") == plan_id
            and isinstance(linked_path, str)
            and linked_path
            and Path(linked_path).resolve(strict=False)
            == provider_receipt_path.resolve(strict=False)
        ):
            return path, hashlib.sha256(path.read_bytes()).hexdigest()
    return None, None


def _doctor_check(provider: Any, root: Path) -> dict[str, Any]:
    command = list(provider.doctor_command)
    try:
        result = subprocess.run(
            command,
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        return {"status": "failed", "command": command, "error": str(exc)}
    evidence = {
        "status": "failed",
        "command": command,
        "returncode": result.returncode,
        "stdout_sha256": hashlib.sha256(result.stdout.encode()).hexdigest(),
        "stderr_sha256": hashlib.sha256(result.stderr.encode()).hexdigest(),
    }
    if result.returncode == 0:
        try:
            provider.validate_doctor_output(result.stdout)
        except (TypeError, ValueError, RuntimeError) as exc:
            evidence["error"] = str(exc)
        else:
            evidence["status"] = "passed"
    return evidence


def _plan_id(payload: Mapping[str, Any]) -> str:
    unsigned = {key: value for key, value in payload.items() if key != "plan_id"}
    return hashlib.sha256(
        json.dumps(
            unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
    ).hexdigest()


def _safe_directory_chain(root: Path, path: Path) -> bool:
    current = path
    while current != root:
        if current.is_symlink() or (current.exists() and not current.is_dir()):
            return False
        if current.parent == current:
            return False
        current = current.parent
    return not root.is_symlink()


def _check_source_overlaps(
    sources: Sequence[Path], blockers: list[dict[str, Any]]
) -> None:
    for index, path in enumerate(sources):
        for other in sources[index + 1 :]:
            if path == other or path in other.parents or other in path.parents:
                blockers.append(
                    {
                        "code": "LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                        "message": (
                            "Cleanup source paths overlap; enumerate only "
                            "individually owned paths."
                        ),
                    }
                )


def build_cleanup_plan(
    provider: Any,
    *,
    project_root: Path,
    migration_receipt: Path,
    source_paths: Sequence[Path],
    target_paths: Sequence[Path],
    blockers: Sequence[Mapping[str, Any]] = (),
    inputs: Mapping[str, object] | None = None,
) -> dict[str, Any]:
    root = project_root.resolve()
    receipt_path = migration_receipt.expanduser()
    if not receipt_path.is_absolute():
        receipt_path = root / receipt_path
    receipt_path = receipt_path.absolute()
    plan_blockers = [dict(blocker) for blocker in blockers]
    if inputs:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                "message": (
                    "Cleanup plans do not accept caller-supplied policy overrides."
                ),
            }
        )

    detection = provider.verify_local(root)
    if detection.status != "current":
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
                "message": "The provider does not verify the current target format.",
            }
        )

    provider_receipt, provider_receipt_hash = _json_file(receipt_path)
    if provider_receipt is None or provider_receipt_hash is None:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
                "path": str(receipt_path),
                "message": "A valid provider migration receipt is required.",
            }
        )
        provider_receipt = {}
    if provider_receipt.get("source_preserved") is not True:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
                "message": (
                    "The provider receipt does not prove that the legacy source "
                    "was retained."
                ),
            }
        )

    migration_plan_id = provider_receipt.get("plan_id")
    generic_receipt_path, generic_receipt_hash = _generic_migration_receipt(
        root, receipt_path, provider.name, migration_plan_id
    )
    if generic_receipt_path is None:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
                "message": (
                    "The applied Ledgermigrate receipt linked to this provider "
                    "receipt was not found."
                ),
            }
        )

    source_rows: list[dict[str, str]] = []
    normalized_sources: list[Path] = []
    for raw_path in source_paths:
        path = raw_path if raw_path.is_absolute() else root / raw_path
        path = path.absolute()
        try:
            relative = path.resolve(strict=False).relative_to(root)
        except ValueError:
            plan_blockers.append(
                {
                    "code": "LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                    "path": str(path),
                    "message": "Cleanup source paths must remain inside the project.",
                }
            )
            continue
        if path == root or path.is_symlink() or not path.exists():
            plan_blockers.append(
                {
                    "code": "LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                    "path": relative.as_posix(),
                    "message": "A listed legacy source is missing or unsafe.",
                }
            )
            continue
        try:
            content_hash = _content_fingerprint(path)
        except PlanError as exc:
            plan_blockers.append(
                {"code": exc.code, "path": relative.as_posix(), "message": str(exc)}
            )
            continue
        source_rows.append(
            {"path": relative.as_posix(), "content_fingerprint": content_hash}
        )
        normalized_sources.append(path)
    _check_source_overlaps(normalized_sources, plan_blockers)
    try:
        source_fingerprint = bound_fingerprint(root, normalized_sources)
    except PlanError as exc:
        source_fingerprint = ""
        plan_blockers.append(
            {"code": "LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT", "message": str(exc)}
        )
    expected_source = provider_receipt.get("legacy_source_fingerprint")
    if not isinstance(expected_source, str) or source_fingerprint != expected_source:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                "message": "Legacy source bytes no longer match the migration receipt.",
            }
        )

    try:
        target_fingerprint = bound_fingerprint(root, target_paths)
    except PlanError as exc:
        target_fingerprint = ""
        plan_blockers.append(
            {"code": "LEDGERMIGRATE_CLEANUP_TARGET_DRIFT", "message": str(exc)}
        )
    expected_target = provider_receipt.get("output_fingerprint_at_apply")
    if not isinstance(expected_target, str) or target_fingerprint != expected_target:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_TARGET_DRIFT",
                "message": (
                    "The current target differs from the verified migration result."
                ),
            }
        )

    doctor = _doctor_check(provider, root)
    if doctor["status"] != "passed":
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
                "message": "The current product doctor did not pass.",
                "doctor": doctor,
            }
        )

    backup_root = (
        root
        / ".ledgermigrate"
        / "backups"
        / provider.name
        / "cleanup"
        / str(migration_plan_id)
    )
    cleanup_receipt_dir = root / ".ledgermigrate" / "cleanup" / provider.name
    if not _safe_directory_chain(root, backup_root.parent) or not _safe_directory_chain(
        root, cleanup_receipt_dir
    ):
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
                "message": "Cleanup backup or receipt path has an unsafe parent.",
            }
        )
    try:
        receipt_path.relative_to(root)
    except ValueError:
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
                "message": "The provider receipt must be inside the project.",
            }
        )
    if backup_root.exists() or backup_root.is_symlink():
        plan_blockers.append(
            {
                "code": "LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
                "path": str(backup_root),
                "message": "Cleanup backup destination already exists.",
            }
        )
    unsigned: dict[str, Any] = {
        "schema": CLEANUP_PLAN_SCHEMA,
        "tool": provider.name,
        "project_root": str(root),
        "migration_plan_id": migration_plan_id,
        "provider_receipt": str(receipt_path),
        "provider_receipt_sha256": provider_receipt_hash,
        "migration_receipt": None
        if generic_receipt_path is None
        else str(generic_receipt_path),
        "migration_receipt_sha256": generic_receipt_hash,
        "source_fingerprint": source_fingerprint,
        "target_fingerprint": target_fingerprint,
        "doctor": {"status": doctor["status"], "command": doctor["command"]},
        "sources": source_rows,
        "target_paths": [str(path) for path in target_paths],
        "backup_root": str(backup_root),
        "inputs": {},
        "blockers": plan_blockers,
    }
    return {**unsigned, "plan_id": _plan_id(unsigned)}


def apply_cleanup_plan(
    provider: Any, cleanup_plan: Mapping[str, Any], *, confirmation: str
) -> dict[str, Any]:
    root_value = cleanup_plan.get("project_root")
    plan_id = cleanup_plan.get("plan_id")
    if not isinstance(root_value, str) or not isinstance(plan_id, str):
        raise ApplyError(
            "Cleanup plan is incomplete.", code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED"
        )
    root = Path(root_value).resolve()
    try:
        with MigrationLock(root, plan_id):
            return _apply_cleanup_plan_locked(
                provider,
                cleanup_plan,
                confirmation=confirmation,
            )
    except StorageMigrationError as exc:
        raise ApplyError(str(exc), code=exc.code) from exc


def _resume_prepared_cleanup(
    provider: Any,
    cleanup_plan: Mapping[str, Any],
    root: Path,
    receipt_path: Path,
    receipt: Mapping[str, Any],
) -> dict[str, Any]:
    plan_id = str(cleanup_plan["plan_id"])
    backup_root = Path(str(cleanup_plan["backup_root"]))
    sources = cleanup_plan.get("sources")
    backups = receipt.get("backups")
    if (
        receipt.get("schema") != CLEANUP_RECEIPT_SCHEMA
        or receipt.get("status") != "prepared"
        or receipt.get("plan_id") != plan_id
        or receipt.get("backup_root") != str(backup_root)
        or receipt.get("target_fingerprint") != cleanup_plan.get("target_fingerprint")
        or receipt.get("target_paths") != cleanup_plan.get("target_paths")
        or not isinstance(sources, list)
        or not isinstance(backups, list)
        or len(sources) != len(backups)
    ):
        raise ApplyError(
            "Prepared cleanup receipt does not match the reviewed plan.",
            code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
        )

    for source_row, backup_row in zip(sources, backups, strict=True):
        if (
            not isinstance(source_row, Mapping)
            or not isinstance(backup_row, Mapping)
            or source_row.get("path") != backup_row.get("path")
            or source_row.get("content_fingerprint")
            != backup_row.get("content_fingerprint")
        ):
            raise ApplyError(
                "Prepared cleanup backup evidence is malformed.",
                code="LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
            )
        relative = Path(str(source_row["path"]))
        source = root / relative
        backup = backup_root / relative
        expected = source_row["content_fingerprint"]
        if backup.is_symlink() or _content_fingerprint(backup) != expected:
            raise ApplyError(
                "Prepared cleanup backup is missing or changed.",
                code="LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
                details={"path": str(backup)},
            )
        if source.is_symlink():
            raise ApplyError(
                "Cleanup source became a symbolic link.",
                code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                details={"path": str(source)},
            )
        if source.exists() and _content_fingerprint(source) != expected:
            raise ApplyError(
                "Cleanup source changed after cleanup began.",
                code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                details={"path": str(source)},
            )

    receipt_path_value = cleanup_plan.get("provider_receipt")
    expected_receipt_hash = cleanup_plan.get("provider_receipt_sha256")
    migration_path_value = cleanup_plan.get("migration_receipt")
    expected_migration_hash = cleanup_plan.get("migration_receipt_sha256")
    for path_value, expected_hash in (
        (receipt_path_value, expected_receipt_hash),
        (migration_path_value, expected_migration_hash),
    ):
        if not isinstance(path_value, str) or not isinstance(expected_hash, str):
            raise ApplyError(
                "Migration receipt evidence is incomplete.",
                code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
            )
        path = Path(path_value)
        if (
            path.is_symlink()
            or not path.is_file()
            or hashlib.sha256(path.read_bytes()).hexdigest() != expected_hash
        ):
            raise ApplyError(
                "Migration receipt changed after cleanup began.",
                code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
            )

    target_paths = tuple(
        Path(str(item)) for item in cleanup_plan.get("target_paths", [])
    )
    if bound_fingerprint(root, target_paths) != cleanup_plan.get("target_fingerprint"):
        raise ApplyError(
            "Current target changed after cleanup began.",
            code="LEDGERMIGRATE_CLEANUP_TARGET_DRIFT",
        )
    if provider.verify_local(root).status != "current":
        raise ApplyError(
            "Current target is no longer verified.",
            code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
        )
    doctor = _doctor_check(provider, root)
    if doctor["status"] != "passed":
        raise ApplyError(
            "The current product doctor did not pass before source removal.",
            code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
            details={"doctor": doctor},
        )
    fresh = provider.build_cleanup_plan(
        project_root=root,
        migration_receipt=Path(str(receipt_path_value)),
        inputs={},
    )
    if any(
        isinstance(blocker, Mapping)
        and blocker.get("code") == "LEDGERMIGRATE_CLEANUP_JOURNAL_BLOCKED"
        for blocker in fresh.get("blockers", [])
    ):
        raise ApplyError(
            "Unresolved migration journals block cleanup resumption.",
            code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
        )

    for source_row in sources:
        source = root / str(source_row["path"])
        if source.exists():
            if source.is_dir():
                shutil.rmtree(source)
            else:
                source.unlink()
    completed = dict(receipt)
    completed["status"] = "applied"
    completed["doctor"] = doctor
    completed["removed_sources"] = [row["path"] for row in backups]
    atomic_write_text(
        receipt_path,
        json.dumps(completed, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
    )
    return {
        "status": "applied",
        "plan_id": plan_id,
        "receipt_path": str(receipt_path),
        "backups": backups,
        "resumed": True,
    }


def _backup_cleanup_sources(
    root: Path, backup_root: Path, sources: list[Any]
) -> list[dict[str, str]]:
    backed_up: list[dict[str, str]] = []
    for source in sources:
        if not isinstance(source, Mapping) or not isinstance(source.get("path"), str):
            raise ApplyError(
                "Cleanup source list is malformed.",
                code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
            )
        relative = Path(source["path"])
        source_path = root / relative
        backup_path = backup_root / relative
        if source_path.is_symlink() or not source_path.exists():
            raise ApplyError(
                "Cleanup source is missing or unsafe.",
                code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                details={"path": str(source_path)},
            )
        content_hash = _content_fingerprint(source_path)
        if content_hash != source.get("content_fingerprint"):
            raise ApplyError(
                "Cleanup source changed after planning.",
                code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
                details={"path": str(source_path)},
            )
        if backup_path.is_symlink():
            raise ApplyError(
                "Cleanup backup path is unsafe.",
                code="LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
                details={"path": str(backup_path)},
            )
        if backup_path.exists() and _content_fingerprint(backup_path) != content_hash:
            if backup_path.is_dir():
                shutil.rmtree(backup_path)
            else:
                backup_path.unlink()
        if not backup_path.exists():
            backup_path.parent.mkdir(parents=True, exist_ok=True)
            if source_path.is_dir():
                shutil.copytree(source_path, backup_path, symlinks=True)
            else:
                shutil.copy2(source_path, backup_path)
        if _content_fingerprint(backup_path) != content_hash:
            raise ApplyError(
                "Cleanup backup does not match its source.",
                code="LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
                details={"path": str(source_path)},
            )
        backed_up.append(
            {"path": relative.as_posix(), "content_fingerprint": content_hash}
        )
    return backed_up


def _apply_cleanup_plan_locked(
    provider: Any, cleanup_plan: Mapping[str, Any], *, confirmation: str
) -> dict[str, Any]:
    if (
        cleanup_plan.get("schema") != CLEANUP_PLAN_SCHEMA
        or cleanup_plan.get("tool") != provider.name
    ):
        raise ApplyError(
            "Unsupported cleanup plan.", code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED"
        )
    plan_id = cleanup_plan.get("plan_id")
    if not isinstance(plan_id, str) or _plan_id(cleanup_plan) != plan_id:
        raise ApplyError(
            "Cleanup plan content does not match its ID.",
            code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
        )
    if confirmation != plan_id:
        raise ApplyError(
            "Cleanup requires the exact cleanup plan ID as confirmation.",
            code="LEDGERMIGRATE_CLEANUP_CONFIRMATION_MISMATCH",
        )
    if cleanup_plan.get("blockers"):
        raise ApplyError(
            "Cleanup plan contains blockers.",
            code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
        )

    root = Path(str(cleanup_plan["project_root"])).resolve()
    provider_receipt_path = Path(str(cleanup_plan["provider_receipt"]))
    receipt_dir = root / ".ledgermigrate" / "cleanup" / provider.name
    receipt_path = receipt_dir / f"{plan_id}.json"
    if receipt_path.is_symlink():
        raise ApplyError(
            "Cleanup receipt path is unsafe.",
            code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
        )
    if receipt_path.is_file():
        try:
            existing = json.loads(receipt_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ApplyError(
                "Cleanup receipt is invalid.",
                code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
            ) from exc
        if not isinstance(existing, dict) or existing.get("plan_id") != plan_id:
            raise ApplyError(
                "Cleanup receipt conflicts with the reviewed plan.",
                code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
            )
        if existing.get("status") == "prepared":
            return _resume_prepared_cleanup(
                provider, cleanup_plan, root, receipt_path, existing
            )
        if existing.get("status") == "applied":
            verification = verify_cleanup(provider, root)
            if not any(
                row.get("receipt") == receipt_path.name
                and row.get("status") == "verified"
                for row in verification["cleanups"]
            ):
                raise ApplyError(
                    "Cleanup receipt no longer verifies.",
                    code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
                )
            return {
                "status": "already_applied",
                "plan_id": plan_id,
                "receipt_path": str(receipt_path),
            }
        raise ApplyError(
            "Cleanup receipt has an unknown state.",
            code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
        )

    rebuilt = provider.build_cleanup_plan(
        project_root=root,
        migration_receipt=provider_receipt_path,
        inputs={},
    )
    if rebuilt.get("plan_id") != plan_id:
        raise ApplyError(
            "Cleanup evidence changed after planning.",
            code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
            details={"planned_id": plan_id, "current_id": rebuilt.get("plan_id")},
        )

    backup_root = Path(str(cleanup_plan["backup_root"]))
    if backup_root.is_symlink() or (backup_root.exists() and not backup_root.is_dir()):
        raise ApplyError(
            "Cleanup backup destination is unsafe.",
            code="LEDGERMIGRATE_CLEANUP_BACKUP_REQUIRED",
        )
    backup_root.mkdir(parents=True, exist_ok=True)
    sources = cleanup_plan.get("sources")
    if not isinstance(sources, list):
        raise ApplyError(
            "Cleanup source list is malformed.",
            code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
        )
    backed_up = _backup_cleanup_sources(root, backup_root, sources)

    current_sources = [root / str(row["path"]) for row in sources]
    if bound_fingerprint(root, current_sources) != cleanup_plan.get(
        "source_fingerprint"
    ):
        raise ApplyError(
            "Legacy source changed after backup creation.",
            code="LEDGERMIGRATE_CLEANUP_SOURCE_DRIFT",
        )
    current_targets = [Path(str(path)) for path in cleanup_plan.get("target_paths", [])]
    if bound_fingerprint(root, current_targets) != cleanup_plan.get(
        "target_fingerprint"
    ):
        raise ApplyError(
            "Current target changed before source removal.",
            code="LEDGERMIGRATE_CLEANUP_TARGET_DRIFT",
        )
    doctor = _doctor_check(provider, root)
    if doctor["status"] != "passed":
        raise ApplyError(
            "The current product doctor did not pass before source removal.",
            code="LEDGERMIGRATE_CLEANUP_VERIFY_REQUIRED",
            details={"doctor": doctor},
        )

    receipt_dir.mkdir(parents=True, exist_ok=True)
    prepared = {
        "schema": CLEANUP_RECEIPT_SCHEMA,
        "status": "prepared",
        "plan_id": plan_id,
        "tool": provider.name,
        "migration_plan_id": cleanup_plan.get("migration_plan_id"),
        "provider_receipt": cleanup_plan.get("provider_receipt"),
        "source_fingerprint_before_cleanup": cleanup_plan.get("source_fingerprint"),
        "target_fingerprint": cleanup_plan.get("target_fingerprint"),
        "target_paths": cleanup_plan.get("target_paths", []),
        "doctor": doctor,
        "backup_root": str(backup_root),
        "backups": backed_up,
        "removed_sources": [],
        "original_migration_evidence_modified": False,
    }
    atomic_create_text(
        receipt_path,
        json.dumps(prepared, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
    )
    result = _resume_prepared_cleanup(
        provider, cleanup_plan, root, receipt_path, prepared
    )
    result["resumed"] = False
    return result


def verify_cleanup(provider: Any, project_root: Path) -> dict[str, Any]:
    root = project_root.resolve()
    receipt_dir = root / ".ledgermigrate" / "cleanup" / provider.name
    results: list[dict[str, Any]] = []
    if receipt_dir.is_dir() and not receipt_dir.is_symlink():
        for path in sorted(receipt_dir.glob("*.json")):
            receipt, _digest = _json_file(path)
            if receipt is None or receipt.get("schema") != CLEANUP_RECEIPT_SCHEMA:
                results.append({"receipt": path.name, "status": "invalid"})
                continue
            backup_root = Path(str(receipt.get("backup_root", "")))
            backup_rows = receipt.get("backups", [])
            valid = isinstance(backup_rows, list) and receipt.get("status") == "applied"
            for row in backup_rows if isinstance(backup_rows, list) else []:
                if not isinstance(row, Mapping) or not isinstance(row.get("path"), str):
                    valid = False
                    continue
                source = root / row["path"]
                backup = backup_root / row["path"]
                try:
                    valid = valid and not source.exists() and not source.is_symlink()
                    valid = valid and _content_fingerprint(backup) == row.get(
                        "content_fingerprint"
                    )
                except PlanError:
                    valid = False
            try:
                target_fingerprint = bound_fingerprint(
                    root, tuple(Path(item) for item in receipt.get("target_paths", []))
                )
            except (PlanError, TypeError):
                target_fingerprint = ""
            valid = valid and target_fingerprint == receipt.get("target_fingerprint")
            results.append(
                {
                    "receipt": path.name,
                    "status": "verified" if valid else "stale-or-interrupted",
                    "backup_root": str(backup_root),
                }
            )
    provider_verification = provider.verify_local(root)
    doctor = _doctor_check(provider, root)
    ok = (
        all(row["status"] == "verified" for row in results)
        and provider_verification.status == "current"
        and doctor["status"] == "passed"
    )
    return {
        "tool": provider.name,
        "project_root": str(root),
        "cleanups": results,
        "provider_status": provider_verification.status,
        "doctor": doctor,
        "ok": ok,
    }
