from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import tomllib
import yaml
from ledgercore import (
    LedgerProjectLocator,
    StorageBinding,
    read_ledger_manifest,
    resolve_ledger_layout,
    write_ledger_manifest,
)
from ledgercore.atomic import atomic_write_text
from ledgercore.layout import ResolvedLedgerLayout
from ledgercore.manifest import (
    LedgerLocalOverrides,
    LedgerProjectManifest,
    LedgerRegistration,
    MountDefinition,
)
from ledgercore.storage_binding import (
    initialize_config_binding,
    read_storage_binding,
    write_storage_binding,
)

from ....errors import ApplyError, PlanError
from ....models import (
    ApplyResult,
    MigrationContext,
    ProviderPlanResult,
    StepApplyResult,
)
from ...common import read_yaml
from ..context import fingerprint_mounts

_STEP_ID = "taskledger-pre-meta-to-layout-4"
_TARGET_FORMAT = "taskledger:layout-4"
_CANONICAL_CONFIG = (
    "# Project-local Taskledger configuration.\n"
    "# Storage topology belongs to Ledgercore.\n"
    "config_version = 3\n"
)
_MOUNT_STORAGE: dict[str, Literal["project", "external", "user-data", "cache"]] = {
    "data": "project",
    "logs": "project",
    "runtime": "user-data",
    "indexes": "cache",
}


def _canonical_uuid(value: object, *, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a UUID string")
    parsed = UUID(value)
    normalized = str(parsed)
    if value != normalized:
        raise ValueError(f"{field} must use canonical lowercase UUID syntax")
    return normalized


def _read_config(path: Path) -> dict[str, Any]:
    try:
        value = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise PlanError(
            f"Unable to read legacy Taskledger config {path}: {exc}",
            code="TASKLEDGER_LEGACY_CONFIG_INVALID",
            details={"path": str(path)},
        ) from exc
    if not isinstance(value, dict):
        raise PlanError(
            f"Legacy Taskledger config is not a TOML table: {path}",
            code="TASKLEDGER_LEGACY_CONFIG_INVALID",
            details={"path": str(path)},
        )
    return value


def _manifest_path(project_root: Path) -> Path:
    return project_root / ".ledger" / "ledger.toml"


def _legacy_config_paths(project_root: Path) -> tuple[Path, ...]:
    candidates = (
        project_root / ".taskledger.toml",
        project_root / "taskledger.toml",
        project_root / ".taskledger" / "project.toml",
    )
    return tuple(path for path in candidates if path.is_file())


def _project_uuid_from_config(document: Mapping[str, Any], path: Path) -> str | None:
    raw = document.get("project_uuid")
    if raw is None:
        project = document.get("project")
        if isinstance(project, Mapping):
            raw = project.get("uuid")
    if raw is None:
        return None
    try:
        return _canonical_uuid(raw, field=f"{path}: project_uuid")
    except (ValueError, TypeError) as exc:
        raise PlanError(
            f"Legacy Taskledger config has an invalid project UUID: {path}",
            code="TASKLEDGER_LEGACY_UUID_INVALID",
            details={"path": str(path), "value": raw},
        ) from exc


def _configured_data_root(
    config_path: Path, document: Mapping[str, Any]
) -> Path | None:
    raw = document.get("taskledger_dir")
    if not isinstance(raw, str) or not raw.strip():
        return None
    expanded = Path(os.path.expandvars(raw)).expanduser()
    if not expanded.is_absolute():
        expanded = config_path.parent / expanded
    return expanded.resolve(strict=False)


def _proposed_manifest(
    project_root: Path,
    project_uuid: str,
    *,
    existing: LedgerProjectManifest | None = None,
) -> LedgerProjectManifest:
    registrations = {} if existing is None else dict(existing.ledgers)
    mounts = {
        name: MountDefinition(name, storage) for name, storage in _MOUNT_STORAGE.items()
    }
    registrations["taskledger"] = LedgerRegistration("taskledger", mounts)
    return LedgerProjectManifest(
        schema_version=3,
        project_uuid=project_uuid,
        project_name=(
            existing.project_name
            if existing is not None and existing.project_name
            else project_root.name
        ),
        ledgers=registrations,
    )


def _resolved_layout(
    project_root: Path, manifest: LedgerProjectManifest
) -> ResolvedLedgerLayout:
    locator = LedgerProjectLocator(
        project_root=project_root,
        config_root=(project_root / ".ledger").resolve(strict=False),
        manifest_path=_manifest_path(project_root),
        local_config_path=project_root / ".ledger" / "ledger.local.toml",
        source="canonical",
    )
    return resolve_ledger_layout(
        locator,
        manifest,
        "taskledger",
        local_overrides=LedgerLocalOverrides(schema_version=3, ledgers={}),
    )


def _target_mounts(
    project_root: Path,
    project_uuid: str,
    existing_manifest: LedgerProjectManifest | None,
) -> dict[str, Path]:
    proposed = _proposed_manifest(
        project_root, project_uuid, existing=existing_manifest
    )
    layout = _resolved_layout(project_root, proposed)
    return {name: mount.path for name, mount in layout.mounts.items()}


def _read_existing_manifest(
    project_root: Path, blockers: list[dict[str, Any]]
) -> LedgerProjectManifest | None:
    path = _manifest_path(project_root)
    if not path.is_file():
        return None
    try:
        manifest = read_ledger_manifest(path)
    except Exception as exc:  # noqa: BLE001
        blockers.append(
            {
                "code": "canonical_manifest_invalid",
                "path": str(path),
                "message": str(exc),
            }
        )
        return None
    if not isinstance(manifest, LedgerProjectManifest):
        blockers.append(
            {
                "code": "canonical_manifest_version_unsupported",
                "path": str(path),
                "schema_version": getattr(manifest, "schema_version", None),
            }
        )
        return None
    if "taskledger" in manifest.ledgers:
        blockers.append(
            {
                "code": "taskledger_registration_exists",
                "path": str(path),
                "message": (
                    "Taskledger registration exists without usable storage metadata."
                ),
            }
        )
    return manifest


def _tree_has_symlink(root: Path) -> Path | None:
    if root.is_symlink():
        return root
    if not root.is_dir():
        return None
    for path in sorted(root.rglob("*"), key=lambda item: item.as_posix()):
        if path.is_symlink():
            return path
    return None


def _tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in (root, *sorted(root.rglob("*"), key=lambda item: item.as_posix())):
        info = path.lstat()
        relative = "." if path == root else path.relative_to(root).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(info.st_mode).encode("ascii"))
        digest.update(b"\0")
        if path.is_symlink():
            digest.update(os.readlink(path).encode("utf-8"))
        elif path.is_file():
            with path.open("rb") as handle:
                while chunk := handle.read(1024 * 1024):
                    digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"


def _source_paths(
    project_root: Path,
    source_root: Path,
    mounts: Mapping[str, Path],
) -> dict[str, Path]:
    paths: dict[str, Path] = {"source_data": source_root}
    config_candidates = (
        project_root / ".taskledger.toml",
        project_root / "taskledger.toml",
        project_root / ".taskledger" / "project.toml",
    )
    paths.update(
        {f"legacy_config_{index}": path for index, path in enumerate(config_candidates)}
    )
    paths["ledger_manifest"] = _manifest_path(project_root)
    paths["ledger_local_config"] = project_root / ".ledger" / "ledger.local.toml"
    paths["canonical_taskledger_config"] = (
        project_root / ".ledger" / "taskledger" / "config.toml"
    )
    paths["canonical_taskledger_config_binding"] = (
        project_root / ".ledger" / "taskledger" / ".ledger-project.toml"
    )
    paths.update({f"target_{name}": path for name, path in mounts.items()})
    return paths


def _migration_state_blockers(project_root: Path) -> list[dict[str, str]]:
    blockers: list[dict[str, str]] = []
    for path in (
        project_root / ".ledgermigrate",
        project_root / ".ledgermigrate" / "journals",
        project_root / ".ledgermigrate" / "backups",
    ):
        if path.is_symlink() or (path.exists() and not path.is_dir()):
            blockers.append({"code": "migration_state_path_invalid", "path": str(path)})
    return blockers


def _assert_migration_state_dirs(project_root: Path) -> None:
    blockers = _migration_state_blockers(project_root)
    if blockers:
        raise ApplyError(
            "Taskledger migration state path is unsafe.",
            code="TASKLEDGER_PREMETA_STATE_PATH_INVALID",
            details={"blockers": blockers},
        )


def _existing_mount_blockers(
    mounts: Mapping[str, Path], *, project_root: Path, project_uuid: str
) -> list[dict[str, Any]]:
    blockers: list[dict[str, Any]] = []
    for name, path in mounts.items():
        if not (path.exists() or path.is_symlink()):
            continue
        if path.is_symlink() or not path.is_dir():
            blockers.append(
                {"code": "target_mount_invalid", "mount": name, "path": str(path)}
            )
            continue
        try:
            entries = tuple(path.iterdir())
        except OSError as exc:
            blockers.append(
                {
                    "code": "target_mount_unreadable",
                    "mount": name,
                    "path": str(path),
                    "error": str(exc),
                }
            )
            continue
        if name == "data":
            blockers.append(
                {
                    "code": "target_data_exists",
                    "path": str(path),
                    "project_root": str(project_root),
                }
            )
            continue
        if not entries:
            continue
        try:
            binding = read_storage_binding(path)
        except Exception as exc:  # noqa: BLE001
            blockers.append(
                {
                    "code": "target_mount_unbound",
                    "mount": name,
                    "path": str(path),
                    "message": str(exc),
                }
            )
            continue
        if (
            binding.project_uuid != project_uuid
            or binding.tool != "taskledger"
            or binding.mount != name
            or binding.storage != _MOUNT_STORAGE[name]
        ):
            blockers.append(
                {
                    "code": "target_mount_foreign",
                    "mount": name,
                    "path": str(path),
                    "actual_project_uuid": binding.project_uuid,
                    "actual_tool": binding.tool,
                    "actual_mount": binding.mount,
                    "actual_storage": binding.storage,
                }
            )
            continue
        unexpected = [
            entry for entry in entries if entry.name != ".ledger-project.toml"
        ]
        if unexpected:
            blockers.append(
                {
                    "code": "target_mount_not_empty",
                    "mount": name,
                    "path": str(path),
                    "entries": [str(entry) for entry in unexpected],
                }
            )
    return blockers


def _existing_config_blockers(
    project_root: Path, project_uuid: str
) -> list[dict[str, Any]]:
    config_dir = project_root / ".ledger" / "taskledger"
    if not (config_dir.exists() or config_dir.is_symlink()):
        return []
    if config_dir.is_symlink() or not config_dir.is_dir():
        return [{"code": "target_config_invalid", "path": str(config_dir)}]

    marker = config_dir / ".ledger-project.toml"
    if marker.is_symlink():
        return [{"code": "target_config_binding_invalid", "path": str(marker)}]
    entries = tuple(config_dir.iterdir())
    if not marker.is_file():
        if entries:
            return [
                {
                    "code": "target_config_unbound",
                    "path": str(config_dir),
                    "entries": [str(entry) for entry in entries],
                }
            ]
        return []
    try:
        binding = read_storage_binding(config_dir)
    except Exception as exc:  # noqa: BLE001
        return [
            {
                "code": "target_config_binding_invalid",
                "path": str(marker),
                "message": str(exc),
            }
        ]
    if (
        binding.project_uuid != project_uuid
        or binding.tool != "taskledger"
        or binding.mount != "config"
        or binding.storage != "project"
    ):
        return [
            {
                "code": "target_config_binding_foreign",
                "path": str(marker),
                "actual_project_uuid": binding.project_uuid,
                "actual_tool": binding.tool,
                "actual_mount": binding.mount,
                "actual_storage": binding.storage,
            }
        ]
    unexpected = [
        entry
        for entry in entries
        if entry.name not in {".ledger-project.toml", "config.toml"}
    ]
    if unexpected:
        return [
            {
                "code": "target_config_not_empty",
                "path": str(config_dir),
                "entries": [str(entry) for entry in unexpected],
            }
        ]
    return []


def _legacy_layout_version(source_root: Path) -> int | None:
    storage_path = source_root / "storage.yaml"
    if not storage_path.exists():
        return None
    value = read_yaml(storage_path)
    if value is None:
        raise PlanError(
            f"Invalid legacy Taskledger storage metadata: {storage_path}",
            code="TASKLEDGER_LEGACY_STORAGE_INVALID",
            details={"path": str(storage_path)},
        )
    raw = value.get("storage_layout_version")
    if not isinstance(raw, int) or isinstance(raw, bool):
        raise PlanError(
            "Legacy Taskledger storage metadata has no valid layout version: "
            f"{storage_path}",
            code="TASKLEDGER_LEGACY_STORAGE_INVALID",
            details={"path": str(storage_path)},
        )
    return raw


def _collision_paths(source_root: Path, selected_ref: str) -> list[str]:
    collisions: list[str] = []
    ledger_root = source_root / "ledgers" / selected_ref
    for name in ("tasks", "intros", "releases", "tombstones", "events"):
        root_path = source_root / name
        branch_path = ledger_root / name
        if not root_path.is_dir() or not branch_path.is_dir():
            continue
        root_files = {
            path.relative_to(root_path)
            for path in root_path.rglob("*")
            if path.is_file()
        }
        branch_files = {
            path.relative_to(branch_path)
            for path in branch_path.rglob("*")
            if path.is_file()
        }
        for relative in sorted(
            root_files & branch_files, key=lambda item: item.as_posix()
        ):
            root_bytes = (root_path / relative).read_bytes()
            branch_bytes = (branch_path / relative).read_bytes()
            if root_bytes != branch_bytes:
                collisions.append(str(root_path / relative))
    root_active = source_root / "active-task.yaml"
    branch_active = ledger_root / "active-task.yaml"
    if (
        root_active.is_file()
        and branch_active.is_file()
        and root_active.read_bytes() != branch_active.read_bytes()
    ):
        collisions.append(str(root_active))
    return collisions


def _discover_source_root(
    root: Path,
    configured_roots: Sequence[tuple[Path, Path]],
    explicit_source: object,
    blockers: list[dict[str, Any]],
) -> tuple[Path, str]:
    if explicit_source is not None:
        if not isinstance(explicit_source, (str, Path)):
            raise PlanError(
                "Taskledger source_data_root input must be a path.",
                code="TASKLEDGER_INVALID_SOURCE_INPUT",
            )
        source_root = Path(explicit_source).expanduser().absolute()
        if source_root.is_symlink() or not source_root.is_dir():
            raise PlanError(
                f"Taskledger source data root is missing or invalid: {source_root}",
                code="TASKLEDGER_INVALID_SOURCE_INPUT",
                details={"path": str(source_root)},
            )
        return source_root, "explicit source_data_root input"

    existing_configured = [
        (config_path, data_root)
        for config_path, data_root in configured_roots
        if data_root.is_dir()
    ]
    missing_configured = [
        (config_path, data_root)
        for config_path, data_root in configured_roots
        if not data_root.is_dir()
    ]
    if missing_configured:
        blockers.append(
            {
                "code": "legacy_configured_source_missing",
                "candidates": [
                    {"config": str(config_path), "path": str(data_root)}
                    for config_path, data_root in missing_configured
                ],
            }
        )
    local_root = root / ".taskledger"
    existing_candidates = [data_root for _, data_root in existing_configured]
    if local_root.is_dir() and local_root not in existing_candidates:
        existing_candidates.append(local_root)
    unique_candidates = list(dict.fromkeys(existing_candidates))
    if not unique_candidates:
        source_root = local_root
        blockers.append({"code": "legacy_source_missing", "path": str(source_root)})
    elif len(unique_candidates) == 1:
        source_root = unique_candidates[0]
    else:
        fingerprints = {
            candidate: _tree_digest(candidate) for candidate in unique_candidates
        }
        blockers.append(
            {
                "code": "legacy_source_ambiguous",
                "identical_content": len(set(fingerprints.values())) == 1,
                "candidates": [
                    {"path": str(path), "fingerprint": fingerprints[path]}
                    for path in sorted(
                        unique_candidates, key=lambda item: item.as_posix()
                    )
                ],
            }
        )
        source_root = unique_candidates[0]
    reason = (
        "configured Taskledger data root"
        if any(path == source_root for _, path in existing_configured)
        else "legacy local storage"
    )
    return source_root, reason


def _select_project_uuid(
    canonical_uuid: str | None,
    legacy_uuids: Sequence[tuple[Path, str]],
    requested_uuid_raw: object,
    blockers: list[dict[str, Any]],
    warnings: list[str],
) -> tuple[str | None, str | None, str]:
    if requested_uuid_raw is not None and not isinstance(requested_uuid_raw, str):
        raise PlanError(
            "Taskledger project_uuid input must be a UUID string.",
            code="TASKLEDGER_INVALID_PROJECT_UUID_INPUT",
        )
    try:
        requested_uuid = _canonical_uuid(requested_uuid_raw, field="project_uuid input")
    except (ValueError, TypeError) as exc:
        raise PlanError(
            f"Invalid Taskledger project_uuid input: {exc}",
            code="TASKLEDGER_INVALID_PROJECT_UUID_INPUT",
            details={"value": requested_uuid_raw},
        ) from exc
    legacy_values = sorted({value for _, value in legacy_uuids})
    if canonical_uuid is not None:
        selected_uuid = canonical_uuid
        transition = "canonical-authoritative"
        if requested_uuid is not None and requested_uuid != canonical_uuid:
            blockers.append(
                {
                    "code": "project_uuid_conflict",
                    "canonical_uuid": canonical_uuid,
                    "requested_uuid": requested_uuid,
                }
            )
        if any(value != canonical_uuid for value in legacy_values):
            warnings.append(
                "Canonical Ledger project UUID takes precedence over legacy UUIDs."
            )
    elif requested_uuid is not None:
        selected_uuid = requested_uuid
        transition = "explicit"
        if legacy_values and requested_uuid not in legacy_values:
            warnings.append(
                "Explicit project UUID overrides the legacy Taskledger UUID."
            )
    elif len(legacy_values) == 1:
        selected_uuid = legacy_values[0]
        transition = "legacy-only"
    elif len(legacy_values) > 1:
        selected_uuid = None
        transition = "ambiguous"
        blockers.append({"code": "project_uuid_ambiguous", "candidates": legacy_values})
    else:
        selected_uuid = None
        transition = "missing"
        blockers.append(
            {
                "code": "project_uuid_required",
                "message": "No stable project UUID exists in the legacy source.",
                "remediation": "Pass an explicit reviewed project_uuid plan input.",
            }
        )
    return requested_uuid, selected_uuid, transition


def _select_ledger_ref(
    config_documents: Sequence[tuple[Path, dict[str, Any]]],
    source_root: Path,
    blockers: list[dict[str, Any]],
) -> str:
    selected_configs = [
        (config_path, document)
        for config_path, document in config_documents
        if _configured_data_root(config_path, document) == source_root
    ]
    if not selected_configs:
        selected_configs = list(config_documents)
    ref_values: list[tuple[Path, str]] = []
    for config_path, document in selected_configs:
        ledger = document.get("ledger")
        if isinstance(ledger, Mapping) and "ref" in ledger:
            raw_ref = ledger["ref"]
            if not isinstance(raw_ref, str) or not raw_ref:
                blockers.append(
                    {
                        "code": "legacy_ledger_ref_invalid",
                        "path": str(config_path),
                        "ledger_ref": raw_ref,
                    }
                )
            else:
                ref_values.append((config_path, raw_ref))
    distinct_refs = sorted({ref for _, ref in ref_values})
    selected_ref = distinct_refs[0] if distinct_refs else "main"
    if len(distinct_refs) > 1:
        blockers.append(
            {
                "code": "legacy_ledger_ref_ambiguous",
                "candidates": [
                    {"path": str(path), "ledger_ref": ref} for path, ref in ref_values
                ],
            }
        )
    if (
        not selected_ref
        or "/" in selected_ref
        or "\\" in selected_ref
        or ".." in selected_ref
    ):
        blockers.append(
            {"code": "legacy_ledger_ref_invalid", "ledger_ref": selected_ref}
        )
    return selected_ref


def _collect_plan(
    project_root: Path,
    *,
    inputs: Mapping[str, object],
) -> ProviderPlanResult:
    unknown = set(inputs) - {"project_uuid", "source_data_root"}
    if unknown:
        raise PlanError(
            "Taskledger pre-storage-metadata plan received unknown inputs.",
            code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
            details={"keys": sorted(unknown)},
        )
    root = project_root.resolve()
    blockers: list[dict[str, Any]] = []
    blockers.extend(_migration_state_blockers(root))
    warnings: list[str] = []
    config_paths = _legacy_config_paths(root)
    config_documents: list[tuple[Path, dict[str, Any]]] = []
    legacy_uuids: list[tuple[Path, str]] = []
    configured_roots: list[tuple[Path, Path]] = []
    for config_path in config_paths:
        document = _read_config(config_path)
        config_documents.append((config_path, document))
        legacy_uuid = _project_uuid_from_config(document, config_path)
        if legacy_uuid is not None:
            legacy_uuids.append((config_path, legacy_uuid))
        configured = _configured_data_root(config_path, document)
        if configured is not None:
            configured_roots.append((config_path, configured))

    explicit_source = inputs.get("source_data_root")
    source_root, selected_source_reason = _discover_source_root(
        root, configured_roots, explicit_source, blockers
    )
    if not source_root.is_dir():
        blockers.append({"code": "legacy_source_missing", "path": str(source_root)})
    else:
        symlink = _tree_has_symlink(source_root)
        if symlink is not None:
            blockers.append({"code": "legacy_source_symlink", "path": str(symlink)})

    canonical_manifest = _read_existing_manifest(root, blockers)
    canonical_uuid = (
        None if canonical_manifest is None else canonical_manifest.project_uuid
    )
    requested_uuid, selected_uuid, identity_transition = _select_project_uuid(
        canonical_uuid,
        legacy_uuids,
        inputs.get("project_uuid"),
        blockers,
        warnings,
    )
    layout_version = (
        _legacy_layout_version(source_root) if source_root.is_dir() else None
    )
    if layout_version is not None and layout_version >= 4:
        blockers.append(
            {
                "code": "legacy_source_not_pre_meta",
                "storage_layout_version": layout_version,
            }
        )
    selected_ref = _select_ledger_ref(config_documents, source_root, blockers)
    collisions = (
        _collision_paths(source_root, selected_ref) if source_root.is_dir() else []
    )
    if collisions:
        blockers.append({"code": "legacy_tree_conflict", "paths": collisions})

    manifest_path = _manifest_path(root)
    local_config_path = root / ".ledger" / "ledger.local.toml"
    canonical_config_path = root / ".ledger" / "taskledger" / "config.toml"
    if (root / ".ledger").is_symlink():
        blockers.append(
            {"code": "ledger_control_dir_symlink", "path": str(root / ".ledger")}
        )
    for config_path in config_paths:
        if config_path.is_symlink():
            blockers.append({"code": "legacy_config_symlink", "path": str(config_path)})
    if manifest_path.is_symlink():
        blockers.append({"code": "ledger_manifest_symlink", "path": str(manifest_path)})
    if local_config_path.is_symlink():
        blockers.append(
            {"code": "ledger_local_config_symlink", "path": str(local_config_path)}
        )
    if (canonical_config_path.exists() or canonical_config_path.is_symlink()) and (
        canonical_config_path.is_symlink()
        or not canonical_config_path.is_file()
        or canonical_config_path.read_text(encoding="utf-8") != _CANONICAL_CONFIG
    ):
        blockers.append(
            {
                "code": "canonical_taskledger_config_conflict",
                "path": str(canonical_config_path),
            }
        )
    if local_config_path.is_file():
        local_document = _read_config(local_config_path)
        local_ledgers = local_document.get("ledgers")
        if isinstance(local_ledgers, Mapping) and "taskledger" in local_ledgers:
            blockers.append(
                {
                    "code": "taskledger_local_override_exists",
                    "path": str(local_config_path),
                    "message": (
                        "Review Taskledger mount overrides before migrating "
                        "legacy storage."
                    ),
                }
            )
    mounts: dict[str, Path] = {}
    if selected_uuid is not None:
        blockers.extend(_existing_config_blockers(root, selected_uuid))
        try:
            mounts = _target_mounts(root, selected_uuid, canonical_manifest)
            blockers.extend(
                _existing_mount_blockers(
                    mounts, project_root=root, project_uuid=selected_uuid
                )
            )
        except Exception as exc:  # noqa: BLE001
            blockers.append(
                {"code": "target_mount_resolution_failed", "message": str(exc)}
            )
    source_mounts = _source_paths(root, source_root, mounts)
    source_fingerprint = fingerprint_mounts(source_mounts)
    legacy_source_paths = {
        name: path
        for name, path in source_mounts.items()
        if name == "source_data" or name.startswith("legacy_config_")
    }
    legacy_source_fingerprint = fingerprint_mounts(legacy_source_paths)
    local_config_fingerprint = fingerprint_mounts(
        {"ledger_local_config": local_config_path}
    )
    raw_storage = (
        read_yaml(source_root / "storage.yaml") if source_root.is_dir() else None
    )
    provider_data = {
        "premeta": {
            "source_data_root": str(source_root),
            "source_format": "pre-storage-meta",
            "source_storage_layout_version": layout_version,
            "source_storage_metadata": raw_storage,
            "source_paths": {name: str(path) for name, path in source_mounts.items()},
            "legacy_source_fingerprint": legacy_source_fingerprint,
            "local_config_fingerprint": local_config_fingerprint,
            "legacy_config_paths": [str(path) for path in config_paths],
            "legacy_project_uuids": [
                {
                    "path": str(path),
                    "project_uuid": value,
                }
                for path, value in legacy_uuids
            ],
            "project_uuid": selected_uuid,
            "canonical_project_uuid": canonical_uuid,
            "identity_transition": identity_transition,
            "selected_source_reason": selected_source_reason,
            "selected_ref": selected_ref,
            "target_mounts": {name: str(path) for name, path in mounts.items()},
            "plan_inputs": {
                "project_uuid": requested_uuid,
                "source_data_root": (
                    None if explicit_source is None else str(source_root)
                ),
            },
        }
    }
    return ProviderPlanResult(
        source_fingerprint=source_fingerprint,
        blockers=tuple(blockers),
        warnings=tuple(warnings),
        provider_data=provider_data,
        backup_mode="provider",
    )


def build_premeta_provider_plan(
    project_root: Path,
    detection: Any,
    inputs: Mapping[str, object],
) -> ProviderPlanResult:
    if getattr(detection, "format_id", None) != "taskledger:pre-storage-meta":
        raise PlanError(
            "Taskledger pre-meta planning requires a pre-storage-metadata source.",
            code="TASKLEDGER_PREMETA_SOURCE_FORMAT_MISMATCH",
        )
    return _collect_plan(project_root, inputs=inputs)


def _journal_path(project_root: Path, plan_id: str) -> Path:
    suffix = hashlib.sha256(plan_id.encode("utf-8")).hexdigest()
    return (
        project_root
        / ".ledgermigrate"
        / "journals"
        / f"taskledger-premeta-{suffix}.json"
    )


def _write_journal(path: Path, journal: Mapping[str, Any]) -> None:
    _assert_migration_state_dirs(path.parents[2])
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, json.dumps(journal, sort_keys=True, indent=2) + "\n")


def read_premeta_journal(project_root: Path, plan_id: str) -> dict[str, Any] | None:
    path = _journal_path(project_root, plan_id)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplyError(
            f"Unable to read Taskledger pre-storage-metadata journal {path}: {exc}",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
            details={"path": str(path)},
        ) from exc
    if (
        not isinstance(payload, dict)
        or payload.get("schema_version") != 1
        or payload.get("step_id") != _STEP_ID
        or payload.get("plan_id") != plan_id
        or payload.get("status")
        not in {
            "prepared",
            "copying",
            "staged",
            "published",
            "layout4",
            "nested",
            "complete",
        }
    ):
        raise ApplyError(
            f"Taskledger pre-storage-metadata journal does not match plan {plan_id}.",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
            details={"path": str(path)},
        )
    return payload


def _source_mounts(plan: MigrationContext) -> dict[str, Path]:
    raw = plan.plan.provider_data.get("premeta")
    if not isinstance(raw, Mapping):
        raise ApplyError(
            "Taskledger pre-meta plan data is missing.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    paths = raw.get("source_paths")
    if not isinstance(paths, Mapping) or not all(
        isinstance(name, str) and isinstance(value, str)
        for name, value in paths.items()
    ):
        raise ApplyError(
            "Taskledger pre-meta source paths are invalid.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    return {name: Path(value) for name, value in paths.items()}


def _legacy_source_fingerprint(context: MigrationContext) -> str:
    sources = _source_mounts(context)
    legacy_sources = {
        name: path
        for name, path in sources.items()
        if name == "source_data" or name.startswith("legacy_config_")
    }
    return fingerprint_mounts(legacy_sources)


def _backup_sources(context: MigrationContext, journal: dict[str, Any]) -> Path:
    root = context.project_root
    _assert_migration_state_dirs(root)
    backup_root = (
        root / ".ledgermigrate" / "backups" / context.plan.plan_id / "pre-storage-meta"
    )
    if backup_root.parent.is_symlink() or (
        backup_root.parent.exists() and not backup_root.parent.is_dir()
    ):
        raise ApplyError(
            f"Taskledger pre-meta backup parent is unsafe: {backup_root.parent}",
            code="TASKLEDGER_PREMETA_BACKUP_INVALID",
            details={"path": str(backup_root.parent)},
        )
    manifest_path = backup_root / "manifest.json"
    source_fingerprint = context.plan.source_fingerprint
    backup_stage = backup_root.with_name(f".{backup_root.name}.stage")
    if backup_root.is_symlink():
        raise ApplyError(
            f"Taskledger pre-meta backup path is a symlink: {backup_root}",
            code="TASKLEDGER_PREMETA_BACKUP_INVALID",
            details={"path": str(backup_root)},
        )
    if backup_root.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ApplyError(
                f"Existing Taskledger pre-meta backup is incomplete: {backup_root}",
                code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                details={"path": str(backup_root), "error": str(exc)},
            ) from exc
        if (
            not isinstance(existing, dict)
            or existing.get("source_fingerprint") != source_fingerprint
        ):
            raise ApplyError(
                "Existing Taskledger pre-meta backup belongs to different "
                "source content.",
                code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                details={"path": str(backup_root)},
            )
        entries = existing.get("sources") if isinstance(existing, dict) else None
        if not isinstance(entries, list):
            raise ApplyError(
                "Existing Taskledger pre-meta backup manifest is invalid.",
                code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                details={"path": str(manifest_path)},
            )
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("backup"), str):
                raise ApplyError(
                    "Existing Taskledger pre-meta backup entry is invalid.",
                    code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                    details={"path": str(manifest_path)},
                )
            relative = Path(entry["backup"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ApplyError(
                    "Existing Taskledger pre-meta backup path is unsafe.",
                    code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                    details={"path": str(manifest_path), "backup": str(relative)},
                )
            backup = backup_root / relative
            if backup.is_symlink() or not (backup.is_file() or backup.is_dir()):
                raise ApplyError(
                    "Existing Taskledger pre-meta backup content is missing or unsafe.",
                    code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                    details={"path": str(backup)},
                )
            actual = _tree_digest(backup) if backup.is_dir() else _file_digest(backup)
            if actual != entry.get("fingerprint"):
                raise ApplyError(
                    "Existing Taskledger pre-meta backup content failed verification.",
                    code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                    details={"path": str(backup)},
                )
    else:
        if backup_stage.exists() or backup_stage.is_symlink():
            if backup_stage.is_symlink() or not backup_stage.is_dir():
                raise ApplyError(
                    "Taskledger pre-meta backup staging path is unsafe: "
                    f"{backup_stage}",
                    code="TASKLEDGER_PREMETA_BACKUP_INVALID",
                    details={"path": str(backup_stage)},
                )
            shutil.rmtree(backup_stage)
        backup_stage.mkdir(parents=True)
        manifest: dict[str, Any] = {
            "schema_version": 1,
            "plan_id": context.plan.plan_id,
            "source_fingerprint": source_fingerprint,
            "sources": [],
        }
        sources = _source_mounts(context)
        for index, (name, source) in enumerate(sorted(sources.items())):
            if not (source.exists() or source.is_symlink()):
                continue
            if source.is_symlink():
                raise ApplyError(
                    f"Cannot back up symlink source {source}.",
                    code="TASKLEDGER_PREMETA_SOURCE_UNSAFE",
                    details={"path": str(source)},
                )
            relative = Path("sources") / f"{index:03d}-{name}"
            destination = backup_stage / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            try:
                if source.is_dir():
                    shutil.copytree(source, destination, symlinks=False)
                else:
                    shutil.copy2(source, destination)
            except OSError as exc:
                raise ApplyError(
                    f"Unable to back up Taskledger pre-meta source {source}: {exc}",
                    code="TASKLEDGER_PREMETA_BACKUP_FAILED",
                    details={"path": str(source)},
                ) from exc
            manifest["sources"].append(
                {
                    "name": name,
                    "source": str(source),
                    "backup": str(relative),
                    "fingerprint": (
                        _tree_digest(source)
                        if source.is_dir()
                        else _file_digest(source)
                    ),
                }
            )
        atomic_write_text(
            backup_stage / "manifest.json",
            json.dumps(manifest, sort_keys=True, indent=2) + "\n",
        )
        os.replace(backup_stage, backup_root)
    journal["backup_path"] = str(backup_root)
    _write_journal(_journal_path(root, context.plan.plan_id), journal)
    return backup_root


def _file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"


def _copy_tree(source: Path, destination: Path) -> None:
    if source.is_dir():
        shutil.copytree(source, destination, symlinks=False)
    else:
        raise ApplyError(
            f"Legacy Taskledger data source is not a directory: {source}",
            code="TASKLEDGER_PREMETA_SOURCE_INVALID",
            details={"path": str(source)},
        )


def _merge_directory(source: Path, destination: Path) -> None:
    if not source.exists():
        return
    if not source.is_dir() or source.is_symlink():
        raise ApplyError(
            f"Expected a regular legacy directory: {source}",
            code="TASKLEDGER_PREMETA_SOURCE_UNSAFE",
            details={"path": str(source)},
        )
    destination.mkdir(parents=True, exist_ok=True)
    for item in sorted(source.iterdir(), key=lambda path: path.name):
        target = destination / item.name
        if item.is_dir():
            _merge_directory(item, target)
        elif item.is_file() and not item.is_symlink():
            if target.exists():
                if target.is_file() and target.read_bytes() == item.read_bytes():
                    item.unlink()
                    continue
                raise ApplyError(
                    f"Conflicting legacy Taskledger record at {target}.",
                    code="TASKLEDGER_PREMETA_TREE_CONFLICT",
                    details={"source": str(item), "target": str(target)},
                )
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)
        else:
            raise ApplyError(
                f"Unsupported legacy Taskledger entry: {item}",
                code="TASKLEDGER_PREMETA_SOURCE_UNSAFE",
                details={"path": str(item)},
            )


def _move_directory(source: Path, destination: Path) -> None:
    if source.exists():
        _merge_directory(source, destination)
        shutil.rmtree(source)


def _write_branch_state(ledger_root: Path, ref: str) -> None:
    path = ledger_root / "state.toml"
    if path.exists():
        return
    atomic_write_text(
        path,
        "schema_version = 2\n"
        f"ledger_ref = {json.dumps(ref)}\n"
        'ledger_parent_ref = ""\n'
        'ledger_branch_guard = "off"\n',
    )


def _move_events(data_root: Path, logs_stage: Path, selected_ref: str) -> None:
    ledgers = data_root / "ledgers"
    if ledgers.is_dir():
        for ledger_root in sorted(ledgers.iterdir(), key=lambda item: item.name):
            if ledger_root.is_dir() and not ledger_root.is_symlink():
                events = ledger_root / "events"
                if events.exists():
                    _move_directory(
                        events,
                        logs_stage / "ledgers" / ledger_root.name / "events",
                    )
    root_events = data_root / "events"
    if root_events.exists():
        _move_directory(root_events, logs_stage / "ledgers" / selected_ref / "events")
    root_agent_logs = data_root / "agent-logs"
    if root_agent_logs.exists():
        _move_directory(root_agent_logs, logs_stage / "agent-logs")


def _move_runtime_state(data_root: Path, runtime_root: Path, ref: str) -> None:
    candidates: list[tuple[Path, Path]] = []
    root_state = data_root / "active-task.yaml"
    if root_state.exists():
        candidates.append(
            (root_state, runtime_root / "ledgers" / ref / "active-task.yaml")
        )
    ledgers = data_root / "ledgers"
    if ledgers.is_dir():
        for ledger_root in sorted(ledgers.iterdir(), key=lambda item: item.name):
            state = ledger_root / "active-task.yaml"
            if ledger_root.is_dir() and state.is_file():
                candidates.append(
                    (
                        state,
                        runtime_root
                        / "ledgers"
                        / ledger_root.name
                        / "active-task.yaml",
                    )
                )
    for source, target in candidates:
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if target.is_file() and target.read_bytes() == source.read_bytes():
                source.unlink()
                continue
            raise ApplyError(
                f"Conflicting active-task state at {target}.",
                code="TASKLEDGER_PREMETA_ACTIVE_TASK_CONFLICT",
                details={"source": str(source), "target": str(target)},
            )
        shutil.copy2(source, target)
        source.unlink()


def _normalize_data_tree(
    data_root: Path,
    logs_stage: Path,
    runtime_root: Path,
    *,
    selected_ref: str,
    raw_metadata: object,
    source_fingerprint: str,
    source_layout_version: int | None,
) -> None:
    ledgers_root = data_root / "ledgers"
    if not ledgers_root.exists():
        ledgers_root.mkdir(parents=True)
    selected_ledger = ledgers_root / selected_ref
    selected_ledger.mkdir(parents=True, exist_ok=True)
    for name in ("tasks", "intros", "releases", "tombstones"):
        _move_directory(data_root / name, selected_ledger / name)
    _move_events(data_root, logs_stage, selected_ref)
    _move_runtime_state(data_root, runtime_root, selected_ref)
    for ledger_root in sorted(ledgers_root.iterdir(), key=lambda item: item.name):
        if not ledger_root.is_dir() or ledger_root.is_symlink():
            raise ApplyError(
                f"Invalid legacy ledger directory: {ledger_root}",
                code="TASKLEDGER_PREMETA_SOURCE_UNSAFE",
                details={"path": str(ledger_root)},
            )
        _write_branch_state(ledger_root, ledger_root.name)
        for name in ("tasks", "intros", "releases", "tombstones"):
            (ledger_root / name).mkdir(parents=True, exist_ok=True)
    storage = raw_metadata if isinstance(raw_metadata, Mapping) else {}
    record_schema = storage.get("record_schema_version", 1)
    if (
        not isinstance(record_schema, int)
        or isinstance(record_schema, bool)
        or record_schema < 1
    ):
        record_schema = 1
    created_with = storage.get("created_with_taskledger", "historical")
    created_at = storage.get("created_at")
    if not isinstance(created_with, str) or not created_with:
        created_with = "historical"
    if not isinstance(created_at, str) or not created_at:
        created_at = datetime.now(timezone.utc).isoformat()
    now = datetime.now(timezone.utc).isoformat()
    metadata = {
        "storage_layout_version": 4,
        "record_schema_version": record_schema,
        "created_with_taskledger": created_with,
        "created_at": created_at,
        "last_migrated_with_taskledger": "ledgermigrate",
        "last_migrated_at": now,
    }
    storage_path = data_root / "storage.yaml"
    storage_path.write_text(yaml.safe_dump(metadata, sort_keys=False), encoding="utf-8")
    receipt_dir = data_root / "migrations"
    receipt_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = receipt_dir / "ledgermigrate-pre-meta-to-layout4.json"
    receipt_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "step_id": _STEP_ID,
                "source_fingerprint": source_fingerprint,
                "source_storage_layout_version": source_layout_version,
                "source_storage_metadata": storage,
                "target_storage_layout_version": 4,
                "identity": "bound-by-project-manifest-and-mount-markers",
            },
            sort_keys=True,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


def _write_manifest_and_mounts(
    project_root: Path,
    project_uuid: str,
    existing_manifest: LedgerProjectManifest | None,
) -> dict[str, Path]:
    manifest = _proposed_manifest(
        project_root, project_uuid, existing=existing_manifest
    )
    write_ledger_manifest(_manifest_path(project_root), manifest)
    layout = _resolved_layout(project_root, manifest)
    mounts = {name: mount.path for name, mount in layout.mounts.items()}
    config_path = project_root / ".ledger" / "taskledger" / "config.toml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    if config_path.exists():
        if config_path.read_text(encoding="utf-8") != _CANONICAL_CONFIG:
            raise ApplyError(
                "Existing canonical Taskledger config is not compatible: "
                f"{config_path}",
                code="TASKLEDGER_PREMETA_CONFIG_CONFLICT",
                details={"path": str(config_path)},
            )
    else:
        atomic_write_text(config_path, _CANONICAL_CONFIG)
    initialize_config_binding(layout)
    return mounts


def _initialize_binding(path: Path, project_uuid: str, mount: str) -> None:
    path.mkdir(parents=True, exist_ok=True)
    marker = path / ".ledger-project.toml"
    if marker.is_file():
        try:
            current = read_storage_binding(path)
        except Exception as exc:
            raise ApplyError(
                f"Invalid Ledgercore binding at {marker}: {exc}",
                code="TASKLEDGER_PREMETA_BINDING_INVALID",
                details={"path": str(marker)},
            ) from exc
        if (
            current.project_uuid != project_uuid
            or current.tool != "taskledger"
            or current.mount != mount
            or current.storage != _MOUNT_STORAGE[mount]
        ):
            raise ApplyError(
                f"Ledgercore binding does not match Taskledger mount {mount}.",
                code="TASKLEDGER_PREMETA_BINDING_CONFLICT",
                details={"path": str(marker), "mount": mount},
            )
        return
    if any(path.iterdir()):
        raise ApplyError(
            f"Refusing to bind non-empty unowned Taskledger mount {path}.",
            code="TASKLEDGER_PREMETA_BINDING_CONFLICT",
            details={"path": str(path), "mount": mount},
        )
    write_storage_binding(
        path,
        StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid=project_uuid,
            project_name=None,
            tool="taskledger",
            mount=mount,
            storage=_MOUNT_STORAGE[mount],
        ),
    )


def _publish_staged_mount(
    stage: Path,
    target: Path,
    expected_fingerprint: str,
    project_uuid: str,
    mount: str,
) -> None:
    if stage.exists() and _tree_digest(stage) != expected_fingerprint:
        raise ApplyError(
            f"Taskledger pre-meta staging content changed: {stage}",
            code="TASKLEDGER_PREMETA_STAGE_INVALID",
            details={"path": str(stage)},
        )
    if target.exists():
        if _tree_digest(target) == expected_fingerprint:
            if stage.exists():
                shutil.rmtree(stage)
            return
        if stage.exists():
            if target.is_symlink() or not target.is_dir():
                raise ApplyError(
                    f"Taskledger migration destination is not a directory: {target}",
                    code="TASKLEDGER_PREMETA_TARGET_CONFLICT",
                    details={"path": str(target)},
                )
            entries = tuple(target.iterdir())
            if entries and {entry.name for entry in entries} != {
                ".ledger-project.toml"
            }:
                raise ApplyError(
                    f"Taskledger migration destination is not empty: {target}",
                    code="TASKLEDGER_PREMETA_TARGET_CONFLICT",
                    details={"path": str(target)},
                )
            if entries:
                _initialize_binding(target, project_uuid, mount)
            shutil.rmtree(target)
        else:
            raise ApplyError(
                f"Taskledger migration destination changed after staging: {target}",
                code="TASKLEDGER_PREMETA_TARGET_CONFLICT",
                details={"path": str(target)},
            )
    if not stage.is_dir():
        raise ApplyError(
            f"Taskledger pre-meta staging directory is missing: {stage}",
            code="TASKLEDGER_PREMETA_STAGE_INVALID",
            details={"path": str(stage)},
        )
    os.replace(stage, target)


def _prepare_premeta_journal(
    context: MigrationContext,
    project_uuid: str,
    source_root: Path,
    target_mounts: Mapping[str, str],
) -> tuple[Path, dict[str, Any], Path]:
    journal_path = _journal_path(context.project_root, context.plan.plan_id)
    journal = read_premeta_journal(context.project_root, context.plan.plan_id)
    if journal is None:
        if (
            fingerprint_mounts(_source_mounts(context))
            != context.plan.source_fingerprint
        ):
            raise ApplyError(
                "Taskledger pre-storage-metadata sources changed after planning.",
                code="LEDGERMIGRATE_STALE_PLAN",
                details={"source_fingerprint": context.plan.source_fingerprint},
            )
        journal = {
            "schema_version": 1,
            "step_id": _STEP_ID,
            "plan_id": context.plan.plan_id,
            "source_fingerprint": context.plan.source_fingerprint,
            "legacy_source_fingerprint": _legacy_source_fingerprint(context),
            "status": "prepared",
            "source_data_root": str(source_root),
            "project_uuid": project_uuid,
            "target_mounts": dict(target_mounts),
        }
        _write_journal(journal_path, journal)
    elif journal.get("source_fingerprint") != context.plan.source_fingerprint:
        raise ApplyError(
            "Taskledger pre-meta journal source fingerprint does not match the plan.",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
            details={"path": str(journal_path)},
        )
    elif _legacy_source_fingerprint(context) != journal.get(
        "legacy_source_fingerprint"
    ):
        raise ApplyError(
            "Legacy Taskledger data changed after the pre-meta migration started.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(source_root)},
        )
    backup_path = _backup_sources(context, journal)
    return journal_path, journal, backup_path


def _load_manifest_for_apply(
    project_root: Path, project_uuid: str
) -> LedgerProjectManifest | None:
    manifest_path = _manifest_path(project_root)
    if not manifest_path.is_file():
        return None
    try:
        manifest = read_ledger_manifest(manifest_path)
    except Exception as exc:
        raise ApplyError(
            f"Cannot read Ledger manifest before Taskledger migration: {exc}",
            code="TASKLEDGER_PREMETA_MANIFEST_INVALID",
            details={"path": str(manifest_path)},
        ) from exc
    if not isinstance(manifest, LedgerProjectManifest):
        raise ApplyError(
            "Taskledger migration requires a schema-3 Ledger manifest.",
            code="TASKLEDGER_PREMETA_MANIFEST_INVALID",
            details={"path": str(manifest_path)},
        )
    if manifest.project_uuid != project_uuid:
        raise ApplyError(
            "Ledger project UUID changed after Taskledger pre-meta planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"expected": project_uuid, "actual": manifest.project_uuid},
        )
    return manifest


def _validate_planned_mounts(
    project_root: Path,
    project_uuid: str,
    existing_manifest: LedgerProjectManifest | None,
    target_mounts: Mapping[str, str],
) -> None:
    planned = {name: Path(value) for name, value in target_mounts.items()}
    resolved = _target_mounts(project_root, project_uuid, existing_manifest)
    if resolved != planned:
        raise ApplyError(
            "Taskledger target mounts changed after pre-meta planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={
                "planned": {name: str(path) for name, path in planned.items()},
                "current": {name: str(path) for name, path in resolved.items()},
            },
        )


def _stage_and_publish_premeta_mounts(
    context: MigrationContext,
    journal: dict[str, Any],
    journal_path: Path,
    project_uuid: str,
    source_root: Path,
    raw: Mapping[str, Any],
    existing_manifest: LedgerProjectManifest | None,
) -> None:
    if journal.get("status") not in {"prepared", "copying", "staged"}:
        return
    mounts = _write_manifest_and_mounts(
        context.project_root, project_uuid, existing_manifest
    )
    data_root = mounts["data"]
    logs_root = mounts["logs"]
    _initialize_binding(mounts["runtime"], project_uuid, "runtime")
    _initialize_binding(mounts["indexes"], project_uuid, "indexes")
    data_stage = data_root.with_name(
        f".{data_root.name}-{context.plan.plan_id[-12:]}.stage"
    )
    logs_stage = logs_root.with_name(
        f".{logs_root.name}-{context.plan.plan_id[-12:]}.stage"
    )
    if journal.get("status") in {"prepared", "copying"}:
        journal.update(
            {
                "status": "copying",
                "target_mounts": {name: str(path) for name, path in mounts.items()},
                "data_stage": str(data_stage),
                "logs_stage": str(logs_stage),
            }
        )
        _write_journal(journal_path, journal)
        if data_root.exists():
            raise ApplyError(
                f"Taskledger target data already exists: {data_root}",
                code="TASKLEDGER_PREMETA_TARGET_CONFLICT",
                details={"path": str(data_root)},
            )
        for stage in (data_stage, logs_stage):
            if stage.exists():
                shutil.rmtree(stage)
        data_stage.parent.mkdir(parents=True, exist_ok=True)
        logs_stage.parent.mkdir(parents=True, exist_ok=True)
        _copy_tree(source_root, data_stage)
        selected_ref = str(raw.get("selected_ref", "main"))
        source_layout_version = raw.get("source_storage_layout_version")
        _normalize_data_tree(
            data_stage,
            logs_stage,
            mounts["runtime"],
            selected_ref=selected_ref,
            raw_metadata=raw.get("source_storage_metadata"),
            source_fingerprint=context.plan.source_fingerprint,
            source_layout_version=(
                source_layout_version
                if isinstance(source_layout_version, int)
                and not isinstance(source_layout_version, bool)
                else None
            ),
        )
        for name, stage in (("data", data_stage), ("logs", logs_stage)):
            stage.mkdir(parents=True, exist_ok=True)
            write_storage_binding(
                stage,
                StorageBinding(
                    schema_version=1,
                    layout_version=3,
                    project_uuid=project_uuid,
                    project_name=None,
                    tool="taskledger",
                    mount=name,
                    storage=_MOUNT_STORAGE[name],
                ),
            )
        journal.update(
            {
                "status": "staged",
                "data_stage_fingerprint": _tree_digest(data_stage),
                "logs_stage_fingerprint": _tree_digest(logs_stage),
            }
        )
        _write_journal(journal_path, journal)
    if journal.get("status") == "staged":
        _publish_staged_mount(
            Path(str(journal["data_stage"])),
            data_root,
            str(journal["data_stage_fingerprint"]),
            project_uuid,
            "data",
        )
        _publish_staged_mount(
            Path(str(journal["logs_stage"])),
            logs_root,
            str(journal["logs_stage_fingerprint"]),
            project_uuid,
            "logs",
        )
        journal["status"] = "published"
        _write_journal(journal_path, journal)


def _apply_premeta(context: MigrationContext) -> StepApplyResult:
    raw = context.plan.provider_data.get("premeta")
    if not isinstance(raw, Mapping):
        raise ApplyError(
            "Taskledger pre-meta plan data is missing.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    project_uuid = raw.get("project_uuid")
    source_root_raw = raw.get("source_data_root")
    target_mounts_raw = raw.get("target_mounts")
    if (
        not isinstance(project_uuid, str)
        or not isinstance(source_root_raw, str)
        or not isinstance(target_mounts_raw, Mapping)
    ):
        raise ApplyError(
            "Taskledger pre-meta plan data is invalid.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    if set(target_mounts_raw) != set(_MOUNT_STORAGE) or not all(
        isinstance(name, str) and isinstance(value, str)
        for name, value in target_mounts_raw.items()
    ):
        raise ApplyError(
            "Taskledger pre-meta target mounts are invalid.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    source_mounts = _source_mounts(context)
    local_config_path = source_mounts.get("ledger_local_config")
    local_config_fingerprint = raw.get("local_config_fingerprint")
    if (
        local_config_path is None
        or not isinstance(local_config_fingerprint, str)
        or fingerprint_mounts({"ledger_local_config": local_config_path})
        != local_config_fingerprint
    ):
        raise ApplyError(
            "Ledger local configuration changed after pre-meta planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    source_root = Path(source_root_raw)
    journal_path, journal, backup_path = _prepare_premeta_journal(
        context, project_uuid, source_root, target_mounts_raw
    )
    existing_manifest = _load_manifest_for_apply(context.project_root, project_uuid)
    _validate_planned_mounts(
        context.project_root, project_uuid, existing_manifest, target_mounts_raw
    )
    _stage_and_publish_premeta_mounts(
        context,
        journal,
        journal_path,
        project_uuid,
        source_root,
        raw,
        existing_manifest,
    )
    mounts = _write_manifest_and_mounts(
        context.project_root, project_uuid, existing_manifest
    )
    for name, path in mounts.items():
        if name in {"data", "logs"}:
            continue
        _initialize_binding(path, project_uuid, name)
    _initialize_binding(mounts["data"], project_uuid, "data")
    _initialize_binding(mounts["logs"], project_uuid, "logs")
    current_storage = read_yaml(mounts["data"] / "storage.yaml")
    if current_storage is None or current_storage.get("storage_layout_version") != 4:
        raise ApplyError(
            "Taskledger pre-meta migration did not publish layout-4 storage metadata.",
            code="TASKLEDGER_PREMETA_VERIFY_FAILED",
        )
    journal["layout4_fingerprint"] = fingerprint_mounts(mounts)
    journal["status"] = "layout4"
    journal["target_data_fingerprint"] = _tree_digest(mounts["data"])
    _write_journal(journal_path, journal)
    return StepApplyResult(
        status="applied",
        backup_paths=(str(backup_path),),
        provider_receipt_path=str(journal_path),
        details={
            "target_format": _TARGET_FORMAT,
            "project_uuid": project_uuid,
            "identity_transition": raw.get("identity_transition"),
            "source_data_root": str(source_root),
            "target_mounts": {name: str(path) for name, path in mounts.items()},
            "journal": str(journal_path),
        },
    )


def apply_premeta_to_layout4(context: MigrationContext) -> StepApplyResult:
    if context.plan.source_format != "taskledger:pre-storage-meta":
        raise ApplyError(
            "Taskledger pre-meta migration requires pre-storage-metadata "
            "source format.",
            code="TASKLEDGER_PREMETA_PLAN_INVALID",
        )
    return _apply_premeta(context)


def mark_premeta_nested(project_root: Path, plan_id: str, nested_plan: Any) -> Path:
    journal_path = _journal_path(project_root, plan_id)
    journal = read_premeta_journal(project_root, plan_id)
    if journal is None or journal.get("status") != "layout4":
        raise ApplyError(
            "Taskledger pre-meta journal is not ready for nested migration.",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
            details={"path": str(journal_path)},
        )
    journal["status"] = "nested"
    journal["nested_plan_id"] = nested_plan.plan_id
    journal["nested_source_fingerprint"] = nested_plan.source_fingerprint
    _write_journal(journal_path, journal)
    return journal_path


def mark_premeta_complete(
    project_root: Path, plan_id: str, nested_plan_id: str
) -> Path:
    journal_path = _journal_path(project_root, plan_id)
    journal = read_premeta_journal(project_root, plan_id)
    if journal is None:
        raise ApplyError(
            "Taskledger pre-meta journal disappeared before completion.",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
        )
    journal["status"] = "complete"
    journal["nested_plan_id"] = nested_plan_id
    journal["completed_at"] = datetime.now(timezone.utc).isoformat()
    _write_journal(journal_path, journal)
    return journal_path


def premeta_journal_path(project_root: Path, plan_id: str) -> Path:
    return _journal_path(project_root, plan_id)


def find_receipt(project_root: Path, plan_id: str) -> Path | None:
    receipt_dir = project_root / ".ledgermigrate" / "receipts"
    if not receipt_dir.is_dir():
        return None
    for path in sorted(receipt_dir.glob("*.toml")):
        try:
            payload = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if payload.get("plan_id") == plan_id:
            return path
    return None


def resume_premeta_plan(provider: Any, plan: Any) -> ApplyResult | None:
    project_root = Path(plan.project_root).resolve()
    journal = read_premeta_journal(project_root, plan.plan_id)
    if journal is None:
        return None
    if journal.get("source_fingerprint") != plan.source_fingerprint:
        raise ApplyError(
            "Taskledger pre-meta journal does not match the supplied source "
            "fingerprint.",
            code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
        )
    backup_path = (
        Path(str(journal["backup_path"])) if journal.get("backup_path") else None
    )
    if journal.get("status") == "complete":
        journal_path = _journal_path(project_root, plan.plan_id)
        if provider.detect(project_root).format_id != provider.current_format:
            raise ApplyError(
                "Completed Taskledger pre-meta journal does not match current storage.",
                code="TASKLEDGER_PREMETA_VERIFY_FAILED",
                details={"journal": str(journal_path)},
            )
        details: dict[str, Any] = {"already_applied": True}
    else:
        from ....engine import apply_plan, build_plan

        if journal.get("status") not in {"layout4", "nested"}:
            _apply_premeta(MigrationContext(project_root, plan, backup_path))
            journal = read_premeta_journal(project_root, plan.plan_id)
            if journal is None:
                raise ApplyError(
                    "Taskledger pre-meta journal disappeared during recovery.",
                    code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
                )
            backup_path = (
                Path(str(journal["backup_path"]))
                if journal.get("backup_path")
                else backup_path
            )
        if journal.get("status") == "layout4":
            mounts = journal.get("target_mounts")
            if not isinstance(mounts, Mapping) or not all(
                isinstance(name, str) and isinstance(path, str)
                for name, path in mounts.items()
            ):
                raise ApplyError(
                    "Taskledger pre-meta target mounts are invalid in the journal.",
                    code="TASKLEDGER_PREMETA_JOURNAL_INVALID",
                )
            current_fingerprint = fingerprint_mounts(
                {name: Path(path) for name, path in mounts.items()}
            )
            if current_fingerprint != journal.get("layout4_fingerprint"):
                raise ApplyError(
                    "Taskledger layout-4 data changed before its nested "
                    "migration began.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
        nested_plan = build_plan(provider, project_root)
        if nested_plan.blockers:
            raise ApplyError(
                "Taskledger layout migration after pre-meta recovery is blocked.",
                code="LEDGERMIGRATE_MIGRATION_BLOCKED",
                details={"blockers": list(nested_plan.blockers)},
            )
        if journal.get("status") == "nested":
            if (
                nested_plan.source_format == "taskledger:layout-4"
                and nested_plan.plan_id != journal.get("nested_plan_id")
            ):
                raise ApplyError(
                    "Taskledger layout-4 source changed after nested migration "
                    "planning.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
        else:
            mark_premeta_nested(project_root, plan.plan_id, nested_plan)
        nested_result = apply_plan(provider, nested_plan)
        if provider.detect(project_root).format_id != provider.current_format:
            raise ApplyError(
                "Taskledger pre-meta recovery did not reach the current format.",
                code="TASKLEDGER_PREMETA_VERIFY_FAILED",
            )
        journal_path = mark_premeta_complete(
            project_root, plan.plan_id, nested_plan.plan_id
        )
        journal = read_premeta_journal(project_root, plan.plan_id) or journal
        backup_path = (
            Path(str(journal["backup_path"]))
            if journal.get("backup_path")
            else backup_path
        )
        details = {"nested_apply": nested_result.to_dict(), "resumed": True}
    from ..context import load_taskledger_context
    from .layout6_apply import verify_taskledger_layout7

    context = load_taskledger_context(project_root)
    if context is None or context.layout_version != 7:
        raise ApplyError(
            "Taskledger pre-meta recovery did not verify layout 7.",
            code="TASKLEDGER_PREMETA_VERIFY_FAILED",
        )
    errors = verify_taskledger_layout7(context)
    if errors:
        raise ApplyError(
            "Taskledger pre-meta recovery failed local layout-7 verification.",
            code="TASKLEDGER_PREMETA_VERIFY_FAILED",
            details={"errors": errors},
        )
    receipt = find_receipt(project_root, plan.plan_id)
    return ApplyResult(
        tool=plan.tool,
        project_root=plan.project_root,
        plan_id=plan.plan_id,
        status="already_applied",
        receipt_path=None if receipt is None else str(receipt),
        backup_path=None if backup_path is None else str(backup_path),
        steps=tuple(step.step_id for step in plan.steps),
        backup_paths=() if backup_path is None else (str(backup_path),),
        provider_receipt_path=str(journal_path),
        details=details,
    )
