from __future__ import annotations

import hashlib
import json
import shutil
import uuid
from collections.abc import Mapping, MutableMapping, Sequence
from pathlib import Path
from typing import Any, Literal

import tomlkit
import tomllib
from ledgercore.atomic import atomic_create_text, atomic_write_text
from ledgercore.errors import StorageBindingError, StorageMigrationError
from ledgercore.manifest import parse_ledger_manifest_v3
from ledgercore.migration import MigrationLock
from ledgercore.storage_binding import (
    StorageBinding,
    read_storage_binding,
    storage_binding_to_mapping,
    storage_bindings_match,
    write_storage_binding,
)
from ledgercore.storage_paths import derive_cache_mount_path, derive_checkout_id
from platformdirs import user_cache_path

from ....cleanup import bound_fingerprint
from ....errors import ApplyError, PlanError
from ....fingerprints import fingerprint_paths
from ....models import (
    Detection,
    MigrationContext,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)
from ..context import ReleaseledgerContext, discover_releaseledger_context
from ..inventory import build_inventory
from ..journal import inspect_journals
from ..legacy_config import (
    merge_canonical_config,
    parse_legacy_config,
    render_config,
    transform_legacy_config,
)

STEP_ID = "releaseledger-legacy-to-current"
SOURCE_FORMAT = "releaseledger:legacy-project"
TARGET_FORMAT = "releaseledger:config-2-layout-3-schema-2"
PLAN_SCHEMA = "ledgermigrate.releaseledger.legacy-to-current.v1"
RECEIPT_SCHEMA = "ledgermigrate.releaseledger.migration-receipt.v1"


def _project_uuid(context: ReleaseledgerContext, requested_uuid: object = None) -> str:
    if context.manifest is not None:
        project_uuid = context.manifest.project_uuid
        if requested_uuid is not None and requested_uuid != project_uuid:
            raise PlanError(
                "Requested UUID conflicts with the canonical Ledgercore manifest.",
                code="RELEASELEDGER_PROJECT_UUID_MISMATCH",
                details={
                    "manifest_uuid": project_uuid,
                    "requested_uuid": requested_uuid,
                },
            )
        return project_uuid
    if not isinstance(requested_uuid, str) or not requested_uuid:
        raise PlanError(
            "A target project UUID must be supplied when no canonical manifest exists.",
            code="RELEASELEDGER_PROJECT_UUID_REQUIRED",
        )
    try:
        return str(uuid.UUID(requested_uuid))
    except ValueError as exc:
        raise PlanError(
            "The target project UUID is invalid.",
            code="RELEASELEDGER_PROJECT_UUID_MISMATCH",
            details={"target_uuid": requested_uuid},
        ) from exc


def _indexes_root(root: Path, project_uuid: str) -> Path:
    return derive_cache_mount_path(
        Path(user_cache_path("ledgerwerk", appauthor=False)),
        "releaseledger",
        project_uuid,
        derive_checkout_id(root),
        "indexes",
    )


def _binding(
    project_uuid: str,
    mount: str,
    storage: Literal["project", "external", "user-data", "cache"],
) -> StorageBinding:
    return StorageBinding(
        schema_version=1,
        layout_version=3,
        project_uuid=project_uuid,
        project_name=None,
        tool="releaseledger",
        mount=mount,
        storage=storage,
    )


def _path_hash(path: Path) -> str | None:
    if path.is_symlink() or not path.exists():
        return None
    digest = hashlib.sha256()
    if path.is_file():
        digest.update(path.read_bytes())
    elif path.is_dir():
        for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
            if child.is_symlink():
                return None
            digest.update(child.relative_to(path).as_posix().encode() + b"\0")
            if child.is_file():
                digest.update(child.read_bytes())
    else:
        return None
    return "sha256:" + digest.hexdigest()


def _binding_marker(root: Path, expected: StorageBinding) -> dict[str, Any]:
    marker = root / ".ledger-project.toml"
    if any(ancestor.is_symlink() for ancestor in (root, *root.parents)) or (
        root.exists() and not root.is_dir()
    ):
        return {"state": "invalid", "path": str(root)}
    if not root.exists():
        return {"state": "absent", "path": str(root)}
    if marker.is_symlink():
        return {"state": "symlink", "path": str(marker)}
    if marker.exists():
        try:
            actual = read_storage_binding(marker)
        except StorageBindingError as exc:
            return {"state": "invalid-binding", "path": str(marker), "error": str(exc)}
        if not storage_bindings_match(actual, expected):
            return {
                "state": "foreign-bound",
                "path": str(marker),
                "actual": storage_binding_to_mapping(actual),
            }
        return {"state": "owned", "path": str(root), "fingerprint": _path_hash(root)}
    if not any(root.iterdir()):
        return {"state": "empty-unbound", "path": str(root)}
    return {"state": "non-empty-unbound", "path": str(root)}


def _target_inventory_matches(target_root: Path, inventory: Mapping[str, Any]) -> bool:
    try:
        target_inventory = build_inventory(target_root)
    except PlanError:
        return False
    semantic_fields = (
        "fingerprint",
        "selected_paths",
        "ledger_refs",
        "ledgers",
        "release_count",
        "entry_count",
        "event_row_count",
        "audit_sheet_count",
    )
    return all(
        target_inventory.get(key) == inventory.get(key) for key in semantic_fields
    ) and not target_inventory.get("unexpected_paths")


def _inventory_conserved(
    actual: Mapping[str, Any], expected: Mapping[str, Any]
) -> bool:
    fields = (
        "fingerprint",
        "selected_paths",
        "ledger_refs",
        "ledgers",
        "release_count",
        "entry_count",
        "event_row_count",
        "audit_sheet_count",
    )
    return all(actual.get(field) == expected.get(field) for field in fields)


def _manifest_text(context: ReleaseledgerContext, project_uuid: str) -> str:
    if context.manifest_path.exists():
        document = tomlkit.parse(context.manifest_path.read_text(encoding="utf-8"))
    else:
        document = tomlkit.document()
        document.add("schema_version", 3)
        project = tomlkit.table()
        project.add("uuid", project_uuid)
        project.add("name", context.project_root.name)
        document.add("project", project)
        document.add("ledgers", tomlkit.table())
    ledgers = document.get("ledgers")
    if ledgers is None:
        ledgers = tomlkit.table()
        document.add("ledgers", ledgers)
    if not isinstance(ledgers, MutableMapping):
        raise PlanError(
            "Ledgercore manifest has an invalid ledgers table.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    registration = ledgers.get("releaseledger")
    if registration is None:
        registration = tomlkit.table()
        ledgers["releaseledger"] = registration
    if not isinstance(registration, MutableMapping):
        raise PlanError(
            "Releaseledger manifest registration is invalid.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    mounts = registration.get("mounts")
    if mounts is None:
        mounts = tomlkit.table()
        registration["mounts"] = mounts
    if not isinstance(mounts, MutableMapping):
        raise PlanError(
            "Releaseledger manifest mounts are invalid.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    existing_data = mounts.get("data")
    existing_indexes = mounts.get("indexes")
    if existing_data is not None and (
        not isinstance(existing_data, Mapping)
        or existing_data.get("storage") != "project"
        or "root" in existing_data
    ):
        raise PlanError(
            "Existing Releaseledger data mount is not the supported project mount.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    if existing_indexes is not None and (
        not isinstance(existing_indexes, Mapping)
        or existing_indexes.get("storage") != "cache"
    ):
        raise PlanError(
            "Existing Releaseledger indexes mount is not the supported cache mount.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    mounts["data"] = {"storage": "project"}
    mounts["indexes"] = {"storage": "cache"}
    raw = tomllib.loads(tomlkit.dumps(document))
    parse_ledger_manifest_v3(raw)
    return tomlkit.dumps(document)


def _context_paths(context: ReleaseledgerContext) -> tuple[Path, ...]:
    paths: list[Path] = [
        context.manifest_path,
        context.canonical_config_path,
        context.canonical_config_path.parent,
        context.canonical_data_root,
    ]
    paths.extend(context.legacy_config_paths)
    if context.legacy_data_root is not None:
        try:
            context.legacy_data_root.resolve(strict=False).relative_to(
                context.project_root
            )
        except ValueError:
            pass
        else:
            paths.append(context.legacy_data_root)
    journal_dir = context.project_root / ".ledger" / "migrations"
    paths.extend(sorted(journal_dir.glob("*.toml")))
    return tuple(paths)


def _journal_item_path(
    raw: str, historical_root: str, root: Path, protected_external: Sequence[Path]
) -> tuple[Path | None, bool]:
    candidate = Path(raw)
    historical = Path(historical_root) if historical_root else root
    if candidate.is_absolute():
        try:
            return candidate.resolve(strict=False).relative_to(root), True
        except ValueError:
            pass
        try:
            return candidate.relative_to(historical), True
        except ValueError:
            resolved = candidate.resolve(strict=False)
            if any(
                resolved == protected
                or resolved in protected.parents
                or protected in resolved.parents
                for protected in protected_external
            ):
                return resolved, False
            return None, False
    if candidate.is_absolute() or ".." in candidate.parts:
        return None, False
    return candidate, True


def _migration_journal_blockers(
    project_root: Path, target_paths: Sequence[Path]
) -> tuple[list[dict[str, Any]], list[str], list[dict[str, Any]], str]:
    root = project_root.resolve()
    report = inspect_journals(root)
    blockers: list[dict[str, Any]] = []
    warnings: list[str] = []
    findings = report["journals"]
    protected_relative: list[Path] = []
    protected_external: list[Path] = []
    for target in target_paths:
        resolved = target.resolve(strict=False)
        try:
            protected_relative.append(resolved.relative_to(root))
        except ValueError:
            protected_external.append(resolved)

    def overlaps(path: Path, protected: Sequence[Path]) -> bool:
        return any(
            path == target or path in target.parents or target in path.parents
            for target in protected
        )

    for finding in findings:
        if not isinstance(finding, Mapping):
            blockers.append({"code": "RELEASELEDGER_JOURNAL_MANUAL_INTERVENTION"})
            continue
        state = finding.get("state")
        ownership = finding.get("classification")
        if state in {"completed", "rolled-back"}:
            continue
        if ownership == "releaseledger-only":
            blockers.append(
                {
                    "code": "RELEASELEDGER_JOURNAL_MANUAL_INTERVENTION",
                    "path": finding.get("path"),
                    "message": (
                        "An unresolved Releaseledger migration journal must be "
                        "reconciled before format migration."
                    ),
                }
            )
            continue
        if ownership != "foreign-only":
            blockers.append(
                {
                    "code": "RELEASELEDGER_JOURNAL_MANUAL_INTERVENTION",
                    "path": finding.get("path"),
                    "message": (
                        "Ambiguous migration history blocks Releaseledger "
                        "format migration."
                    ),
                }
            )
            continue

        tools = finding.get("tools")
        items = finding.get("items")
        historical_root = finding.get("historical_project_root")
        safe = (
            isinstance(tools, list)
            and bool(tools)
            and all(isinstance(tool, str) and tool != "releaseledger" for tool in tools)
            and isinstance(items, list)
            and bool(items)
            and isinstance(historical_root, str)
        )
        if safe:
            assert isinstance(tools, list)
            assert isinstance(items, list)
            assert isinstance(historical_root, str)
            tool_names = [tool for tool in tools if isinstance(tool, str)]
            for item in items:
                if not isinstance(item, Mapping) or item.get("tool") not in tools:
                    safe = False
                    break
                for field in ("source", "destination"):
                    raw = item.get(field)
                    if not isinstance(raw, str):
                        safe = False
                        break
                    path, project_relative = _journal_item_path(
                        raw, historical_root, root, protected_external
                    )
                    if path is None or not any(
                        tool in path.parts for tool in tool_names
                    ):
                        safe = False
                        break
                    protected = (
                        protected_relative if project_relative else protected_external
                    )
                    if overlaps(path, protected):
                        safe = False
                        break
                if not safe:
                    break
        if safe:
            warnings.append(
                f"Foreign migration history preserved: {finding.get('path')}"
            )
        else:
            blockers.append(
                {
                    "code": "RELEASELEDGER_JOURNAL_EVIDENCE_STALE",
                    "path": finding.get("path"),
                    "message": (
                        "Foreign journal paths cannot be proven disjoint from "
                        "Releaseledger targets."
                    ),
                }
            )
    return blockers, warnings, list(findings), str(report["journal_set_sha256"])


def _check_destination_states(
    context: Any,
    inventory: Mapping[str, Any],
    merged_config: Mapping[str, Any],
    config_state: dict[str, Any],
    data_state: dict[str, Any],
    indexes_state: dict[str, Any],
    blockers: list[dict[str, Any]],
) -> None:
    for component, state in (
        ("config", config_state),
        ("data", data_state),
        ("indexes", indexes_state),
    ):
        if state["state"] in {
            "invalid",
            "symlink",
            "invalid-binding",
            "foreign-bound",
            "non-empty-unbound",
        }:
            blockers.append(
                {
                    "code": "RELEASELEDGER_BINDING_CONFLICT",
                    "component": component,
                    **state,
                }
            )
    if data_state["state"] == "owned":
        if _target_inventory_matches(context.canonical_data_root, inventory):
            data_state["state"] = "owned-exact"
        else:
            blockers.append(
                {
                    "code": "RELEASELEDGER_DESTINATION_CONFLICT",
                    "component": "data",
                    "state": "owned-divergent",
                    "path": str(context.canonical_data_root),
                }
            )
    if config_state["state"] == "owned":
        if context.canonical_config is None:
            config_state["state"] = "owned-empty-shell"
        elif context.canonical_config == merged_config:
            config_state["state"] = "owned-exact"
        else:
            blockers.append(
                {
                    "code": "RELEASELEDGER_DESTINATION_CONFLICT",
                    "component": "config",
                    "state": "owned-divergent",
                    "path": str(context.canonical_config_path.parent),
                }
            )
    if indexes_state["state"] == "owned":
        indexes_state["state"] = "owned-exact"


def build_legacy_plan(
    project_root: Path,
    detection: Detection,
    inputs: Mapping[str, object],
    *,
    stored_data: Mapping[str, Any] | None = None,
) -> ProviderPlanResult:
    unknown = set(inputs) - {"target_uuid"}
    if unknown:
        raise PlanError(
            "Unknown Releaseledger migration inputs.",
            code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
            details={"keys": sorted(unknown)},
        )
    root = project_root.resolve()
    context = discover_releaseledger_context(root)
    blockers: list[dict[str, Any]] = []
    warnings: list[str] = []
    provider_data: dict[str, Any] = {"schema": PLAN_SCHEMA}
    try:
        if len(context.legacy_config_paths) != 1:
            raise PlanError(
                "Exactly one legacy Releaseledger config is required.",
                code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
            )
        config_path = context.legacy_config_paths[0]
        if context.legacy_config_error:
            raise PlanError(
                context.legacy_config_error, code="RELEASELEDGER_LEGACY_SOURCE_INVALID"
            )
        legacy_config = parse_legacy_config(config_path)
        if context.legacy_data_root is None:
            raise PlanError(
                "Legacy Releaseledger data root is invalid.",
                code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
            )
        data_root = context.legacy_data_root
        try:
            data_root.relative_to(root)
        except ValueError as exc:
            raise PlanError(
                "Legacy Releaseledger data root is outside the project and "
                "cannot be fingerprinted safely.",
                code="RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
                details={"data_root": str(data_root)},
            ) from exc
        if data_root == root or data_root in (
            root / ".ledger" / "releaseledger",
            root / ".ledger" / "releaseledger" / "data",
        ):
            raise PlanError(
                "Legacy and canonical Releaseledger storage overlap.",
                code="RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
            )
        inventory = build_inventory(data_root)
        if inventory["unexpected_paths"]:
            blockers.append(
                {
                    "code": "RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
                    "message": (
                        "Unexpected legacy paths are not selected for migration."
                    ),
                    "paths": inventory["unexpected_paths"],
                }
            )
        if context.manifest_error:
            raise PlanError(
                "Canonical Ledgercore manifest is invalid.",
                code="RELEASELEDGER_DESTINATION_CONFLICT",
                details={"reason": context.manifest_error},
            )
        if context.canonical_config_error:
            raise PlanError(
                "Canonical Releaseledger config is invalid.",
                code="RELEASELEDGER_DESTINATION_CONFLICT",
                details={"reason": context.canonical_config_error},
            )
        if (
            context.canonical_config is not None
            and context.canonical_config.get("config_version") != 2
        ):
            raise PlanError(
                "Existing canonical Releaseledger config is not version 2.",
                code="RELEASELEDGER_DESTINATION_CONFLICT",
            )
        stored_identity = (
            stored_data.get("identity", {}) if stored_data is not None else {}
        )
        stored_uuid = (
            stored_identity.get("target_uuid")
            if isinstance(stored_identity, Mapping)
            else None
        )
        target_uuid = _project_uuid(context, inputs.get("target_uuid", stored_uuid))
        if (
            context.manifest is not None
            and context.manifest.project_uuid != target_uuid
        ):
            raise PlanError(
                "Canonical project UUID changed since planning.",
                code="RELEASELEDGER_PROJECT_UUID_MISMATCH",
            )
        legacy_uuid_value = legacy_config.get(
            "project_uuid", legacy_config.get("ledger_uuid")
        )
        legacy_uuid = legacy_uuid_value if isinstance(legacy_uuid_value, str) else None
        transformed = transform_legacy_config(legacy_config)
        merged_config, merge_changes = merge_canonical_config(
            transformed, context.canonical_config
        )
        rendered_config = render_config(merged_config)
        manifest_output = _manifest_text(context, target_uuid)

        config_dir = context.canonical_config_path.parent
        data_target = context.canonical_data_root
        indexes_target = _indexes_root(root, target_uuid)
        config_binding = _binding(target_uuid, "config", "project")
        data_binding = _binding(target_uuid, "data", "project")
        indexes_binding = _binding(target_uuid, "indexes", "cache")
        config_state = _binding_marker(config_dir, config_binding)
        data_state = _binding_marker(data_target, data_binding)
        indexes_state = _binding_marker(indexes_target, indexes_binding)
        _check_destination_states(
            context,
            inventory,
            merged_config,
            config_state,
            data_state,
            indexes_state,
            blockers,
        )
        target_paths = (
            config_dir,
            data_target,
            indexes_target,
            context.manifest_path,
            root / ".ledgermigrate" / "staging" / "releaseledger",
            root / ".ledgermigrate" / "backups" / "releaseledger",
        )
        journal_blockers, journal_warnings, journal_findings, journal_digest = (
            _migration_journal_blockers(root, target_paths)
        )
        blockers.extend(journal_blockers)
        warnings.extend(journal_warnings)
        if inventory["excluded_paths"]:
            warnings.append(
                "Legacy indexes and known temporary files are excluded and will "
                "be rebuilt or retained as non-authoritative cache."
            )
        warnings.append("Legacy Releaseledger source will be retained after migration.")
        source_paths = _context_paths(context)
        source_fingerprint = fingerprint_paths(root, source_paths)
        legacy_fingerprint = fingerprint_paths(root, (config_path, data_root))
        manifest_uuid = (
            context.manifest.project_uuid if context.manifest is not None else None
        )
        provider_data.update(
            {
                "source": {
                    "config_path": config_path.relative_to(root).as_posix(),
                    "data_root": data_root.relative_to(root).as_posix(),
                    "format": SOURCE_FORMAT,
                    "config_sha256": hashlib.sha256(
                        config_path.read_bytes()
                    ).hexdigest(),
                },
                "identity": {
                    "manifest_uuid": manifest_uuid,
                    "legacy_uuid": legacy_uuid,
                    "target_uuid": target_uuid,
                },
                "inventory": inventory,
                "target": {
                    "config": context.canonical_config_path.relative_to(
                        root
                    ).as_posix(),
                    "config_directory": config_dir.relative_to(root).as_posix(),
                    "data": data_target.relative_to(root).as_posix(),
                    "indexes": str(indexes_target),
                    "manifest": context.manifest_path.relative_to(root).as_posix(),
                    "config_binding": storage_binding_to_mapping(config_binding),
                    "data_binding": storage_binding_to_mapping(data_binding),
                    "indexes_binding": storage_binding_to_mapping(indexes_binding),
                },
                "actions": [
                    {"kind": "copy-durable-file", "path": path}
                    for path in inventory["selected_paths"]
                ]
                + [
                    {
                        "kind": "write-config",
                        "path": context.canonical_config_path.relative_to(
                            root
                        ).as_posix(),
                    },
                    {
                        "kind": "write-binding",
                        "path": str(
                            config_dir.relative_to(root) / ".ledger-project.toml"
                        ),
                    },
                    {
                        "kind": "write-binding",
                        "path": str(
                            data_target.relative_to(root) / ".ledger-project.toml"
                        ),
                    },
                    {
                        "kind": "write-binding",
                        "path": str(indexes_target / ".ledger-project.toml"),
                    },
                    {
                        "kind": "merge-manifest",
                        "path": context.manifest_path.relative_to(root).as_posix(),
                    },
                ],
                "transformed_config": rendered_config,
                "manifest_output": manifest_output,
                "merge_changes": merge_changes,
                "destination_states": {
                    "config": config_state,
                    "data": data_state,
                    "indexes": indexes_state,
                },
                "destination_fingerprints": {
                    "config_directory": _path_hash(config_dir),
                    "data": _path_hash(data_target),
                    "indexes": _path_hash(indexes_target),
                },
                "legacy_source_fingerprint": legacy_fingerprint,
                "journal_findings": journal_findings,
                "journal_set_sha256": journal_digest,
                "plan_inputs": {"identity_policy": "canonical-manifest-wins"},
            }
        )
    except PlanError as exc:
        blockers.append({"code": exc.code, "message": str(exc), "details": exc.details})
        source_paths = _context_paths(context)
        safe_paths = []
        for path in source_paths:
            try:
                path.resolve(strict=False).relative_to(root)
            except ValueError:
                continue
            safe_paths.append(path)
        source_fingerprint = fingerprint_paths(root, safe_paths)
        provider_data.update(
            {"source": {}, "identity": {}, "inventory": {}, "target": {}, "actions": []}
        )
    return ProviderPlanResult(
        source_fingerprint=source_fingerprint,
        blockers=tuple(blockers),
        warnings=tuple(sorted(set(warnings))),
        provider_data=provider_data,
        backup_mode="provider",
    )


def revalidate_legacy_plan(
    project_root: Path, detection: Detection, provider_data: Mapping[str, Any]
) -> ProviderPlanResult:
    identity = provider_data.get("identity")
    target_uuid = identity.get("target_uuid") if isinstance(identity, Mapping) else None
    return build_legacy_plan(
        project_root,
        detection,
        {"target_uuid": target_uuid} if isinstance(target_uuid, str) else {},
        stored_data=provider_data,
    )


def _copy_inventory(
    source_root: Path, destination_root: Path, inventory: Mapping[str, Any]
) -> None:
    files = inventory.get("files")
    if not isinstance(files, list):
        raise ApplyError(
            "Releaseledger inventory is malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    for row in files:
        if (
            not isinstance(row, Mapping)
            or not isinstance(row.get("path"), str)
            or not isinstance(row.get("sha256"), str)
        ):
            raise ApplyError(
                "Releaseledger inventory entry is malformed.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        relative = Path(row["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ApplyError(
                "Releaseledger inventory contains an unsafe path.",
                code="RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
            )
        source = source_root / relative
        target = destination_root / relative
        if source.is_symlink() or not source.is_file():
            raise ApplyError(
                f"Legacy source file is missing or unsafe: {source}",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        if hashlib.sha256(source.read_bytes()).hexdigest() != row["sha256"]:
            raise ApplyError(
                f"Legacy source file changed: {source}", code="LEDGERMIGRATE_STALE_PLAN"
            )
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
        if hashlib.sha256(target.read_bytes()).hexdigest() != row["sha256"]:
            raise ApplyError(
                f"Staged file hash mismatch: {target}",
                code="RELEASELEDGER_INVENTORY_MISMATCH",
            )


def _backup_path(root: Path, backup_root: Path, target: Path) -> Path | None:
    if not target.exists() and not target.is_symlink():
        return None
    if target.is_symlink():
        raise ApplyError(
            f"Refusing to back up symlink target {target}.",
            code="RELEASELEDGER_DESTINATION_CONFLICT",
        )
    try:
        relative = target.relative_to(root)
    except ValueError:
        relative = Path("external") / hashlib.sha256(str(target).encode()).hexdigest()
    backup = backup_root / relative
    backup.parent.mkdir(parents=True, exist_ok=True)
    if target.is_dir():
        shutil.copytree(target, backup, symlinks=False)
    else:
        shutil.copy2(target, backup)
    return backup


def _restore_path(target: Path, backup: Path | None) -> None:
    if target.is_dir() and not target.is_symlink():
        shutil.rmtree(target)
    else:
        target.unlink(missing_ok=True)
    if backup is None:
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    if backup.is_dir():
        shutil.copytree(backup, target)
    else:
        shutil.copy2(backup, target)


def _rollback_activation(
    targets: Sequence[Path],
    backups: Mapping[Path, Path | None],
    path_existed: Mapping[Path, bool],
) -> None:
    for target in reversed(targets):
        _restore_path(target, backups[target])
    for path in sorted(path_existed, key=lambda item: len(item.parts), reverse=True):
        if (
            not path_existed[path]
            and path.is_dir()
            and not path.is_symlink()
            and not any(path.iterdir())
        ):
            path.rmdir()


def _activated_fingerprint(root: Path, provider_data: Mapping[str, Any]) -> str:
    target = provider_data["target"]
    paths = (
        root / target["manifest"],
        root / target["config"],
        root / target["config_directory"] / ".ledger-project.toml",
        root / target["data"],
        Path(target["indexes"]) / ".ledger-project.toml",
    )
    return bound_fingerprint(root, paths)


def apply_legacy_plan(context: MigrationContext, step: StepSpec) -> StepApplyResult:
    root = context.project_root.resolve()
    detection = Detection(
        "releaseledger",
        str(root),
        "migration_required",
        SOURCE_FORMAT,
        TARGET_FORMAT,
    )
    try:
        with MigrationLock(root, context.plan.plan_id):
            current = revalidate_legacy_plan(
                root, detection, context.plan.provider_data
            )
            if (
                current.blockers
                or current.source_fingerprint != context.plan.source_fingerprint
                or current.provider_data != context.plan.provider_data
            ):
                raise ApplyError(
                    "Releaseledger migration evidence changed after acquiring "
                    "the write lock.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                )
            return _apply_legacy_plan_locked(context, step)
    except StorageMigrationError as exc:
        raise ApplyError(str(exc), code=exc.code) from exc


def _stage_legacy_outputs(
    transaction_root: Path,
    staged_data: Path,
    data: Mapping[str, Any],
    inventory: Mapping[str, Any],
) -> tuple[str, str, str]:
    identity = data.get("identity")
    if not isinstance(identity, Mapping) or not isinstance(
        identity.get("target_uuid"), str
    ):
        raise ApplyError(
            "Releaseledger identity is malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    project_uuid = identity["target_uuid"]
    write_storage_binding(staged_data, _binding(project_uuid, "data", "project"))
    config_text = data.get("transformed_config")
    if not isinstance(config_text, str):
        raise ApplyError(
            "Releaseledger transformed config is missing.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    staged_config = transaction_root / "config.toml"
    staged_config.write_text(config_text, encoding="utf-8")
    parsed = tomllib.loads(staged_config.read_text(encoding="utf-8"))
    if parsed.get("config_version") != 2:
        raise ApplyError(
            "Staged Releaseledger config failed validation.",
            code="RELEASELEDGER_STAGE_INVALID",
        )
    manifest_output = data.get("manifest_output")
    if not isinstance(manifest_output, str):
        raise ApplyError(
            "Releaseledger manifest output is missing.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    staged_manifest = transaction_root / "ledger.toml"
    staged_manifest.write_text(manifest_output, encoding="utf-8")
    parse_ledger_manifest_v3(tomllib.loads(staged_manifest.read_text(encoding="utf-8")))
    staged_inventory = build_inventory(staged_data)
    if not _inventory_conserved(staged_inventory, inventory):
        raise ApplyError(
            "Staged Releaseledger inventory differs from the source.",
            code="RELEASELEDGER_INVENTORY_MISMATCH",
        )
    return project_uuid, config_text, manifest_output


def _activate_legacy_outputs(
    root: Path,
    data: Mapping[str, Any],
    inventory: Mapping[str, Any],
    project_uuid: str,
    config_dir: Path,
    data_path: Path,
    indexes_path: Path,
    index_marker: Path,
    config_path: Path,
    manifest_path: Path,
    staged_data: Path,
    config_text: str,
    manifest_output: str,
    data_exact: bool,
    config_exact: bool,
    manifest_exact: bool,
) -> None:
    config_dir.mkdir(parents=True, exist_ok=True)
    data_path.parent.mkdir(parents=True, exist_ok=True)
    if not data_exact:
        if data_path.exists():
            if data_path.is_dir():
                shutil.rmtree(data_path)
            else:
                data_path.unlink()
        shutil.copytree(staged_data, data_path)
    actual_data = read_storage_binding(data_path)
    if not storage_bindings_match(
        actual_data, _binding(project_uuid, "data", "project")
    ):
        raise ApplyError(
            "Activated Releaseledger data binding is inconsistent.",
            code="RELEASELEDGER_BINDING_CONFLICT",
        )
    if not config_exact:
        atomic_write_text(config_path, config_text)
        write_storage_binding(config_dir, _binding(project_uuid, "config", "project"))
    actual_config = read_storage_binding(config_dir)
    if not storage_bindings_match(
        actual_config, _binding(project_uuid, "config", "project")
    ):
        raise ApplyError(
            "Activated Releaseledger config binding is inconsistent.",
            code="RELEASELEDGER_BINDING_CONFLICT",
        )
    indexes_path.mkdir(parents=True, exist_ok=True)
    actual_index = read_storage_binding(indexes_path) if index_marker.exists() else None
    expected_index = _binding(project_uuid, "indexes", "cache")
    if actual_index is None:
        write_storage_binding(indexes_path, expected_index)
    elif not storage_bindings_match(actual_index, expected_index):
        raise ApplyError(
            "Releaseledger indexes binding changed during apply.",
            code="RELEASELEDGER_BINDING_CONFLICT",
        )
    if not manifest_exact:
        atomic_write_text(manifest_path, manifest_output)
    if not _activated_fingerprint(root, data):
        raise ApplyError(
            "Activated Releaseledger output could not be fingerprinted.",
            code="RELEASELEDGER_STAGE_INVALID",
        )
    if not _inventory_conserved(build_inventory(data_path), inventory):
        raise ApplyError(
            "Activated Releaseledger inventory differs from the source.",
            code="RELEASELEDGER_INVENTORY_MISMATCH",
        )


def _apply_legacy_plan_locked(
    context: MigrationContext, step: StepSpec
) -> StepApplyResult:
    if step.step_id != STEP_ID:
        raise ApplyError(
            f"Unexpected Releaseledger step {step.step_id}.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    root = context.project_root.resolve()
    data = context.plan.provider_data
    if (
        data.get("schema") != PLAN_SCHEMA
        or data.get("source", {}).get("format") != SOURCE_FORMAT
    ):
        raise ApplyError(
            "Releaseledger migration plan has an invalid schema.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    source = data.get("source")
    inventory = data.get("inventory")
    target_data = data.get("target")
    if (
        not isinstance(source, Mapping)
        or not isinstance(inventory, Mapping)
        or not isinstance(target_data, Mapping)
    ):
        raise ApplyError(
            "Releaseledger migration plan is incomplete.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    destination_states = data.get("destination_states")
    if not isinstance(destination_states, Mapping):
        raise ApplyError(
            "Releaseledger destination states are missing.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    data_exact = (
        isinstance(destination_states.get("data"), Mapping)
        and destination_states["data"].get("state") == "owned-exact"
    )
    config_exact = (
        isinstance(destination_states.get("config"), Mapping)
        and destination_states["config"].get("state") == "owned-exact"
    )
    indexes_exact = (
        isinstance(destination_states.get("indexes"), Mapping)
        and destination_states["indexes"].get("state") == "owned-exact"
    )
    source_root = root / str(source["data_root"])
    config_source = root / str(source["config_path"])
    if hashlib.sha256(config_source.read_bytes()).hexdigest() != source.get(
        "config_sha256"
    ):
        raise ApplyError(
            "Legacy Releaseledger config changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    if build_inventory(source_root).get("fingerprint") != inventory.get("fingerprint"):
        raise ApplyError(
            "Legacy Releaseledger data changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )

    plan_id = context.plan.plan_id
    transaction_root = root / ".ledgermigrate" / "staging" / "releaseledger" / plan_id
    backup_root = root / ".ledgermigrate" / "backups" / "releaseledger" / plan_id
    if (
        transaction_root.exists()
        or transaction_root.is_symlink()
        or backup_root.exists()
        or backup_root.is_symlink()
    ):
        raise ApplyError(
            "Releaseledger staging or backup path already exists.",
            code="RELEASELEDGER_STAGE_INVALID",
            details={"stage": str(transaction_root), "backup": str(backup_root)},
        )
    transaction_root.parent.mkdir(parents=True, exist_ok=True)
    transaction_root.mkdir()
    staged_data = transaction_root / "data"
    staged_data.mkdir()
    activated = False
    targets: tuple[Path, ...] = ()
    backups: dict[Path, Path | None] = {}
    path_existed: dict[Path, bool] = {}
    receipt_dir = root / ".ledgermigrate" / "providers" / "releaseledger"
    receipt_path = receipt_dir / f"{plan_id}.json"
    receipt_created = False
    try:
        _copy_inventory(source_root, staged_data, inventory)
        project_uuid, config_text, manifest_output = _stage_legacy_outputs(
            transaction_root, staged_data, data, inventory
        )

        config_path = root / str(target_data["config"])
        config_dir = root / str(target_data["config_directory"])
        data_path = root / str(target_data["data"])
        manifest_path = root / str(target_data["manifest"])
        indexes_path = Path(str(target_data["indexes"]))
        index_marker = indexes_path / ".ledger-project.toml"
        backup_root.mkdir(parents=True)
        manifest_path = root / str(target_data["manifest"])
        config_path = root / str(target_data["config"])
        config_dir = root / str(target_data["config_directory"])
        data_path = root / str(target_data["data"])
        indexes_path = Path(str(target_data["indexes"]))
        index_marker = indexes_path / ".ledger-project.toml"
        manifest_exact = (
            manifest_path.is_file()
            and manifest_path.read_text(encoding="utf-8") == manifest_output
        )
        mutable_targets: list[Path] = []
        if not manifest_exact:
            mutable_targets.append(manifest_path)
        if not config_exact:
            mutable_targets.extend((config_path, config_dir / ".ledger-project.toml"))
        if not data_exact:
            mutable_targets.append(data_path)
        if not indexes_exact:
            mutable_targets.append(index_marker)
        targets = tuple(mutable_targets)
        path_existed = {
            path: path.exists() or path.is_symlink()
            for path in (
                config_dir,
                data_path.parent,
                indexes_path,
                manifest_path.parent,
            )
        }
        for target in targets:
            backups[target] = _backup_path(root, backup_root, target)
        try:
            _activate_legacy_outputs(
                root,
                data,
                inventory,
                project_uuid,
                config_dir,
                data_path,
                indexes_path,
                index_marker,
                config_path,
                manifest_path,
                staged_data,
                config_text,
                manifest_output,
                data_exact,
                config_exact,
                manifest_exact,
            )
        except BaseException:
            _rollback_activation(targets, backups, path_existed)
            raise
        activated = True

        receipt_dir.mkdir(parents=True, exist_ok=True)
        receipt = {
            "schema": RECEIPT_SCHEMA,
            "plan_id": plan_id,
            "step_id": STEP_ID,
            "source": dict(source),
            "legacy_source_fingerprint": data.get("legacy_source_fingerprint"),
            "source_preserved": True,
            "target_uuid": project_uuid,
            "target": dict(target_data),
            "output_inventory": dict(inventory),
            "output_fingerprint_at_apply": _activated_fingerprint(root, data),
            "backup_root": str(backup_root.relative_to(root)),
            "journal_set_sha256": data.get("journal_set_sha256"),
            "journal_findings": data.get("journal_findings", []),
        }
        atomic_create_text(
            receipt_path,
            json.dumps(receipt, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
        )
        receipt_created = True
    except BaseException:
        if activated:
            if receipt_created:
                receipt_path.unlink(missing_ok=True)
            _rollback_activation(targets, backups, path_existed)
        if transaction_root.exists():
            shutil.rmtree(transaction_root)
        if backup_root.exists():
            shutil.rmtree(backup_root)
        raise
    shutil.rmtree(transaction_root, ignore_errors=True)
    return StepApplyResult(
        status="applied",
        backup_paths=(str(backup_root),),
        provider_receipt_path=str(receipt_path),
        details={
            "inventory": inventory,
            "output_fingerprint": receipt["output_fingerprint_at_apply"],
        },
    )
