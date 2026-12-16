from __future__ import annotations

import hashlib
import json
import re
import shutil
import stat
from collections.abc import Mapping, MutableMapping, MutableSequence, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

import tomlkit
import tomllib
import yaml
from ledgercore import StorageBinding
from ledgercore.atomic import atomic_write_text
from ledgercore.errors import FrontMatterError, LedgerLayoutError, StorageBindingError
from ledgercore.frontmatter import split_front_matter_text
from ledgercore.manifest import parse_ledger_manifest_v3
from ledgercore.storage_binding import (
    read_storage_binding,
    storage_binding_from_mapping,
    storage_binding_to_mapping,
    storage_bindings_match,
    write_storage_binding,
)
from ledgercore.yamlio import write_yaml

from ....errors import PlanError
from ....fingerprints import fingerprint_paths
from ....models import Detection, MigrationPlan, ProviderPlanResult, StepSpec
from ..context import ArchledgerContext, LegacyCandidate, discover_archledger_context

STEP_ID = "archledger-project-layout-v10-to-current"
SOURCE_FORMAT = "archledger:project-layout-v10-source-4"
TARGET_FORMAT = "archledger:config-12-layout-3-source-4"
PLAN_SCHEMA = "ledgermigrate.archledger.project-layout.v1"


def _reviewed_inputs(inputs: Mapping[str, object]) -> dict[str, str]:
    unknown = set(inputs) - {"identity_policy", "destination_policy"}
    if unknown:
        raise PlanError(
            "Archledger plan received unknown inputs.",
            code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
            details={"keys": sorted(unknown)},
        )
    identity_policy = inputs.get("identity_policy", "strict")
    destination_policy = inputs.get("destination_policy", "block")
    if not isinstance(identity_policy, str) or identity_policy not in {
        "strict",
        "adopt-project",
    }:
        raise PlanError(
            "Archledger identity_policy must be 'strict' or 'adopt-project'.",
            code="ARCHLEDGER_INVALID_PLAN_INPUT",
            details={"identity_policy": identity_policy},
        )
    if not isinstance(destination_policy, str) or destination_policy not in {
        "block",
        "replace-placeholders",
    }:
        raise PlanError(
            "Archledger destination_policy must be 'block' or 'replace-placeholders'.",
            code="ARCHLEDGER_INVALID_PLAN_INPUT",
            details={"destination_policy": destination_policy},
        )
    return {
        "identity_policy": str(identity_policy),
        "destination_policy": str(destination_policy),
    }


def _exact_candidate(
    context: ArchledgerContext, detection: Detection
) -> LegacyCandidate:
    config_path = context.project_root / ".ledger" / "arch" / "archledger.toml"
    for candidate in context.legacy_candidates:
        if candidate.config_path == config_path and candidate.config is not None:
            source = candidate.config.get("source")
            if (
                candidate.data_root is not None
                and candidate.data_root.is_dir()
                and candidate.config.get("config_version") == 10
                and isinstance(source, dict)
                and source.get("format") == "markdown"
                and source.get("schema_version") == 4
            ):
                return candidate
    raise PlanError(
        "The exact Archledger v10/source-4 source changed after detection.",
        code="ARCHLEDGER_SOURCE_CHANGED",
        details={"detection_format": detection.format_id},
    )


def _project_uuid(manifest: dict[str, Any] | None) -> str | None:
    project = manifest.get("project") if manifest is not None else None
    value = project.get("uuid") if isinstance(project, dict) else None
    return value if isinstance(value, str) else None


_SECTION_PLACEHOLDER = "<!-- archledger: add section-level prose here -->"
_ALLOWED_SECTION_METADATA = {
    "schema_version",
    "id",
    "kind",
    "type",
    "section",
    "title",
    "order",
    "status",
    "version",
    "body_format",
}


def _section_sources(candidate: LegacyCandidate) -> tuple[list[Path], str | None]:
    data_root = candidate.data_root
    if data_root is None or candidate.config is None:
        return [], "ARCHLEDGER_SOURCE_SECTIONS_MISSING"
    profiles = candidate.config.get("profiles")
    arc42 = profiles.get("arc42") if isinstance(profiles, dict) else None
    sections_value = arc42.get("sections_dir") if isinstance(arc42, dict) else None
    directories: list[Path] = []
    if isinstance(sections_value, str) and sections_value:
        configured = (data_root / sections_value).resolve(strict=False)
        try:
            configured.relative_to(data_root.resolve())
        except ValueError:
            return [], "ARCHLEDGER_INVALID_SECTIONS_DIR"
        directories.append(configured)
    directories.append(data_root / "sections")
    files = {
        path
        for directory in directories
        if directory.is_dir()
        for path in directory.rglob("*.md")
        if path.is_file()
    }
    if not files:
        return [], "ARCHLEDGER_SOURCE_SECTIONS_MISSING"
    return (
        sorted(
            files,
            key=lambda path: path.relative_to(data_root).as_posix(),
        ),
        None,
    )


def _read_section(path: Path) -> tuple[dict[str, object], str, bytes] | None:
    try:
        data = path.read_bytes()
        metadata, body = split_front_matter_text(data.decode("utf-8"))
    except (OSError, UnicodeDecodeError, FrontMatterError):
        return None
    return metadata, body, data


def _is_generated_placeholder(
    source_metadata: Mapping[str, object], destination: Path
) -> bool:
    parsed = _read_section(destination)
    if parsed is None:
        return False
    metadata, body, _data = parsed
    if set(metadata) - _ALLOWED_SECTION_METADATA:
        return False
    if (
        metadata.get("schema_version") != 4
        or metadata.get("version") != 1
        or metadata.get("status") != "accepted"
        or metadata.get("section") != source_metadata.get("section")
    ):
        return False
    for key in ("id", "kind", "type", "title", "order", "body_format"):
        if key in metadata and metadata.get(key) != source_metadata.get(key):
            return False
    if metadata.get("type", "section") != "section":
        return False
    if metadata.get("body_format", "markdown") != "markdown":
        return False
    normalized_body = body.replace("\r\n", "\n").replace("\r", "\n").strip()
    return normalized_body == _SECTION_PLACEHOLDER


def _section_plan(
    context: ArchledgerContext,
    candidate: LegacyCandidate,
    destination_policy: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    sources, source_error = _section_sources(candidate)
    if source_error is not None:
        return [], [{"code": source_error}], 0
    assert candidate.data_root is not None
    actions: list[dict[str, Any]] = []
    blockers: list[dict[str, Any]] = []
    for source in sources:
        parsed = _read_section(source)
        if parsed is None:
            blockers.append(
                {
                    "code": "ARCHLEDGER_SOURCE_SECTION_INVALID",
                    "path": source.relative_to(context.project_root).as_posix(),
                }
            )
            continue
        metadata, _body, source_bytes = parsed
        if (
            metadata.get("schema_version") != 4
            or not isinstance(metadata.get("section"), str)
            or metadata.get("type", "section") != "section"
        ):
            blockers.append(
                {
                    "code": "ARCHLEDGER_SOURCE_SECTION_INVALID",
                    "path": source.relative_to(context.project_root).as_posix(),
                }
            )
            continue
        relative = source.relative_to(candidate.data_root)
        if relative.parts[:3] != ("profiles", "arc42", "sections"):
            relative = Path("profiles") / "arc42" / "sections" / source.name
        destination = context.canonical_data_root / relative
        source_sha256 = hashlib.sha256(source_bytes).hexdigest()
        action: dict[str, Any] = {
            "source": source.relative_to(context.project_root).as_posix(),
            "destination": destination.relative_to(context.project_root).as_posix(),
            "source_sha256": source_sha256,
            "expected_output_sha256": source_sha256,
        }
        if not destination.exists():
            actions.append({"kind": "copy", **action})
            continue
        destination_bytes = destination.read_bytes()
        destination_sha256 = hashlib.sha256(destination_bytes).hexdigest()
        if destination_bytes == source_bytes:
            actions.append(
                {
                    "kind": "skip-identical",
                    **action,
                    "prior_destination_sha256": destination_sha256,
                }
            )
            continue
        if destination_policy == "replace-placeholders" and _is_generated_placeholder(
            metadata, destination
        ):
            actions.append(
                {
                    "kind": "replace-placeholder",
                    **action,
                    "prior_destination_sha256": destination_sha256,
                }
            )
            continue
        blockers.append(
            {
                "code": "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
                "source": action["source"],
                "destination": action["destination"],
            }
        )
    actions.sort(key=lambda item: str(item["destination"]))
    return actions, blockers, len(sources)


def _manifest_action(
    context: ArchledgerContext, project_uuid: str
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    path = context.manifest_path
    if path.is_symlink():
        return None, [{"code": "ARCHLEDGER_PROJECT_MANIFEST_INVALID"}]
    try:
        raw = path.read_bytes()
        document = tomlkit.parse(raw.decode("utf-8"))
        manifest = parse_ledger_manifest_v3(document)
    except (
        OSError,
        UnicodeDecodeError,
        tomlkit.exceptions.ParseError,
        LedgerLayoutError,
    ):
        return None, [{"code": "ARCHLEDGER_PROJECT_MANIFEST_INVALID"}]
    if manifest.project_uuid != project_uuid:
        return None, [{"code": "ARCHLEDGER_PROJECT_MANIFEST_INVALID"}]
    ledgers = document.get("ledgers")
    changed = False
    if ledgers is None:
        ledgers = tomlkit.table()
        document["ledgers"] = ledgers
        changed = True
    if not isinstance(ledgers, MutableMapping):
        return None, [{"code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT"}]
    archledger = ledgers.get("archledger")
    if archledger is None:
        archledger = tomlkit.table()
        ledgers["archledger"] = archledger
        changed = True
    if not isinstance(archledger, MutableMapping):
        return None, [{"code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT"}]
    mounts = archledger.get("mounts")
    if mounts is None:
        mounts = tomlkit.table()
        archledger["mounts"] = mounts
        changed = True
    if not isinstance(mounts, MutableMapping):
        return None, [{"code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT"}]
    indexes_mount = mounts.get("indexes")
    if indexes_mount is not None:
        if (
            not isinstance(indexes_mount, MutableMapping)
            or set(indexes_mount) != {"storage"}
            or indexes_mount.get("storage") != "cache"
        ):
            return None, [
                {
                    "code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT",
                    "mount": "indexes",
                }
            ]
        del mounts["indexes"]
        changed = True
    unexpected_mounts = set(mounts) - {"data"}
    if unexpected_mounts:
        return None, [
            {
                "code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT",
                "mount": min(unexpected_mounts),
            }
        ]
    for mount_name, storage in (("data", "project"),):
        mount = mounts.get(mount_name)
        if mount is None:
            mount = tomlkit.table()
            mount["storage"] = storage
            mounts[mount_name] = mount
            changed = True
            continue
        if (
            not isinstance(mount, MutableMapping)
            or mount.get("storage") != storage
            or "root" in mount
        ):
            return None, [
                {
                    "code": "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT",
                    "mount": mount_name,
                }
            ]
    try:
        parse_ledger_manifest_v3(document)
    except LedgerLayoutError:
        return None, [{"code": "ARCHLEDGER_PROJECT_MANIFEST_INVALID"}]
    output = tomlkit.dumps(document).encode("utf-8") if changed else raw
    digest = hashlib.sha256(output).hexdigest()
    return {
        "kind": "merge-manifest" if changed else "verify-registration",
        "source": path.relative_to(context.project_root).as_posix(),
        "destination": path.relative_to(context.project_root).as_posix(),
        "source_sha256": hashlib.sha256(raw).hexdigest(),
        "prior_destination_sha256": hashlib.sha256(raw).hexdigest(),
        "expected_output_sha256": digest,
        "output": output.decode("utf-8"),
        "project_uuid": project_uuid,
    }, []


def _binding_action(
    context: ArchledgerContext, project_uuid: str, mount_name: str
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    marker_root = (
        context.canonical_data_root
        if mount_name == "data"
        else context.canonical_config_path.parent
    )
    marker = marker_root / ".ledger-project.toml"
    binding = StorageBinding(
        schema_version=1,
        layout_version=3,
        project_uuid=project_uuid,
        project_name=None,
        tool="archledger",
        mount=mount_name,
        storage="project",
    )
    expected_text = tomlkit.dumps(storage_binding_to_mapping(binding))
    if not expected_text.endswith("\n"):
        expected_text += "\n"
    expected_hash = hashlib.sha256(expected_text.encode("utf-8")).hexdigest()
    if marker.is_symlink():
        return None, [
            {
                "code": "ARCHLEDGER_STORAGE_BINDING_CONFLICT",
                "path": marker.relative_to(context.project_root).as_posix(),
            }
        ]
    if marker.exists():
        try:
            actual = read_storage_binding(marker)
        except StorageBindingError:
            return None, [
                {
                    "code": "ARCHLEDGER_STORAGE_BINDING_CONFLICT",
                    "path": marker.relative_to(context.project_root).as_posix(),
                }
            ]
        if not storage_bindings_match(actual, binding):
            return None, [
                {
                    "code": "ARCHLEDGER_STORAGE_BINDING_CONFLICT",
                    "path": marker.relative_to(context.project_root).as_posix(),
                }
            ]
        actual_hash = hashlib.sha256(marker.read_bytes()).hexdigest()
        return {
            "kind": "verify-binding",
            "destination": marker.relative_to(context.project_root).as_posix(),
            "expected_output_sha256": actual_hash,
            "mount": mount_name,
            "project_uuid": project_uuid,
        }, []
    return {
        "kind": "write-binding",
        "destination": marker.relative_to(context.project_root).as_posix(),
        "expected_output_sha256": expected_hash,
        "mount": mount_name,
        "project_uuid": project_uuid,
    }, []


def _storage_action(
    context: ArchledgerContext,
    candidate: LegacyCandidate,
    project_uuid: str,
    legacy_uuid: str | None,
    highest_number: int,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], int | None]:
    if candidate.data_root is None:
        return None, [{"code": "ARCHLEDGER_SOURCE_METADATA_INVALID"}], None
    source_path = candidate.data_root / "storage.yaml"
    destination = context.canonical_data_root / "storage.yaml"

    def read_metadata(
        path: Path, allowed_uuids: set[str]
    ) -> tuple[dict[str, Any], bytes] | None:
        if not path.exists() and not path.is_symlink():
            return None
        if path.is_symlink() or not path.is_file():
            raise ValueError("storage_metadata_must_be_a_regular_file")
        raw = path.read_bytes()
        payload = yaml.safe_load(raw.decode("utf-8"))
        if not isinstance(payload, Mapping):
            raise TypeError("storage_metadata_must_be_a_mapping")
        storage_version = payload.get("storage_version")
        project_id = payload.get("project_uuid")
        created_with = payload.get("created_with_archledger")
        version = payload.get("version")
        next_number = payload.get("next_number")
        if (
            isinstance(storage_version, bool)
            or not isinstance(storage_version, int)
            or storage_version not in {2, 3}
        ):
            raise ValueError("storage_version_must_be_2_or_3")
        if not isinstance(project_id, str) or project_id not in allowed_uuids:
            raise ValueError("storage_project_uuid_mismatch")
        if not isinstance(created_with, str) or not created_with:
            raise ValueError("created_with_archledger_must_be_a_string")
        if version is None and storage_version == 2:
            version = 1
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise ValueError("storage_version_counter_must_be_positive")
        if (
            isinstance(next_number, bool)
            or not isinstance(next_number, int)
            or next_number < 1
        ):
            raise ValueError("storage_next_number_must_be_positive")
        return {
            "storage_version": storage_version,
            "created_with_archledger": created_with,
            "project_uuid": project_id,
            "version": version,
            "next_number": next_number,
        }, raw

    try:
        allowed_source_uuids = {project_uuid}
        if legacy_uuid is not None:
            allowed_source_uuids.add(legacy_uuid)
        source_metadata = read_metadata(source_path, allowed_source_uuids)
        target_metadata = read_metadata(destination, {project_uuid})
    except (OSError, UnicodeDecodeError, yaml.YAMLError, ValueError, TypeError) as exc:
        failed_path = source_path if source_path.exists() else destination
        return (
            None,
            [
                {
                    "code": "ARCHLEDGER_SOURCE_METADATA_INVALID",
                    "path": failed_path.relative_to(context.project_root).as_posix(),
                    "reason": str(exc),
                }
            ],
            None,
        )

    source_values = source_metadata[0] if source_metadata is not None else None
    target_values = target_metadata[0] if target_metadata is not None else None
    created_with = (
        source_values["created_with_archledger"]
        if source_values is not None
        else target_values["created_with_archledger"]
        if target_values is not None
        else "ledgermigrate"
    )
    versions = [
        value["version"]
        for value in (source_values, target_values)
        if value is not None
    ]
    counters = [
        value["next_number"]
        for value in (source_values, target_values)
        if value is not None
    ]
    stored_next_number = counters[0] if counters else None
    metadata = {
        "storage_version": 3,
        "created_with_archledger": created_with,
        "project_uuid": project_uuid,
        "version": max(versions, default=1),
        "next_number": max(*counters, highest_number + 1, 1),
    }
    output = yaml.safe_dump(metadata, sort_keys=False, allow_unicode=True).encode(
        "utf-8"
    )
    destination_bytes = target_metadata[1] if target_metadata is not None else None
    return (
        {
            "kind": (
                "verify-storage-metadata"
                if destination_bytes == output
                else "write-storage-metadata"
            ),
            "source": (
                source_path.relative_to(context.project_root).as_posix()
                if source_metadata is not None
                else None
            ),
            "destination": destination.relative_to(context.project_root).as_posix(),
            "source_sha256": (
                hashlib.sha256(source_metadata[1]).hexdigest()
                if source_metadata is not None
                else None
            ),
            "prior_destination_sha256": (
                hashlib.sha256(destination_bytes).hexdigest()
                if destination_bytes is not None
                else None
            ),
            "expected_output_sha256": hashlib.sha256(output).hexdigest(),
            "project_uuid": project_uuid,
            "metadata_source": (
                "preserved" if source_metadata is not None else "synthesized"
            ),
            "source_storage_version": (
                source_values["storage_version"] if source_values is not None else None
            ),
            "storage_version": 3,
            "created_with_archledger": created_with,
            "version": metadata["version"],
            "next_number": metadata["next_number"],
        },
        [],
        stored_next_number,
    )


def _state_actions(
    context: ArchledgerContext,
    candidate: LegacyCandidate,
    project_uuid: str,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    tuple[str, ...],
    dict[str, Any],
    dict[str, Any],
]:
    if candidate.data_root is None:
        return [], [], (), {}, {}

    def read_json(path: Path) -> tuple[bytes, dict[str, Any] | None] | None:
        if not path.exists() and not path.is_symlink():
            return None
        if path.is_symlink() or not path.is_file():
            raise OSError("state file is not a regular file")
        raw = path.read_bytes()
        try:
            value = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return raw, None
        return raw, value if isinstance(value, dict) else None

    def source_state_matches(value: dict[str, Any] | None) -> bool:
        if value is None:
            return False
        schema = value.get("schema")
        version = value.get("version")
        return (
            schema in {"archledger.source-state.v2", "archledger.source-state.v3"}
            and value.get("project_uuid") == project_uuid
            and isinstance(value.get("project_name"), str)
            and isinstance(value.get("reason"), str)
            and isinstance(value.get("scanner"), dict)
            and isinstance(value.get("files"), dict)
            and isinstance(value.get("directories"), dict)
            and (
                version is None
                and schema.endswith(".v2")
                or (
                    isinstance(version, int)
                    and not isinstance(version, bool)
                    and version > 0
                )
            )
        )

    def document_state_matches(value: dict[str, Any] | None) -> bool:
        return (
            value is not None
            and value.get("schema") == "archledger.document-state.v1"
            and isinstance(value.get("documents"), dict)
        )

    source_state_source = candidate.data_root / "source-state.json"
    source_state_destination = context.canonical_data_root / "source-state.json"
    document_state_source = candidate.data_root / "document-state.json"
    document_state_destination = context.canonical_data_root / "document-state.json"
    try:
        legacy_source_state = read_json(source_state_source)
        current_source_state = read_json(source_state_destination)
        legacy_document_state = read_json(document_state_source)
        current_document_state = read_json(document_state_destination)
    except OSError as exc:
        return (
            [],
            [
                {
                    "code": "ARCHLEDGER_STATE_FILE_INVALID",
                    "reason": str(exc),
                }
            ],
            (),
            {},
            {},
        )

    legacy_source_payload = (
        legacy_source_state[1] if legacy_source_state is not None else None
    )
    current_source_payload = (
        current_source_state[1] if current_source_state is not None else None
    )
    legacy_document_payload = (
        legacy_document_state[1] if legacy_document_state is not None else None
    )
    current_document_payload = (
        current_document_state[1] if current_document_state is not None else None
    )
    legacy_source_hash = (
        hashlib.sha256(legacy_source_state[0]).hexdigest()
        if legacy_source_state is not None
        else None
    )
    current_source_hash = (
        hashlib.sha256(current_source_state[0]).hexdigest()
        if current_source_state is not None
        else None
    )
    legacy_document_hash = (
        hashlib.sha256(legacy_document_state[0]).hexdigest()
        if legacy_document_state is not None
        else None
    )
    current_document_hash = (
        hashlib.sha256(current_document_state[0]).hexdigest()
        if current_document_state is not None
        else None
    )
    source_state_info = {
        "legacy_schema": (
            legacy_source_payload.get("schema")
            if legacy_source_payload is not None
            else None
        ),
        "legacy_sha256": legacy_source_hash,
        "canonical_state": (
            "current"
            if source_state_matches(current_source_payload)
            else "invalid"
            if current_source_state is not None
            else "missing"
        ),
        "canonical_sha256": current_source_hash,
    }
    document_state_info = {
        "legacy_schema": (
            legacy_document_payload.get("schema")
            if legacy_document_payload is not None
            else None
        ),
        "legacy_sha256": legacy_document_hash,
        "canonical_state": (
            "current"
            if document_state_matches(current_document_payload)
            else "invalid"
            if current_document_state is not None
            else "missing"
        ),
        "canonical_sha256": current_document_hash,
    }
    actions: list[dict[str, Any]] = []
    warnings: list[str] = []
    if source_state_matches(current_source_payload):
        actions.append(
            {
                "kind": "preserve-canonical",
                "source": source_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "destination": source_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "expected_output_sha256": current_source_hash,
            }
        )
    elif current_source_state is not None:
        actions.append(
            {
                "kind": "remove-stale-source-state",
                "destination": source_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "prior_destination_sha256": current_source_hash,
            }
        )
        warnings.append(
            "An inconsistent canonical source-state file will be "
            "omitted from the staged target."
        )
    if document_state_matches(current_document_payload):
        actions.append(
            {
                "kind": "preserve-canonical",
                "source": document_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "destination": document_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "expected_output_sha256": current_document_hash,
            }
        )
    elif document_state_matches(legacy_document_payload):
        assert legacy_document_state is not None
        actions.append(
            {
                "kind": "copy",
                "source": document_state_source.relative_to(
                    context.project_root
                ).as_posix(),
                "destination": document_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "source_sha256": legacy_document_hash,
                "prior_destination_sha256": current_document_hash,
                "expected_output_sha256": legacy_document_hash,
            }
        )
    elif current_document_state is not None:
        actions.append(
            {
                "kind": "remove-invalid-document-state",
                "destination": document_state_destination.relative_to(
                    context.project_root
                ).as_posix(),
                "prior_destination_sha256": current_document_hash,
            }
        )
        warnings.append(
            "Invalid document-state files were omitted from the staged target."
        )
    if legacy_source_state is not None:
        warnings.append(
            "Legacy source-state was retained without copying its "
            "layout-bound baseline."
        )
    if legacy_document_state is not None and not document_state_matches(
        legacy_document_payload
    ):
        warnings.append("Invalid legacy document-state was retained but not migrated.")
    actions.sort(key=lambda item: str(item["destination"]))
    return actions, [], tuple(warnings), source_state_info, document_state_info


def _supported_file_plan(
    context: ArchledgerContext, candidate: LegacyCandidate
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int, int, int, int]:
    if candidate.data_root is None:
        return [], [], 0, 0, 0, 0
    section_sources, _section_error = _section_sources(candidate)
    highest_number = 0
    for source in section_sources:
        match = re.search(r"(\d+)$", source.stem)
        if match is not None:
            highest_number = max(highest_number, int(match.group(1)))

    actions: list[dict[str, Any]] = []
    blockers: list[dict[str, Any]] = []
    counts = {"records": 0, "archive": 0, "tombstones": 0}
    for category in counts:
        source_root = candidate.data_root / category
        if not source_root.is_dir():
            continue
        for source in sorted(source_root.rglob("*")):
            if not source.is_file():
                continue
            relative = source.relative_to(candidate.data_root)
            destination = context.canonical_data_root / relative
            source_bytes = source.read_bytes()
            source_hash = hashlib.sha256(source_bytes).hexdigest()
            number = re.search(r"(\d+)$", source.stem)
            if number is not None:
                highest_number = max(highest_number, int(number.group(1)))
            counts[category] += 1
            action = {
                "source": source.relative_to(context.project_root).as_posix(),
                "destination": destination.relative_to(context.project_root).as_posix(),
                "source_sha256": source_hash,
                "expected_output_sha256": source_hash,
            }
            if destination.is_symlink() or (
                destination.exists() and not destination.is_file()
            ):
                blockers.append(
                    {
                        "code": "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
                        "source": action["source"],
                        "destination": action["destination"],
                    }
                )
                continue
            if not destination.exists():
                actions.append({"kind": "copy", **action})
                continue
            destination_bytes = destination.read_bytes()
            destination_hash = hashlib.sha256(destination_bytes).hexdigest()
            if destination_bytes == source_bytes:
                actions.append(
                    {
                        "kind": "skip-identical",
                        **action,
                        "prior_destination_sha256": destination_hash,
                    }
                )
            else:
                blockers.append(
                    {
                        "code": "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
                        "source": action["source"],
                        "destination": action["destination"],
                    }
                )
    actions.sort(key=lambda item: str(item["destination"]))
    return (
        actions,
        blockers,
        counts["records"],
        counts["archive"],
        counts["tombstones"],
        highest_number,
    )


def _transform_legacy_config(source_bytes: bytes) -> bytes:
    document = tomlkit.parse(source_bytes.decode("utf-8"))
    if not isinstance(document, MutableMapping):
        raise TypeError("config_must_be_a_table")
    source = document.get("source")
    if not isinstance(source, Mapping) or source.get("schema_version") != 4:
        raise ValueError("source_schema_version_must_be_4")

    document["config_version"] = 12
    for key in ("archledger_dir", "project_uuid", "project_name"):
        document.pop(key, None)

    ledger = document.get("ledger")
    if isinstance(ledger, MutableMapping):
        for key in ("project_uuid", "project_name", "name", "root"):
            ledger.pop(key, None)

    profiles = document.get("profiles")
    if profiles is None:
        profiles = tomlkit.table()
        document["profiles"] = profiles
    if not isinstance(profiles, MutableMapping):
        raise TypeError("profiles_must_be_a_table")
    arc42 = profiles.get("arc42")
    if arc42 is None:
        arc42 = tomlkit.table()
        profiles["arc42"] = arc42
    if not isinstance(arc42, MutableMapping):
        raise TypeError("profiles_arc42_must_be_a_table")
    arc42["sections_dir"] = "profiles/arc42/sections"

    tracking = document.get("tracking")
    if tracking is None:
        tracking = tomlkit.table()
        document["tracking"] = tracking
    if not isinstance(tracking, MutableMapping):
        raise TypeError("tracking_must_be_a_table")
    excludes = tracking.get("exclude")
    if excludes is None:
        tracking["exclude"] = [".ledger/**"]
    elif isinstance(excludes, MutableSequence) and all(
        isinstance(item, str) for item in excludes
    ):
        if ".ledger/**" not in excludes:
            excludes.append(".ledger/**")
    else:
        raise ValueError("tracking_exclude_must_be_a_string_array")
    return tomlkit.dumps(document).encode("utf-8")


def _config_action(
    context: ArchledgerContext, candidate: LegacyCandidate
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    source_path = candidate.config_path
    destination = context.canonical_config_path
    try:
        source_bytes = source_path.read_bytes()
        output = _transform_legacy_config(source_bytes)
    except (
        OSError,
        UnicodeDecodeError,
        tomlkit.exceptions.ParseError,
        TypeError,
        ValueError,
    ) as exc:
        reason = (
            str(exc) if isinstance(exc, (TypeError, ValueError)) else "invalid_toml"
        )
        return None, [
            {
                "code": "ARCHLEDGER_CONFIG_TRANSFORM_BLOCKED",
                "path": source_path.relative_to(context.project_root).as_posix(),
                "reason": reason,
            }
        ]
    prior_destination_hash = None
    if destination.exists() or destination.is_symlink():
        if destination.is_symlink() or not destination.is_file():
            return None, [
                {
                    "code": "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
                    "path": destination.relative_to(context.project_root).as_posix(),
                }
            ]
        prior_destination_hash = hashlib.sha256(destination.read_bytes()).hexdigest()
    return {
        "kind": "write-config",
        "source": source_path.relative_to(context.project_root).as_posix(),
        "destination": destination.relative_to(context.project_root).as_posix(),
        "source_sha256": hashlib.sha256(source_bytes).hexdigest(),
        "prior_destination_sha256": prior_destination_hash,
        "expected_output_sha256": hashlib.sha256(output).hexdigest(),
    }, []


def _source_safety_blockers(
    context: ArchledgerContext, candidate: LegacyCandidate
) -> list[dict[str, Any]]:
    blockers: list[dict[str, Any]] = []
    paths = [candidate.config_path]
    if candidate.data_root is not None:
        paths.append(candidate.data_root)

    def unsafe(path: Path, mode: int) -> str | None:
        if stat.S_ISLNK(mode):
            return "symlink"
        if stat.S_ISREG(mode) or stat.S_ISDIR(mode):
            return None
        return "special-file"

    for source_path in paths:
        try:
            mode = source_path.lstat().st_mode
        except OSError:
            blockers.append(
                {
                    "code": "ARCHLEDGER_UNSAFE_SOURCE_ENTRY",
                    "path": source_path.relative_to(context.project_root).as_posix(),
                    "entry_type": "unreadable",
                }
            )
            continue
        entry_type = unsafe(source_path, mode)
        if entry_type is not None:
            blockers.append(
                {
                    "code": "ARCHLEDGER_UNSAFE_SOURCE_ENTRY",
                    "path": source_path.relative_to(context.project_root).as_posix(),
                    "entry_type": entry_type,
                }
            )
            continue
        if not stat.S_ISDIR(mode):
            continue
        pending = [source_path]
        while pending:
            directory = pending.pop()
            try:
                entries = sorted(directory.iterdir(), key=lambda item: item.name)
            except OSError:
                blockers.append(
                    {
                        "code": "ARCHLEDGER_UNSAFE_SOURCE_ENTRY",
                        "path": directory.relative_to(context.project_root).as_posix(),
                        "entry_type": "unreadable",
                    }
                )
                continue
            for path in entries:
                try:
                    mode = path.lstat().st_mode
                except OSError:
                    entry_type = "unreadable"
                else:
                    entry_type = unsafe(path, mode)
                    if stat.S_ISDIR(mode) and entry_type is None:
                        pending.append(path)
                if entry_type is not None:
                    blockers.append(
                        {
                            "code": "ARCHLEDGER_UNSAFE_SOURCE_ENTRY",
                            "path": path.relative_to(context.project_root).as_posix(),
                            "entry_type": entry_type,
                        }
                    )
    return blockers


def _journal_items(payload: Mapping[str, Any]) -> list[Mapping[str, Any]] | None:
    raw_items = payload.get("items")
    if not isinstance(raw_items, Mapping) or not raw_items:
        return None
    indexed: list[tuple[int, Mapping[str, Any]]] = []
    for key, value in raw_items.items():
        if (
            not isinstance(key, str)
            or not key.isdecimal()
            or str(int(key)) != key
            or not isinstance(value, Mapping)
        ):
            return None
        indexed.append((int(key), value))
    indexed.sort(key=lambda item: item[0])
    if [index for index, _item in indexed] != list(range(len(indexed))):
        return None
    return [item for _index, item in indexed]


def _journal_path_parts(value: str) -> tuple[str, ...] | None:
    if not value or "\x00" in value or "\\" in value:
        return None
    path = PurePosixPath(value)
    if ".." in path.parts:
        return None
    try:
        ledger_index = path.parts.index(".ledger")
    except ValueError:
        return None
    if not path.is_absolute() and ledger_index != 0:
        return None
    suffix = path.parts[ledger_index:]
    return tuple(suffix) if suffix else None


def _path_prefix(left: tuple[str, ...], right: tuple[str, ...]) -> bool:
    return len(left) <= len(right) and right[: len(left)] == left


def _journal_path_overlaps_archledger(value: str) -> bool:
    parts = _journal_path_parts(value)
    protected = (
        (".ledger", "archledger"),
        (".ledger", "arch", "archledger"),
        (".ledger", "arch", "archledger.toml"),
        (".ledger", "ledger.toml"),
    )
    if parts is not None and any(
        _path_prefix(parts, path) or _path_prefix(path, parts) for path in protected
    ):
        return True
    path = PurePosixPath(value)
    if not path.is_absolute() or ".." in path.parts:
        return False
    return any(
        path.parts[index : index + 3] == (".cache", "ledgerwerk", "archledger")
        for index, part in enumerate(path.parts)
        if part == ".cache"
    )


def _journal_path_matches_binding(
    value: str,
    tool: str,
    project_uuid: str,
    binding: StorageBinding,
    strategy: str,
) -> bool:
    parts = _journal_path_parts(value)
    if (
        parts is not None
        and binding.storage == "project"
        and len(parts) >= 3
        and parts[1] == tool
    ):
        return True
    if (
        binding.storage != "cache"
        or binding.mount != "indexes"
        or strategy != "rebuild"
        or not value
        or "\\" in value
    ):
        return False
    path = PurePosixPath(value)
    if not path.is_absolute() or ".." in path.parts:
        return False
    expected = (".cache", "ledgerwerk", tool, project_uuid)
    for index, part in enumerate(path.parts):
        if part == ".cache" and path.parts[index : index + 4] == expected:
            return len(path.parts) >= index + 6 and path.parts[-1] == "indexes"
    return False


def _valid_journal_binding(
    raw: object,
    *,
    project_uuid: str,
    tool: str,
    expected_mount: str,
) -> StorageBinding | None:
    if not isinstance(raw, Mapping):
        return None
    try:
        binding = storage_binding_from_mapping(
            raw, source="Ledgercore migration journal"
        )
    except StorageBindingError:
        return None
    if (
        binding.project_uuid != project_uuid
        or binding.tool != tool
        or binding.mount != expected_mount
    ):
        return None
    return binding


def _journal_header(
    payload: Mapping[str, Any], relative: str, sha256: str
) -> tuple[dict[str, Any], str | None, str | None]:
    finding: dict[str, Any] = {"path": relative, "sha256": sha256}
    schema_version = payload.get("schema_version")
    migration_id = payload.get("migration_id")
    project_uuid = payload.get("project_uuid")
    project_root = payload.get("project_root")
    phase = payload.get("phase", payload.get("status"))
    source_removed = payload.get("source_removed")
    items_completed = payload.get("items_completed")
    if isinstance(schema_version, int) and not isinstance(schema_version, bool):
        finding["schema_version"] = schema_version
    for key, value in (
        ("migration_id", migration_id),
        ("project_uuid", project_uuid),
        ("project_root", project_root),
        ("phase", phase),
    ):
        if isinstance(value, str):
            finding[key] = value
    if isinstance(source_removed, bool):
        finding["source_removed"] = source_removed
    if isinstance(items_completed, int) and not isinstance(items_completed, bool):
        finding["items_completed"] = items_completed
    if schema_version != 2:
        return finding, None, "unsupported journal schema"
    if (
        not isinstance(migration_id, str)
        or not migration_id
        or not isinstance(project_uuid, str)
        or not isinstance(project_root, str)
        or not project_root
        or not isinstance(phase, str)
        or not isinstance(source_removed, bool)
        or isinstance(items_completed, bool)
        or not isinstance(items_completed, int)
        or items_completed < 0
        or payload.get("mode") not in ("copy", "move")
        or payload.get("verify") not in ("sha256", "size")
    ):
        return finding, None, "malformed journal identity or state"
    if phase not in {
        "failed",
        "incomplete",
        "planned",
        "copying",
        "verified",
        "config-switched",
        "complete",
    }:
        return finding, None, "unknown journal phase"
    return finding, phase, None


def _journal_item_evidence(
    items: Sequence[Mapping[str, Any]], project_uuid: str
) -> tuple[set[str], set[str], str | None]:
    tools: set[str] = set()
    overlap_paths: set[str] = set()
    malformed_reason: str | None = None
    for item in items:
        tool = item.get("tool")
        mount = item.get("mount")
        component = item.get("component")
        source = item.get("source")
        destination = item.get("destination")
        strategy = item.get("strategy")
        if isinstance(tool, str):
            tools.add(tool)
        if isinstance(source, str) and _journal_path_overlaps_archledger(source):
            overlap_paths.add(source)
        if isinstance(destination, str) and _journal_path_overlaps_archledger(
            destination
        ):
            overlap_paths.add(destination)
        if (
            not isinstance(tool, str)
            or tool not in {"taskledger", "releaseledger", "archledger"}
            or not isinstance(mount, str)
            or not mount
            or component not in ("config", "mount")
            or not isinstance(source, str)
            or not isinstance(destination, str)
            or not isinstance(strategy, str)
            or strategy not in {"copy", "rebuild", "noop"}
        ):
            malformed_reason = malformed_reason or "malformed journal item"
            continue
        if (component == "config") != (mount == "config"):
            malformed_reason = malformed_reason or "component and mount do not match"
            continue
        source_mount = (
            "data"
            if component == "mount" and mount == "indexes" and strategy == "rebuild"
            else mount
        )
        source_binding = _valid_journal_binding(
            item.get("source_binding"),
            project_uuid=project_uuid,
            tool=tool,
            expected_mount=source_mount,
        )
        destination_binding = _valid_journal_binding(
            item.get("destination_binding"),
            project_uuid=project_uuid,
            tool=tool,
            expected_mount=mount,
        )
        if source_binding is None or destination_binding is None:
            malformed_reason = malformed_reason or "journal item binding mismatch"
            continue
        for item_path, binding in (
            (source, source_binding),
            (destination, destination_binding),
        ):
            if not _journal_path_matches_binding(
                item_path, tool, project_uuid, binding, strategy
            ):
                malformed_reason = (
                    malformed_reason or "unknown journal path relationship"
                )
    return tools, overlap_paths, malformed_reason


def _classify_journal(
    context: ArchledgerContext,
    path: Path,
    payload: Mapping[str, Any],
    sha256: str,
) -> tuple[dict[str, Any], str]:
    relative = path.relative_to(context.project_root).as_posix()
    finding, phase, header_error = _journal_header(payload, relative, sha256)

    def classified(
        result: str, reason: str | None = None
    ) -> tuple[dict[str, Any], str]:
        finding["classification"] = result
        if reason is not None:
            finding["reason"] = reason
        return finding, result

    if header_error is not None:
        return classified("ambiguous-history", header_error)
    project_uuid = payload.get("project_uuid")
    if not isinstance(project_uuid, str):
        return classified("ambiguous-history", "missing project UUID")
    manifest_uuid = _project_uuid(context.manifest)
    if manifest_uuid is None or project_uuid != manifest_uuid:
        return classified(
            "ambiguous-history",
            "journal project UUID differs from the Ledgercore manifest",
        )
    items = _journal_items(payload)
    if items is None:
        return classified(
            "ambiguous-history", "malformed or non-contiguous journal items"
        )
    finding["item_count"] = len(items)
    items_completed = payload.get("items_completed")
    if not isinstance(items_completed, int) or items_completed > len(items):
        return classified("ambiguous-history", "invalid completed-item count")
    tools, overlap_paths, item_error = _journal_item_evidence(items, project_uuid)
    finding["tools"] = sorted(tools)
    if overlap_paths:
        finding["overlap_paths"] = sorted(overlap_paths)
        return classified("overlapping-archledger-history")
    if item_error is not None:
        return classified("ambiguous-history", item_error)
    if phase == "complete":
        return classified("completed-history")
    if len(tools) != 1:
        return classified(
            "ambiguous-history", "journal items have mixed tool ownership"
        )
    tool = next(iter(tools))
    if tool == "archledger":
        return classified("same-tool-recovery-required")
    if tool in {"releaseledger", "taskledger"}:
        return classified("foreign-tool-history")
    return classified("ambiguous-history", "unknown journal tool")


def _journal_plan(
    context: ArchledgerContext,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], tuple[str, ...], str]:
    journal_root = context.project_root / ".ledger" / "migrations"
    findings: list[dict[str, Any]] = []
    blockers: list[dict[str, Any]] = []
    digest_rows: list[bytes] = []
    foreign_count = 0

    if journal_root.is_symlink():
        relative = journal_root.relative_to(context.project_root).as_posix()
        findings.append(
            {
                "path": relative,
                "classification": "ambiguous-history",
                "reason": "migration journal directory is a symlink",
                "sha256": None,
            }
        )
        blockers.append(
            {"code": "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY", "path": relative}
        )
        digest_rows.append(f"{relative}\0unreadable\n".encode())
    elif journal_root.exists() and not journal_root.is_dir():
        relative = journal_root.relative_to(context.project_root).as_posix()
        findings.append(
            {
                "path": relative,
                "classification": "ambiguous-history",
                "reason": "migration journal path is not a directory",
                "sha256": None,
            }
        )
        blockers.append(
            {"code": "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY", "path": relative}
        )
        digest_rows.append(f"{relative}\0unreadable\n".encode())
    elif journal_root.is_dir():
        for path in sorted(journal_root.glob("*.toml"), key=lambda item: item.name):
            relative = path.relative_to(context.project_root).as_posix()
            try:
                mode = path.lstat().st_mode
                if not stat.S_ISREG(mode):
                    raise OSError("journal is not a regular file")
                raw = path.read_bytes()
                journal_sha256 = hashlib.sha256(raw).hexdigest()
            except OSError:
                finding = {
                    "path": relative,
                    "classification": "ambiguous-history",
                    "reason": "journal is unreadable or is a symlink",
                    "sha256": None,
                    "phase": "unknown",
                }
                findings.append(finding)
                blockers.append(
                    {
                        "code": "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY",
                        "path": relative,
                    }
                )
                digest_rows.append(f"{relative}\0unreadable\n".encode())
                continue
            digest_rows.append(f"{relative}\0{journal_sha256}\n".encode())
            try:
                payload = tomllib.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, tomllib.TOMLDecodeError):
                payload = None
            if not isinstance(payload, Mapping):
                finding = {
                    "path": relative,
                    "classification": "ambiguous-history",
                    "reason": "journal is malformed TOML",
                    "sha256": journal_sha256,
                    "phase": "unknown",
                }
                classification = "ambiguous-history"
            else:
                finding, classification = _classify_journal(
                    context, path, payload, journal_sha256
                )
            findings.append(finding)
            if classification == "foreign-tool-history":
                if finding.get("phase") != "complete":
                    foreign_count += 1
            elif classification == "overlapping-archledger-history":
                blockers.append(
                    {
                        "code": "ARCHLEDGER_MIGRATION_HISTORY_OVERLAP",
                        "path": relative,
                    }
                )
            elif classification == "same-tool-recovery-required":
                blockers.append(
                    {
                        "code": "ARCHLEDGER_SAME_TOOL_RECOVERY_REQUIRED",
                        "path": relative,
                    }
                )
            elif classification == "ambiguous-history":
                blockers.append(
                    {
                        "code": "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY",
                        "path": relative,
                    }
                )

    journal_set_sha256 = "sha256:" + hashlib.sha256(b"".join(digest_rows)).hexdigest()
    warnings: tuple[str, ...] = ()
    if foreign_count:
        warning = (
            f"{foreign_count} failed or incomplete Ledgercore migration "
            "journals were found, but all "
            "inspected failures are content-bound to other Ledgerwerk tools and do not "
            "overlap this Archledger migration. They were not modified."
        )
        warnings = (warning,)
    return findings, blockers, warnings, journal_set_sha256


def _stage_destination(stage: Path, action: Mapping[str, Any]) -> Path | None:
    raw_path = action.get("destination")
    if not isinstance(raw_path, str):
        raise PlanError(
            "Archledger action destination is invalid.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    relative = Path(raw_path)
    canonical_root = Path(".ledger") / "archledger"
    if relative.is_absolute() or ".." in relative.parts:
        raise PlanError(
            "Archledger action destination escapes the project.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    try:
        within_target = relative.relative_to(canonical_root)
    except ValueError:
        return None
    return stage / within_target


def _verify_stage_hash(path: Path, expected: object) -> bytes:
    if not isinstance(expected, str) or not path.is_file() or path.is_symlink():
        raise PlanError(
            f"Staged Archledger file is missing: {path}",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    content = path.read_bytes()
    if hashlib.sha256(content).hexdigest() != expected:
        raise PlanError(
            f"Staged Archledger file hash differs from the plan: {path}",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    return content


def _stage_copy_action(
    project_root: Path, destination: Path, action: Mapping[str, Any]
) -> None:
    source = action.get("source")
    if not isinstance(source, str):
        raise PlanError(
            "Archledger file action has no source path.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    source_path = project_root / source
    if source_path.is_symlink() or not source_path.is_file():
        raise PlanError(
            f"Archledger source file is missing or unsafe: {source}",
            code="ARCHLEDGER_UNSAFE_SOURCE_ENTRY",
        )
    source_bytes = source_path.read_bytes()
    if hashlib.sha256(source_bytes).hexdigest() != action.get("source_sha256"):
        raise PlanError(
            f"Archledger source changed after planning: {source}",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    output = (
        _transform_legacy_config(source_bytes)
        if action.get("kind") == "write-config"
        else source_bytes
    )
    if hashlib.sha256(output).hexdigest() != action.get("expected_output_sha256"):
        raise PlanError(
            "Archledger staged output differs from the approved plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(output)


def _stage_binding_action(destination: Path, action: Mapping[str, Any]) -> None:
    project_uuid = action.get("project_uuid")
    mount_name = action.get("mount")
    if not isinstance(project_uuid, str) or mount_name not in {"config", "data"}:
        raise PlanError(
            "Archledger binding action has no valid project identity or mount.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    write_storage_binding(
        destination.parent,
        StorageBinding(
            schema_version=1,
            layout_version=3,
            project_uuid=project_uuid,
            project_name=None,
            tool="archledger",
            mount=mount_name,
            storage="project",
        ),
    )
    _verify_stage_hash(destination, action.get("expected_output_sha256"))


def _stage_storage_action(destination: Path, action: Mapping[str, Any]) -> None:
    metadata = {
        "storage_version": action.get("storage_version"),
        "created_with_archledger": action.get("created_with_archledger"),
        "project_uuid": action.get("project_uuid"),
        "version": action.get("version"),
        "next_number": action.get("next_number"),
    }
    write_yaml(destination, metadata, sort_keys=False)
    _verify_stage_hash(destination, action.get("expected_output_sha256"))


def _stage_manifest_action(stage_parent: Path, action: Mapping[str, Any]) -> None:
    output = action.get("output")
    if not isinstance(output, str):
        raise PlanError(
            "Archledger manifest action has no staged output.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    output_bytes = output.encode("utf-8")
    if hashlib.sha256(output_bytes).hexdigest() != action.get("expected_output_sha256"):
        raise PlanError(
            "Staged Archledger manifest differs from the approved plan.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    atomic_write_text(stage_parent / "ledger.toml", output)


def archledger_required_directories(
    config: Mapping[str, Any], data_root: Path
) -> tuple[Path, ...]:
    profiles = config.get("profiles", {})
    if not isinstance(profiles, Mapping):
        raise TypeError("profiles must be a table")
    enabled = profiles.get("enabled", ["arc42"])
    if not isinstance(enabled, Sequence) or isinstance(enabled, (str, bytes)):
        raise TypeError("profiles.enabled must be a string array")
    if not enabled or not all(isinstance(item, str) and item for item in enabled):
        raise ValueError("profiles.enabled must be a non-empty string array")
    directories = [data_root / "records"]
    if "arc42" in enabled:
        arc42 = profiles.get("arc42", {})
        if not isinstance(arc42, Mapping):
            raise TypeError("profiles.arc42 must be a table")
        sections_dir = arc42.get("sections_dir", "profiles/arc42/sections")
        if not isinstance(sections_dir, str):
            raise TypeError("profiles.arc42.sections_dir must be a string")
        if not sections_dir or "\\" in sections_dir:
            raise ValueError("profiles.arc42.sections_dir must be a relative path")
        relative = PurePosixPath(sections_dir)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("profiles.arc42.sections_dir escapes the data root")
        directories.append(data_root.joinpath(*relative.parts))
    return tuple(directories)


def is_real_directory(path: Path, root: Path) -> bool:
    try:
        relative = path.relative_to(root)
    except ValueError:
        return False
    current = root
    for part in ("", *relative.parts):
        if part:
            current = current / part
        try:
            mode = current.lstat().st_mode
        except OSError:
            return False
        if not stat.S_ISDIR(mode):
            return False
    return True


def _ensure_stage_directory(stage: Path, destination: Path) -> None:
    try:
        relative = destination.relative_to(stage)
    except ValueError as exc:
        raise PlanError(
            "Archledger directory action escapes the staged target.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        ) from exc
    current = stage
    for part in relative.parts[:-1]:
        current = current / part
        if current.is_symlink() or (current.exists() and not current.is_dir()):
            raise PlanError(
                f"Archledger directory action has an unsafe parent: {current}",
                code="ARCHLEDGER_STAGE_INVALID",
            )
    if destination.is_symlink() or (destination.exists() and not destination.is_dir()):
        raise PlanError(
            f"Archledger required directory is not a real directory: {destination}",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    destination.mkdir(parents=True, exist_ok=True)


def _apply_stage_action(
    project_root: Path,
    stage: Path,
    stage_parent: Path,
    action: Mapping[str, Any],
) -> None:
    kind = action.get("kind")
    if kind == "merge-manifest":
        _stage_manifest_action(stage_parent, action)
        return
    if kind == "verify-registration":
        return
    destination = _stage_destination(stage, action)
    if destination is None:
        raise PlanError(
            "Archledger action is outside the canonical target.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    if kind in {"copy", "replace-placeholder", "write-config"}:
        _stage_copy_action(project_root, destination, action)
    elif kind in {
        "skip-identical",
        "preserve-canonical",
        "verify-binding",
        "verify-storage-metadata",
    }:
        _verify_stage_hash(destination, action.get("expected_output_sha256"))
    elif kind == "write-binding":
        _stage_binding_action(destination, action)
    elif kind == "write-storage-metadata":
        _stage_storage_action(destination, action)
    elif kind == "ensure-directory":
        _ensure_stage_directory(stage, destination)
    elif kind in {"remove-stale-source-state", "remove-invalid-document-state"}:
        if destination.exists():
            _verify_stage_hash(destination, action.get("prior_destination_sha256"))
            destination.unlink()
    else:
        raise PlanError(
            f"Unsupported Archledger plan action: {kind!r}",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )


def build_project_layout_stage(project_root: Path, plan: MigrationPlan) -> Path:
    stage_parent = project_root / ".ledgermigrate" / "staging" / plan.plan_id
    stage = stage_parent / "archledger"
    target = project_root / ".ledger" / "archledger"
    for path in (stage_parent.parent.parent, stage_parent.parent, stage_parent):
        if path.is_symlink():
            raise PlanError(
                "Archledger staging path must not contain symlinks.",
                code="ARCHLEDGER_STAGE_INVALID",
            )
    if stage_parent.exists():
        raise PlanError(
            "Archledger staging evidence already exists for this plan.",
            code="ARCHLEDGER_STAGE_EXISTS",
            remediation=("Inspect the existing stage before retrying apply.",),
        )
    ledger_root = project_root / ".ledger"
    if ledger_root.is_symlink() or not ledger_root.is_dir():
        raise PlanError(
            "Ledgercore project root is not a real directory.",
            code="ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
        )
    if target.is_symlink() or (target.exists() and not target.is_dir()):
        raise PlanError(
            "Canonical Archledger target is not a real directory.",
            code="ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
        )
    stage_parent.mkdir(parents=True)
    if target.exists():
        shutil.copytree(target, stage, symlinks=True)
    else:
        stage.mkdir()
    _validate_stage_tree(stage)
    stage_data = stage / "data"
    stage_data.mkdir(parents=True, exist_ok=True)
    actions = plan.provider_data.get("actions")
    if not isinstance(actions, list):
        raise PlanError(
            "Archledger plan actions are missing or malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    for action in actions:
        if not isinstance(action, Mapping):
            raise PlanError(
                "Archledger plan action is malformed.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        _apply_stage_action(project_root, stage, stage_parent, action)
    validate_project_layout_stage(project_root, stage, plan)
    return stage


def _validate_stage_tree(stage: Path) -> None:
    if stage.is_symlink() or not stage.is_dir():
        raise PlanError(
            "Archledger stage is not a real directory.",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    try:
        entries = [stage, *stage.rglob("*")]
        for path in entries:
            mode = path.lstat().st_mode
            if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise PlanError(
                    f"Archledger stage contains an unsafe entry: {path}",
                    code="ARCHLEDGER_STAGE_INVALID",
                )
    except OSError as exc:
        raise PlanError(
            f"Archledger stage cannot be inspected: {exc}",
            code="ARCHLEDGER_STAGE_INVALID",
        ) from exc


def _validate_staged_config(stage: Path) -> None:
    config_path = stage / "config.toml"
    try:
        document = tomlkit.parse(config_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomlkit.exceptions.ParseError) as exc:
        raise PlanError(
            f"Staged Archledger config is invalid: {exc}",
            code="ARCHLEDGER_STAGE_INVALID",
        ) from exc
    source = document.get("source")
    profiles = document.get("profiles")
    arc42 = profiles.get("arc42") if isinstance(profiles, Mapping) else None
    tracking = document.get("tracking")
    excludes = tracking.get("exclude") if isinstance(tracking, Mapping) else None
    if (
        document.get("config_version") != 12
        or not isinstance(source, Mapping)
        or source.get("format") != "markdown"
        or source.get("schema_version") != 4
        or not isinstance(arc42, Mapping)
        or arc42.get("sections_dir") != "profiles/arc42/sections"
        or not isinstance(excludes, Sequence)
        or ".ledger/**" not in excludes
        or any(
            key in document
            for key in ("archledger_dir", "project_uuid", "project_name")
        )
    ):
        raise PlanError(
            "Staged Archledger config does not match the canonical layout.",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    ledger = document.get("ledger")
    if isinstance(ledger, Mapping) and any(
        key in ledger for key in ("project_uuid", "project_name", "name", "root")
    ):
        raise PlanError(
            "Staged Archledger config retains legacy identity fields.",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    try:
        required_directories = archledger_required_directories(document, stage / "data")
    except (TypeError, ValueError) as exc:
        raise PlanError(
            f"Staged Archledger config has unsafe required paths: {exc}",
            code="ARCHLEDGER_STAGE_INVALID",
        ) from exc
    for directory in required_directories:
        if not is_real_directory(directory, stage / "data"):
            raise PlanError(
                f"Staged Archledger required directory is missing or unsafe: "
                f"{directory}",
                code="ARCHLEDGER_STAGE_INVALID",
            )


def _validate_manifest_action(
    project_root: Path, plan: MigrationPlan, project_uuid: str
) -> None:
    actions = plan.provider_data.get("actions")
    if not isinstance(actions, list):
        raise PlanError(
            "Archledger plan actions are missing or malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    planned = next(
        (
            action
            for action in actions
            if isinstance(action, Mapping)
            and action.get("kind") in {"merge-manifest", "verify-registration"}
        ),
        None,
    )
    context = discover_archledger_context(project_root)
    actual, blockers = _manifest_action(context, project_uuid)
    if blockers or actual != planned:
        raise PlanError(
            "Archledger manifest registration changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )


def _validate_staged_manifest(
    project_root: Path,
    stage: Path,
    plan: MigrationPlan,
    project_uuid: str,
    *,
    activated: bool = False,
) -> None:
    actions = plan.provider_data.get("actions")
    manifest_action = (
        next(
            (
                action
                for action in actions
                if isinstance(action, Mapping)
                and action.get("kind") in {"merge-manifest", "verify-registration"}
            ),
            None,
        )
        if isinstance(actions, list)
        else None
    )
    if manifest_action is None:
        raise PlanError(
            "Archledger plan has no manifest action.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    manifest_path = (
        stage.parent / "ledger.toml"
        if manifest_action.get("kind") == "merge-manifest" and not activated
        else project_root / ".ledger" / "ledger.toml"
    )
    try:
        content = manifest_path.read_bytes()
        document = tomlkit.parse(content.decode("utf-8"))
        manifest = parse_ledger_manifest_v3(document)
    except (
        OSError,
        UnicodeDecodeError,
        tomlkit.exceptions.ParseError,
        LedgerLayoutError,
    ) as exc:
        raise PlanError(
            f"Staged Ledgercore manifest is invalid: {exc}",
            code="ARCHLEDGER_STAGE_INVALID",
        ) from exc
    if (
        hashlib.sha256(content).hexdigest()
        != manifest_action.get("expected_output_sha256")
        or manifest.project_uuid != project_uuid
    ):
        raise PlanError(
            "Staged Ledgercore manifest differs from the migration plan.",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    ledgers = document.get("ledgers")
    archledger = ledgers.get("archledger") if isinstance(ledgers, Mapping) else None
    mounts = archledger.get("mounts") if isinstance(archledger, Mapping) else None
    if (
        not isinstance(mounts, Mapping)
        or set(mounts) != {"data"}
        or not isinstance(mounts.get("data"), Mapping)
        or mounts["data"].get("storage") != "project"
        or "root" in mounts["data"]
    ):
        raise PlanError(
            "Staged Ledgercore manifest lacks canonical Archledger mounts.",
            code="ARCHLEDGER_STAGE_INVALID",
        )


def _validate_output_inventory(
    plan: MigrationPlan, storage_metadata: Mapping[str, Any]
) -> None:
    inventory = plan.provider_data.get("inventory")
    actions = plan.provider_data.get("actions")
    if not isinstance(inventory, Mapping) or not isinstance(actions, list):
        raise PlanError(
            "Archledger plan inventory is missing or malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    fields = {
        "sections": ".ledger/archledger/data/profiles/arc42/sections/",
        "records": ".ledger/archledger/data/records/",
        "archived_records": ".ledger/archledger/data/archive/",
        "tombstones": ".ledger/archledger/data/tombstones/",
    }
    for field, prefix in fields.items():
        expected = inventory.get(field)
        actual = sum(
            1
            for action in actions
            if isinstance(action, Mapping)
            and action.get("kind") in {"copy", "skip-identical", "replace-placeholder"}
            and isinstance(action.get("source"), str)
            and isinstance(action.get("destination"), str)
            and action["destination"].startswith(prefix)
        )
        if (
            isinstance(expected, bool)
            or not isinstance(expected, int)
            or actual != expected
        ):
            raise PlanError(
                f"Archledger {field} inventory differs from the planned actions.",
                code="ARCHLEDGER_STAGE_INVALID",
            )
    highest_number = inventory.get("highest_number")
    stored_next_number = inventory.get("stored_next_number")
    next_number = storage_metadata.get("next_number")
    if (
        isinstance(highest_number, bool)
        or not isinstance(highest_number, int)
        or highest_number < 0
        or (
            stored_next_number is not None
            and (
                isinstance(stored_next_number, bool)
                or not isinstance(stored_next_number, int)
                or stored_next_number < 1
            )
        )
        or isinstance(next_number, bool)
        or not isinstance(next_number, int)
        or next_number < highest_number + 1
        or (isinstance(stored_next_number, int) and next_number < stored_next_number)
    ):
        raise PlanError(
            "Archledger storage counter is inconsistent with the inventory.",
            code="ARCHLEDGER_STAGE_INVALID",
        )


def _validate_staged_binding_and_storage(
    stage: Path, plan: MigrationPlan, project_uuid: str
) -> None:
    data_root = stage / "data"
    for binding_root, mount_name in ((stage, "config"), (data_root, "data")):
        try:
            binding = read_storage_binding(binding_root)
        except (OSError, StorageBindingError) as exc:
            raise PlanError(
                f"Staged Archledger {mount_name} binding is invalid: {exc}",
                code="ARCHLEDGER_STAGE_INVALID",
            ) from exc
        if (
            binding.layout_version != 3
            or binding.project_uuid != project_uuid
            or binding.tool != "archledger"
            or binding.mount != mount_name
            or binding.storage != "project"
        ):
            raise PlanError(
                f"Staged Archledger {mount_name} binding does not match the project.",
                code="ARCHLEDGER_STAGE_INVALID",
            )
    try:
        metadata = yaml.safe_load(
            (data_root / "storage.yaml").read_text(encoding="utf-8")
        )
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise PlanError(
            f"Staged Archledger storage metadata is invalid: {exc}",
            code="ARCHLEDGER_STAGE_INVALID",
        ) from exc
    actions = plan.provider_data.get("actions")
    storage_action = (
        next(
            (
                action
                for action in actions
                if isinstance(action, Mapping)
                and action.get("kind")
                in {"write-storage-metadata", "verify-storage-metadata"}
            ),
            None,
        )
        if isinstance(actions, list)
        else None
    )
    expected = (
        {
            key: storage_action.get(key)
            for key in (
                "storage_version",
                "created_with_archledger",
                "project_uuid",
                "version",
                "next_number",
            )
        }
        if storage_action is not None
        else None
    )
    if not isinstance(metadata, Mapping) or metadata != expected:
        raise PlanError(
            "Staged Archledger storage metadata differs from the plan.",
            code="ARCHLEDGER_STAGE_INVALID",
        )
    _validate_output_inventory(plan, metadata)


def _validate_stage_actions(stage: Path, plan: MigrationPlan) -> None:
    actions = plan.provider_data.get("actions")
    if not isinstance(actions, list):
        raise PlanError(
            "Archledger plan actions are missing or malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    for action in actions:
        if not isinstance(action, Mapping):
            raise PlanError(
                "Archledger plan action is malformed.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        kind = action.get("kind")
        if kind in {"merge-manifest", "verify-registration"}:
            continue
        destination = _stage_destination(stage, action)
        if destination is None:
            raise PlanError(
                "Archledger action is outside the canonical target.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        if kind == "ensure-directory":
            if not is_real_directory(destination, stage):
                raise PlanError(
                    f"Planned Archledger directory is missing or unsafe: {destination}",
                    code="ARCHLEDGER_STAGE_INVALID",
                )
        elif kind in {"remove-stale-source-state", "remove-invalid-document-state"}:
            if destination.exists():
                raise PlanError(
                    f"Staged Archledger state should have been removed: {destination}",
                    code="ARCHLEDGER_STAGE_INVALID",
                )
        else:
            _verify_stage_hash(destination, action.get("expected_output_sha256"))


def validate_project_layout_stage(
    project_root: Path, stage: Path, plan: MigrationPlan
) -> None:
    identity = plan.provider_data.get("identity")
    project_uuid = (
        identity.get("target_uuid") if isinstance(identity, Mapping) else None
    )
    if not isinstance(project_uuid, str):
        raise PlanError(
            "Archledger target identity is missing from the plan.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    _validate_stage_tree(stage)
    _validate_staged_config(stage)
    _validate_manifest_action(project_root, plan, project_uuid)
    _validate_staged_manifest(project_root, stage, plan, project_uuid)
    _validate_staged_binding_and_storage(stage, plan, project_uuid)
    _validate_stage_actions(stage, plan)


def validate_activated_project_layout(
    project_root: Path, target: Path, plan: MigrationPlan
) -> None:
    identity = plan.provider_data.get("identity")
    project_uuid = (
        identity.get("target_uuid") if isinstance(identity, Mapping) else None
    )
    if not isinstance(project_uuid, str):
        raise PlanError(
            "Archledger target identity is missing from the plan.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
        )
    _validate_stage_tree(target)
    _validate_staged_config(target)
    _validate_staged_manifest(project_root, target, plan, project_uuid, activated=True)
    _validate_staged_binding_and_storage(target, plan, project_uuid)
    _validate_stage_actions(target, plan)


def build_project_layout_plan(
    project_root: Path,
    detection: Detection,
    inputs: Mapping[str, object],
) -> ProviderPlanResult:
    reviewed = _reviewed_inputs(inputs)
    context = discover_archledger_context(project_root)
    candidate = _exact_candidate(context, detection)
    assert candidate.data_root is not None
    legacy_config = candidate.config or {}
    legacy_uuid = legacy_config.get("project_uuid")
    manifest_uuid = _project_uuid(context.manifest)
    blockers: list[dict[str, Any]] = []
    if manifest_uuid is None:
        blockers.append({"code": "ARCHLEDGER_PROJECT_MANIFEST_INVALID"})
    if not isinstance(legacy_uuid, str):
        blockers.append({"code": "ARCHLEDGER_LEGACY_PROJECT_UUID_INVALID"})
    if (
        reviewed["identity_policy"] == "strict"
        and isinstance(legacy_uuid, str)
        and isinstance(manifest_uuid, str)
        and legacy_uuid != manifest_uuid
    ):
        blockers.append(
            {
                "code": "ARCHLEDGER_PROJECT_UUID_MISMATCH",
                "legacy_uuid": legacy_uuid,
                "manifest_uuid": manifest_uuid,
            }
        )

    safety_blockers = _source_safety_blockers(context, candidate)
    blockers.extend(safety_blockers)

    state_warnings: tuple[str, ...] = ()
    source_state_info: dict[str, Any] = {}
    document_state_info: dict[str, Any] = {}
    if safety_blockers:
        actions: list[dict[str, Any]] = []
        action_blockers: list[dict[str, Any]] = []
        section_count = 0
        record_count = archived_count = tombstone_count = highest_number = 0
        stored_next_number = source_storage_version = None
    else:
        actions, action_blockers, section_count = _section_plan(
            context, candidate, reviewed["destination_policy"]
        )
        config_action, config_blockers = _config_action(context, candidate)
        if config_action is not None:
            actions.append(config_action)
        action_blockers.extend(config_blockers)
        (
            record_actions,
            record_blockers,
            record_count,
            archived_count,
            tombstone_count,
            highest_number,
        ) = _supported_file_plan(context, candidate)
        actions.extend(record_actions)
        action_blockers.extend(record_blockers)
        manifest_action, manifest_blockers = _manifest_action(
            context, manifest_uuid or ""
        )
        if manifest_action is not None:
            actions.append(manifest_action)
        action_blockers.extend(manifest_blockers)
        stored_next_number = source_storage_version = None
        if manifest_action is not None:
            binding_blockers: list[dict[str, Any]] = []
            for binding_mount in ("data", "config"):
                binding_action, current_binding_blockers = _binding_action(
                    context, manifest_uuid or "", binding_mount
                )
                if binding_action is not None:
                    actions.append(binding_action)
                binding_blockers.extend(current_binding_blockers)
            action_blockers.extend(binding_blockers)
            if not binding_blockers:
                storage_action, storage_blockers, stored_next_number = _storage_action(
                    context,
                    candidate,
                    manifest_uuid or "",
                    legacy_uuid if isinstance(legacy_uuid, str) else None,
                    highest_number,
                )
                if storage_action is not None:
                    actions.append(storage_action)
                    source_storage_version = storage_action["source_storage_version"]
                action_blockers.extend(storage_blockers)

            (
                state_actions,
                state_blockers,
                state_warnings,
                source_state_info,
                document_state_info,
            ) = _state_actions(context, candidate, manifest_uuid or "")
            actions.extend(state_actions)
            action_blockers.extend(state_blockers)
        records_path = context.canonical_data_root / "records"
        if (
            context.canonical_config_path.parent.is_symlink()
            or context.canonical_data_root.is_symlink()
            or records_path.is_symlink()
            or (records_path.exists() and not records_path.is_dir())
        ):
            action_blockers.append(
                {
                    "code": "ARCHLEDGER_REQUIRED_DIRECTORY_CONFLICT",
                    "path": records_path.relative_to(context.project_root).as_posix(),
                }
            )
        elif not records_path.exists():
            actions.append(
                {
                    "kind": "ensure-directory",
                    "destination": records_path.relative_to(
                        context.project_root
                    ).as_posix(),
                }
            )
    actions.sort(key=lambda item: str(item["destination"]))
    blockers.extend(action_blockers)

    (
        journal_findings,
        journal_blockers,
        journal_warnings,
        journal_set_sha256,
    ) = _journal_plan(context)
    blockers.extend(journal_blockers)
    source_paths = [
        context.manifest_path,
        candidate.config_path,
        context.canonical_config_path,
        context.canonical_config_path.parent / ".ledger-project.toml",
        context.canonical_data_root,
    ]
    legacy_paths = [candidate.config_path]
    if not safety_blockers and candidate.data_root is not None:
        source_paths.insert(2, candidate.data_root)
        legacy_paths.append(candidate.data_root)
    source_fingerprint = fingerprint_paths(context.project_root, source_paths)
    legacy_fingerprint = fingerprint_paths(context.project_root, legacy_paths)
    destination_present = (
        context.canonical_config_path.exists() or context.canonical_data_root.exists()
    )
    plan_data: dict[str, Any] = {
        "schema": PLAN_SCHEMA,
        "plan_inputs": reviewed,
        "identity": {
            "legacy_uuid": legacy_uuid,
            "manifest_uuid": manifest_uuid,
            "target_uuid": manifest_uuid,
        },
        "source": {
            "config_path": candidate.config_path.relative_to(
                context.project_root
            ).as_posix(),
            "data_root": candidate.data_root.relative_to(
                context.project_root
            ).as_posix(),
            "config_version": 10,
            "source_schema_version": 4,
            "storage_version": source_storage_version,
            "source_state_schema": source_state_info.get("legacy_schema"),
        },
        "destination": {
            "config_path": context.canonical_config_path.relative_to(
                context.project_root
            ).as_posix(),
            "data_root": context.canonical_data_root.relative_to(
                context.project_root
            ).as_posix(),
            "state": "present" if destination_present else "missing",
        },
        "inventory": {
            "sections": section_count,
            "records": record_count,
            "archived_records": archived_count,
            "tombstones": tombstone_count,
            "highest_number": highest_number,
            "stored_next_number": stored_next_number,
        },
        "actions": actions,
        "legacy_source_fingerprint": legacy_fingerprint,
        "journal_findings": journal_findings,
        "journal_set_sha256": journal_set_sha256,
        "source_state": source_state_info,
        "document_state": document_state_info,
    }
    return ProviderPlanResult(
        source_fingerprint=source_fingerprint,
        blockers=tuple(blockers),
        provider_data=plan_data,
        warnings=journal_warnings + state_warnings,
    )


def revalidate_project_layout_plan(
    project_root: Path,
    detection: Detection,
    provider_data: Mapping[str, object],
) -> ProviderPlanResult:
    if provider_data.get("schema") != PLAN_SCHEMA:
        raise PlanError(
            "Archledger provider plan has an unknown schema.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"field": "schema"},
        )
    plan_inputs = provider_data.get("plan_inputs")
    if not isinstance(plan_inputs, Mapping):
        raise PlanError(
            "Archledger provider plan inputs are missing or malformed.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"field": "plan_inputs"},
        )
    try:
        reviewed = _reviewed_inputs(plan_inputs)
    except PlanError as exc:
        raise PlanError(
            "Archledger provider plan inputs are invalid.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"field": "plan_inputs", "cause": exc.code},
        ) from exc
    return build_project_layout_plan(project_root, detection, reviewed)


def project_layout_step() -> StepSpec:
    return StepSpec(
        STEP_ID,
        SOURCE_FORMAT,
        TARGET_FORMAT,
        "Migrate Archledger config-v10 project layout into the Ledgercore "
        "config-v12/layout-v3 store while preserving source-schema-4 content.",
        "implemented",
    )


def is_project_layout_route(route: Sequence[StepSpec]) -> bool:
    return len(route) == 1 and route[0].step_id == STEP_ID
