from __future__ import annotations

import json
from pathlib import Path

from ledgermigrate.fingerprints import fingerprint_paths
from ledgermigrate.tools.archledger.context import discover_archledger_context
from ledgermigrate.tools.archledger.provider import ArchledgerProvider


def _write_legacy_project(root: Path) -> None:
    ledger = root / ".ledger"
    ledger.mkdir()
    (ledger / "ledger.toml").write_text(
        "schema_version = 3\n\n[project]\n"
        'uuid = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"\n'
        'name = "example"\n',
        encoding="utf-8",
    )
    legacy_data = ledger / "arch" / "archledger"
    sections = legacy_data / "profiles" / "arc42" / "sections"
    sections.mkdir(parents=True)
    (ledger / "arch" / "archledger.toml").write_text(
        "config_version = 10\n"
        'archledger_dir = "archledger"\n'
        'project_uuid = "565c0312-b531-4d07-aa1f-32c796f58dae"\n'
        'project_name = "example"\n\n'
        '[source]\nformat = "markdown"\nschema_version = 4\n\n'
        '[profiles.arc42]\nsections_dir = "profiles/arc42/sections"\n',
        encoding="utf-8",
    )
    (sections / "content-0001.md").write_text(
        "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
        "section: introduction_and_goals\n---\n\nAuthored legacy content.\n",
        encoding="utf-8",
    )


def _write_current_placeholder_store(root: Path) -> None:
    config = root / ".ledger" / "archledger" / "config.toml"
    data = config.parent / "data"
    data.mkdir(parents=True)
    config.write_text(
        'config_version = 12\n\n[source]\nformat = "markdown"\nschema_version = 4\n',
        encoding="utf-8",
    )
    (data / ".ledger-project.toml").write_text(
        "schema_version = 1\nlayout_version = 3\n"
        'project_uuid = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"\n'
        'tool = "archledger"\nmount = "data"\nstorage = "project"\n',
        encoding="utf-8",
    )
    (config.parent / ".ledger-project.toml").write_text(
        "schema_version = 1\nlayout_version = 3\n"
        'project_uuid = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"\n'
        'tool = "archledger"\nmount = "config"\nstorage = "project"\n',
        encoding="utf-8",
    )
    manifest_path = config.parent.parent / "ledger.toml"
    if manifest_path.exists():
        manifest = manifest_path.read_text(encoding="utf-8")
    else:
        manifest = (
            "schema_version = 3\n\n[project]\n"
            'uuid = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"\n'
            'name = "example"\n'
        )
    manifest_path.write_text(
        manifest + '\n[ledgers.archledger.mounts.data]\nstorage = "project"\n',
        encoding="utf-8",
    )
    placeholder = data / "profiles" / "arc42" / "sections" / "content-0001.md"
    placeholder.parent.mkdir(parents=True)
    placeholder.write_text(
        "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
        "section: introduction_and_goals\n---\n\n"
        "<!-- archledger: add section-level prose here -->\n",
        encoding="utf-8",
    )


def _write_provider_receipt(root: Path) -> Path:
    legacy_config = root / ".ledger" / "arch" / "archledger.toml"
    legacy_data = root / ".ledger" / "arch" / "archledger"
    source_fingerprint = fingerprint_paths(root, (legacy_config, legacy_data))
    receipt_path = root / ".ledgermigrate" / "providers" / "archledger" / "plan-1.json"
    receipt_path.parent.mkdir(parents=True)
    receipt_path.write_text(
        json.dumps(
            {
                "schema": "ledgermigrate.archledger.receipt.v1",
                "plan_id": "plan-1",
                "step_id": "archledger-project-layout-v10-to-current",
                "plan_source_fingerprint": "sha256:plan-fingerprint",
                "legacy_source_fingerprint": source_fingerprint,
                "legacy_config": ".ledger/arch/archledger.toml",
                "legacy_data_root": ".ledger/arch/archledger",
                "legacy_uuid": "565c0312-b531-4d07-aa1f-32c796f58dae",
                "target_uuid": "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c",
                "identity_policy": "adopt-project",
                "destination_policy": "replace-placeholders",
                "source_preserved": True,
                "actions": [],
                "output_inventory": {},
                "output_fingerprint_at_apply": "sha256:output-fingerprint",
            }
        ),
        encoding="utf-8",
    )
    return receipt_path


def test_nested_v10_project_without_canonical_target_is_detected(
    tmp_path: Path,
) -> None:
    _write_legacy_project(tmp_path)

    result = ArchledgerProvider().detect(tmp_path)

    assert result.status == "migration_required"
    assert result.format_id == "archledger:project-layout-v10-source-4"


def test_canonical_placeholder_store_does_not_mask_nested_legacy_project(
    tmp_path: Path,
) -> None:
    _write_legacy_project(tmp_path)
    _write_current_placeholder_store(tmp_path)

    result = ArchledgerProvider().detect(tmp_path)

    assert result.status == "migration_required"
    assert result.format_id == "archledger:project-layout-v10-source-4"


def test_context_discovers_each_legacy_config_location_and_resolves_data_root(
    tmp_path: Path,
) -> None:
    candidates = (
        (".archledger.toml", "archledger"),
        ("archledger.toml", "archledger"),
        (".ledger/arch/archledger.toml", ".ledger/arch/archledger"),
    )
    for index, (config_relative, data_relative) in enumerate(candidates):
        project = tmp_path / str(index)
        config_path = project / config_relative
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            'config_version = 10\narchledger_dir = "archledger"\n'
            '[source]\nformat = "markdown"\nschema_version = 4\n',
            encoding="utf-8",
        )

        context = discover_archledger_context(project)

        assert len(context.legacy_candidates) == 1
        candidate = context.legacy_candidates[0]
        assert candidate.config_path == config_path
        assert candidate.data_root == project / data_relative
        assert context.canonical_config_path == (
            project / ".ledger" / "archledger" / "config.toml"
        )
        assert context.canonical_data_root == (
            project / ".ledger" / "archledger" / "data"
        )


def test_canonical_current_without_legacy_source_is_current(tmp_path: Path) -> None:
    _write_current_placeholder_store(tmp_path)

    result = ArchledgerProvider().detect(tmp_path)

    assert result.status == "current"
    assert result.format_id == "archledger:config-12-layout-3-source-4"


def test_unknown_nested_config_version_uses_unimplemented_umbrella_format(
    tmp_path: Path,
) -> None:
    _write_legacy_project(tmp_path)
    config = tmp_path / ".ledger" / "arch" / "archledger.toml"
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "config_version = 10", "config_version = 9"
        ),
        encoding="utf-8",
    )

    result = ArchledgerProvider().detect(tmp_path)

    assert result.status == "migration_required"
    assert result.format_id == "archledger:legacy-project"


def test_retained_legacy_source_receipt_allows_current_after_canonical_edit(
    tmp_path: Path,
) -> None:
    _write_legacy_project(tmp_path)
    _write_current_placeholder_store(tmp_path)
    receipt_path = _write_provider_receipt(tmp_path)
    provider = ArchledgerProvider()

    result = provider.detect(tmp_path)

    assert result.status == "current"
    assert result.details["legacy_source_retained"] is True
    assert result.details["migration_receipt"] == (
        receipt_path.relative_to(tmp_path).as_posix()
    )
    canonical_section = (
        tmp_path
        / ".ledger"
        / "archledger"
        / "data"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    )
    canonical_section.write_text("legitimate later edit", encoding="utf-8")
    assert provider.detect(tmp_path).status == "current"


def test_changed_retained_legacy_source_requests_review(tmp_path: Path) -> None:
    _write_legacy_project(tmp_path)
    _write_current_placeholder_store(tmp_path)
    _write_provider_receipt(tmp_path)
    legacy_section = (
        tmp_path
        / ".ledger"
        / "arch"
        / "archledger"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    )
    legacy_section.write_text(
        legacy_section.read_text(encoding="utf-8") + "Changed after migration.\n",
        encoding="utf-8",
    )

    result = ArchledgerProvider().detect(tmp_path)

    assert result.status == "migration_required"
    assert result.format_id == "archledger:project-layout-v10-source-4"
    warning = result.details["warning"]
    assert isinstance(warning, dict)
    assert warning["code"] == "ARCHLEDGER_RETAINED_LEGACY_SOURCE_CHANGED"
