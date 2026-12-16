from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import tomlkit
import yaml
from ledgercore import parse_ledger_manifest_v3, read_storage_binding

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.models import Detection
from ledgermigrate.tools.archledger.provider import ArchledgerProvider

MANIFEST_UUID = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"
LEGACY_UUID = "565c0312-b531-4d07-aa1f-32c796f58dae"


def _project(root: Path) -> None:
    ledger = root / ".ledger"
    ledger.mkdir()
    (ledger / "ledger.toml").write_text(
        "schema_version = 3\n\n[project]\n"
        f'uuid = "{MANIFEST_UUID}"\nname = "example"\n\n'
        '[ledgers.archledger.mounts.data]\nstorage = "project"\n\n'
        '[ledgers.archledger.mounts.indexes]\nstorage = "cache"\n',
        encoding="utf-8",
    )
    sections = ledger / "arch" / "archledger" / "profiles" / "arc42" / "sections"
    sections.mkdir(parents=True)
    (ledger / "arch" / "archledger.toml").write_text(
        'config_version = 10\narchledger_dir = "archledger"\n'
        f'project_uuid = "{LEGACY_UUID}"\nproject_name = "example"\n\n'
        '[source]\nformat = "markdown"\nschema_version = 4\n\n'
        '[profiles.arc42]\nsections_dir = "profiles/arc42/sections"\n',
        encoding="utf-8",
    )
    (sections / "content-0001.md").write_text(
        "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
        "section: introduction_and_goals\n---\n\nAuthored content.\n",
        encoding="utf-8",
    )


def _plan(root: Path, extra_inputs: dict[str, object] | None = None) -> Any:
    return build_plan(
        ArchledgerProvider(),
        root,
        inputs={"identity_policy": "adopt-project", **(extra_inputs or {})},
    )


def test_apply_migrates_and_preserves_legacy_source_with_receipt(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    legacy_config = tmp_path / ".ledger/arch/archledger.toml"
    legacy_section = (
        tmp_path / ".ledger/arch/archledger/profiles/arc42/sections/content-0001.md"
    )
    original_config = legacy_config.read_bytes()
    original_section = legacy_section.read_bytes()
    original_manifest = (tmp_path / ".ledger/ledger.toml").read_bytes()
    provider = ArchledgerProvider()
    plan = _plan(tmp_path)

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert result.backup_path is not None and Path(result.backup_path).exists()
    assert result.receipt_path is not None and Path(result.receipt_path).exists()
    assert result.provider_receipt_path is not None
    provider_receipt = json.loads(
        Path(result.provider_receipt_path).read_text(encoding="utf-8")
    )
    assert provider_receipt["plan_id"] == plan.plan_id
    assert provider_receipt["legacy_uuid"] == LEGACY_UUID
    assert provider_receipt["target_uuid"] == MANIFEST_UUID
    assert provider_receipt["identity_policy"] == "adopt-project"
    assert provider_receipt["source_preserved"] is True

    canonical_root = tmp_path / ".ledger/archledger"
    config = tomlkit.parse((canonical_root / "config.toml").read_text(encoding="utf-8"))
    assert config["config_version"] == 12
    assert (
        canonical_root / "data/profiles/arc42/sections/content-0001.md"
    ).read_bytes() == original_section
    binding = read_storage_binding(canonical_root / "data")
    assert binding.project_uuid == MANIFEST_UUID
    assert binding.layout_version == 3
    config_binding = read_storage_binding(canonical_root)
    assert config_binding.project_uuid == MANIFEST_UUID
    assert config_binding.mount == "config"
    metadata = yaml.safe_load(
        (canonical_root / "data/storage.yaml").read_text(encoding="utf-8")
    )
    assert metadata["project_uuid"] == MANIFEST_UUID
    assert metadata["storage_version"] == 3
    manifest_document = tomlkit.parse(
        (tmp_path / ".ledger/ledger.toml").read_text(encoding="utf-8")
    )
    manifest = parse_ledger_manifest_v3(manifest_document)
    assert manifest.project_uuid == MANIFEST_UUID
    assert set(manifest_document["ledgers"]["archledger"]["mounts"]) == {"data"}
    assert legacy_config.read_bytes() == original_config
    assert legacy_section.read_bytes() == original_section
    assert provider.verify_local(tmp_path).status == "current"

    repeated = apply_plan(provider, plan)
    assert repeated.status == "already_applied"
    assert repeated.provider_receipt_path == result.provider_receipt_path

    (canonical_root / "data/profiles/arc42/sections/content-0001.md").write_text(
        "later canonical edit\n", encoding="utf-8"
    )
    assert provider.detect(tmp_path).status == "current"
    assert (tmp_path / ".ledger/ledger.toml").read_bytes() != original_manifest


@pytest.mark.parametrize("placeholder_destination", [False, True])
def test_zero_record_migration_creates_required_records_directory(
    tmp_path: Path, placeholder_destination: bool
) -> None:
    _project(tmp_path)
    source_sections = tmp_path / ".ledger/arch/archledger/profiles/arc42/sections"
    section_names = (
        "introduction_and_goals",
        "constraints",
        "context_and_scope",
        "solution_strategy",
        "building_block_view",
        "runtime_view",
        "deployment_view",
        "cross_cutting_concepts",
        "architecture_decisions",
        "quality_requirements",
        "risks_and_technical_debt",
        "glossary",
    )
    for number, name in enumerate(section_names[1:], start=2):
        (source_sections / f"content-{number:04}.md").write_text(
            "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
            f"section: {name}\n---\n\nAuthored {name}.\n",
            encoding="utf-8",
        )

    if placeholder_destination:
        placeholder = (
            "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
            "section: introduction_and_goals\n---\n\n"
            "<!-- archledger: add section-level prose here -->\n"
        )
        destination = (
            tmp_path / ".ledger/archledger/data/profiles/arc42/sections/content-0001.md"
        )
        destination.parent.mkdir(parents=True)
        destination.write_text(placeholder, encoding="utf-8")

    provider = ArchledgerProvider()
    plan = _plan(
        tmp_path,
        {"destination_policy": "replace-placeholders"}
        if placeholder_destination
        else None,
    )
    assert plan.provider_data["inventory"]["records"] == 0
    assert any(
        action["kind"] == "ensure-directory"
        and action["destination"] == ".ledger/archledger/data/records"
        for action in plan.provider_data["actions"]
    )

    result = apply_plan(provider, plan)

    records = tmp_path / ".ledger/archledger/data/records"
    assert result.status == "applied"
    assert records.is_dir() and not records.is_symlink()
    assert list(records.iterdir()) == []
    migrated_sections = tmp_path / ".ledger/archledger/data/profiles/arc42/sections"
    assert len(list(migrated_sections.glob("*.md"))) == 12
    assert provider.verify_local(tmp_path).status == "current"


def test_provider_verification_rejects_missing_runtime_directories(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    apply_plan(provider, _plan(tmp_path))
    data_root = tmp_path / ".ledger/archledger/data"
    records = data_root / "records"
    records.rmdir()

    assert provider.verify_local(tmp_path).status == "unsupported"

    records.mkdir()
    sections = data_root / "profiles/arc42/sections"
    for section in sections.glob("*.md"):
        section.unlink()
    sections.rmdir()
    assert provider.verify_local(tmp_path).status == "unsupported"


def test_provider_verification_rejects_unsafe_sections_path(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    apply_plan(provider, _plan(tmp_path))
    config = tmp_path / ".ledger/archledger/config.toml"
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            'sections_dir = "profiles/arc42/sections"',
            'sections_dir = "../outside"',
        ),
        encoding="utf-8",
    )

    assert provider.verify_local(tmp_path).status == "unsupported"


def test_apply_rolls_back_target_and_manifest_after_activation_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path)
    target = tmp_path / ".ledger/archledger"
    existing = target / "data/authored-existing.md"
    existing.parent.mkdir(parents=True)
    existing.write_text("existing canonical content\n", encoding="utf-8")
    original_manifest = (tmp_path / ".ledger/ledger.toml").read_bytes()
    original_existing = existing.read_bytes()
    legacy_config = tmp_path / ".ledger/arch/archledger.toml"
    original_legacy_config = legacy_config.read_bytes()
    provider = ArchledgerProvider()
    plan = _plan(tmp_path)

    def fail_active_validation(
        project_root: Path, active_target: Path, migration_plan: Any
    ) -> None:
        raise PlanError(
            "injected active-target validation failure",
            code="ARCHLEDGER_STAGE_INVALID",
        )

    monkeypatch.setattr(
        "ledgermigrate.tools.archledger.provider.validate_activated_project_layout",
        fail_active_validation,
    )

    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)

    assert captured.value.code == "ARCHLEDGER_APPLY_FAILED"
    assert (tmp_path / ".ledger/ledger.toml").read_bytes() == original_manifest
    assert existing.read_bytes() == original_existing
    assert legacy_config.read_bytes() == original_legacy_config
    assert not list((tmp_path / ".ledgermigrate/providers/archledger").glob("*.json"))
    stage = tmp_path / ".ledgermigrate/staging" / plan.plan_id / "archledger"
    assert (stage / "config.toml").is_file()
    assert (target / "data/authored-existing.md").read_bytes() == original_existing


def test_apply_rolls_back_when_provider_post_verification_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    plan = _plan(tmp_path)
    original_manifest = (tmp_path / ".ledger/ledger.toml").read_bytes()

    def fail_verification(project_root: Path) -> Detection:
        return Detection(
            tool=provider.name,
            project_root=str(project_root),
            status="unsupported",
            format_id=None,
            target_format_id=provider.current_format,
            details={"reason": "injected verification failure"},
        )

    monkeypatch.setattr(provider, "verify_local", fail_verification)

    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)

    assert captured.value.code == "ARCHLEDGER_APPLY_FAILED"
    assert (tmp_path / ".ledger/ledger.toml").read_bytes() == original_manifest
    assert not (tmp_path / ".ledger/archledger").exists()
    assert not list((tmp_path / ".ledgermigrate/providers/archledger").glob("*.json"))
    stage = tmp_path / ".ledgermigrate/staging" / plan.plan_id / "archledger"
    assert (stage / "config.toml").is_file()


def test_apply_rejects_source_changes_before_backup_or_staging(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    plan = _plan(tmp_path)
    legacy_config = tmp_path / ".ledger/arch/archledger.toml"
    legacy_config.write_bytes(legacy_config.read_bytes() + b"\n# changed after plan\n")

    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)

    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not (tmp_path / ".ledger/archledger").exists()
    assert not (tmp_path / ".ledgermigrate/backups" / plan.plan_id).exists()
    assert not (tmp_path / ".ledgermigrate/staging" / plan.plan_id).exists()


def test_apply_rejects_new_config_binding_marker_after_plan(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    plan = _plan(tmp_path)
    marker = tmp_path / ".ledger/archledger/.ledger-project.toml"
    marker.parent.mkdir(parents=True)
    marker.write_text(
        "schema_version = 1\nlayout_version = 3\n"
        f'project_uuid = "{MANIFEST_UUID}"\n'
        'tool = "archledger"\nmount = "config"\nstorage = "project"\n',
        encoding="utf-8",
    )

    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)

    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"
    assert not (tmp_path / ".ledgermigrate/backups" / plan.plan_id).exists()
    assert not (tmp_path / ".ledgermigrate/staging" / plan.plan_id).exists()
