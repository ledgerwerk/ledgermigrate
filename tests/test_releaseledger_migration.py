from __future__ import annotations

import json
from pathlib import Path

import pytest

import ledgermigrate.cleanup as cleanup_module
from ledgermigrate.cleanup import CLEANUP_RECEIPT_SCHEMA
from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError
from ledgermigrate.tools.releaseledger import migrations
from ledgermigrate.tools.releaseledger.inventory import build_inventory
from ledgermigrate.tools.releaseledger.provider import ReleaseledgerProvider

PROJECT_UUID = "081c7c05-2d10-42b7-9b37-3d814c2f400a"


def _legacy_project(root: Path, *, config_name: str = ".releaseledger.toml") -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / config_name).write_text(
        'config_version = 1\nledger_ref = "stable"\n'
        'ledger_code = "ACME"\nchangelog_output = "CHANGELOG.md"\n',
        encoding="utf-8",
    )
    release = root / ".releaseledger" / "ledgers" / "stable" / "releases" / "1.0.0"
    entries = release / "entries"
    entries.mkdir(parents=True)
    (release / "release.md").write_text(
        "---\nobject_type: release\nschema_version: 2\nversion: 1.0.0\n"
        "status: planned\ntitle: Legacy release\nversioning:\n"
        "  schema_version: 1\n  revision: 1\n---\n"
        "release body\n",
        encoding="utf-8",
    )
    (entries / "entry-0001.md").write_text(
        "---\nobject_type: release_entry\nschema_version: 2\nentry_id: entry-0001\n"
        "release_version: 1.0.0\nkind: changed\nsummary: Legacy entry\n"
        "versioning:\n  schema_version: 1\n  revision: 1\n---\nentry body\n",
        encoding="utf-8",
    )
    events = release.parent.parent / "events" / "events.jsonl"
    events.parent.mkdir(parents=True)
    events.write_text('{"event":"release-created"}\n', encoding="utf-8")


def _manifest(root: Path) -> None:
    ledger = root / ".ledger"
    ledger.mkdir(parents=True)
    (ledger / "ledger.toml").write_text(
        "schema_version = 3\n\n[project]\n"
        f'uuid = "{PROJECT_UUID}"\nname = "fixture"\n\n[ledgers]\n',
        encoding="utf-8",
    )


def _provider(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ReleaseledgerProvider:
    cache = tmp_path / "cache"
    monkeypatch.setattr(
        migrations.legacy_to_current, "user_cache_path", lambda *_args, **_kwargs: cache
    )
    return ReleaseledgerProvider()


def test_legacy_migration_is_deterministic_conserves_data_and_retains_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)

    first = build_plan(provider, root)
    second = build_plan(provider, root)
    assert first.plan_id == second.plan_id
    assert first.blockers == ()
    assert first.provider_data["inventory"]["release_count"] == 1
    assert first.provider_data["inventory"]["entry_count"] == 1
    assert first.provider_data["inventory"]["event_row_count"] == 1

    result = apply_plan(provider, first)
    assert result.status == "applied"
    assert (root / ".releaseledger.toml").is_file()
    assert (
        "release body"
        in (
            root / ".releaseledger" / "ledgers/stable/releases/1.0.0/release.md"
        ).read_text()
    )
    assert provider.verify_local(root).status == "current"

    receipt = json.loads(
        Path(result.provider_receipt_path or "").read_text(encoding="utf-8")
    )
    assert receipt["source_preserved"] is True
    assert receipt["output_inventory"]["ledger_refs"] == ["stable"]
    assert provider.apply_already_applied(first).status == "already_applied"


def test_manifest_uuid_is_authoritative_and_missing_identity_blocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)

    plan = build_plan(
        provider, root, inputs={"target_uuid": "12345678-1234-5678-1234-567812345678"}
    )
    assert any(
        blocker["code"] == "RELEASELEDGER_PROJECT_UUID_MISMATCH"
        for blocker in plan.blockers
    )

    other = tmp_path / "without-manifest"
    _legacy_project(other)
    missing = build_plan(provider, other)
    assert any(
        blocker["code"] == "RELEASELEDGER_PROJECT_UUID_REQUIRED"
        for blocker in missing.blockers
    )


def test_foreign_binding_and_symlink_source_block_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    data_target = root / ".ledger" / "releaseledger" / "data"
    data_target.mkdir(parents=True)
    (data_target / ".ledger-project.toml").write_text(
        "schema_version = 1\nlayout_version = 3\n"
        f'project_uuid = "{PROJECT_UUID}"\ntool = "taskledger"\n'
        'mount = "data"\nstorage = "project"\n',
        encoding="utf-8",
    )
    provider = _provider(monkeypatch, tmp_path)
    plan = build_plan(provider, root)
    assert any(
        blocker["code"] == "RELEASELEDGER_BINDING_CONFLICT" for blocker in plan.blockers
    )

    link_root = tmp_path / "symlink-project"
    _legacy_project(link_root)
    _manifest(link_root)
    source_link = link_root / ".releaseledger" / "external"
    source_link.symlink_to(tmp_path / "outside", target_is_directory=True)
    symlink_plan = build_plan(provider, link_root)
    assert any(
        blocker["code"] == "RELEASELEDGER_LEGACY_SOURCE_UNSAFE"
        for blocker in symlink_plan.blockers
    )


def test_interrupted_activation_rolls_back_and_can_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    plan = build_plan(provider, root)
    original_write = migrations.legacy_to_current.atomic_write_text

    def fail_write(_path: Path, _text: str) -> None:
        raise OSError("simulated activation interruption")

    monkeypatch.setattr(migrations.legacy_to_current, "atomic_write_text", fail_write)
    with pytest.raises(OSError, match="activation interruption"):
        apply_plan(provider, plan)

    assert (root / ".releaseledger").is_dir()
    assert not (root / ".ledger/releaseledger/data").exists()
    assert not (
        root / ".ledgermigrate/backups/releaseledger" / str(plan.plan_id)
    ).exists()

    monkeypatch.setattr(
        migrations.legacy_to_current, "atomic_write_text", original_write
    )
    result = apply_plan(provider, plan)
    assert result.status == "applied"


def test_source_change_rejects_stale_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    plan = build_plan(provider, root)
    (root / ".releaseledger" / "ledgers/stable/releases/1.0.0/release.md").write_text(
        "changed\n", encoding="utf-8"
    )

    with pytest.raises(ApplyError, match="changed"):
        apply_plan(provider, plan)


def test_current_format_and_retained_source_are_separately_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    plan = build_plan(provider, root)
    apply_plan(provider, plan)

    detection = provider.detect(root)
    assert detection.status == "current"
    assert detection.details["legacy_relation"] == "migrated-copy"
    assert detection.details["cleanup_safe"] is True

    source = root / ".releaseledger.toml"
    source.write_text(
        source.read_text(encoding="utf-8") + "# changed\n", encoding="utf-8"
    )
    divergent = provider.detect(root)
    assert divergent.status == "unsupported"
    assert divergent.details["legacy_relation"] == "divergent-or-ambiguous"


def test_canonical_current_with_failed_journal_remains_current(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    apply_plan(provider, build_plan(provider, root))
    journals = root / ".ledger" / "migrations"
    journals.mkdir(exist_ok=True)
    (journals / "failed.toml").write_text("not valid journal data\n", encoding="utf-8")

    detection = provider.detect(root)
    assert detection.status == "current"
    assert detection.details["failed_journal_count"] == 1
    report = provider.inspect_journals(root)
    assert report["journal_state"] == "failed-history-present"


def test_cleanup_requires_doctor_and_creates_receipt_backups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    migration_result = apply_plan(provider, build_plan(provider, root))
    monkeypatch.setattr(
        "ledgermigrate.cleanup._doctor_check",
        lambda _provider, _root: {
            "status": "passed",
            "command": ["releaseledger", "--json", "doctor"],
        },
    )

    cleanup_plan = provider.build_cleanup_plan(
        project_root=root,
        migration_receipt=Path(migration_result.provider_receipt_path or ""),
        inputs={},
    )
    assert cleanup_plan["blockers"] == []
    cleanup_result = provider.apply_cleanup_plan(
        cleanup_plan,
        confirmation=str(cleanup_plan["plan_id"]),
    )

    assert not (root / ".releaseledger.toml").exists()
    assert not (root / ".releaseledger").exists()
    cleanup_receipt = json.loads(
        Path(cleanup_result["receipt_path"]).read_text(encoding="utf-8")
    )
    assert cleanup_receipt["schema"] == CLEANUP_RECEIPT_SCHEMA
    assert cleanup_receipt["original_migration_evidence_modified"] is False
    assert Path(cleanup_receipt["backup_root"]).is_dir()
    assert provider.verify_cleanup(root)["ok"] is True
    (root / ".releaseledger.toml").write_text("recreated\n", encoding="utf-8")
    with pytest.raises(ApplyError, match="no longer verifies"):
        provider.apply_cleanup_plan(
            cleanup_plan,
            confirmation=str(cleanup_plan["plan_id"]),
        )


def test_cleanup_resumes_after_sources_removed_before_final_receipt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "project"
    _legacy_project(root)
    _manifest(root)
    provider = _provider(monkeypatch, tmp_path)
    migration_result = apply_plan(provider, build_plan(provider, root))
    monkeypatch.setattr(
        cleanup_module,
        "_doctor_check",
        lambda _provider, _root: {
            "status": "passed",
            "command": ["releaseledger", "--json", "doctor"],
        },
    )
    cleanup_plan = provider.build_cleanup_plan(
        project_root=root,
        migration_receipt=Path(migration_result.provider_receipt_path or ""),
        inputs={},
    )
    assert cleanup_plan["blockers"] == []

    write_receipt = cleanup_module.atomic_write_text

    def interrupt_receipt_update(_path: Path, _text: str) -> None:
        raise OSError("simulated interruption after removal")

    monkeypatch.setattr(cleanup_module, "atomic_write_text", interrupt_receipt_update)
    with pytest.raises(OSError, match="simulated interruption"):
        provider.apply_cleanup_plan(
            cleanup_plan,
            confirmation=str(cleanup_plan["plan_id"]),
        )

    receipt_path = (
        root
        / ".ledgermigrate"
        / "cleanup"
        / "releaseledger"
        / f"{cleanup_plan['plan_id']}.json"
    )
    prepared = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert prepared["status"] == "prepared"
    assert not (root / ".releaseledger.toml").exists()
    assert not (root / ".releaseledger").exists()

    monkeypatch.setattr(cleanup_module, "atomic_write_text", write_receipt)
    result = provider.apply_cleanup_plan(
        cleanup_plan,
        confirmation=str(cleanup_plan["plan_id"]),
    )
    assert result["status"] == "applied"
    assert result["resumed"] is True
    assert provider.verify_cleanup(root)["ok"] is True


def test_unsupported_record_and_invalid_event_shapes_block_migration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record_root = tmp_path / "bad-record"
    _legacy_project(record_root)
    _manifest(record_root)
    release_path = (
        record_root / ".releaseledger/ledgers/stable/releases/1.0.0/release.md"
    )
    release_path.write_text(
        release_path.read_text(encoding="utf-8").replace(
            "schema_version: 2", "schema_version: 9"
        ),
        encoding="utf-8",
    )
    record_plan = build_plan(_provider(monkeypatch, tmp_path), record_root)
    assert any(
        blocker["code"] == "RELEASELEDGER_RECORD_UNSUPPORTED"
        for blocker in record_plan.blockers
    )
    schema_one_root = tmp_path / "schema-one-record"
    _legacy_project(schema_one_root)
    _manifest(schema_one_root)
    old_record_path = (
        schema_one_root / ".releaseledger/ledgers/stable/releases/1.0.0/release.md"
    )
    old_record_path.write_text(
        old_record_path.read_text(encoding="utf-8").replace(
            "schema_version: 2", "schema_version: 1"
        ),
        encoding="utf-8",
    )
    old_record_plan = build_plan(_provider(monkeypatch, tmp_path), schema_one_root)
    assert any(
        blocker["code"] == "RELEASELEDGER_RECORD_UNSUPPORTED"
        for blocker in old_record_plan.blockers
    )

    event_root = tmp_path / "bad-event"
    _legacy_project(event_root)
    _manifest(event_root)
    event_path = event_root / ".releaseledger/ledgers/stable/events/events.jsonl"
    event_path.write_text("not-json\n", encoding="utf-8")
    event_plan = build_plan(_provider(monkeypatch, tmp_path), event_root)
    assert any(
        blocker["code"] == "RELEASELEDGER_LEGACY_SOURCE_INVALID"
        for blocker in event_plan.blockers
    )


def test_inventory_excludes_legacy_indexes_and_keeps_nested_durable_files(
    tmp_path: Path,
) -> None:
    root = tmp_path / "legacy-data"
    _legacy_project(root)
    index = root / "ledgers/stable/indexes/releases.json"
    index.parent.mkdir(parents=True)
    index.write_text("[]\n", encoding="utf-8")
    nested = root / "project-notes/archive.txt"
    nested.parent.mkdir()
    nested.write_text("durable note\n", encoding="utf-8")

    inventory = build_inventory(root)
    assert "project-notes/archive.txt" in inventory["selected_paths"]
    assert "ledgers/stable/indexes/releases.json" not in inventory["selected_paths"]
    assert any(
        row["path"] == "ledgers/stable/indexes/releases.json"
        for row in inventory["excluded_paths"]
    )
