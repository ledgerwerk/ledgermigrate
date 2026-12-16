from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

import pytest
import tomlkit
import yaml
from ledgercore import (
    StorageBinding,
    read_storage_binding,
    write_storage_binding,
)

from ledgermigrate.backup import create_backup
from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.tools.archledger.migrations.project_layout_v10 import (
    _transform_legacy_config,
    build_project_layout_stage,
    is_project_layout_route,
    revalidate_project_layout_plan,
    validate_project_layout_stage,
)
from ledgermigrate.tools.archledger.provider import ArchledgerProvider

MANIFEST_UUID = "1d41c550-f0e8-4d08-89ac-a2f7cc4f9c7c"
LEGACY_UUID = "565c0312-b531-4d07-aa1f-32c796f58dae"
AMBIGUOUS_HISTORY = "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY"
OVERLAPPING_HISTORY = "ARCHLEDGER_MIGRATION_HISTORY_OVERLAP"


def _project(root: Path) -> None:
    ledger = root / ".ledger"
    ledger.mkdir()
    (ledger / "ledger.toml").write_text(
        "schema_version = 3\n\n[project]\n"
        f'uuid = "{MANIFEST_UUID}"\nname = "example"\n',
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


def test_legacy_config_transform_preserves_settings() -> None:
    source = b"""# retain this comment
config_version = 10
archledger_dir = "archledger"
project_uuid = "565c0312-b531-4d07-aa1f-32c796f58dae"
project_name = "example"

[ledger]
code = "al"
name = "archledger"

[source]
format = "markdown"
schema_version = 4

[ids]
width = 4

[profiles.arc42]
sections_dir = "profiles/arc42/sections"

[build]
strict = true

[tracking]
exclude = [".git/**"]
"""

    output = tomlkit.parse(_transform_legacy_config(source).decode("utf-8"))

    assert output["config_version"] == 12
    assert "archledger_dir" not in output
    assert "project_uuid" not in output
    assert "project_name" not in output
    assert output["ledger"]["code"] == "al"
    assert "name" not in output["ledger"]
    assert output["ids"]["width"] == 4
    assert output["build"]["strict"] is True
    assert output["profiles"]["arc42"]["sections_dir"] == "profiles/arc42/sections"
    assert output["tracking"]["exclude"] == [".git/**", ".ledger/**"]
    assert "# retain this comment" in tomlkit.dumps(output)


PLACEHOLDER_SECTION = (
    "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
    "section: introduction_and_goals\n---\n\n"
    "<!-- archledger: add section-level prose here -->\n"
)


def _content_actions(actions: list[dict[str, object]]) -> list[dict[str, object]]:
    content_kinds = {"copy", "skip-identical", "replace-placeholder"}
    return [action for action in actions if action["kind"] in content_kinds]


def _plan_action(plan: Any, kind: str) -> dict[str, object]:
    actions = plan.provider_data["actions"]
    return next(action for action in actions if action["kind"] == kind)


def _write_destination_section(root: Path, content: str) -> Path:
    destination = (
        root
        / ".ledger"
        / "archledger"
        / "data"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")
    return destination


def test_exact_step_and_strict_identity_blocker_are_registered(tmp_path: Path) -> None:
    _project(tmp_path)

    plan = build_plan(ArchledgerProvider(), tmp_path)

    assert plan.source_format == "archledger:project-layout-v10-source-4"
    assert len(plan.steps) == 1
    assert is_project_layout_route(plan.steps)
    assert plan.steps[0].step_id == "archledger-project-layout-v10-to-current"
    assert plan.steps[0].status == "implemented"
    assert {item["code"] for item in plan.blockers} == {
        "ARCHLEDGER_PROJECT_UUID_MISMATCH"
    }
    assert plan.provider_data["plan_inputs"] == {
        "identity_policy": "strict",
        "destination_policy": "block",
    }


def test_adopt_project_records_legacy_to_manifest_uuid_mapping(tmp_path: Path) -> None:
    _project(tmp_path)

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )

    assert plan.blockers == ()
    assert plan.provider_data["identity"] == {
        "legacy_uuid": LEGACY_UUID,
        "manifest_uuid": MANIFEST_UUID,
        "target_uuid": MANIFEST_UUID,
    }
    assert plan.provider_data["plan_inputs"] == {
        "identity_policy": "adopt-project",
        "destination_policy": "replace-placeholders",
    }


def test_unknown_and_invalid_plan_inputs_are_rejected(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()

    with pytest.raises(PlanError) as unknown:
        build_plan(provider, tmp_path, inputs={"identity": "adopt-project"})
    assert unknown.value.code == "LEDGERMIGRATE_UNKNOWN_PLAN_INPUT"

    with pytest.raises(PlanError) as invalid:
        build_plan(provider, tmp_path, inputs={"identity_policy": "choose-first"})
    assert invalid.value.code == "ARCHLEDGER_INVALID_PLAN_INPUT"


def test_revalidation_replays_stored_reviewed_inputs(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    plan = build_plan(
        provider,
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )

    result = provider.revalidate_step_plan(
        project_root=tmp_path,
        detection=provider.detect(tmp_path),
        route=plan.steps,
        provider_data=plan.provider_data,
    )

    assert result.provider_data == plan.provider_data
    assert result.blockers == ()


def test_malformed_stored_plan_inputs_are_rejected(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    detection = provider.detect(tmp_path)

    with pytest.raises(PlanError) as captured:
        revalidate_project_layout_plan(
            tmp_path,
            detection,
            {
                "schema": "ledgermigrate.archledger.project-layout.v1",
                "plan_inputs": {"identity_policy": ["adopt-project"]},
            },
        )
    assert captured.value.code == "LEDGERMIGRATE_INVALID_PROVIDER_PLAN"


def test_destination_conflict_blocks_by_default(tmp_path: Path) -> None:
    _project(tmp_path)
    _write_destination_section(tmp_path, PLACEHOLDER_SECTION)

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert any(
        blocker["code"] == "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT"
        for blocker in plan.blockers
    )
    assert _content_actions(plan.provider_data["actions"]) == []


def test_replace_placeholders_creates_explicit_replacement_action(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    _write_destination_section(tmp_path, PLACEHOLDER_SECTION)

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )

    assert plan.blockers == ()
    assert [
        action["kind"] for action in _content_actions(plan.provider_data["actions"])
    ] == ["replace-placeholder"]


def test_replace_placeholders_blocks_authored_destination(tmp_path: Path) -> None:
    _project(tmp_path)
    _write_destination_section(
        tmp_path,
        PLACEHOLDER_SECTION + "Authored canonical content.\n",
    )

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )

    assert any(
        blocker["code"] == "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT"
        for blocker in plan.blockers
    )


def test_replace_placeholders_blocks_unexpected_metadata(tmp_path: Path) -> None:
    _project(tmp_path)
    content = PLACEHOLDER_SECTION.replace(
        "section: introduction_and_goals",
        "section: introduction_and_goals\nowner: user",
    )
    _write_destination_section(tmp_path, content)

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )

    assert any(
        blocker["code"] == "ARCHLEDGER_DESTINATION_CONTENT_CONFLICT"
        for blocker in plan.blockers
    )


def test_identical_destination_is_skipped(tmp_path: Path) -> None:
    _project(tmp_path)
    source = (
        tmp_path
        / ".ledger"
        / "arch"
        / "archledger"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    )
    _write_destination_section(tmp_path, source.read_text(encoding="utf-8"))

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={"identity_policy": "adopt-project"},
    )

    assert plan.blockers == ()
    assert [
        action["kind"] for action in _content_actions(plan.provider_data["actions"])
    ] == ["skip-identical"]


def test_section_actions_are_sorted_by_destination(tmp_path: Path) -> None:
    _project(tmp_path)
    sections = (
        tmp_path / ".ledger" / "arch" / "archledger" / "profiles" / "arc42" / "sections"
    )
    (sections / "content-0002.md").write_text(
        "---\nschema_version: 4\nversion: 1\nstatus: accepted\n"
        "section: architecture_constraints\n---\n\nSecond section.\n",
        encoding="utf-8",
    )

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={"identity_policy": "adopt-project"},
    )
    actions = _content_actions(plan.provider_data["actions"])

    assert [action["destination"] for action in actions] == sorted(
        action["destination"] for action in actions
    )
    assert [action["kind"] for action in actions] == ["copy", "copy"]


def test_owned_paths_cover_manifest_legacy_and_missing_destination(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    paths = set(provider.owned_source_paths(provider.detect(tmp_path)))

    assert paths == {
        tmp_path / ".ledger" / "ledger.toml",
        tmp_path / ".ledger" / "arch" / "archledger.toml",
        tmp_path / ".ledger" / "arch" / "archledger",
        tmp_path / ".ledger" / "archledger" / "config.toml",
        tmp_path / ".ledger" / "archledger" / ".ledger-project.toml",
        tmp_path / ".ledger" / "archledger" / "data",
    }


def test_legacy_source_change_changes_plan_fingerprint(tmp_path: Path) -> None:
    _project(tmp_path)
    inputs = {"identity_policy": "adopt-project"}
    original = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)
    source = (
        tmp_path
        / ".ledger"
        / "arch"
        / "archledger"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    )
    source.write_text(
        source.read_text(encoding="utf-8") + "Changed.\n", encoding="utf-8"
    )

    changed = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)

    assert changed.source_fingerprint != original.source_fingerprint
    assert changed.plan_id != original.plan_id


def test_missing_destination_creation_changes_plan_fingerprint(tmp_path: Path) -> None:
    _project(tmp_path)
    inputs = {"identity_policy": "adopt-project"}
    original = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)
    destination_data = tmp_path / ".ledger" / "archledger" / "data"
    destination_data.mkdir(parents=True)
    (destination_data / "new-state.txt").write_text("new", encoding="utf-8")

    changed = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)

    assert changed.source_fingerprint != original.source_fingerprint
    assert changed.plan_id != original.plan_id


def test_manifest_uuid_change_changes_plan_fingerprint(tmp_path: Path) -> None:
    _project(tmp_path)
    inputs = {"identity_policy": "adopt-project"}
    original = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)
    manifest = tmp_path / ".ledger" / "ledger.toml"
    manifest.write_text(
        manifest.read_text(encoding="utf-8").replace(
            MANIFEST_UUID, "c9a646e6-f243-4acf-b2a2-32c8ec5a0841"
        ),
        encoding="utf-8",
    )

    changed = build_plan(ArchledgerProvider(), tmp_path, inputs=inputs)

    assert changed.source_fingerprint != original.source_fingerprint
    assert changed.plan_id != original.plan_id


def test_engine_backup_captures_manifest_and_legacy_source(tmp_path: Path) -> None:
    _project(tmp_path)
    provider = ArchledgerProvider()
    detection = provider.detect(tmp_path)
    plan = build_plan(provider, tmp_path, inputs={"identity_policy": "adopt-project"})

    backup = create_backup(
        tmp_path, plan.plan_id, provider.owned_source_paths(detection)
    )

    assert (backup / ".ledger" / "ledger.toml").is_file()
    assert (backup / ".ledger" / "arch" / "archledger.toml").is_file()
    assert (
        backup
        / ".ledger"
        / "arch"
        / "archledger"
        / "profiles"
        / "arc42"
        / "sections"
        / "content-0001.md"
    ).is_file()
    assert not (backup / ".ledger" / "archledger").exists()


def _write_journal(root: Path, name: str, content: str) -> Path:
    journal = root / ".ledger" / "migrations" / name
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(content, encoding="utf-8")
    return journal


def _schema2_journal(
    tools: tuple[str, str, str] = ("releaseledger",) * 3,
    *,
    project_uuid: str = MANIFEST_UUID,
    phase: str = "failed",
    items_completed: int = 0,
) -> str:
    document = tomlkit.document()
    document["schema_version"] = 2
    document["migration_id"] = "06019391-2e86-4378-80f6-a80828e0cf12"
    document["project_uuid"] = project_uuid
    document["phase"] = phase
    document["mode"] = "copy"
    document["verify"] = "sha256"
    document["project_root"] = "/data/data/com.termux/files/home/src/ledgercore"
    document["items_completed"] = items_completed
    document["source_removed"] = False
    items = tomlkit.table()
    document["items"] = items
    for index, (tool, mount, component, strategy) in enumerate(
        (
            (tools[0], "config", "config", "copy"),
            (tools[1], "data", "mount", "copy"),
            (tools[2], "indexes", "mount", "rebuild"),
        )
    ):
        source_mount = "data" if mount == "indexes" and strategy == "rebuild" else mount
        row = tomlkit.table()
        row["component"] = component
        row["tool"] = tool
        row["mount"] = mount
        source_path = "data" if mount == "indexes" else f"legacy-{mount}"
        row["source"] = f".ledger/{tool}/{source_path}"
        row["destination"] = (
            f"/home/example/.cache/ledgerwerk/{tool}/{project_uuid}/project/indexes"
            if mount == "indexes"
            else f".ledger/{tool}/{mount}"
        )
        row["strategy"] = strategy
        for key, binding_mount, storage in (
            ("source_binding", source_mount, "project"),
            (
                "destination_binding",
                mount,
                "cache" if mount == "indexes" else "project",
            ),
        ):
            row[key] = {
                "schema_version": 1,
                "layout_version": 3,
                "project_uuid": project_uuid,
                "tool": tool,
                "mount": binding_mount,
                "storage": storage,
            }
        items[str(index)] = row
    return tomlkit.dumps(document)


def test_disjoint_releaseledger_journals_are_warnings_and_unchanged(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    journals = [
        _write_journal(
            tmp_path,
            f"journal-{index:02}.toml",
            _schema2_journal(items_completed=index % 3),
        )
        for index in range(20)
    ]
    original_bytes = [path.read_bytes() for path in journals]

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    findings = plan.provider_data["journal_findings"]
    assert len(findings) == 20
    assert {item["classification"] for item in findings} == {"foreign-tool-history"}
    assert all(item["tools"] == ["releaseledger"] for item in findings)
    assert all(len(item["sha256"]) == 64 for item in findings)
    assert plan.provider_data["journal_set_sha256"].startswith("sha256:")
    assert not any(
        blocker["code"]
        in {
            "ARCHLEDGER_MIGRATION_HISTORY_OVERLAP",
            "ARCHLEDGER_AMBIGUOUS_MIGRATION_HISTORY",
            "ARCHLEDGER_SAME_TOOL_RECOVERY_REQUIRED",
        }
        for blocker in plan.blockers
    )
    assert "20 failed or incomplete Ledgercore migration journals" in plan.warnings[0]
    assert [path.read_bytes() for path in journals] == original_bytes


def _mutated_schema2_journal(change: str) -> str:
    document = tomlkit.parse(_schema2_journal())
    if change == "missing-tool":
        del document["items"]["0"]["tool"]
    elif change == "unknown-schema":
        document["schema_version"] = 3
    elif change == "uuid-mismatch":
        document["project_uuid"] = "c9a646e6-f243-4acf-b2a2-32c8ec5a0841"
    elif change == "binding-tool-mismatch":
        document["items"]["0"]["source_binding"]["tool"] = "taskledger"
    elif change == "binding-uuid-mismatch":
        document["items"]["0"]["destination_binding"]["project_uuid"] = (
            "c9a646e6-f243-4acf-b2a2-32c8ec5a0841"
        )
    elif change == "mount-mismatch":
        document["items"]["1"]["destination_binding"]["mount"] = "indexes"
    elif change == "mixed-tools":
        document = tomlkit.parse(
            _schema2_journal(("releaseledger", "taskledger", "releaseledger"))
        )
    elif change == "legacy-overlap":
        document["items"]["0"]["source"] = ".ledger/arch/archledger.toml"
    elif change == "manifest-overlap":
        document["items"]["0"]["destination"] = ".ledger/ledger.toml"
    elif change == "cache-overlap":
        document["items"]["2"]["destination"] = (
            f"/home/example/.cache/ledgerwerk/archledger/"
            f"{MANIFEST_UUID}/project/indexes"
        )
    elif change == "unknown-destination":
        document["items"]["2"]["destination"] = "/var/tmp/unrelated/indexes"
    return tomlkit.dumps(document)


@pytest.mark.parametrize(
    ("change", "classification", "blocker_code"),
    [
        ("missing-tool", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("unknown-schema", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("uuid-mismatch", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("binding-tool-mismatch", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("binding-uuid-mismatch", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("mount-mismatch", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("mixed-tools", "ambiguous-history", AMBIGUOUS_HISTORY),
        ("legacy-overlap", "overlapping-archledger-history", OVERLAPPING_HISTORY),
        ("manifest-overlap", "overlapping-archledger-history", OVERLAPPING_HISTORY),
        ("cache-overlap", "overlapping-archledger-history", OVERLAPPING_HISTORY),
        ("unknown-destination", "ambiguous-history", AMBIGUOUS_HISTORY),
    ],
)
def test_schema2_journal_evidence_is_validated(
    tmp_path: Path, change: str, classification: str, blocker_code: str
) -> None:
    _project(tmp_path)
    _write_journal(tmp_path, "journal.toml", _mutated_schema2_journal(change))

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert plan.provider_data["journal_findings"][0]["classification"] == classification
    assert blocker_code in {blocker["code"] for blocker in plan.blockers}


def test_archledger_owned_journal_path_overlap_blocks_plan(tmp_path: Path) -> None:
    _project(tmp_path)
    content = _schema2_journal(("archledger",) * 3).replace(
        ".ledger/releaseledger", ".ledger/archledger"
    )
    _write_journal(tmp_path, "archledger.toml", content)

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert plan.provider_data["journal_findings"][0]["classification"] == (
        "overlapping-archledger-history"
    )
    assert "ARCHLEDGER_MIGRATION_HISTORY_OVERLAP" in {
        blocker["code"] for blocker in plan.blockers
    }


def test_malformed_and_symlink_journals_block_plan(tmp_path: Path) -> None:
    _project(tmp_path)
    _write_journal(tmp_path, "malformed.toml", "phase = [\n")
    symlink = tmp_path / ".ledger" / "migrations" / "symlink.toml"
    symlink.symlink_to("malformed.toml")

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert len(plan.blockers) >= 2
    assert all(
        item["classification"] == "ambiguous-history"
        for item in plan.provider_data["journal_findings"]
    )


@pytest.mark.parametrize(
    "change",
    ["change", "add", "delete", "rename", "items_completed"],
)
def test_journal_set_changes_reject_a_stale_plan(tmp_path: Path, change: str) -> None:
    _project(tmp_path)
    journal = _write_journal(tmp_path, "journal.toml", _schema2_journal())
    provider = ArchledgerProvider()
    plan = build_plan(provider, tmp_path, inputs={"identity_policy": "adopt-project"})
    journal_root = journal.parent
    if change == "change":
        journal.write_bytes(journal.read_bytes() + b"\n# changed after planning\n")
    elif change == "add":
        _write_journal(tmp_path, "new.toml", _schema2_journal())
    elif change == "delete":
        journal.unlink()
    elif change == "rename":
        journal.rename(journal_root / "renamed.toml")
    else:
        changed = tomlkit.parse(journal.read_text(encoding="utf-8"))
        changed["items_completed"] = 1
        journal.write_text(tomlkit.dumps(changed), encoding="utf-8")

    with pytest.raises(ApplyError) as captured:
        apply_plan(provider, plan)

    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"


def test_apply_preserves_foreign_journal_bytes_and_records_receipt_evidence(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    journals = [
        _write_journal(
            tmp_path,
            f"journal-{index:02}.toml",
            _schema2_journal(items_completed=index % 3),
        )
        for index in range(20)
    ]
    original_bytes = [path.read_bytes() for path in journals]
    provider = ArchledgerProvider()
    plan = build_plan(provider, tmp_path, inputs={"identity_policy": "adopt-project"})

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert [path.read_bytes() for path in journals] == original_bytes
    assert result.provider_receipt_path is not None
    receipt = json.loads(Path(result.provider_receipt_path).read_text(encoding="utf-8"))
    assert receipt["journal_set_sha256"] == plan.provider_data["journal_set_sha256"]
    assert receipt["journal_findings"] == plan.provider_data["journal_findings"]


def test_source_tree_root_symlink_blocks_without_following_it(tmp_path: Path) -> None:
    _project(tmp_path)
    source_root = tmp_path / ".ledger" / "arch" / "archledger"
    target_root = source_root.with_name("archledger-target")
    source_root.rename(target_root)
    source_root.symlink_to(target_root, target_is_directory=True)
    original_content = (
        target_root / "profiles/arc42/sections/content-0001.md"
    ).read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    blocker = next(
        item
        for item in plan.blockers
        if item["code"] == "ARCHLEDGER_UNSAFE_SOURCE_ENTRY"
    )
    assert blocker["path"] == ".ledger/arch/archledger"
    assert blocker["entry_type"] == "symlink"
    assert source_root.is_symlink()
    assert (target_root / "profiles/arc42/sections/content-0001.md").read_bytes() == (
        original_content
    )


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFO creation is unavailable")
def test_source_tree_fifo_blocks_and_remains_unchanged(tmp_path: Path) -> None:
    _project(tmp_path)
    fifo = tmp_path / ".ledger/arch/archledger/profiles/arc42/sections/pipe"
    os.mkfifo(fifo)

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert any(
        item["code"] == "ARCHLEDGER_UNSAFE_SOURCE_ENTRY"
        and item["path"] == ".ledger/arch/archledger/profiles/arc42/sections/pipe"
        and item["entry_type"] == "special-file"
        for item in plan.blockers
    )
    assert fifo.exists()
    assert fifo.is_fifo()


def test_records_archives_and_tombstones_are_planned_byte_preserving_copies(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    source_root = tmp_path / ".ledger/arch/archledger"
    files = {
        "records/record-0007.md": b"---\nschema_version: 4\n---\nrecord\n",
        "archive/record-0003.md": b"archived bytes\n",
        "tombstones/tombstone-0009.yaml": b"id: old-record\n",
    }
    for relative, content in files.items():
        path = source_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    actions = {
        action["destination"]: action for action in plan.provider_data["actions"]
    }
    for relative, content in files.items():
        destination = f".ledger/archledger/data/{relative}"
        assert actions[destination]["kind"] == "copy"
        assert (source_root / relative).read_bytes() == content
    assert plan.provider_data["inventory"] == {
        "sections": 1,
        "records": 1,
        "archived_records": 1,
        "tombstones": 1,
        "highest_number": 9,
        "stored_next_number": None,
    }


def test_manifest_merge_is_explicit_and_does_not_mutate_shared_manifest(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    manifest_path = tmp_path / ".ledger/ledger.toml"
    manifest_path.write_text(
        manifest_path.read_text(encoding="utf-8")
        + '\n[ledgers.taskledger.mounts.data]\nstorage = "project"\n',
        encoding="utf-8",
    )
    original_manifest = manifest_path.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    action = _plan_action(plan, "merge-manifest")
    assert action["destination"] == ".ledger/ledger.toml"
    assert action["project_uuid"] == MANIFEST_UUID
    assert action["source_sha256"] != action["expected_output_sha256"]
    assert manifest_path.read_bytes() == original_manifest
    assert plan.blockers == ()


def test_manifest_merge_removes_legacy_indexes_cache_mount(tmp_path: Path) -> None:
    _project(tmp_path)
    manifest_path = tmp_path / ".ledger/ledger.toml"
    manifest_path.write_text(
        manifest_path.read_text(encoding="utf-8")
        + '\n[ledgers.archledger.mounts.data]\nstorage = "project"\n'
        + '\n[ledgers.archledger.mounts.indexes]\nstorage = "cache"\n',
        encoding="utf-8",
    )
    original_manifest = manifest_path.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    action = _plan_action(plan, "merge-manifest")
    migrated_manifest = tomlkit.parse(action["output"])
    mounts = migrated_manifest["ledgers"]["archledger"]["mounts"]
    assert set(mounts) == {"data"}
    assert mounts["data"]["storage"] == "project"
    assert manifest_path.read_bytes() == original_manifest
    assert plan.blockers == ()


def test_conflicting_archledger_manifest_mount_blocks_plan(tmp_path: Path) -> None:
    _project(tmp_path)
    manifest_path = tmp_path / ".ledger/ledger.toml"
    manifest_path.write_text(
        "schema_version = 3\n\n[project]\n"
        f'uuid = "{MANIFEST_UUID}"\nname = "example"\n\n'
        "[ledgers.archledger.mounts.data]\n"
        'storage = "external"\nroot = "archledger-data"\n',
        encoding="utf-8",
    )

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert any(
        blocker["code"] == "ARCHLEDGER_MANIFEST_REGISTRATION_CONFLICT"
        for blocker in plan.blockers
    )
    assert not any(
        action["kind"] == "merge-manifest" for action in plan.provider_data["actions"]
    )


def test_binding_and_storage_metadata_actions_use_manifest_identity(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    storage = tmp_path / ".ledger/arch/archledger/storage.yaml"
    storage.write_text(
        "storage_version: 3\n"
        "created_with_archledger: 0.3.1.dev6\n"
        f"project_uuid: {LEGACY_UUID}\n"
        "version: 2\n"
        "next_number: 13\n",
        encoding="utf-8",
    )
    original_storage = storage.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    binding_actions = [
        action
        for action in plan.provider_data["actions"]
        if action["kind"] == "write-binding"
    ]
    assert {action["destination"]: action["mount"] for action in binding_actions} == {
        ".ledger/archledger/.ledger-project.toml": "config",
        ".ledger/archledger/data/.ledger-project.toml": "data",
    }
    for index, binding in enumerate(binding_actions):
        assert binding["project_uuid"] == MANIFEST_UUID
        binding_check = tmp_path / f"binding-check-{index}"
        binding_check.mkdir()
        write_storage_binding(
            binding_check,
            StorageBinding(
                schema_version=1,
                layout_version=3,
                project_uuid=MANIFEST_UUID,
                project_name=None,
                tool="archledger",
                mount=binding["mount"],
                storage="project",
            ),
        )
        marker = binding_check / ".ledger-project.toml"
        assert (
            hashlib.sha256(marker.read_bytes()).hexdigest()
            == binding["expected_output_sha256"]
        )
    metadata = _plan_action(plan, "write-storage-metadata")
    assert metadata["metadata_source"] == "preserved"
    assert metadata["source_storage_version"] == 3
    assert metadata["project_uuid"] == MANIFEST_UUID
    assert metadata["created_with_archledger"] == "0.3.1.dev6"
    assert metadata["version"] == 2
    assert metadata["next_number"] == 13
    assert plan.provider_data["source"]["storage_version"] == 3
    assert plan.provider_data["inventory"]["stored_next_number"] == 13
    assert storage.read_bytes() == original_storage
    assert not (tmp_path / ".ledger/archledger/data/storage.yaml").exists()


def test_missing_storage_metadata_is_synthesized_deterministically(
    tmp_path: Path,
) -> None:
    _project(tmp_path)

    first = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    second = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    action = _plan_action(first, "write-storage-metadata")
    assert action["metadata_source"] == "synthesized"
    assert action["source_storage_version"] is None
    assert action["created_with_archledger"] == "ledgermigrate"
    assert action["version"] == 1
    assert action["next_number"] == 2
    assert (
        action["expected_output_sha256"]
        == _plan_action(second, "write-storage-metadata")["expected_output_sha256"]
    )


def test_existing_binding_and_metadata_are_preserved_when_valid(tmp_path: Path) -> None:
    _project(tmp_path)
    data_root = tmp_path / ".ledger/archledger/data"
    data_root.mkdir(parents=True)
    binding = StorageBinding(
        schema_version=1,
        layout_version=3,
        project_uuid=MANIFEST_UUID,
        project_name=None,
        tool="archledger",
        mount="data",
        storage="project",
    )
    write_storage_binding(data_root, binding)
    storage = data_root / "storage.yaml"
    storage.write_text(
        "storage_version: 3\n"
        "created_with_archledger: 0.3.1.dev6\n"
        f"project_uuid: {MANIFEST_UUID}\n"
        "version: 5\n"
        "next_number: 30\n",
        encoding="utf-8",
        newline="\n",
    )
    original_storage = storage.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    assert _plan_action(plan, "verify-binding")["project_uuid"] == MANIFEST_UUID
    assert _plan_action(plan, "verify-storage-metadata")["next_number"] == 30
    assert _plan_action(plan, "verify-storage-metadata")["version"] == 5
    assert storage.read_bytes() == original_storage


def test_legacy_source_state_is_retained_and_valid_document_state_is_copied(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    legacy_root = tmp_path / ".ledger/arch/archledger"
    legacy_source_state = legacy_root / "source-state.json"
    legacy_source_state.write_text(
        json.dumps(
            {
                "schema": "archledger.source-state.v3",
                "project_uuid": LEGACY_UUID,
                "project_name": "example",
                "version": 2,
                "reason": "current-scan",
                "scanner": {},
                "files": {},
                "directories": {},
            }
        ),
        encoding="utf-8",
    )
    legacy_document_state = legacy_root / "document-state.json"
    legacy_document_state.write_text(
        json.dumps(
            {
                "schema": "archledger.document-state.v1",
                "documents": {"arc42:markdown": {"version": 4}},
            }
        ),
        encoding="utf-8",
    )
    original_source_state = legacy_source_state.read_bytes()
    original_document_state = legacy_document_state.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    source_state = plan.provider_data["source_state"]
    assert source_state["legacy_schema"] == "archledger.source-state.v3"
    assert source_state["canonical_state"] == "missing"
    assert not any(
        action["destination"] == ".ledger/archledger/data/source-state.json"
        and action["kind"] != "preserve-canonical"
        for action in plan.provider_data["actions"]
    )
    document_action = next(
        action
        for action in plan.provider_data["actions"]
        if action["destination"] == ".ledger/archledger/data/document-state.json"
    )
    assert document_action["kind"] == "copy"
    assert (
        document_action["source_sha256"]
        == hashlib.sha256(original_document_state).hexdigest()
    )
    assert legacy_source_state.read_bytes() == original_source_state
    assert legacy_document_state.read_bytes() == original_document_state


def test_valid_canonical_document_state_is_preserved_over_legacy_state(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    legacy_document_state = tmp_path / ".ledger/arch/archledger/document-state.json"
    legacy_document_state.write_text(
        '{"schema":"archledger.document-state.v1","documents":{"legacy":{}}}',
        encoding="utf-8",
    )
    canonical_document_state = tmp_path / ".ledger/archledger/data/document-state.json"
    canonical_document_state.parent.mkdir(parents=True)
    canonical_document_state.write_text(
        '{"schema":"archledger.document-state.v1","documents":{"current":{}}}',
        encoding="utf-8",
    )
    original_canonical = canonical_document_state.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    document_action = next(
        action
        for action in plan.provider_data["actions"]
        if action["destination"] == ".ledger/archledger/data/document-state.json"
    )
    assert document_action["kind"] == "preserve-canonical"
    assert (
        document_action["expected_output_sha256"]
        == hashlib.sha256(original_canonical).hexdigest()
    )
    assert canonical_document_state.read_bytes() == original_canonical


def test_inconsistent_canonical_source_state_is_removed_from_stage_plan(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    canonical_source_state = tmp_path / ".ledger/archledger/data/source-state.json"
    canonical_source_state.parent.mkdir(parents=True)
    canonical_source_state.write_text(
        json.dumps(
            {
                "schema": "archledger.source-state.v3",
                "project_uuid": LEGACY_UUID,
                "project_name": "example",
                "version": 1,
                "reason": "current-scan",
                "scanner": {},
                "files": {},
                "directories": {},
            }
        ),
        encoding="utf-8",
    )

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )

    source_action = next(
        action
        for action in plan.provider_data["actions"]
        if action["destination"] == ".ledger/archledger/data/source-state.json"
    )
    assert source_action["kind"] == "remove-stale-source-state"
    assert plan.provider_data["source_state"]["canonical_state"] == "invalid"
    assert any(
        "inconsistent canonical source-state" in warning for warning in plan.warnings
    )


def test_stage_builds_complete_target_without_mutating_sources(tmp_path: Path) -> None:
    _project(tmp_path)
    legacy_root = tmp_path / ".ledger/arch/archledger"
    document_state = legacy_root / "document-state.json"
    document_state.write_text(
        '{"schema":"archledger.document-state.v1","documents":{"arc42":{}}}',
        encoding="utf-8",
    )
    legacy_config = tmp_path / ".ledger/arch/archledger.toml"
    legacy_section = legacy_root / "profiles/arc42/sections/content-0001.md"
    original_manifest = (tmp_path / ".ledger/ledger.toml").read_bytes()
    original_config = legacy_config.read_bytes()
    original_section = legacy_section.read_bytes()
    original_document_state = document_state.read_bytes()

    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)

    staged_config = tomlkit.parse((stage / "config.toml").read_text(encoding="utf-8"))
    assert staged_config["config_version"] == 12
    assert staged_config["tracking"]["exclude"] == [".ledger/**"]
    assert (stage / "data/profiles/arc42/sections/content-0001.md").read_bytes() == (
        original_section
    )
    assert (stage / "data/document-state.json").read_bytes() == original_document_state
    binding = read_storage_binding(stage / "data")
    assert binding.project_uuid == MANIFEST_UUID
    assert binding.layout_version == 3
    metadata = yaml.safe_load((stage / "data/storage.yaml").read_text(encoding="utf-8"))
    assert metadata["project_uuid"] == MANIFEST_UUID
    assert metadata["storage_version"] == 3
    assert metadata["next_number"] == 2
    assert not (stage / "data/source-state.json").exists()
    assert (tmp_path / ".ledger/ledger.toml").read_bytes() == original_manifest
    assert legacy_config.read_bytes() == original_config
    assert legacy_section.read_bytes() == original_section
    assert document_state.read_bytes() == original_document_state


def test_stage_copies_canonical_state_then_overlays_approved_sections(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    canonical_data = tmp_path / ".ledger/archledger/data"
    canonical_placeholder = _write_destination_section(tmp_path, PLACEHOLDER_SECTION)
    binding = StorageBinding(
        schema_version=1,
        layout_version=3,
        project_uuid=MANIFEST_UUID,
        project_name=None,
        tool="archledger",
        mount="data",
        storage="project",
    )
    original_placeholder = canonical_placeholder.read_bytes()
    write_storage_binding(canonical_data, binding)
    metadata_path = canonical_data / "storage.yaml"
    metadata_path.write_text(
        "storage_version: 3\n"
        "created_with_archledger: 0.3.1.dev6\n"
        f"project_uuid: {MANIFEST_UUID}\n"
        "version: 4\n"
        "next_number: 13\n",
        encoding="utf-8",
        newline="\n",
    )
    canonical_metadata = metadata_path.read_bytes()
    legacy_section = (
        tmp_path / ".ledger/arch/archledger/profiles/arc42/sections/content-0001.md"
    )
    original_section = legacy_section.read_bytes()

    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )
    stage = build_project_layout_stage(tmp_path, plan)

    assert (
        stage / "data/profiles/arc42/sections/content-0001.md"
    ).read_bytes() == original_section
    assert canonical_placeholder.read_bytes() == original_placeholder
    assert (stage / "data/storage.yaml").read_bytes() == canonical_metadata
    assert metadata_path.read_bytes() == canonical_metadata


def test_stage_validation_rejects_modified_config(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    (stage / "config.toml").write_text(
        'config_version = 11\n[source]\nformat = "markdown"\nschema_version = 4\n',
        encoding="utf-8",
    )

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "ARCHLEDGER_STAGE_INVALID"


def test_stage_builder_preserves_existing_failure_evidence(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    evidence = stage.parent / "failure.txt"
    evidence.write_text("retain for recovery review\n", encoding="utf-8")

    with pytest.raises(PlanError) as captured:
        build_project_layout_stage(tmp_path, plan)

    assert captured.value.code == "ARCHLEDGER_STAGE_EXISTS"
    assert evidence.read_text(encoding="utf-8") == "retain for recovery review\n"


def test_stage_validation_rejects_malformed_config(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    (stage / "config.toml").write_text("config_version = [\n", encoding="utf-8")

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "ARCHLEDGER_STAGE_INVALID"


def test_stage_validation_rejects_malformed_data_binding(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    (stage / "data/.ledger-project.toml").write_text(
        "not a binding\n", encoding="utf-8"
    )

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "ARCHLEDGER_STAGE_INVALID"


def test_stage_validation_rejects_missing_planned_section(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    (stage / "data/profiles/arc42/sections/content-0001.md").unlink()

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "ARCHLEDGER_STAGE_INVALID"


def test_stage_validation_rejects_mismatched_output_hash(tmp_path: Path) -> None:
    _project(tmp_path)
    plan = build_plan(
        ArchledgerProvider(), tmp_path, inputs={"identity_policy": "adopt-project"}
    )
    stage = build_project_layout_stage(tmp_path, plan)
    section = stage / "data/profiles/arc42/sections/content-0001.md"
    section.write_bytes(section.read_bytes() + b"\nchanged\n")

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"


def test_stage_validation_rejects_placeholder_left_after_overlay(
    tmp_path: Path,
) -> None:
    _project(tmp_path)
    _write_destination_section(tmp_path, PLACEHOLDER_SECTION)
    plan = build_plan(
        ArchledgerProvider(),
        tmp_path,
        inputs={
            "identity_policy": "adopt-project",
            "destination_policy": "replace-placeholders",
        },
    )
    stage = build_project_layout_stage(tmp_path, plan)
    (stage / "data/profiles/arc42/sections/content-0001.md").write_bytes(
        PLACEHOLDER_SECTION.encode("utf-8")
    )

    with pytest.raises(PlanError) as captured:
        validate_project_layout_stage(tmp_path, stage, plan)

    assert captured.value.code == "LEDGERMIGRATE_STALE_PLAN"
