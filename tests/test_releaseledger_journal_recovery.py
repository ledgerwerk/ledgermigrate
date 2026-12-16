from __future__ import annotations

from pathlib import Path

import pytest
import tomlkit
from ledgercore.storage_binding import (
    StorageBinding,
    storage_binding_to_mapping,
    write_storage_binding,
)

from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.tools.releaseledger.journal import (
    apply_journal_recovery_plan,
    build_journal_recovery_plan,
    inspect_journals,
    verify_journal_recovery,
)

PROJECT_UUID = "081c7c05-2d10-42b7-9b37-3d814c2f400a"
HISTORICAL_ROOT = Path(Path.cwd().anchor) / "old" / "termux" / "ledgercore"


def _binding(mount: str = "data", tool: str = "releaseledger") -> StorageBinding:
    return StorageBinding(
        schema_version=1,
        layout_version=3,
        project_uuid=PROJECT_UUID,
        project_name=None,
        tool=tool,
        mount=mount,
        storage="project",
    )


def _manifest(root: Path) -> None:
    ledger = root / ".ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    (ledger / "ledger.toml").write_text(
        f'schema_version = 3\n\n[project]\nuuid = "{PROJECT_UUID}"\n\n[ledgers]\n',
        encoding="utf-8",
    )


def _write_journal(
    root: Path, *, completed: int = 0, tools: tuple[str, ...] = ("releaseledger",)
) -> Path:
    document = tomlkit.document()
    document.add("schema_version", 2)
    document.add("migration_id", "migration-1")
    document.add("phase", "failed")
    document.add("project_uuid", PROJECT_UUID)
    document.add("error", "historical failure")
    document.add("mode", "copy")
    document.add("verify", "sha256")
    document.add("project_root", str(HISTORICAL_ROOT))
    document.add("items_completed", completed)
    document.add("source_removed", False)
    items = tomlkit.table()
    for index in range(3):
        tool = tools[index % len(tools)]
        binding = _binding(tool=tool)
        item = tomlkit.table()
        item.add("component", "mount")
        item.add("tool", tool)
        item.add("mount", "data")
        item.add("strategy", "copy")
        item.add("source", str(HISTORICAL_ROOT / ".ledger" / tool / f"source-{index}"))
        item.add(
            "destination", str(HISTORICAL_ROOT / ".ledger" / tool / f"target-{index}")
        )
        item.add("source_binding", storage_binding_to_mapping(binding))
        item.add("destination_binding", storage_binding_to_mapping(binding))
        items.add(str(index), item)
    document.add("items", items)
    journal_root = root / ".ledger" / "migrations"
    journal_root.mkdir(parents=True, exist_ok=True)
    path = journal_root / "migration.toml"
    path.write_text(tomlkit.dumps(document), encoding="utf-8")
    return path


def _root_map(path: Path, current_root: Path) -> None:
    path.write_text(
        "schema: ledgermigrate.root-map.v1\n"
        "mappings:\n"
        f"  - historical_root: {HISTORICAL_ROOT}\n"
        f"    current_root: {current_root}\n"
        f"    project_uuid: {PROJECT_UUID}\n"
        '    reason: "operator reviewed relocation"\n',
        encoding="utf-8",
    )


def _materialize_evidence(root: Path) -> None:
    for index in range(3):
        for name in (f"source-{index}", f"target-{index}"):
            path = root / ".ledger" / "releaseledger" / name
            path.mkdir(parents=True)
            (path / "record.json").write_text('{"record":1}\n', encoding="utf-8")
            write_storage_binding(path, _binding())


def test_inspection_classifies_schema2_failed_zero_one_two_items(
    tmp_path: Path,
) -> None:
    for completed, expected_state in (
        (0, "failed-not-started"),
        (1, "failed-partial"),
        (2, "failed-partial"),
    ):
        project = tmp_path / str(completed)
        _manifest(project)
        _write_journal(project, completed=completed)
        report = inspect_journals(project)
        finding = report["journals"][0]
        assert finding["schema_version"] == 2
        assert finding["state"] == expected_state
        assert finding["classification"] == "releaseledger-only"
        assert finding["items_completed"] == completed
        assert finding["sha256"]
        assert len(finding["items"]) == 3


def test_root_mapping_is_required_and_content_bound(tmp_path: Path) -> None:
    root = tmp_path / "project"
    _manifest(root)
    _write_journal(root)
    _materialize_evidence(root)
    without_map = build_journal_recovery_plan(root, {})
    assert without_map["journals"][0]["action"] == "manual-intervention"
    assert without_map["journals"][0]["root_map_required"] is True

    map_path = tmp_path / "root-map.yaml"
    _root_map(map_path, root)
    first = build_journal_recovery_plan(root, {"root_map": str(map_path)})
    assert first["journals"][0]["action"] == "already-satisfied"
    assert first["journals"][0]["root_map_required"] is False

    map_path.write_text(map_path.read_text() + "# reviewed again\n", encoding="utf-8")
    second = build_journal_recovery_plan(root, {"root_map": str(map_path)})
    assert first["plan_id"] != second["plan_id"]


def test_wrong_root_map_blocks(tmp_path: Path) -> None:
    root = tmp_path / "project"
    _manifest(root)
    _write_journal(root)
    map_path = tmp_path / "root-map.yaml"
    _root_map(map_path, tmp_path / "wrong-project")

    with pytest.raises(PlanError, match="does not identify this project"):
        build_journal_recovery_plan(root, {"root_map": str(map_path)})


def test_apply_records_already_satisfied_without_rewriting_journal(
    tmp_path: Path,
) -> None:
    root = tmp_path / "project"
    _manifest(root)
    journal_path = _write_journal(root)
    _materialize_evidence(root)
    original = journal_path.read_bytes()
    map_path = tmp_path / "root-map.yaml"
    _root_map(map_path, root)
    plan = build_journal_recovery_plan(root, {"root_map": str(map_path)})

    result = apply_journal_recovery_plan(plan)
    assert result["status"] == "applied"
    assert journal_path.read_bytes() == original
    assert verify_journal_recovery(root)["recovery_resolved"] is True
    assert apply_journal_recovery_plan(plan)["status"] == "already_applied"


def test_journal_mutation_rejects_recovery_plan(tmp_path: Path) -> None:
    root = tmp_path / "project"
    _manifest(root)
    journal_path = _write_journal(root)
    _materialize_evidence(root)
    map_path = tmp_path / "root-map.yaml"
    _root_map(map_path, root)
    plan = build_journal_recovery_plan(root, {"root_map": str(map_path)})
    journal_path.write_text(journal_path.read_text() + "# changed\n", encoding="utf-8")

    with pytest.raises(ApplyError, match="evidence changed"):
        apply_journal_recovery_plan(plan)


def test_mapped_source_or_destination_drift_rejects_journal_plan(
    tmp_path: Path,
) -> None:
    for changed in ("source", "target"):
        root = tmp_path / changed
        _manifest(root)
        _write_journal(root)
        _materialize_evidence(root)
        map_path = tmp_path / f"{changed}-root-map.yaml"
        _root_map(map_path, root)
        plan = build_journal_recovery_plan(root, {"root_map": str(map_path)})
        evidence = root / ".ledger" / "releaseledger" / f"{changed}-0" / "record.json"
        evidence.write_text('{"record":2}\n', encoding="utf-8")

        with pytest.raises(ApplyError, match="evidence changed"):
            apply_journal_recovery_plan(plan)


def test_foreign_failed_journal_is_preserved_and_not_recovered(tmp_path: Path) -> None:
    root = tmp_path / "project"
    _manifest(root)
    _write_journal(root, tools=("taskledger",))
    report = inspect_journals(root)
    assert report["journals"][0]["classification"] == "foreign-only"
    plan = build_journal_recovery_plan(root, {})
    assert plan["journals"][0]["action"] == "preserve"
    result = apply_journal_recovery_plan(plan)
    assert result["original_journals_modified"] is False
    assert verify_journal_recovery(root)["recovery_resolved"] is True
