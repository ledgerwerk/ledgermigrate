from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
import tomllib

from ledgermigrate.engine import apply_plan, build_plan
from ledgermigrate.errors import ApplyError, PlanError
from ledgermigrate.fingerprints import fingerprint_paths
from ledgermigrate.models import (
    BackupMode,
    Detection,
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)
from ledgermigrate.provider import ToolProvider


class HookProvider(ToolProvider):
    name = "hook-demo"
    current_format = "hook-demo:current"
    doctor_command = ("hook-demo", "doctor")

    def __init__(self, *, backup_mode: BackupMode = "provider") -> None:
        self.backup_mode = backup_mode

    def detect(self, project_root: Path) -> Detection:
        path = project_root / "source.txt"
        content = path.read_text(encoding="utf-8")
        current = content == "current"
        return Detection(
            tool=self.name,
            project_root=str(project_root),
            status="current" if current else "migration_required",
            format_id=self.current_format if current else "hook-demo:legacy",
            target_format_id=self.current_format,
            source_paths=(str(path),),
        )

    def steps(self) -> tuple[StepSpec, ...]:
        return (
            StepSpec(
                step_id="hook-demo-legacy-to-current",
                source_format="hook-demo:legacy",
                target_format=self.current_format,
                description="Test provider planning and backup hooks.",
                status="implemented",
            ),
        )

    def build_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        inputs: Mapping[str, object],
    ) -> ProviderPlanResult:
        unknown = set(inputs) - {"choice"}
        if unknown:
            raise PlanError(
                "Unknown hook-demo plan inputs.",
                code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                details={"keys": sorted(unknown)},
            )
        choice = inputs.get("choice", "default")
        path = Path(detection.source_paths[0])
        fingerprint = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
        return ProviderPlanResult(
            source_fingerprint=fingerprint,
            provider_data={"choice": choice},
            backup_mode=self.backup_mode,
        )

    def revalidate_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        provider_data: Mapping[str, object],
    ) -> ProviderPlanResult:
        return self.build_step_plan(
            project_root=project_root,
            detection=detection,
            route=route,
            inputs={"choice": provider_data["choice"]},
        )

    def apply_step(self, context: MigrationContext, step: StepSpec) -> StepApplyResult:
        source = context.project_root / "source.txt"
        assert context.backup_root is None
        backup = context.project_root.parent / f"{context.plan.plan_id}.provider-backup"
        backup.mkdir()
        shutil.copy2(source, backup / source.name)
        source.write_text("current", encoding="utf-8")
        receipt = context.project_root / "provider-receipt.json"
        receipt.write_text(
            json.dumps({"plan_id": context.plan.plan_id}), encoding="utf-8"
        )
        return StepApplyResult(
            backup_paths=(str(backup),),
            provider_receipt_path=str(receipt),
            details={"physical_roles": ["data"]},
        )

    def verify_local(self, project_root: Path) -> Detection:
        return self.detect(project_root)


class ExternalHookProvider(HookProvider):
    def __init__(self, source_path: Path) -> None:
        super().__init__()
        self.source_path = source_path

    def detect(self, project_root: Path) -> Detection:
        content = self.source_path.read_text(encoding="utf-8")
        current = content == "current"
        return Detection(
            tool=self.name,
            project_root=str(project_root),
            status="current" if current else "migration_required",
            format_id=self.current_format if current else "hook-demo:legacy",
            target_format_id=self.current_format,
            source_paths=(str(self.source_path),),
        )


class SimpleProvider(ToolProvider):
    name = "simple-demo"
    current_format = "simple-demo:current"
    doctor_command = ("simple-demo", "doctor")

    def detect(self, project_root: Path) -> Detection:
        path = project_root / "source.txt"
        current = path.read_text(encoding="utf-8") == "current"
        return Detection(
            tool=self.name,
            project_root=str(project_root),
            status="current" if current else "migration_required",
            format_id=self.current_format if current else "simple-demo:legacy",
            target_format_id=self.current_format,
            source_paths=(str(path),),
        )

    def steps(self) -> tuple[StepSpec, ...]:
        return (
            StepSpec(
                step_id="simple-demo-legacy-to-current",
                source_format="simple-demo:legacy",
                target_format=self.current_format,
                description="Default engine behavior.",
                status="implemented",
            ),
        )

    def apply_step(self, context: MigrationContext, step: StepSpec) -> None:
        (context.project_root / "source.txt").write_text("current", encoding="utf-8")

    def verify_local(self, project_root: Path) -> Detection:
        return self.detect(project_root)


def test_provider_data_round_trips_and_changes_plan_id(tmp_path: Path) -> None:
    (tmp_path / "source.txt").write_text("legacy", encoding="utf-8")
    provider = HookProvider()

    clear_plan = build_plan(provider, tmp_path, inputs={"choice": "clear"})
    selected_plan = build_plan(provider, tmp_path, inputs={"choice": "selected"})

    assert clear_plan.plan_id != selected_plan.plan_id
    assert MigrationPlan.from_dict(clear_plan.to_dict()) == clear_plan
    assert clear_plan.provider_data == {"choice": "clear"}
    assert clear_plan.backup_mode == "provider"


def test_provider_owned_fingerprint_accepts_sources_outside_project(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    external_source = tmp_path / "external-source.txt"
    external_source.write_text("legacy", encoding="utf-8")

    plan = build_plan(ExternalHookProvider(external_source), project)

    expected = "sha256:" + hashlib.sha256(external_source.read_bytes()).hexdigest()
    assert plan.source_fingerprint == expected


def test_apply_revalidates_provider_evidence_and_plan_integrity(tmp_path: Path) -> None:
    source = tmp_path / "source.txt"
    source.write_text("legacy", encoding="utf-8")
    provider = HookProvider()
    stale_plan = build_plan(provider, tmp_path, inputs={"choice": "clear"})
    source.write_text("changed", encoding="utf-8")

    with pytest.raises(ApplyError) as stale:
        apply_plan(provider, stale_plan)
    assert stale.value.code == "LEDGERMIGRATE_STALE_PLAN"

    source.write_text("legacy", encoding="utf-8")
    tampered_plan = build_plan(provider, tmp_path, inputs={"choice": "clear"})
    tampered_plan.provider_data["choice"] = "different"
    with pytest.raises(ApplyError) as tampered:
        apply_plan(provider, tampered_plan)
    assert tampered.value.code == "LEDGERMIGRATE_INVALID_PLAN"


def test_unknown_provider_input_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "source.txt").write_text("legacy", encoding="utf-8")

    with pytest.raises(PlanError) as captured:
        build_plan(HookProvider(), tmp_path, inputs={"unknown": "value"})

    assert captured.value.code == "LEDGERMIGRATE_UNKNOWN_PLAN_INPUT"
    assert captured.value.details == {"keys": ["unknown"]}


def test_provider_backup_and_step_evidence_are_recorded(tmp_path: Path) -> None:
    (tmp_path / "source.txt").write_text("legacy", encoding="utf-8")
    provider = HookProvider()
    plan = build_plan(provider, tmp_path, inputs={"choice": "clear"})

    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert result.backup_paths == (
        str(tmp_path.parent / f"{plan.plan_id}.provider-backup"),
    )
    assert result.backup_path == result.backup_paths[0]
    assert result.provider_receipt_path == str(tmp_path / "provider-receipt.json")
    assert not (tmp_path / ".ledgermigrate" / "backups").exists()
    receipt = tomllib.loads(Path(result.receipt_path or "").read_text(encoding="utf-8"))
    assert receipt["backup_path"] == ""
    assert receipt["backup_paths"] == list(result.backup_paths)
    assert receipt["provider_receipt_path"] == result.provider_receipt_path
    step_results = json.loads(receipt["step_results_json"])
    assert step_results[0]["details"] == {"physical_roles": ["data"]}


def test_generic_provider_keeps_engine_fingerprint_and_backup(tmp_path: Path) -> None:
    source = tmp_path / "source.txt"
    source.write_text("legacy", encoding="utf-8")
    provider = SimpleProvider()
    plan = build_plan(provider, tmp_path)

    assert plan.backup_mode == "engine"
    assert plan.source_fingerprint == fingerprint_paths(tmp_path, (source,))
    result = apply_plan(provider, plan)

    assert result.status == "applied"
    assert result.backup_paths == (
        str(tmp_path / ".ledgermigrate" / "backups" / plan.plan_id),
    )
    backup_file = Path(result.backup_path or "") / "source.txt"
    assert backup_file.read_text(encoding="utf-8") == "legacy"


def test_provider_data_unknown_fields_are_rejected() -> None:
    value = {
        "schema_version": 1,
        "tool": "demo",
        "project_root": "/tmp/demo",
        "source_format": "demo:old",
        "target_format": "demo:new",
        "source_fingerprint": "sha256:abc",
        "steps": [],
        "plan_id": "id",
        "unrecognized": True,
    }

    with pytest.raises(PlanError) as captured:
        MigrationPlan.from_dict(value)

    assert captured.value.code == "LEDGERMIGRATE_INVALID_PLAN"
    assert captured.value.details == {"unknown_fields": ["unrecognized"]}
