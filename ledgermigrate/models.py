from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

from .errors import PlanError

StepStatus = Literal["implemented", "unimplemented"]
DetectionStatus = Literal["current", "migration_required", "not_found", "unsupported"]
BackupMode = Literal["engine", "provider"]


@dataclass(frozen=True, slots=True)
class Detection:
    tool: str
    project_root: str
    status: DetectionStatus
    format_id: str | None
    target_format_id: str
    details: dict[str, Any] = field(default_factory=dict)
    source_paths: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["source_paths"] = list(self.source_paths)
        return value


@dataclass(frozen=True, slots=True)
class StepSpec:
    step_id: str
    source_format: str
    target_format: str
    description: str
    status: StepStatus

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ProviderPlanResult:
    source_fingerprint: str
    blockers: tuple[dict[str, Any], ...] = ()
    warnings: tuple[str, ...] = ()
    provider_data: dict[str, Any] = field(default_factory=dict)
    backup_mode: BackupMode = "engine"


@dataclass(frozen=True, slots=True)
class StepApplyResult:
    status: str = "applied"
    backup_paths: tuple[str, ...] = ()
    provider_receipt_path: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["backup_paths"] = list(self.backup_paths)
        return value


@dataclass(frozen=True, slots=True)
class MigrationPlan:
    schema_version: int
    tool: str
    project_root: str
    source_format: str
    target_format: str
    source_fingerprint: str
    steps: tuple[StepSpec, ...]
    plan_id: str
    blockers: tuple[dict[str, Any], ...] = ()
    provider_data: dict[str, Any] = field(default_factory=dict)
    warnings: tuple[str, ...] = ()
    backup_mode: BackupMode = "engine"

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "tool": self.tool,
            "project_root": self.project_root,
            "source_format": self.source_format,
            "target_format": self.target_format,
            "source_fingerprint": self.source_fingerprint,
            "steps": [item.to_dict() for item in self.steps],
            "plan_id": self.plan_id,
            "blockers": list(self.blockers),
            "provider_data": self.provider_data,
            "warnings": list(self.warnings),
            "backup_mode": self.backup_mode,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> MigrationPlan:
        allowed = {
            "schema_version",
            "tool",
            "project_root",
            "source_format",
            "target_format",
            "source_fingerprint",
            "steps",
            "plan_id",
            "blockers",
            "provider_data",
            "warnings",
            "backup_mode",
        }
        unknown = set(value) - allowed
        if unknown:
            raise PlanError(
                "Migration plan contains unknown fields.",
                code="LEDGERMIGRATE_INVALID_PLAN",
                details={"unknown_fields": sorted(unknown)},
            )

        required = {
            "schema_version",
            "tool",
            "project_root",
            "source_format",
            "target_format",
            "source_fingerprint",
            "steps",
            "plan_id",
        }
        missing = required - set(value)
        if missing:
            raise PlanError(
                "Migration plan is missing required fields.",
                code="LEDGERMIGRATE_INVALID_PLAN",
                details={"missing_fields": sorted(missing)},
            )

        steps_value = value["steps"]
        if not isinstance(steps_value, list):
            raise PlanError(
                "Migration plan steps must be a list.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        steps: list[StepSpec] = []
        step_fields = {
            "step_id",
            "source_format",
            "target_format",
            "description",
            "status",
        }
        for item in steps_value:
            if not isinstance(item, dict) or set(item) != step_fields:
                raise PlanError(
                    "Migration plan step has an invalid shape.",
                    code="LEDGERMIGRATE_INVALID_PLAN",
                )
            steps.append(StepSpec(**item))

        provider_data = value.get("provider_data", {})
        blockers = value.get("blockers", [])
        warnings = value.get("warnings", [])
        backup_mode = value.get("backup_mode", "engine")
        if not isinstance(provider_data, dict):
            raise PlanError(
                "Migration plan provider_data must be an object.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        if not isinstance(blockers, list) or not all(
            isinstance(item, dict) for item in blockers
        ):
            raise PlanError(
                "Migration plan blockers must be a list of objects.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        if not isinstance(warnings, list) or not all(
            isinstance(item, str) for item in warnings
        ):
            raise PlanError(
                "Migration plan warnings must be a list of strings.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )
        if backup_mode not in ("engine", "provider"):
            raise PlanError(
                "Migration plan backup_mode must be 'engine' or 'provider'.",
                code="LEDGERMIGRATE_INVALID_PLAN",
            )

        return cls(
            schema_version=int(value["schema_version"]),
            tool=str(value["tool"]),
            project_root=str(value["project_root"]),
            source_format=str(value["source_format"]),
            target_format=str(value["target_format"]),
            source_fingerprint=str(value["source_fingerprint"]),
            steps=tuple(steps),
            plan_id=str(value["plan_id"]),
            blockers=tuple(blockers),
            provider_data=provider_data,
            warnings=tuple(warnings),
            backup_mode=backup_mode,
        )


@dataclass(frozen=True, slots=True)
class ApplyResult:
    tool: str
    project_root: str
    plan_id: str
    status: Literal["applied", "already_applied", "up_to_date"]
    receipt_path: str | None
    backup_path: str | None
    steps: tuple[str, ...]
    backup_paths: tuple[str, ...] = ()
    provider_receipt_path: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["steps"] = list(self.steps)
        value["backup_paths"] = list(self.backup_paths)
        return value


@dataclass(frozen=True, slots=True)
class MigrationContext:
    project_root: Path
    plan: MigrationPlan
    backup_root: Path | None
