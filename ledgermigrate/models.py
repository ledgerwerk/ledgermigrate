from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

StepStatus = Literal["implemented", "unimplemented"]
DetectionStatus = Literal["current", "migration_required", "not_found", "unsupported"]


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
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> MigrationPlan:
        return cls(
            schema_version=int(value["schema_version"]),
            tool=str(value["tool"]),
            project_root=str(value["project_root"]),
            source_format=str(value["source_format"]),
            target_format=str(value["target_format"]),
            source_fingerprint=str(value["source_fingerprint"]),
            steps=tuple(StepSpec(**item) for item in value.get("steps", [])),
            plan_id=str(value["plan_id"]),
            blockers=tuple(value.get("blockers", [])),
        )


@dataclass(frozen=True, slots=True)
class ApplyResult:
    tool: str
    project_root: str
    plan_id: str
    status: Literal["applied", "up_to_date"]
    receipt_path: str | None
    backup_path: str | None
    steps: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["steps"] = list(self.steps)
        return value


@dataclass(frozen=True, slots=True)
class MigrationContext:
    project_root: Path
    plan: MigrationPlan
    backup_root: Path
