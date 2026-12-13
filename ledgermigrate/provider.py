from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

from .errors import PlanError
from .fingerprints import fingerprint_paths
from .models import (
    ApplyResult,
    Detection,
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)


class ToolProvider(ABC):
    name: str
    current_format: str
    doctor_command: tuple[str, ...]

    def validate_doctor_output(self, output: str) -> None:
        del output

    @abstractmethod
    def detect(self, project_root: Path) -> Detection:
        raise NotImplementedError

    @abstractmethod
    def steps(self) -> tuple[StepSpec, ...]:
        raise NotImplementedError

    def owned_source_paths(self, detection: Detection) -> tuple[Path, ...]:
        return tuple(Path(item) for item in detection.source_paths)

    def build_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        inputs: Mapping[str, object],
    ) -> ProviderPlanResult:
        if inputs:
            raise PlanError(
                f"Provider {self.name} does not accept plan inputs.",
                code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                details={"keys": sorted(inputs)},
            )
        return ProviderPlanResult(
            source_fingerprint=fingerprint_paths(
                project_root.resolve(), self.owned_source_paths(detection)
            )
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
            inputs={},
        )

    def write_attribution_template(
        self, project_root: Path, output: Path
    ) -> Mapping[str, object]:
        raise PlanError(
            f"Provider {self.name} does not support attribution templates.",
            code="LEDGERMIGRATE_ATTRIBUTION_TEMPLATE_UNSUPPORTED",
        )

    def apply_step(
        self, context: MigrationContext, step: StepSpec
    ) -> StepApplyResult | None:
        raise NotImplementedError(
            f"Migration step {step.step_id} is registered but has no implementation."
        )

    def verify_local(self, project_root: Path) -> Detection:
        return self.detect(project_root)

    def apply_already_applied(self, plan: MigrationPlan) -> ApplyResult | None:
        return None

    def semantic_assertions(self, project_root: Path) -> Iterable[str]:
        return ()
