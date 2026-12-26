from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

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

    def build_lock_resolution_template(
        self, project_root: Path
    ) -> Mapping[str, object]:
        del project_root
        raise PlanError(
            f"Provider {self.name} does not support lock-resolution templates.",
            code="LEDGERMIGRATE_LOCK_RESOLUTION_TEMPLATE_UNSUPPORTED",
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

    def build_recovery_plan(self, migration_plan: MigrationPlan) -> Mapping[str, Any]:
        raise PlanError(
            f"Provider {self.name} does not support recovery plans.",
            code="LEDGERMIGRATE_RECOVERY_UNSUPPORTED",
        )

    def apply_recovery_plan(
        self,
        recovery_plan: Mapping[str, Any],
        migration_plan: MigrationPlan,
        *,
        accept_backup_drift: bool = False,
    ) -> Mapping[str, Any]:
        raise PlanError(
            f"Provider {self.name} does not support recovery plans.",
            code="LEDGERMIGRATE_RECOVERY_UNSUPPORTED",
        )

    def semantic_assertions(self, project_root: Path) -> Iterable[str]:
        return ()

    def inspect_journals(self, project_root: Path) -> Mapping[str, Any]:
        del project_root
        raise PlanError(
            f"Provider {self.name} does not support journal inspection.",
            code="LEDGERMIGRATE_JOURNAL_RECOVERY_UNSUPPORTED",
        )

    def build_journal_recovery_plan(
        self, *, project_root: Path, inputs: Mapping[str, object]
    ) -> Mapping[str, Any]:
        del project_root, inputs
        raise PlanError(
            f"Provider {self.name} does not support journal recovery plans.",
            code="LEDGERMIGRATE_JOURNAL_RECOVERY_UNSUPPORTED",
        )

    def apply_journal_recovery_plan(
        self, recovery_plan: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        del recovery_plan
        raise PlanError(
            f"Provider {self.name} does not support journal recovery.",
            code="LEDGERMIGRATE_JOURNAL_RECOVERY_UNSUPPORTED",
        )

    def verify_journal_recovery(self, project_root: Path) -> Mapping[str, Any]:
        del project_root
        raise PlanError(
            f"Provider {self.name} does not support journal verification.",
            code="LEDGERMIGRATE_JOURNAL_RECOVERY_UNSUPPORTED",
        )

    def build_cleanup_plan(
        self,
        *,
        project_root: Path,
        migration_receipt: Path,
        inputs: Mapping[str, object],
    ) -> Mapping[str, Any]:
        del project_root, migration_receipt, inputs
        raise PlanError(
            f"Provider {self.name} does not support source cleanup.",
            code="LEDGERMIGRATE_CLEANUP_UNSUPPORTED",
        )

    def apply_cleanup_plan(
        self,
        cleanup_plan: Mapping[str, Any],
        *,
        confirmation: str,
    ) -> Mapping[str, Any]:
        del cleanup_plan, confirmation
        raise PlanError(
            f"Provider {self.name} does not support source cleanup.",
            code="LEDGERMIGRATE_CLEANUP_UNSUPPORTED",
        )

    def verify_cleanup(self, project_root: Path) -> Mapping[str, Any]:
        del project_root
        raise PlanError(
            f"Provider {self.name} does not support source cleanup.",
            code="LEDGERMIGRATE_CLEANUP_UNSUPPORTED",
        )
