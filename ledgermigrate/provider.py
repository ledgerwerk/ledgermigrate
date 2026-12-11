from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable
from pathlib import Path

from .models import Detection, MigrationContext, StepSpec


class ToolProvider(ABC):
    name: str
    current_format: str
    doctor_command: tuple[str, ...]

    @abstractmethod
    def detect(self, project_root: Path) -> Detection:
        raise NotImplementedError

    @abstractmethod
    def steps(self) -> tuple[StepSpec, ...]:
        raise NotImplementedError

    def owned_source_paths(self, detection: Detection) -> tuple[Path, ...]:
        return tuple(Path(item) for item in detection.source_paths)

    def apply_step(self, context: MigrationContext, step: StepSpec) -> None:
        raise NotImplementedError(
            f"Migration step {step.step_id} is registered but has no implementation."
        )

    def verify_local(self, project_root: Path) -> Detection:
        return self.detect(project_root)

    def semantic_assertions(self, project_root: Path) -> Iterable[str]:
        return ()
