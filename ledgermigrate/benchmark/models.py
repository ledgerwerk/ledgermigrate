from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class Recipe:
    name: str
    specifier: str
    commands: tuple[tuple[str, ...], ...]
    assertions: tuple[str, ...] = ()
    plan_inputs: tuple[tuple[str, object], ...] = ()
    extra_packages: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RecoveryFixture:
    name: str
    scenario: str
    expected: str
    blocker: str | None = None
    assertions: tuple[str, ...] = ()
    synthetic_reason: str = ""


TagSupportStatus = Literal[
    "migrate", "current", "unsupported", "infrastructure_unsupported"
]


@dataclass(frozen=True, slots=True)
class TagPolicy:
    specifier: str
    status: TagSupportStatus
    recipe: str | None = None
    format_family: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class TagSupport:
    tag: str
    status: TagSupportStatus
    recipe: Recipe | None = None
    format_family: str | None = None
    reason: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "tag": self.tag,
            "status": self.status,
            "recipe": self.recipe.name if self.recipe is not None else None,
            "format_family": self.format_family,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class PythonRule:
    specifier: str
    executable: str


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    tool: str
    tag: str
    status: str
    workspace: str
    message: str
    log_path: str
