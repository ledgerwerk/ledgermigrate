from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Recipe:
    name: str
    specifier: str
    commands: tuple[tuple[str, ...], ...]
    assertions: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    tool: str
    tag: str
    status: str
    workspace: str
    message: str
    log_path: str
