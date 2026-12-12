"""Read-only adapter for the layout-6 branch-scoped Taskledger paths."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import tomllib

from ....errors import PlanError

_LAYOUT6_REF_PATTERN = re.compile(r"^[a-zA-Z0-9._-]{1,80}$")


@dataclass(frozen=True, slots=True)
class Layout6BranchState:
    ref: str = "main"
    parent_ref: str | None = None
    branch_guard: str = "off"


@dataclass(frozen=True, slots=True)
class Layout6Namespace:
    ref: str
    data_dir: Path
    logs_dir: Path
    indexes_dir: Path
    runtime_dir: Path

    @property
    def tasks_dir(self) -> Path:
        return self.data_dir / "tasks"

    @property
    def introductions_dir(self) -> Path:
        return self.data_dir / "intros"

    @property
    def releases_dir(self) -> Path:
        return self.data_dir / "releases"

    @property
    def tombstones_dir(self) -> Path:
        return self.data_dir / "tombstones"

    @property
    def events_dir(self) -> Path:
        return self.logs_dir / "events"

    @property
    def agent_logs_dir(self) -> Path:
        return self.logs_dir / "agent-logs"

    @property
    def locks_dir(self) -> Path:
        return self.runtime_dir / "locks"

    @property
    def active_task_path(self) -> Path:
        return self.runtime_dir / "active-task.yaml"

    @property
    def workspace_snapshots_dir(self) -> Path:
        return self.runtime_dir / "workspace-snapshots"

    @property
    def repo_registry_path(self) -> Path:
        return self.data_dir / "repos.json"


@dataclass(frozen=True, slots=True)
class Layout6Source:
    selected_ref: str
    namespaces: tuple[Layout6Namespace, ...]

    @property
    def refs(self) -> tuple[str, ...]:
        return tuple(namespace.ref for namespace in self.namespaces)

    def namespace(self, ref: str) -> Layout6Namespace:
        for namespace in self.namespaces:
            if namespace.ref == ref:
                return namespace
        raise KeyError(ref)


def validate_layout6_ref(value: str) -> str:
    if not value or not _LAYOUT6_REF_PATTERN.fullmatch(value) or ".." in value:
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_STATE_INVALID: Invalid layout-6 ledger ref {value!r}.",
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"ledger_ref": value},
            remediation=["Inspect the layout-6 state.toml and source directory names."],
        )
    return value


def read_layout6_branch_state(data_root: Path) -> Layout6BranchState:
    path = _checked_path(data_root, "state.toml")
    if not path.exists():
        return Layout6BranchState()
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_STATE_INVALID: Unable to read {path}: {exc}",
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"path": str(path)},
        ) from exc
    if not isinstance(document, dict) or document.get("schema_version", 2) != 2:
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_STATE_INVALID: Unsupported state file {path}.",
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"path": str(path)},
        )
    raw_ref = document.get("ledger_ref", "main")
    if not isinstance(raw_ref, str):
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_STATE_INVALID: ledger_ref in {path} must be a string.",
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"path": str(path)},
        )
    ref = validate_layout6_ref(raw_ref)
    raw_parent = document.get("ledger_parent_ref", "")
    if not isinstance(raw_parent, str):
        raise PlanError(
            (
                "TASKLEDGER_LAYOUT6_STATE_INVALID: ledger_parent_ref in "
                f"{path} must be a string."
            ),
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"path": str(path)},
        )
    parent_ref = validate_layout6_ref(raw_parent) if raw_parent else None
    branch_guard = document.get("ledger_branch_guard", "off")
    if not isinstance(branch_guard, str) or branch_guard not in {
        "off",
        "warn",
        "error",
    }:
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_STATE_INVALID: Invalid ledger_branch_guard in {path}.",
            code="TASKLEDGER_LAYOUT6_STATE_INVALID",
            details={"path": str(path), "ledger_branch_guard": branch_guard},
        )
    return Layout6BranchState(
        ref=ref,
        parent_ref=parent_ref,
        branch_guard=branch_guard,
    )


def _checked_path(root: Path, *parts: str) -> Path:
    resolved_root = root.resolve(strict=False)
    candidate = root.joinpath(*parts)
    try:
        candidate.resolve(strict=False).relative_to(resolved_root)
    except ValueError as exc:
        raise PlanError(
            (
                "TASKLEDGER_LAYOUT6_SOURCE_UNSAFE: Source path escapes mount "
                f"{root}: {candidate}"
            ),
            code="TASKLEDGER_LAYOUT6_SOURCE_UNSAFE",
            details={"root": str(root), "path": str(candidate)},
        ) from exc
    return candidate


def _refs_from_mount(root: Path, parent_name: str) -> set[str]:
    parent = _checked_path(root, parent_name)
    if not parent.exists():
        return set()
    if not parent.is_dir():
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_SOURCE_INVALID: Expected a directory at {parent}.",
            code="TASKLEDGER_LAYOUT6_SOURCE_INVALID",
            details={"path": str(parent)},
        )
    try:
        entries = tuple(parent.iterdir())
    except OSError as exc:
        raise PlanError(
            f"TASKLEDGER_LAYOUT6_SOURCE_INVALID: Unable to inspect {parent}: {exc}",
            code="TASKLEDGER_LAYOUT6_SOURCE_INVALID",
            details={"path": str(parent)},
        ) from exc
    refs: set[str] = set()
    for entry in entries:
        ref = validate_layout6_ref(entry.name)
        checked = _checked_path(root, parent_name, ref)
        if entry.is_symlink():
            raise PlanError(
                (
                    "TASKLEDGER_LAYOUT6_SOURCE_UNSAFE: Namespace path is a "
                    f"symlink: {entry}."
                ),
                code="TASKLEDGER_LAYOUT6_SOURCE_UNSAFE",
                details={"path": str(entry), "ledger_ref": ref},
            )
        if checked.is_dir():
            refs.add(ref)
    return refs


def discover_layout6_source(
    data_root: Path,
    logs_root: Path,
    indexes_root: Path,
    runtime_root: Path,
) -> Layout6Source:
    """Discover layout-6 namespaces without creating or changing any paths."""
    selected_ref = read_layout6_branch_state(data_root).ref
    refs = {selected_ref}
    refs.update(_refs_from_mount(data_root, "ledgers"))
    refs.update(_refs_from_mount(logs_root, "ledgers"))
    refs.update(_refs_from_mount(indexes_root, "ledgers"))
    refs.update(_refs_from_mount(runtime_root, "checkouts"))
    namespaces = tuple(
        Layout6Namespace(
            ref=ref,
            data_dir=_checked_path(data_root, "ledgers", ref),
            logs_dir=_checked_path(logs_root, "ledgers", ref),
            indexes_dir=_checked_path(indexes_root, "ledgers", ref),
            runtime_dir=_checked_path(runtime_root, "checkouts", ref),
        )
        for ref in sorted(refs)
    )
    return Layout6Source(selected_ref=selected_ref, namespaces=namespaces)
