"""Physical mount grouping and fingerprinting for layout-6 migration."""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import dataclass
from pathlib import Path

from ....errors import PlanError


@dataclass(frozen=True, slots=True)
class PhysicalMountGroup:
    root: Path
    logical_roles: tuple[str, ...]


def discover_physical_mount_groups(
    roots: tuple[tuple[str, Path], ...],
) -> tuple[tuple[PhysicalMountGroup, ...], list[dict[str, object]]]:
    grouped: dict[Path, list[str]] = {}
    blockers: list[dict[str, object]] = []
    for role, root in roots:
        if root.is_symlink():
            blockers.append(
                {"code": "symlink_source", "path": str(root), "mount": role}
            )
        grouped.setdefault(root.resolve(strict=False), []).append(role)
    groups = tuple(
        PhysicalMountGroup(root, tuple(sorted(roles)))
        for root, roles in sorted(grouped.items(), key=lambda item: item[0].as_posix())
    )
    for index, left in enumerate(groups):
        for right in groups[index + 1 :]:
            if left.root in right.root.parents or right.root in left.root.parents:
                roles = (*left.logical_roles, *right.logical_roles)
                code = (
                    "invalid_mount_binding"
                    if "indexes" in roles
                    else "unsupported_mount_overlap"
                )
                blockers.append(
                    {
                        "code": code,
                        "left_root": str(left.root),
                        "left_roles": list(left.logical_roles),
                        "right_root": str(right.root),
                        "right_roles": list(right.logical_roles),
                    }
                )
    persistent_roles = {"data", "logs", "runtime"}
    for group in groups:
        if "indexes" in group.logical_roles and persistent_roles.intersection(
            group.logical_roles
        ):
            blockers.append(
                {
                    "code": "invalid_mount_binding",
                    "root": str(group.root),
                    "logical_roles": list(group.logical_roles),
                }
            )
    return groups, blockers


def fingerprint_physical_mount_groups(
    groups: tuple[PhysicalMountGroup, ...], blockers: list[dict[str, object]]
) -> str:
    files: list[dict[str, object]] = []
    for group in sorted(groups, key=lambda group: group.root.as_posix()):
        root = group.root
        if not root.exists():
            continue
        for path in (root, *sorted(root.rglob("*"))):
            if path.is_symlink():
                blockers.append({"code": "symlink_source", "path": str(path)})
                continue
            if path.is_file():
                files.append(
                    {
                        "root": str(root),
                        "logical_roles": list(group.logical_roles),
                        "path": (
                            path.relative_to(root).as_posix() if path != root else "."
                        ),
                        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                    }
                )
    return hashlib.sha256(
        json.dumps(files, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def managed_replacement_candidates(
    groups: tuple[PhysicalMountGroup, ...],
) -> list[dict[str, object]]:
    role_paths = {
        "data": (
            "storage.yaml",
            "tasks",
            "intros",
            "releases",
            "tombstones",
            "repos.json",
            "plans",
            "questions",
            "runs",
            "changes",
        ),
        "logs": ("events", "agent-logs"),
        "runtime": (
            "locks",
            "workspace-snapshots",
            "active-task.yaml",
            "actor.yaml",
            "harness.yaml",
        ),
        "indexes": (
            "tasks.json",
            "task_sidecars.json",
            "active_locks.json",
            "dependencies.json",
            "introductions.json",
        ),
    }
    planned: list[dict[str, object]] = []
    for group in groups:
        names_by_role: dict[str, set[str]] = {}
        for role in group.logical_roles:
            names_by_role[role] = set(role_paths.get(role, ()))
        for name in sorted(
            {name for names in names_by_role.values() for name in names}
        ):
            path = group.root / name
            if not path.exists() or path.is_symlink():
                continue
            digest = _path_digest(path)
            if digest is None:
                continue
            roles = sorted(
                role for role, names in names_by_role.items() if name in names
            )
            planned.append(
                {
                    "root": str(group.root),
                    "logical_roles": list(group.logical_roles),
                    "managed_path": str(path),
                    "source_sha256": digest,
                    "replacement_allowed": True,
                    "source_roles": roles,
                }
            )
    return planned


def path_digest(path: Path) -> str | None:
    return _path_digest(path)


def _path_digest(path: Path) -> str | None:
    if path.is_symlink():
        return None
    entries = [path] if path.is_file() else sorted(path.rglob("*"))
    files: list[dict[str, str]] = []
    for entry in entries:
        if entry.is_symlink():
            return None
        if entry.is_file():
            files.append(
                {
                    "path": (
                        "." if entry == path else entry.relative_to(path).as_posix()
                    ),
                    "sha256": hashlib.sha256(entry.read_bytes()).hexdigest(),
                }
            )
    return hashlib.sha256(
        json.dumps(files, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def merge_tree(source: Path, destination: Path) -> None:
    if not source.exists():
        return
    if source.is_symlink():
        raise PlanError(
            f"Layout-6 source path is a symlink: {source}",
            code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
        )
    if source.is_file():
        if destination.exists():
            if (
                destination.is_file()
                and destination.read_bytes() == source.read_bytes()
            ):
                return
            raise PlanError(
                f"Layout-7 migration has a conflicting target file: {destination}",
                code="TASKLEDGER_LAYOUT7_TARGET_CONFLICT",
                details={"source": str(source), "target": str(destination)},
            )
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        return
    destination.mkdir(parents=True, exist_ok=True)
    for child in sorted(source.iterdir(), key=lambda item: item.name):
        merge_tree(child, destination / child.name)


def physical_mount_stage_paths(
    groups: tuple[PhysicalMountGroup, ...], stage_base: Path
) -> tuple[tuple[PhysicalMountGroup, Path], ...]:
    publish_root = stage_base / "publish"
    return tuple(
        (group, publish_root / f"mount-{index:02d}")
        for index, group in enumerate(groups)
    )


def compose_physical_mount_stages(
    groups: tuple[PhysicalMountGroup, ...], stage_base: Path
) -> tuple[tuple[PhysicalMountGroup, Path], ...]:
    stages = physical_mount_stage_paths(groups, stage_base)
    for group, staged_root in stages:
        staged_root.mkdir(parents=True, exist_ok=True)
        for role in group.logical_roles:
            merge_tree(stage_base / role, staged_root)
    return stages


def copy_tree_checked(source: Path, destination: Path) -> None:
    if source.is_symlink():
        raise PlanError(
            f"Layout-6 source path is a symlink: {source}",
            code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
        )
    if not source.exists():
        return
    if source.is_dir():
        for path in source.rglob("*"):
            if path.is_symlink():
                raise PlanError(
                    f"Layout-6 source path is a symlink: {path}",
                    code="TASKLEDGER_LAYOUT7_SOURCE_UNSAFE",
                )
        shutil.copytree(source, destination, dirs_exist_ok=True, symlinks=False)
    else:
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def backup_physical_mount_groups(
    groups: tuple[PhysicalMountGroup, ...], source_fingerprint: str
) -> tuple[dict[str, str], list[dict[str, object]]]:
    backup_paths: dict[str, str] = {}
    physical_backups: list[dict[str, object]] = []
    for group in groups:
        backup = group.root.with_name(
            f"{group.root.name}.layout6-backup-{source_fingerprint.removeprefix('sha256:')[:12]}"
        )
        if backup.exists():
            if path_digest(group.root) != path_digest(backup):
                raise PlanError(
                    f"Existing layout migration backup differs from source: {backup}",
                    code="TASKLEDGER_LAYOUT7_BACKUP_CONFLICT",
                )
        else:
            copy_tree_checked(group.root, backup)
        physical_backups.append(
            {
                "root": str(group.root),
                "logical_roles": list(group.logical_roles),
                "backup": str(backup),
            }
        )
        for role in group.logical_roles:
            backup_paths[role] = str(backup)
    return backup_paths, physical_backups
