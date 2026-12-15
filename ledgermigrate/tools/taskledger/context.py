from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ledgercore import LedgerCoreError, load_ledger_project, resolve_ledger_layout
from ledgercore.layout import ResolvedLedgerLayout

from ...errors import PlanError
from ..common import read_yaml

TASKLEDGER_MOUNTS = ("data", "logs", "runtime", "indexes")


class TaskledgerContextError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class TaskledgerContext:
    project_root: Path
    project_uuid: str
    config_path: Path
    mounts: dict[str, Path]
    storage_path: Path
    storage_metadata: dict[str, Any] | None
    layout_version: int | None
    ledger_layout: ResolvedLedgerLayout | None = None


def load_taskledger_context(project_root: Path) -> TaskledgerContext | None:
    root = project_root.resolve()
    manifest_path = root / ".ledger" / "ledger.toml"
    if not manifest_path.is_file():
        return None

    try:
        project = load_ledger_project(
            root,
            legacy_tool_filenames=(".taskledger.toml", "taskledger.toml"),
        )
        if "taskledger" not in project.manifest.ledgers:
            return None
        layout = resolve_ledger_layout(
            project.locator,
            project.manifest,
            "taskledger",
            local_overrides=project.local_overrides,
        )
    except LedgerCoreError as exc:
        raise TaskledgerContextError(str(exc)) from exc

    mount_names = set(layout.mounts)
    if mount_names == {"data", "indexes"}:
        data_path = layout.mounts["data"].path
        mounts = {
            "data": data_path,
            "logs": data_path,
            "runtime": data_path,
            "indexes": layout.mounts["indexes"].path,
        }
    elif mount_names == set(TASKLEDGER_MOUNTS):
        mounts = {name: layout.mounts[name].path for name in TASKLEDGER_MOUNTS}
    else:
        missing_mounts = sorted(set(TASKLEDGER_MOUNTS) - mount_names)
        unexpected_mounts = sorted(mount_names - set(TASKLEDGER_MOUNTS))
        if unexpected_mounts:
            reason = (
                f"unsupported mount set; missing {missing_mounts}, "
                f"unexpected {unexpected_mounts}"
            )
        else:
            reason = "missing required mounts: " + ", ".join(missing_mounts)
        raise TaskledgerContextError(
            f"Taskledger Ledgercore registration has {reason}."
        )

    storage_path = mounts["data"] / "storage.yaml"
    storage_metadata = read_yaml(storage_path)
    raw_version = (
        None
        if storage_metadata is None
        else storage_metadata.get("storage_layout_version")
    )
    layout_version = (
        raw_version
        if isinstance(raw_version, int) and not isinstance(raw_version, bool)
        else None
    )
    config_path = layout.tool_config_path or (
        root / ".ledger" / "taskledger" / "config.toml"
    )
    return TaskledgerContext(
        project_root=layout.project_root,
        project_uuid=layout.project_uuid,
        config_path=config_path,
        mounts=mounts,
        storage_path=storage_path,
        storage_metadata=storage_metadata,
        layout_version=layout_version,
        ledger_layout=layout,
    )


def _hash_path(digest: Any, root: Path, path: Path) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        digest.update(b"MISSING\0")
        return
    except OSError as exc:
        raise PlanError(
            f"Unable to inspect Taskledger migration source {path}: {exc}",
            code="TASKLEDGER_SOURCE_UNREADABLE",
            details={"path": str(path)},
        ) from exc

    relative = path.relative_to(root).as_posix() if path != root else "."
    digest.update(relative.encode("utf-8"))
    digest.update(b"\0")
    digest.update(str(info.st_mode).encode("ascii"))
    digest.update(b"\0")
    if stat.S_ISLNK(info.st_mode):
        digest.update(os.readlink(path).encode("utf-8"))
    elif stat.S_ISREG(info.st_mode):
        try:
            with path.open("rb") as handle:
                while chunk := handle.read(1024 * 1024):
                    digest.update(chunk)
        except OSError as exc:
            raise PlanError(
                f"Unable to read Taskledger migration source {path}: {exc}",
                code="TASKLEDGER_SOURCE_UNREADABLE",
                details={"path": str(path)},
            ) from exc
    elif stat.S_ISDIR(info.st_mode):
        try:
            children = sorted(path.iterdir(), key=lambda item: item.name)
        except OSError as exc:
            raise PlanError(
                f"Unable to list Taskledger migration source {path}: {exc}",
                code="TASKLEDGER_SOURCE_UNREADABLE",
                details={"path": str(path)},
            ) from exc
        for child in children:
            _hash_path(digest, root, child)
    else:
        raise PlanError(
            f"Unsupported filesystem entry in Taskledger migration source: {path}",
            code="TASKLEDGER_UNSUPPORTED_SOURCE_ENTRY",
            details={"path": str(path)},
        )


def fingerprint_mounts(mounts: dict[str, Path]) -> str:
    groups: dict[Path, set[str]] = {}
    for role, raw_path in mounts.items():
        path = Path(os.path.abspath(raw_path))
        groups.setdefault(path, set()).add(role)

    digest = hashlib.sha256()
    for path in sorted(groups, key=lambda item: item.as_posix()):
        digest.update(b"MOUNT\0")
        digest.update(path.as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(",".join(sorted(groups[path])).encode("utf-8"))
        digest.update(b"\0")
        _hash_path(digest, path, path)
    return f"sha256:{digest.hexdigest()}"
