from __future__ import annotations

import shutil
from pathlib import Path

from .errors import ApplyError


def create_backup(project_root: Path, plan_id: str, paths: tuple[Path, ...]) -> Path:
    destination = project_root / ".ledgermigrate" / "backups" / plan_id
    if destination.exists():
        return destination
    destination.mkdir(parents=True, exist_ok=False)
    for source in paths:
        if not source.exists() and not source.is_symlink():
            continue
        try:
            relative = source.resolve().relative_to(project_root.resolve())
        except ValueError as exc:
            raise ApplyError(f"Cannot back up path outside project: {source}") from exc
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.is_symlink():
            target.symlink_to(source.readlink())
        elif source.is_dir():
            shutil.copytree(source, target, symlinks=True)
        else:
            shutil.copy2(source, target, follow_symlinks=False)
    return destination
