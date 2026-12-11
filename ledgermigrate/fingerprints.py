from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Iterable
from pathlib import Path

from .errors import PlanError


def _hash_one(digest: hashlib._Hash, root: Path, path: Path) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise PlanError(f"Unable to inspect migration source {path}: {exc}") from exc
    rel = path.relative_to(root).as_posix() if path != root else "."
    digest.update(rel.encode("utf-8"))
    digest.update(b"\0")
    digest.update(str(info.st_mode).encode("ascii"))
    digest.update(b"\0")
    if stat.S_ISLNK(info.st_mode):
        digest.update(os.readlink(path).encode("utf-8"))
    elif stat.S_ISREG(info.st_mode):
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    elif stat.S_ISDIR(info.st_mode):
        return
    else:
        raise PlanError(f"Unsupported filesystem entry in migration source: {path}")


def fingerprint_paths(project_root: Path, paths: Iterable[Path]) -> str:
    root = project_root.resolve()
    digest = hashlib.sha256()
    normalized: set[Path] = set()
    for raw in paths:
        path = raw.resolve() if raw.exists() else raw.absolute()
        try:
            path.relative_to(root)
        except ValueError as exc:
            raise PlanError(
                f"Migration source is outside project root: {path}"
            ) from exc
        normalized.add(path)

    for path in sorted(normalized, key=lambda item: item.as_posix()):
        digest.update(b"ROOT\0")
        digest.update(path.relative_to(root).as_posix().encode("utf-8"))
        digest.update(b"\0")
        if not path.exists() and not path.is_symlink():
            digest.update(b"MISSING\0")
            continue
        if path.is_dir() and not path.is_symlink():
            _hash_one(digest, root, path)
            for child in sorted(path.rglob("*"), key=lambda item: item.as_posix()):
                _hash_one(digest, root, child)
        else:
            _hash_one(digest, root, path)
    return f"sha256:{digest.hexdigest()}"
