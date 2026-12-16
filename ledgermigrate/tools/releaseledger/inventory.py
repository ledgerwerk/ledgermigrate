from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import Any

import ledgercore

from ...errors import PlanError

_SKIP_DIRS = frozenset({"indexes", "__pycache__"})
_SKIP_FILES = frozenset({".DS_Store", "Thumbs.db"})
_RECOGNIZED_LEDGER_DIRS = frozenset({"releases", "events", "indexes"})


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()

    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


_RELEASE_STATUSES = frozenset(
    {"planned", "draft", "candidate", "released", "yanked", "canceled"}
)
_ENTRY_KINDS = frozenset(
    {
        "added",
        "changed",
        "fixed",
        "removed",
        "deprecated",
        "security",
        "docs",
        "quality",
        "internal",
        "documentation",
        "doc",
    }
)


def _front_matter(path: Path, expected_type: str) -> Mapping[str, Any]:
    try:
        metadata, _body = ledgercore.read_front_matter_document(path)
    except (ledgercore.FrontMatterError, OSError, UnicodeDecodeError) as exc:
        raise PlanError(
            f"Invalid Releaseledger record at {path}: {exc}",
            code="RELEASELEDGER_RECORD_INVALID",
        ) from exc
    if not isinstance(metadata, Mapping):
        raise PlanError(
            f"Releaseledger record metadata is not a mapping: {path}",
            code="RELEASELEDGER_RECORD_INVALID",
        )
    schema_version = metadata.get("schema_version")
    if (
        metadata.get("object_type") != expected_type
        or type(schema_version) is not int
        or schema_version != 2
    ):
        raise PlanError(
            f"Unsupported Releaseledger record shape at {path}",
            code="RELEASELEDGER_RECORD_UNSUPPORTED",
            details={
                "object_type": metadata.get("object_type"),
                "schema_version": schema_version,
            },
        )
    return metadata


def _ledger_roots(data_root: Path) -> list[tuple[str, Path]]:
    ledgers_dir = data_root / "ledgers"
    if not ledgers_dir.is_dir():
        return []
    roots: list[tuple[str, Path]] = []
    for directory, dirnames, filenames in os.walk(ledgers_dir, followlinks=False):
        path = Path(directory)
        children = set(dirnames) | set(filenames)
        if _RECOGNIZED_LEDGER_DIRS & children:
            roots.append((path.relative_to(ledgers_dir).as_posix(), path))
            dirnames.clear()
    return sorted(roots, key=lambda item: item[0])


def _excluded(relative: PurePosixPath) -> str | None:
    if relative.parts[0] == "ledgers" and any(
        part in _SKIP_DIRS for part in relative.parts[1:-1]
    ):
        return "legacy index or cache"
    if relative.name in _SKIP_FILES or relative.name == ".ledger-project.toml":
        return "temporary or storage-binding file"
    return None


def _inventory_paths(
    root: Path, roots: list[tuple[str, Path]]
) -> tuple[list[str], list[dict[str, str]], list[str]]:
    root_paths = {path for _ref, path in roots}
    selected: list[str] = []
    excluded: list[dict[str, str]] = []
    unexpected: list[str] = []
    symlinks: list[str] = []
    for directory, dirnames, filenames in os.walk(root, followlinks=False):
        base = Path(directory)
        for name in tuple(dirnames):
            path = base / name
            if path.is_symlink():
                symlinks.append(path.relative_to(root).as_posix())
                dirnames.remove(name)
        for name in filenames:
            path = base / name
            relative = PurePosixPath(path.relative_to(root).as_posix())
            if path.is_symlink():
                symlinks.append(relative.as_posix())
                continue
            if not path.is_file():
                continue
            exclusion = _excluded(relative)
            if exclusion is not None:
                excluded.append({"path": relative.as_posix(), "reason": exclusion})
                continue
            if relative.parts[0] == "ledgers" and not any(
                path == ledger_root or ledger_root in path.parents
                for ledger_root in root_paths
            ):
                unexpected.append(relative.as_posix())
                continue
            selected.append(relative.as_posix())
    if symlinks:
        raise PlanError(
            "Legacy Releaseledger data contains symbolic links.",
            code="RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
            details={"symlinks": sorted(symlinks)},
        )
    return selected, excluded, unexpected


def build_inventory(data_root: Path) -> dict[str, Any]:
    root = Path(data_root)
    if root.is_symlink() or not root.is_dir():
        raise PlanError(
            f"Legacy Releaseledger data root is missing or unsafe: {root}",
            code="RELEASELEDGER_LEGACY_SOURCE_UNSAFE",
        )
    roots = _ledger_roots(root)
    selected, excluded, unexpected = _inventory_paths(root, roots)

    selected = sorted(set(selected))
    file_rows = [
        {
            "path": name,
            "size": (root / name).stat().st_size,
            "sha256": _hash_file(root / name),
        }
        for name in selected
    ]
    ledger_rows: list[dict[str, Any]] = []
    total_releases = total_entries = total_events = total_audits = 0
    for ref, ledger_root in roots:
        prefix = ledger_root.relative_to(root).as_posix() + "/"
        files = [row for row in file_rows if str(row["path"]).startswith(prefix)]
        versions: list[str] = []
        entries = audits = 0
        for version_dir in sorted((ledger_root / "releases").glob("*")):
            if not version_dir.is_dir():
                continue
            release_file = version_dir / "release.md"
            if (
                release_file.is_file()
                and release_file.relative_to(root).as_posix() in selected
            ):
                release = _front_matter(release_file, "release")
                if (
                    release.get("version") != version_dir.name
                    or not isinstance(release.get("status"), str)
                    or release.get("status") not in _RELEASE_STATUSES
                ):
                    raise PlanError(
                        f"Release record metadata does not match {release_file}",
                        code="RELEASELEDGER_RECORD_UNSUPPORTED",
                    )
                versions.append(version_dir.name)
            entries_dir = version_dir / "entries"
            if entries_dir.is_dir():
                for entry in sorted(entries_dir.glob("entry-*.md")):
                    if (
                        not entry.is_file()
                        or entry.relative_to(root).as_posix() not in selected
                    ):
                        continue
                    metadata = _front_matter(entry, "release_entry")
                    if (
                        not isinstance(metadata.get("entry_id"), str)
                        or not metadata["entry_id"].strip()
                        or metadata.get("release_version") != version_dir.name
                        or not isinstance(metadata.get("kind"), str)
                        or metadata.get("kind") not in _ENTRY_KINDS
                        or not isinstance(metadata.get("summary"), str)
                        or not metadata["summary"].strip()
                    ):
                        raise PlanError(
                            f"Entry record metadata is unsupported: {entry}",
                            code="RELEASELEDGER_RECORD_UNSUPPORTED",
                        )
                    entries += 1
            audit_dir = version_dir / "audit"
            if audit_dir.is_dir():
                audits += sum(
                    audit.is_file()
                    and audit.suffix in {".yaml", ".yml"}
                    and audit.relative_to(root).as_posix() in selected
                    for audit in audit_dir.iterdir()
                )
        event_file = ledger_root / "events" / "events.jsonl"
        event_count = 0
        if event_file.is_file() and event_file.relative_to(root).as_posix() in selected:
            try:
                with event_file.open(encoding="utf-8") as handle:
                    for line_number, line in enumerate(handle, start=1):
                        if not line.strip():
                            continue
                        event = json.loads(line)
                        if not isinstance(event, Mapping):
                            raise PlanError(
                                "Releaseledger event row is not an object at "
                                f"{event_file}:{line_number}",
                                code="RELEASELEDGER_RECORD_UNSUPPORTED",
                            )
                        event_count += 1
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise PlanError(
                    f"Cannot inspect Releaseledger events at {event_file}: {exc}",
                    code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
                ) from exc
        ledger_rows.append(
            {
                "ref": ref,
                "release_versions": versions,
                "release_count": len(versions),
                "entry_count": entries,
                "event_row_count": event_count,
                "audit_sheet_count": audits,
                "files": files,
            }
        )
        total_releases += len(versions)
        total_entries += entries
        total_events += event_count
        total_audits += audits

    encoded_files = json.dumps(
        file_rows, sort_keys=True, separators=(",", ":")
    ).encode()
    fingerprint = "sha256:" + hashlib.sha256(encoded_files).hexdigest()
    return {
        "fingerprint": fingerprint,
        "files": file_rows,
        "selected_paths": selected,
        "excluded_paths": sorted(excluded, key=lambda row: row["path"]),
        "unexpected_paths": sorted(unexpected),
        "ledger_refs": [row["ref"] for row in ledger_rows],
        "ledgers": ledger_rows,
        "release_count": total_releases,
        "entry_count": total_entries,
        "event_row_count": total_events,
        "audit_sheet_count": total_audits,
    }


def inventory_matches(inventory: Mapping[str, Any], data_root: Path) -> bool:
    try:
        current = build_inventory(data_root)
    except PlanError:
        return False
    return current.get("fingerprint") == inventory.get("fingerprint")
