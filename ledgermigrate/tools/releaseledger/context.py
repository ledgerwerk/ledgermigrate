from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import tomllib
from ledgercore.errors import LedgerLayoutError
from ledgercore.manifest import LedgerProjectManifest, parse_ledger_manifest_v3

LEGACY_CONFIG_NAMES = (".releaseledger.toml", "releaseledger.toml")


@dataclass(frozen=True, slots=True)
class ReleaseledgerContext:
    project_root: Path
    legacy_config_paths: tuple[Path, ...]
    legacy_config: dict[str, Any] | None
    legacy_config_error: str | None
    legacy_data_root: Path | None
    manifest_path: Path
    manifest: LedgerProjectManifest | None
    manifest_error: str | None
    canonical_config_path: Path
    canonical_config: dict[str, Any] | None
    canonical_config_error: str | None
    canonical_data_root: Path
    journal_paths: tuple[Path, ...]


def _read_toml(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    try:
        value = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        return None, str(exc)
    if not isinstance(value, dict):
        return None, "TOML document is not a table"
    return value, None


def _manifest(path: Path) -> tuple[LedgerProjectManifest | None, str | None]:
    if not path.exists():
        return None, None
    if path.is_symlink() or not path.is_file():
        return None, "manifest is not a regular file"
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None, "manifest is not a TOML table"
        return parse_ledger_manifest_v3(raw), None
    except (
        OSError,
        UnicodeDecodeError,
        tomllib.TOMLDecodeError,
        LedgerLayoutError,
    ) as exc:
        return None, str(exc)


def _legacy_data_root(
    root: Path, config_path: Path, config: dict[str, Any] | None
) -> Path | None:
    if config is None:
        return root / ".releaseledger"
    raw = config.get("releaseledger_dir", ".releaseledger")
    if not isinstance(raw, str) or not raw.strip():
        return None
    candidate = Path(raw)
    if not candidate.is_absolute():
        candidate = config_path.parent / candidate
    return Path(os.path.abspath(candidate))


def _journals(root: Path) -> tuple[Path, ...]:
    journal_root = root / ".ledger" / "migrations"
    if journal_root.is_symlink() or not journal_root.is_dir():
        return ()
    return tuple(sorted(journal_root.glob("*.toml"), key=lambda path: path.name))


def discover_releaseledger_context(project_root: Path) -> ReleaseledgerContext:
    root = project_root.resolve()
    legacy_paths = tuple(
        path
        for path in (root / name for name in LEGACY_CONFIG_NAMES)
        if path.exists() or path.is_symlink()
    )
    legacy_config: dict[str, Any] | None = None
    legacy_error: str | None = None
    legacy_data_root: Path | None = None
    if len(legacy_paths) == 1:
        legacy_path = legacy_paths[0]
        if legacy_path.is_symlink() or not legacy_path.is_file():
            legacy_error = "legacy config is not a regular file"
        else:
            legacy_config, legacy_error = _read_toml(legacy_path)
        legacy_data_root = _legacy_data_root(root, legacy_path, legacy_config)
    elif len(legacy_paths) > 1:
        legacy_error = "multiple legacy config files were found"

    manifest_path = root / ".ledger" / "ledger.toml"
    manifest, manifest_error = _manifest(manifest_path)
    canonical_config_path = root / ".ledger" / "releaseledger" / "config.toml"
    canonical_config: dict[str, Any] | None = None
    canonical_error: str | None = None
    if canonical_config_path.exists() or canonical_config_path.is_symlink():
        if canonical_config_path.is_symlink() or not canonical_config_path.is_file():
            canonical_error = "canonical config is not a regular file"
        else:
            canonical_config, canonical_error = _read_toml(canonical_config_path)
    return ReleaseledgerContext(
        project_root=root,
        legacy_config_paths=legacy_paths,
        legacy_config=legacy_config,
        legacy_config_error=legacy_error,
        legacy_data_root=legacy_data_root,
        manifest_path=manifest_path,
        manifest=manifest,
        manifest_error=manifest_error,
        canonical_config_path=canonical_config_path,
        canonical_config=canonical_config,
        canonical_config_error=canonical_error,
        canonical_data_root=root / ".ledger" / "releaseledger" / "data",
        journal_paths=_journals(root),
    )
