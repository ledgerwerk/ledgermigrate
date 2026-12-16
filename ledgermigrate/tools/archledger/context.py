from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..common import read_toml


@dataclass(frozen=True, slots=True)
class LegacyCandidate:
    config_path: Path
    data_root: Path | None
    config: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class ArchledgerContext:
    project_root: Path
    manifest_path: Path
    manifest: dict[str, Any] | None
    canonical_config_path: Path
    canonical_data_root: Path
    legacy_candidates: tuple[LegacyCandidate, ...]


def _legacy_data_root(
    project_root: Path,
    config_path: Path,
    config: dict[str, Any] | None,
) -> Path | None:
    if config is None:
        return None
    directory = config.get("archledger_dir")
    if not isinstance(directory, str) or not directory:
        return None
    nested_config = (
        config_path.name == "archledger.toml"
        and config_path.parent.name == "arch"
        and config_path.parent.parent.name == ".ledger"
    )
    base = config_path.parent if nested_config else project_root
    raw_path = Path(directory)
    candidate = raw_path if raw_path.is_absolute() else base / raw_path
    lexical = Path(os.path.abspath(candidate))
    try:
        lexical.relative_to(project_root)
    except ValueError:
        return None
    return lexical


def discover_archledger_context(project_root: Path) -> ArchledgerContext:
    root = project_root.resolve()
    manifest_path = root / ".ledger" / "ledger.toml"
    canonical_root = root / ".ledger" / "archledger"
    config_paths = (
        root / ".archledger.toml",
        root / "archledger.toml",
        root / ".ledger" / "arch" / "archledger.toml",
    )
    candidates: list[LegacyCandidate] = []
    for config_path in config_paths:
        if not config_path.is_file():
            continue
        config = read_toml(config_path)
        candidates.append(
            LegacyCandidate(
                config_path=config_path,
                data_root=_legacy_data_root(root, config_path, config),
                config=config,
            )
        )
    return ArchledgerContext(
        project_root=root,
        manifest_path=manifest_path,
        manifest=read_toml(manifest_path),
        canonical_config_path=canonical_root / "config.toml",
        canonical_data_root=canonical_root / "data",
        legacy_candidates=tuple(candidates),
    )
