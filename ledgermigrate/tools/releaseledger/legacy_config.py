from __future__ import annotations

import hashlib
from collections.abc import Mapping, MutableMapping
from pathlib import Path
from typing import Any

import tomlkit
import tomllib

from ...errors import PlanError

_TOP_LEVEL = frozenset(
    {
        "config_version",
        "ledger_ref",
        "ledger_parent_ref",
        "ledger_branch_guard",
        "ledger",
        "release",
        "changelog",
        "git",
        "ledger_code",
    }
)
_LEDGER = frozenset({"code"})
_RELEASE = frozenset({"default_changelog", "default_status", "allow_dirty_worktree"})
_CHANGELOG = frozenset(
    {
        "output",
        "header",
        "body",
        "footer",
        "trim",
        "render_always",
        "postprocessors",
        "standard",
        "group_mode",
        "link_references",
        "repository_url",
        "tag_prefix",
        "compare_url_template",
        "release_url_template",
        "preamble",
        "semver",
        "unreleased",
        "templates",
        "github_attribution",
        "github_whats_changed",
        "github_new_contributors",
        "github_full_compare",
        "github_duplicate_categorized_entries",
        "generated_notice",
        "generated_notice_text",
        "generated_sentinel",
    }
)
_GIT = frozenset(
    {
        "enabled",
        "tag_creation",
        "default_base",
        "default_head",
        "previous_tag_patterns",
        "include_merges",
        "require_clean_worktree",
        "max_commits",
        "max_diff_chars_per_commit",
        "candidate_status",
    }
)


def parse_legacy_config(path: Path) -> dict[str, Any]:
    try:
        value = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise PlanError(
            f"Legacy Releaseledger config is invalid: {exc}",
            code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
            details={"path": str(path)},
        ) from exc
    if not isinstance(value, dict) or value.get("config_version") != 1:
        raise PlanError(
            "Only Releaseledger legacy config_version = 1 is supported.",
            code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
            details={
                "path": str(path),
                "config_version": value.get("config_version")
                if isinstance(value, dict)
                else None,
            },
        )
    return value


def _copy_allowed(source: object, allowed: frozenset[str]) -> dict[str, Any]:
    if not isinstance(source, Mapping):
        return {}
    return {str(key): value for key, value in source.items() if key in allowed}


def transform_legacy_config(legacy: Mapping[str, Any]) -> dict[str, Any]:
    if legacy.get("config_version") != 1:
        raise PlanError(
            "Only Releaseledger legacy config_version = 1 is supported.",
            code="RELEASELEDGER_LEGACY_SOURCE_INVALID",
        )
    data: dict[str, Any] = {"config_version": 2}
    for key in ("ledger_ref", "ledger_parent_ref", "ledger_branch_guard"):
        if key in legacy:
            data[key] = legacy[key]
    ledger = _copy_allowed(legacy.get("ledger"), _LEDGER)
    code = legacy.get("ledger_code")
    if isinstance(code, str) and code and "code" not in ledger:
        ledger["code"] = code
    if ledger:
        data["ledger"] = ledger
    for section, allowed in (
        ("release", _RELEASE),
        ("changelog", _CHANGELOG),
        ("git", _GIT),
    ):
        data[section] = _copy_allowed(legacy.get(section), allowed)

    changelog = data["changelog"]
    for key, value in legacy.items():
        if key.startswith("changelog_") and key != "changelog_standard":
            subkey = key.removeprefix("changelog_")
            if subkey in _CHANGELOG:
                changelog.setdefault(subkey, value)
    if "changelog_standard" in legacy:
        changelog.setdefault("standard", legacy["changelog_standard"])
    git = data["git"]
    for key, value in legacy.items():
        if key.startswith("git_"):
            subkey = key.removeprefix("git_")
            if subkey in _GIT:
                git.setdefault(subkey, value)
    if not changelog:
        data.pop("changelog")
    if not git:
        data.pop("git")
    if not data.get("ledger"):
        data.pop("ledger", None)
    for key in set(data) - _TOP_LEVEL:
        data.pop(key, None)
    return data


def merge_canonical_config(
    legacy_v2: Mapping[str, Any], canonical: Mapping[str, Any] | None
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    merged = dict(canonical or {})
    changes: list[dict[str, str]] = []
    for key, value in legacy_v2.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            section = dict(merged[key])
            for subkey, subvalue in value.items():
                if subkey in section and section[subkey] != subvalue:
                    changes.append(
                        {"field": f"{key}.{subkey}", "source": "legacy-conflict"}
                    )
                section[subkey] = subvalue
            merged[key] = section
        else:
            if key in merged and merged[key] != value:
                changes.append({"field": key, "source": "legacy-conflict"})
            merged[key] = value
    merged["config_version"] = 2
    for obsolete in (
        "releaseledger_dir",
        "releaseledger_dir_policy",
        "ledger_next_entry_number",
        "ledger_code",
    ):
        merged.pop(obsolete, None)
    ledger = merged.get("ledger")
    if isinstance(ledger, MutableMapping):
        ledger.pop("name", None)
    return merged, changes


def render_config(data: Mapping[str, Any]) -> str:
    document = tomlkit.document()
    for key, value in data.items():
        if isinstance(value, Mapping):
            section = tomlkit.table()
            for subkey, subvalue in value.items():
                section.add(str(subkey), subvalue)
            document.add(str(key), section)
        else:
            document.add(str(key), value)
    return tomlkit.dumps(document)


def config_fingerprint(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
