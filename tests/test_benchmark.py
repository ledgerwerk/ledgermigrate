from __future__ import annotations

import os
from pathlib import Path

import pytest

from ledgermigrate.benchmark.recipes import choose_recipe, load_recipes
from ledgermigrate.benchmark.runner import _assert_paths, _case_environment


def test_case_environment_redirects_taskledger_user_mounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_home = tmp_path / "original-home"
    monkeypatch.setenv("HOME", str(original_home))
    monkeypatch.setenv("XDG_DATA_HOME", str(original_home / "data"))

    case_root = tmp_path / "case"
    env = _case_environment(case_root)

    home = case_root / "home"
    assert env["HOME"] == str(home)
    assert env["XDG_CONFIG_HOME"] == str(home / ".config")
    assert env["XDG_DATA_HOME"] == str(home / ".local" / "share")
    assert env["XDG_CACHE_HOME"] == str(home / ".cache")
    assert os.environ["HOME"] == str(original_home)
    assert os.environ["XDG_DATA_HOME"] == str(original_home / "data")


def test_contains_glob_assertions_check_external_task_and_event_data(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    task_path = (
        tmp_path
        / "ledger"
        / "taskledger"
        / "project-id"
        / "data"
        / "tasks"
        / "task-id"
        / "task.md"
    )
    event_path = (
        tmp_path
        / "home"
        / ".local"
        / "share"
        / "ledgerwerk"
        / "taskledger"
        / "project-id"
        / "logs"
        / "events"
        / "2026-01-01.ndjson"
    )
    task_path.parent.mkdir(parents=True)
    event_path.parent.mkdir(parents=True)
    task_path.write_text("Migration benchmark task\n", encoding="utf-8")
    event_path.write_text('{"event":"task.created"}\n', encoding="utf-8")

    _assert_paths(
        workspace,
        (
            (
                "contains-glob:../ledger/taskledger/*/data/tasks/*/task.md:"
                "Migration benchmark task"
            ),
            (
                "contains-glob:../home/.local/share/ledgerwerk/taskledger/*/"
                "logs/events/*.ndjson:task.created"
            ),
        ),
    )


def test_contains_glob_assertion_fails_without_matching_semantics(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    task_path = (
        tmp_path
        / "ledger"
        / "taskledger"
        / "project-id"
        / "data"
        / "tasks"
        / "task-id"
        / "task.md"
    )
    task_path.parent.mkdir(parents=True)
    task_path.write_text("Different task\n", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Benchmark assertion failed"):
        _assert_paths(
            workspace,
            (
                (
                    "contains-glob:../ledger/taskledger/*/data/tasks/*/task.md:"
                    "Migration benchmark task"
                ),
            ),
        )


def test_layout6_recipes_cover_supported_version_families() -> None:
    recipe_path = Path(__file__).resolve().parents[1] / "benchmarks" / "taskledger.toml"
    recipes = load_recipes(recipe_path)

    assert choose_recipe(recipes, "v0.7.0").name == "layout6-task-create-0.7"
    assert choose_recipe(recipes, "v0.7.8").name == "layout6-task-create-0.7"
    assert choose_recipe(recipes, "v0.8.0").name == "layout6-task-create-0.8"
    assert choose_recipe(recipes, "v0.8.6").name == "layout6-task-create-0.8"
    with pytest.raises(ValueError, match="Expected exactly one benchmark recipe"):
        choose_recipe(recipes, "v0.8.7")
