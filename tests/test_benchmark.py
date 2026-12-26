from __future__ import annotations

import json
import os
import subprocess
import sys
from io import StringIO
from pathlib import Path
from textwrap import dedent

import pytest
from typer.testing import CliRunner

from ledgermigrate import cli
from ledgermigrate.benchmark.models import BenchmarkResult, TagPolicy
from ledgermigrate.benchmark.recipes import (
    choose_python_executable,
    choose_recipe,
    classify_tag,
    load_benchmark_catalog,
    load_builtin_recipes,
    load_recipes,
    load_recovery_fixtures,
    parse_python_rules,
)
from ledgermigrate.benchmark.runner import (
    _assert_paths,
    _case_environment,
    _make_venv,
    _pip_install_command,
    _run_doctor,
)
from ledgermigrate.registry import get_provider


def test_case_environment_redirects_taskledger_user_mounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_home = tmp_path / "original-home"
    monkeypatch.setenv("HOME", str(original_home))
    monkeypatch.setenv("XDG_DATA_HOME", str(original_home / "data"))

    case_root = tmp_path / "case"
    env = _case_environment(case_root)

    home = case_root / "home"
    assert env["PWD"] == str(case_root / "workspace")
    assert env["HOME"] == str(home)
    assert env["XDG_CONFIG_HOME"] == str(home / ".config")
    assert env["XDG_DATA_HOME"] == str(home / ".local" / "share")
    assert env["XDG_CACHE_HOME"] == str(home / ".cache")
    assert os.environ["HOME"] == str(original_home)
    assert os.environ["XDG_DATA_HOME"] == str(original_home / "data")


@pytest.mark.parametrize(
    ("tool", "doctor_result"),
    [
        ("taskledger", {"healthy": False}),
        ("releaseledger", {"ok": False}),
        (
            "archledger",
            {
                "schema": "archledger.doctor.v1",
                "errors": [],
                "state": "legacy",
                "initialized": False,
                "valid": False,
            },
        ),
    ],
)
def test_zero_exit_with_unhealthy_doctor_fails_benchmark(
    tool: str,
    doctor_result: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_run(
        command: tuple[str, ...], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            args=command,
            returncode=0,
            stdout=json.dumps({"ok": True, "result": doctor_result}),
        )

    monkeypatch.setattr("ledgermigrate.benchmark.runner._run", fake_run)

    with pytest.raises(RuntimeError, match="doctor reported"):
        _run_doctor(
            get_provider(tool),
            cwd=tmp_path,
            env={},
            log=StringIO(),
        )


@pytest.mark.parametrize(
    ("tool", "doctor_result"),
    [
        ("taskledger", {"healthy": True}),
        ("releaseledger", {"ok": True}),
        ("archledger", {"schema": "archledger.doctor.v1", "errors": []}),
    ],
)
def test_healthy_doctor_result_is_accepted(
    tool: str, doctor_result: dict[str, object]
) -> None:
    get_provider(tool).validate_doctor_output(json.dumps({"result": doctor_result}))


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


def test_recipe_plan_inputs_are_loaded(tmp_path: Path) -> None:
    catalog = tmp_path / "recipes.toml"
    catalog.write_text(
        dedent(
            """\
            [[recipe]]
            name = "legacy-layout"
            versions = "==0.1.0"
            commands = [["taskledger", "init"]]
            plan_inputs = { project_uuid = "00000000-0000-4000-8000-000000000001" }
            extra_packages = ["click"]
            """
        ),
        encoding="utf-8",
    )

    recipe = load_recipes(catalog)[0]

    assert recipe.plan_inputs == (
        ("project_uuid", "00000000-0000-4000-8000-000000000001"),
    )

    assert recipe.extra_packages == ("click",)


def test_builtin_recipes_match_checkout_overrides() -> None:
    benchmark_dir = Path(__file__).resolve().parents[1] / "benchmarks"
    for tool in ("taskledger", "releaseledger", "archledger"):
        checkout_catalog = benchmark_dir / f"{tool}.toml"
        assert load_builtin_recipes(tool) == load_recipes(checkout_catalog)
        assert (
            load_benchmark_catalog(tool)[1]
            == load_benchmark_catalog(tool, checkout_catalog)[1]
        )


def test_taskledger_release_support_policy_covers_known_classes() -> None:
    catalog = Path(__file__).resolve().parents[1] / "benchmarks" / "taskledger.toml"
    recipes, policies = load_benchmark_catalog("taskledger", catalog)

    early = classify_tag(policies, recipes, "v0.1.0")
    early_layout5 = classify_tag(policies, recipes, "v0.6.0")
    layout3_042 = classify_tag(policies, recipes, "v0.4.2")
    layout5 = classify_tag(policies, recipes, "v0.6.11")
    layout6 = classify_tag(policies, recipes, "v0.7.0")
    current = classify_tag(policies, recipes, "v0.8.7")

    assert early.status == "migrate"
    assert early.recipe is not None
    assert early.recipe.name == "premeta-layout2-task-create-0.1"
    assert early.format_family == "taskledger:layout-2"
    assert early_layout5.status == "migrate"
    assert early_layout5.recipe is not None
    assert early_layout5.recipe.name == "layout5-data-index-task-create-0.6"
    assert early_layout5.format_family == "taskledger:layout-5-data-index-only"
    assert layout3_042.status == "migrate"
    assert layout3_042.recipe is not None
    assert layout3_042.recipe.name == "premeta-layout3-task-create-0.4.2"
    assert layout5.status == "migrate"
    assert layout5.recipe is not None
    assert layout5.recipe.name == "layout5-task-create-0.6"
    assert layout5.format_family == "taskledger:layout-5"
    assert layout6.status == "migrate"
    assert layout6.recipe is not None
    assert layout6.recipe.name == "layout6-task-create-0.7"
    assert current.status == "current"
    assert current.format_family == "taskledger:layout-7"
    with pytest.raises(ValueError, match="explicit benchmark policy"):
        classify_tag(policies, recipes, "v0.8.8")


def test_infrastructure_unsupported_tag_policy_serializes_explicitly() -> None:
    policy = TagPolicy(
        specifier="==1.0",
        status="infrastructure_unsupported",
        reason="Required interpreter is unavailable.",
    )

    support = classify_tag((policy,), (), "v1.0")

    assert support.to_dict() == {
        "tag": "v1.0",
        "status": "infrastructure_unsupported",
        "recipe": None,
        "format_family": None,
        "reason": "Required interpreter is unavailable.",
    }


def test_python_override_selection_is_version_bound() -> None:
    rules = parse_python_rules(
        [">=0.6,<0.7=/opt/python3.10/bin/python", "==0.8.6=python3.11"]
    )

    assert choose_python_executable(rules, "v0.6.11") == "/opt/python3.10/bin/python"
    assert choose_python_executable(rules, "v0.8.6") == "python3.11"
    assert choose_python_executable(rules, "v0.8.7") is None
    with pytest.raises(ValueError, match="at most one Python override"):
        choose_python_executable(
            parse_python_rules([">=0.7,<0.9=python3.11", "==0.8.6=python3.12"]),
            "v0.8.6",
        )


def test_selected_interpreter_creates_venv_and_pip_is_offline(tmp_path: Path) -> None:
    interpreter = _make_venv(tmp_path / "venv", sys.executable)
    command = _pip_install_command(
        interpreter, tmp_path / "source", tmp_path, ("click",)
    )

    assert interpreter.is_file()
    assert "--no-index" in command
    assert command[command.index("--find-links") + 1] == str(tmp_path.resolve())
    assert command[-1] == "click"


def test_benchmark_tags_json_includes_tag_support_classifications(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        cli,
        "release_tags",
        lambda _repo: ("v0.1.0", "v0.6.0", "v0.6.11", "v0.7.0", "v0.8.7", "v0.8.8"),
    )

    result = CliRunner().invoke(
        cli.app,
        [
            "benchmark",
            "tags",
            "--tool",
            "taskledger",
            "--repo",
            str(tmp_path),
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    statuses = {row["tag"]: row["status"] for row in payload["classifications"]}
    assert statuses == {
        "v0.1.0": "migrate",
        "v0.6.0": "migrate",
        "v0.6.11": "migrate",
        "v0.7.0": "migrate",
        "v0.8.7": "current",
        "v0.8.8": "missing_policy",
    }


def test_benchmark_all_reports_every_policy_classification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        cli,
        "release_tags",
        lambda _repo: ("v0.6.0", "v0.7.0", "v0.8.7"),
    )
    monkeypatch.setattr(
        cli,
        "run_case",
        lambda **kwargs: BenchmarkResult(
            tool=kwargs["tool"],
            tag=kwargs["tag"],
            status="passed",
            workspace=str(tmp_path),
            message="doctor and assertions passed",
            log_path=str(tmp_path / "benchmark.log"),
        ),
    )

    result = CliRunner().invoke(
        cli.app,
        [
            "benchmark",
            "all",
            "--tool",
            "taskledger",
            "--repo",
            str(tmp_path),
            "--validator-repo",
            str(tmp_path),
            "--wheelhouse",
            str(tmp_path),
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["total"] == 3
    assert payload["passed"] == 3
    assert payload["failed"] == 0
    assert [row["status"] for row in payload["results"]] == [
        "passed",
        "passed",
        "current",
    ]
    assert payload["results"][0]["classification"]["status"] == "migrate"
    assert (
        payload["results"][0]["classification"]["recipe"]
        == "layout5-data-index-task-create-0.6"
    )
    assert payload["results"][1]["classification"]["status"] == "migrate"
    assert (
        payload["results"][1]["classification"]["recipe"] == "layout6-task-create-0.7"
    )


def test_benchmark_run_reports_unavailable_python_as_infrastructure_gap(
    tmp_path: Path,
) -> None:
    result = CliRunner().invoke(
        cli.app,
        [
            "benchmark",
            "run",
            "--tool",
            "taskledger",
            "--repo",
            str(tmp_path),
            "--validator-repo",
            str(tmp_path),
            "--tag",
            "v0.7.0",
            "--wheelhouse",
            str(tmp_path),
            "--python-for",
            ">=0.7,<0.8=/unavailable/python",
            "--json",
        ],
    )

    assert result.exit_code == 1, result.output
    payload = json.loads(result.output)
    assert payload["status"] == "infrastructure_unsupported"
    assert payload["classification"]["status"] == "infrastructure_unsupported"
    assert "/unavailable/python" in payload["message"]


def test_installed_wheel_loads_recipes_outside_source_directory(
    tmp_path: Path,
) -> None:
    project_root = Path(__file__).resolve().parents[1]
    wheelhouse = tmp_path / "wheels"
    wheelhouse.mkdir()
    build = subprocess.run(
        [
            sys.executable,
            "-m",
            "build",
            "--wheel",
            "--no-isolation",
            "--outdir",
            str(wheelhouse),
        ],
        cwd=project_root,
        check=False,
        capture_output=True,
        text=True,
    )
    assert build.returncode == 0, build.stdout + build.stderr
    wheel = next(wheelhouse.glob("*.whl"))
    target = tmp_path / "installed"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-deps",
            "--no-index",
            "--target",
            str(target),
            str(wheel),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(target)
    code = dedent(
        """
        from pathlib import Path
        import sys
        from types import SimpleNamespace
        from typer.testing import CliRunner
        import ledgermigrate
        import ledgermigrate.cli as cli

        assert Path(ledgermigrate.__file__).resolve().is_relative_to(
            Path(sys.argv[1])
        )
        captured = {}

        def fake_run_case(**kwargs):
            captured["recipe"] = kwargs["recipe"].name
            captured["wheelhouse"] = kwargs["wheelhouse"]
            captured["python_executable"] = kwargs["python_executable"]
            return SimpleNamespace(
                tool=kwargs["tool"],
                tag=kwargs["tag"],
                status="passed",
                workspace=".",
                message="ok",
                log_path=None,
            )

        cli.run_case = fake_run_case
        result = CliRunner().invoke(
            cli.app,
            [
                "benchmark",
                "run",
                "--tool",
                "taskledger",
                "--repo",
                ".",
                "--validator-repo",
                ".",
                "--tag",
                "v0.8.6",
                "--wheelhouse",
                ".",
                "--python-for",
                f"==0.8.6={sys.executable}",
                "--json",
            ],
        )
        assert result.exit_code == 0, result.output
        assert captured["recipe"] == "layout6-task-create-0.8"
        assert captured["wheelhouse"] == Path(".").resolve()
        assert captured["python_executable"] == sys.executable
        print(captured["recipe"])
        """
    )
    selected = subprocess.run(
        [sys.executable, "-c", code, str(target)],
        cwd=unrelated,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert selected.stdout.strip() == "layout6-task-create-0.8"


def test_taskledger_recovery_catalog_covers_release_readiness_states() -> None:
    fixtures = load_recovery_fixtures("taskledger")
    by_name = {fixture.name: fixture for fixture in fixtures}

    assert len(fixtures) == 11
    assert by_name["receipt-relationship-active-rebind"].expected == "apply"
    assert by_name["grouped-event-attribution-v2"].assertions == (
        "event_group_coverage",
        "event_map_provenance",
        "source_bytes",
    )
    assert by_name["ambiguous-relationship-blocks"].blocker == (
        "ambiguous_task_alias_reference"
    )
    assert by_name["stale-event-map-blocks"].expected == "block"
    assert by_name["bundle-metadata-interruption-resumes"].expected == "resume"
    assert by_name["corrupted-backup-blocks-recovery"].blocker == (
        "TASKLEDGER_LAYOUT7_ROLLBACK_FAILED"
    )
    binding_repair = by_name["completed-receipt-binding-repair"]
    assert binding_repair.scenario == "completed_binding_repair"
    assert binding_repair.expected == "apply"
    assert "ledgermigrate_verify" in binding_repair.assertions
    assert "storage_validate" in binding_repair.assertions
    assert "idempotent_apply" in binding_repair.assertions
    assert all(fixture.synthetic_reason for fixture in fixtures)


def test_benchmark_recovery_command_runs_the_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: dict[str, object] = {}

    def fake_run_recovery_suite(**kwargs: object) -> tuple[BenchmarkResult, ...]:
        captured.update(kwargs)
        return (
            BenchmarkResult(
                tool="taskledger",
                tag="receipt-relationship-active-rebind",
                status="passed",
                workspace=str(tmp_path / "workspace"),
                message="recovery fixture passed",
                log_path=str(tmp_path / "fixture.log"),
            ),
        )

    monkeypatch.setattr(cli, "run_recovery_suite", fake_run_recovery_suite)
    result = CliRunner().invoke(
        cli.app,
        [
            "benchmark",
            "recovery",
            "--tool",
            "taskledger",
            "--validator-repo",
            ".",
            "--wheelhouse",
            ".",
            "--work-root",
            str(tmp_path / "bench"),
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    assert captured["tool"] == "taskledger"
    assert captured["validator_repo"] == Path.cwd()
    assert captured["work_root"] == (tmp_path / "bench").resolve()
    assert captured["wheelhouse"] == Path.cwd()
    assert json.loads(result.output)[0]["fixture"] == (
        "receipt-relationship-active-rebind"
    )
