from __future__ import annotations

import glob
import json
import os
import shutil
import subprocess
import venv
from collections.abc import Iterable
from pathlib import Path
from typing import TextIO
from unittest.mock import patch

from ..engine import apply_plan, build_plan
from ..provider import ToolProvider
from ..registry import get_provider
from .git import add_worktree, remove_worktree
from .models import BenchmarkResult, Recipe


def _run(
    command: Iterable[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log: TextIO,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    rendered = [str(part) for part in command]
    log.write(f"$ {' '.join(rendered)}\n")
    log.flush()
    result = subprocess.run(
        rendered,
        check=False,
        cwd=cwd,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    log.write(result.stdout)
    log.write(f"[exit {result.returncode}]\n")
    log.flush()
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): {' '.join(rendered)}"
        )
    return result


def _run_doctor(
    provider: ToolProvider,
    *,
    cwd: Path,
    env: dict[str, str],
    log: TextIO,
) -> None:
    result = _run(provider.doctor_command, cwd=cwd, env=env, log=log)
    provider.validate_doctor_output(result.stdout)


def _venv_python(venv_root: Path) -> Path:
    if os.name == "nt":
        return venv_root / "Scripts" / "python.exe"
    return venv_root / "bin" / "python"


def _venv_bin(venv_root: Path) -> Path:
    return _venv_python(venv_root).parent


def _case_environment(case_root: Path) -> dict[str, str]:
    home = case_root / "home"
    home.mkdir(parents=True)
    env = os.environ.copy()
    env.update(
        {
            "PWD": str(case_root / "workspace"),
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
        }
    )
    return env


def _make_venv(path: Path, python_executable: str | None = None) -> Path:
    if python_executable is None:
        venv.EnvBuilder(with_pip=True, clear=True).create(path)
    else:
        subprocess.run(
            [python_executable, "-m", "venv", "--clear", str(path)], check=True
        )
    return _venv_python(path)


def _pip_install_command(
    python: Path,
    package: Path,
    wheelhouse: Path,
    extra_packages: tuple[str, ...] = (),
) -> list[str]:
    return [
        str(python),
        "-m",
        "pip",
        "install",
        "--disable-pip-version-check",
        "--no-index",
        "--find-links",
        str(wheelhouse.resolve()),
        str(package),
        *extra_packages,
    ]


def _assert_paths(workspace: Path, assertions: tuple[str, ...]) -> None:
    for expression in assertions:
        if expression.startswith("exists:"):
            path = workspace / expression.removeprefix("exists:")
            if not path.exists():
                raise RuntimeError(
                    f"Benchmark assertion failed: expected {path} to exist"
                )
        elif expression.startswith("contains:"):
            _, rel, needle = expression.split(":", 2)
            path = workspace / rel
            if needle not in path.read_text(encoding="utf-8"):
                raise RuntimeError(
                    f"Benchmark assertion failed: {path} does not contain {needle!r}"
                )
        elif expression.startswith("contains-glob:"):
            _, pattern, needle = expression.split(":", 2)
            matches = sorted(Path(path) for path in glob.glob(str(workspace / pattern)))
            if not any(
                path.is_file() and needle in path.read_text(encoding="utf-8")
                for path in matches
            ):
                raise RuntimeError(
                    "Benchmark assertion failed: no file matching "
                    f"{pattern!r} contains {needle!r}"
                )
        else:
            raise RuntimeError(f"Unknown benchmark assertion: {expression}")


def run_case(
    *,
    tool: str,
    tag: str,
    repo: Path,
    validator_repo: Path,
    recipe: Recipe,
    work_root: Path,
    wheelhouse: Path,
    keep: bool,
    python_executable: str | None = None,
) -> BenchmarkResult:
    if not wheelhouse.is_dir():
        raise ValueError(f"Benchmark wheelhouse is not a directory: {wheelhouse}")
    provider = get_provider(tool)
    case_root = work_root / tool / tag.replace("/", "_")
    source = case_root / "source"
    workspace = case_root / "workspace"
    old_venv = case_root / "old-venv"
    current_venv = case_root / "validator-venv"
    log_path = case_root / "benchmark.log"
    if case_root.exists():
        shutil.rmtree(case_root)
    case_root.mkdir(parents=True)

    case_env = _case_environment(case_root)
    try:
        add_worktree(repo, tag, source)
        workspace.mkdir()
        with log_path.open("w", encoding="utf-8") as log:
            old_python = _make_venv(old_venv, python_executable)
            _run(
                _pip_install_command(
                    old_python, source, wheelhouse, recipe.extra_packages
                ),
                cwd=case_root,
                env=os.environ.copy(),
                log=log,
            )
            old_env = case_env.copy()
            old_env["PATH"] = (
                str(_venv_bin(old_venv)) + os.pathsep + old_env.get("PATH", "")
            )
            for command in recipe.commands:
                _run(command, cwd=workspace, env=old_env, log=log)

            with patch.dict(os.environ, case_env):
                detection_before = provider.detect(workspace)
                log.write(
                    "detection_before="
                    + json.dumps(detection_before.to_dict(), sort_keys=True)
                    + "\n"
                )
                plan = build_plan(provider, workspace, dict(recipe.plan_inputs))
                log.write("plan=" + json.dumps(plan.to_dict(), sort_keys=True) + "\n")
                result = apply_plan(provider, plan)
                log.write(
                    "apply=" + json.dumps(result.to_dict(), sort_keys=True) + "\n"
                )
            validator_python = _make_venv(current_venv)
            _run(
                _pip_install_command(
                    validator_python, validator_repo.resolve(), wheelhouse
                ),
                cwd=case_root,
                env=os.environ.copy(),
                log=log,
            )
            validator_env = case_env.copy()
            validator_env["PATH"] = (
                str(_venv_bin(current_venv))
                + os.pathsep
                + validator_env.get("PATH", "")
            )
            _run_doctor(provider, cwd=workspace, env=validator_env, log=log)
            _assert_paths(workspace, recipe.assertions)
        status = "passed"
        message = "historical fixture migrated and current doctor passed"
    except Exception as exc:  # noqa: BLE001
        status = "failed"
        message = str(exc)
    finally:
        remove_worktree(repo, source)
        if not keep and status == "passed":
            # Preserve the log outside the disposable case before cleanup.
            final_log = work_root / tool / f"{tag.replace('/', '_')}.log"
            final_log.parent.mkdir(parents=True, exist_ok=True)
            if log_path.exists():
                shutil.copy2(log_path, final_log)
            shutil.rmtree(case_root, ignore_errors=True)
            log_path = final_log

    return BenchmarkResult(
        tool=tool,
        tag=tag,
        status=status,
        workspace=str(workspace),
        message=message,
        log_path=str(log_path),
    )
