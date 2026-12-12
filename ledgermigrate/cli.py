from __future__ import annotations

import json
from pathlib import Path

import typer

from . import __version__
from .benchmark.git import release_tags
from .benchmark.recipes import choose_recipe, load_recipes
from .benchmark.runner import run_case
from .engine import apply_plan, build_plan, inspect
from .errors import LedgerMigrateError
from .io import read_plan, write_json
from .registry import get_provider, provider_names

app = typer.Typer(
    no_args_is_help=True, help="Migrate Ledgerwerk storage to current formats."
)
benchmark_app = typer.Typer(
    no_args_is_help=True, help="Historical release migration benchmark lab."
)
app.add_typer(benchmark_app, name="benchmark")


def _emit(value: object, as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False))
    else:
        if isinstance(value, dict):
            for key, item in value.items():
                typer.echo(f"{key}: {item}")
        else:
            typer.echo(str(value))


def _parse_plan_inputs(values: list[str], input_files: list[str]) -> dict[str, object]:
    inputs: dict[str, object] = {}
    for item in values:
        key, separator, value = item.partition("=")
        if not separator or not key or not value:
            raise LedgerMigrateError(
                "Plan inputs must use KEY=VALUE syntax.",
                code="LEDGERMIGRATE_INVALID_PLAN_INPUT",
                details={"input": item},
            )
        if key in inputs:
            raise LedgerMigrateError(
                f"Plan input {key!r} was provided more than once.",
                code="LEDGERMIGRATE_DUPLICATE_PLAN_INPUT",
                details={"key": key},
            )
        inputs[key] = value
    for item in input_files:
        key, separator, value = item.partition("=")
        if not separator or not key or not value:
            raise LedgerMigrateError(
                "Plan file inputs must use KEY=PATH syntax.",
                code="LEDGERMIGRATE_INVALID_PLAN_INPUT",
                details={"input_file": item},
            )
        if key in inputs:
            raise LedgerMigrateError(
                f"Plan input {key!r} was provided more than once.",
                code="LEDGERMIGRATE_DUPLICATE_PLAN_INPUT",
                details={"key": key},
            )
        inputs[key] = str(Path(value).expanduser())
    return inputs


def _emit_error(error: LedgerMigrateError, as_json: bool) -> None:
    if as_json:
        _emit({"ok": False, "error": error.to_dict()}, True)
        return
    typer.echo(f"{error.code}: {error}", err=True)
    for remediation in error.remediation:
        typer.echo(f"Remediation: {remediation}", err=True)


def _normalize_error(error: Exception, code: str) -> LedgerMigrateError:
    if isinstance(error, LedgerMigrateError):
        return error
    return LedgerMigrateError(str(error), code=code)


@app.callback()
def root_callback(
    version: bool = typer.Option(False, "--version", help="Print version and exit."),
) -> None:
    if version:
        typer.echo(__version__)
        raise typer.Exit(0)


@app.command("providers")
def providers_command(as_json: bool = typer.Option(False, "--json")) -> None:
    rows = []
    for name in provider_names():
        provider = get_provider(name)
        rows.append(
            {
                "tool": name,
                "current_format": provider.current_format,
                "doctor_command": list(provider.doctor_command),
                "steps": [step.to_dict() for step in provider.steps()],
            }
        )
    _emit({"providers": rows}, as_json)


@app.command("inspect")
def inspect_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        result = inspect(get_provider(tool), project)
        _emit(result.to_dict(), as_json)
    except (LedgerMigrateError, KeyError) as exc:
        _emit_error(
            _normalize_error(exc, "LEDGERMIGRATE_UNKNOWN_TOOL"),
            as_json,
        )
        raise typer.Exit(2) from exc


@app.command("plan")
def plan_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    output: Path | None = typer.Option(None, "--output"),  # noqa: B008
    input_values: list[str] = typer.Option(  # noqa: B008
        [], "--input", help="Provider input as KEY=VALUE."
    ),
    input_files: list[str] = typer.Option(  # noqa: B008
        [], "--input-file", help="Provider file input as KEY=PATH."
    ),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        inputs = _parse_plan_inputs(input_values, input_files)
        plan = build_plan(get_provider(tool), project, inputs=inputs)
        payload = plan.to_dict()
        if output is not None:
            write_json(output, payload)
        _emit(payload, as_json)
        if plan.blockers:
            raise typer.Exit(3)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc
    except KeyError as exc:
        error = LedgerMigrateError(
            str(exc), code="LEDGERMIGRATE_UNKNOWN_TOOL", details={"tool": str(exc)}
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc


@app.command("attribution-template")
def attribution_template_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    output: Path = typer.Option(..., "--output"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        result = get_provider(tool).write_attribution_template(project, output)
        _emit({"ok": True, **result}, as_json)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc
    except KeyError as exc:
        error = LedgerMigrateError(
            str(exc), code="LEDGERMIGRATE_UNKNOWN_TOOL", details={"tool": str(exc)}
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc


@app.command("apply")
def apply_command(
    plan_path: Path = typer.Option(..., "--plan"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        plan = read_plan(plan_path)
        provider = get_provider(plan.tool)
        result = apply_plan(provider, plan)
        _emit(result.to_dict(), as_json)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc


@app.command("verify")
def verify_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        provider = get_provider(tool)
        detection = provider.verify_local(project.resolve())
        payload = detection.to_dict()
        payload["doctor_command"] = list(provider.doctor_command)
        _emit(payload, as_json)
        if detection.status != "current":
            raise typer.Exit(3)
    except (LedgerMigrateError, KeyError) as exc:
        _emit_error(
            _normalize_error(exc, "LEDGERMIGRATE_UNKNOWN_TOOL"),
            as_json,
        )
        raise typer.Exit(2) from exc


@benchmark_app.command("tags")
def benchmark_tags_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    get_provider(tool)
    tags = release_tags(repo.resolve())
    _emit({"tool": tool, "tags": list(tags)}, as_json)


@benchmark_app.command("run")
def benchmark_run_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    validator_repo: Path = typer.Option(..., "--validator-repo"),  # noqa: B008
    tag: str = typer.Option(..., "--tag"),
    recipes: Path | None = typer.Option(None, "--recipes"),  # noqa: B008
    work_root: Path = typer.Option(Path(".ledgermigrate-bench"), "--work-root"),  # noqa: B008
    keep: bool = typer.Option(False, "--keep"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        get_provider(tool)
        recipe_file = recipes or Path("benchmarks") / f"{tool}.toml"
        loaded = load_recipes(recipe_file)
        recipe = choose_recipe(loaded, tag)
        result = run_case(
            tool=tool,
            tag=tag,
            repo=repo.resolve(),
            validator_repo=validator_repo.resolve(),
            recipe=recipe,
            work_root=work_root.resolve(),
            keep=keep,
        )
        _emit(
            {
                "tool": result.tool,
                "tag": result.tag,
                "status": result.status,
                "workspace": result.workspace,
                "message": result.message,
                "log_path": result.log_path,
            },
            as_json,
        )
        if result.status != "passed":
            raise typer.Exit(1)
    except (LedgerMigrateError, KeyError, ValueError, OSError) as exc:
        _emit_error(
            _normalize_error(exc, "LEDGERMIGRATE_BENCHMARK_FAILED"),
            as_json,
        )
        raise typer.Exit(2) from exc


@benchmark_app.command("all")
def benchmark_all_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    validator_repo: Path = typer.Option(..., "--validator-repo"),  # noqa: B008
    recipes: Path | None = typer.Option(None, "--recipes"),  # noqa: B008
    work_root: Path = typer.Option(Path(".ledgermigrate-bench"), "--work-root"),  # noqa: B008
    keep: bool = typer.Option(False, "--keep"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """Run every local v* release tag and report recipe/migration/doctor failures."""
    try:
        get_provider(tool)
        recipe_file = recipes or Path("benchmarks") / f"{tool}.toml"
        loaded = load_recipes(recipe_file)
        tags = release_tags(repo.resolve())
        rows: list[dict[str, object]] = []
        failed = 0
        for tag in tags:
            try:
                recipe = choose_recipe(loaded, tag)
            except ValueError as exc:
                failed += 1
                rows.append(
                    {
                        "tool": tool,
                        "tag": tag,
                        "status": "missing_recipe",
                        "message": str(exc),
                        "log_path": None,
                    }
                )
                continue
            result = run_case(
                tool=tool,
                tag=tag,
                repo=repo.resolve(),
                validator_repo=validator_repo.resolve(),
                recipe=recipe,
                work_root=work_root.resolve(),
                keep=keep,
            )
            if result.status != "passed":
                failed += 1
            rows.append(
                {
                    "tool": result.tool,
                    "tag": result.tag,
                    "status": result.status,
                    "message": result.message,
                    "log_path": result.log_path,
                }
            )
        payload = {
            "tool": tool,
            "total": len(rows),
            "passed": sum(1 for row in rows if row["status"] == "passed"),
            "failed": failed,
            "results": rows,
        }
        _emit(payload, as_json)
        if failed:
            raise typer.Exit(1)
    except (LedgerMigrateError, KeyError, ValueError, OSError) as exc:
        _emit_error(
            _normalize_error(exc, "LEDGERMIGRATE_BENCHMARK_FAILED"),
            as_json,
        )
        raise typer.Exit(2) from exc
