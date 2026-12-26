from __future__ import annotations

import json
import shutil
from pathlib import Path

import typer

from . import __version__
from .benchmark.git import release_tags
from .benchmark.models import PythonRule, TagSupport
from .benchmark.recipes import (
    choose_python_executable,
    choose_recipe,
    classify_tag,
    load_benchmark_catalog,
    parse_python_rules,
)
from .benchmark.recovery import run_recovery_suite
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
cleanup_app = typer.Typer(
    no_args_is_help=True, help="Reviewed cleanup of retained legacy sources."
)
app.add_typer(cleanup_app, name="cleanup")
journal_app = typer.Typer(
    no_args_is_help=True, help="Releaseledger failed-journal recovery."
)
app.add_typer(journal_app, name="journal")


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


@app.command("lock-resolution-template")
def lock_resolution_template_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    output: Path = typer.Option(..., "--output"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        template = get_provider(tool).build_lock_resolution_template(project)
        write_json(output, template)
        _emit({"ok": True, "output": str(output), "template": template}, as_json)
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


@app.command("recovery-plan")
def recovery_plan_command(
    migration_plan_path: Path = typer.Option(..., "--migration-plan"),  # noqa: B008
    output: Path | None = typer.Option(None, "--output"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        migration_plan = read_plan(migration_plan_path)
        provider = get_provider(migration_plan.tool)
        payload = provider.build_recovery_plan(migration_plan)
        if output is not None:
            write_json(output, payload)
        _emit(payload, as_json)
        if payload.get("blockers"):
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


@app.command("apply-recovery")
def apply_recovery_command(
    recovery_plan_path: Path = typer.Option(..., "--plan"),  # noqa: B008
    migration_plan_path: Path = typer.Option(..., "--migration-plan"),  # noqa: B008
    accept_backup_drift: bool = typer.Option(
        False,
        "--accept-backup-drift",
        help="Explicitly accept recorded drift in original backup evidence.",
    ),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        recovery_plan = json.loads(recovery_plan_path.read_text(encoding="utf-8"))
        if not isinstance(recovery_plan, dict):
            raise LedgerMigrateError(
                "Recovery plan must be a JSON object.",
                code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
            )
        migration_plan = read_plan(migration_plan_path)
        provider = get_provider(migration_plan.tool)
        drift = [
            item
            for item in recovery_plan.get("backup_evidence", [])
            if isinstance(item, dict)
            and item.get("status") not in {"verified", "missing_empty"}
        ]
        if (
            drift
            and not accept_backup_drift
            and recovery_plan.get("status") != "current"
        ):
            raise LedgerMigrateError(
                "Original backups have recorded drift. Review the plan and rerun with "
                "--accept-backup-drift to authorize binding/index recovery.",
                code="TASKLEDGER_LAYOUT7_BACKUP_DRIFT_REVIEW_REQUIRED",
                details={"backup_evidence": drift},
            )
        result = provider.apply_recovery_plan(
            recovery_plan, migration_plan, accept_backup_drift=accept_backup_drift
        )
        _emit(result, as_json)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc
    except (OSError, json.JSONDecodeError) as exc:
        error = LedgerMigrateError(
            f"Unable to read recovery plan: {exc}",
            code="TASKLEDGER_LAYOUT7_RECOVERY_PLAN_INVALID",
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc
    except KeyError as exc:
        error = LedgerMigrateError(
            str(exc), code="LEDGERMIGRATE_UNKNOWN_TOOL", details={"tool": str(exc)}
        )
        _emit_error(error, as_json)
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


@journal_app.command("inspect")
def journal_inspect_command(
    tool: str = typer.Option("releaseledger", "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = get_provider(tool).inspect_journals(project)
        _emit(dict(payload), as_json)
        if payload.get("failed_journal_count", 0):
            raise typer.Exit(3)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc


@journal_app.command("plan")
def journal_plan_command(
    tool: str = typer.Option("releaseledger", "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    root_map: Path | None = typer.Option(None, "--root-map"),  # noqa: B008
    output: Path | None = typer.Option(None, "--output"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        inputs = {} if root_map is None else {"root_map": str(root_map.expanduser())}
        payload = dict(
            get_provider(tool).build_journal_recovery_plan(
                project_root=project, inputs=inputs
            )
        )
        if output is not None:
            write_json(output, payload)
        _emit(payload, as_json)
        if payload.get("blockers"):
            raise typer.Exit(3)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc


@journal_app.command("apply")
def journal_apply_command(
    plan_path: Path = typer.Option(..., "--plan"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = json.loads(plan_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise LedgerMigrateError(
                "Journal plan must be a JSON object.",
                code="RELEASELEDGER_JOURNAL_INVALID",
            )
        result = get_provider(
            str(payload.get("tool", "releaseledger"))
        ).apply_journal_recovery_plan(payload)
        _emit(dict(result), as_json)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc
    except (OSError, json.JSONDecodeError) as exc:
        error = LedgerMigrateError(
            f"Unable to read journal plan: {exc}", code="RELEASELEDGER_JOURNAL_INVALID"
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc


@journal_app.command("verify")
def journal_verify_command(
    tool: str = typer.Option("releaseledger", "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = get_provider(tool).verify_journal_recovery(project)
        _emit(payload, as_json)
        if not payload.get("recovery_resolved", False):
            raise typer.Exit(3)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc


@cleanup_app.command("plan")
def cleanup_plan_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    migration_receipt: Path = typer.Option(..., "--receipt"),  # noqa: B008
    output: Path | None = typer.Option(None, "--output"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = dict(
            get_provider(tool).build_cleanup_plan(
                project_root=project,
                migration_receipt=migration_receipt,
                inputs={},
            )
        )
        if output is not None:
            write_json(output, payload)
        _emit(payload, as_json)
        if payload.get("blockers"):
            raise typer.Exit(3)
    except (LedgerMigrateError, KeyError) as exc:
        _emit_error(_normalize_error(exc, "LEDGERMIGRATE_CLEANUP_UNSUPPORTED"), as_json)
        raise typer.Exit(2) from exc


@cleanup_app.command("apply")
def cleanup_apply_command(
    plan_path: Path = typer.Option(..., "--plan"),  # noqa: B008
    confirmation: str = typer.Option(..., "--confirm-source-removal"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = json.loads(plan_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise LedgerMigrateError(
                "Cleanup plan must be a JSON object.",
                code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
            )
        result = get_provider(str(payload.get("tool", ""))).apply_cleanup_plan(
            payload,
            confirmation=confirmation,
        )
        _emit(dict(result), as_json)
    except LedgerMigrateError as exc:
        _emit_error(exc, as_json)
        raise typer.Exit(2) from exc
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        error = LedgerMigrateError(
            f"Unable to read cleanup plan: {exc}",
            code="LEDGERMIGRATE_CLEANUP_RECEIPT_REQUIRED",
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc
    except KeyError as exc:
        error = LedgerMigrateError(
            str(exc),
            code="LEDGERMIGRATE_UNKNOWN_TOOL",
            details={"tool": str(exc)},
        )
        _emit_error(error, as_json)
        raise typer.Exit(2) from exc


@cleanup_app.command("verify")
def cleanup_verify_command(
    tool: str = typer.Option(..., "--tool"),
    project: Path = typer.Option(Path("."), "--project"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        payload = get_provider(tool).verify_cleanup(project)
        _emit(payload, as_json)
        if not payload.get("ok", False):
            raise typer.Exit(3)
    except (LedgerMigrateError, KeyError) as exc:
        _emit_error(_normalize_error(exc, "LEDGERMIGRATE_CLEANUP_UNSUPPORTED"), as_json)
        raise typer.Exit(2) from exc


def _python_override_for_tag(
    python_rules: tuple[PythonRule, ...], tag: str
) -> tuple[str | None, str | None]:
    executable = choose_python_executable(python_rules, tag)
    if executable is not None and shutil.which(executable) is None:
        return None, f"Configured Python executable is unavailable: {executable}"
    return executable, None


@benchmark_app.command("tags")
def benchmark_tags_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    recipes: Path | None = typer.Option(None, "--recipes"),  # noqa: B008
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    get_provider(tool)
    loaded, policies = load_benchmark_catalog(tool, recipes)
    tags = release_tags(repo.resolve())
    payload: dict[str, object] = {"tool": tool, "tags": list(tags)}
    if policies:
        classifications: list[dict[str, object]] = []
        for tag in tags:
            try:
                support = classify_tag(policies, loaded, tag)
            except ValueError as exc:
                classifications.append(
                    {"tag": tag, "status": "missing_policy", "reason": str(exc)}
                )
            else:
                classifications.append(support.to_dict())
        payload["classifications"] = classifications
    _emit(payload, as_json)


@benchmark_app.command("run")
def benchmark_run_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    validator_repo: Path = typer.Option(..., "--validator-repo"),  # noqa: B008
    tag: str = typer.Option(..., "--tag"),
    wheelhouse: Path = typer.Option(..., "--wheelhouse"),  # noqa: B008
    recipes: Path | None = typer.Option(None, "--recipes"),  # noqa: B008
    python_for: list[str] = typer.Option([], "--python-for"),  # noqa: B008
    work_root: Path = typer.Option(Path(".ledgermigrate-bench"), "--work-root"),  # noqa: B008
    keep: bool = typer.Option(False, "--keep"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    try:
        get_provider(tool)
        loaded, policies = load_benchmark_catalog(tool, recipes)
        python_rules = parse_python_rules(python_for)
        support = classify_tag(policies, loaded, tag) if policies else None
        if support is not None and support.status != "migrate":
            _emit(
                {
                    "tool": tool,
                    "tag": tag,
                    "status": support.status,
                    "message": support.reason,
                    "format_family": support.format_family,
                    "classification": support.to_dict(),
                },
                as_json,
            )
            if support.status != "current":
                raise typer.Exit(1)
            return
        recipe = support.recipe if support is not None else choose_recipe(loaded, tag)
        if recipe is None:
            raise ValueError(f"Migration policy for {tag} has no recipe.")
        classification: dict[str, object] = (
            support.to_dict()
            if support is not None
            else {
                "tag": tag,
                "status": "migrate",
                "recipe": recipe.name,
                "format_family": None,
                "reason": None,
            }
        )
        python_executable, python_error = _python_override_for_tag(python_rules, tag)
        if python_error is not None:
            classification["status"] = "infrastructure_unsupported"
            classification["reason"] = python_error
            _emit(
                {
                    "tool": tool,
                    "tag": tag,
                    "status": "infrastructure_unsupported",
                    "message": python_error,
                    "classification": classification,
                },
                as_json,
            )
            raise typer.Exit(1)
        result = run_case(
            tool=tool,
            tag=tag,
            repo=repo.resolve(),
            validator_repo=validator_repo.resolve(),
            recipe=recipe,
            work_root=work_root.resolve(),
            wheelhouse=wheelhouse.resolve(),
            keep=keep,
            python_executable=python_executable,
        )
        _emit(
            {
                "tool": result.tool,
                "tag": result.tag,
                "status": result.status,
                "workspace": result.workspace,
                "message": result.message,
                "log_path": result.log_path,
                "recipe": recipe.name,
                "classification": classification,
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


@benchmark_app.command("recovery")
def benchmark_recovery_command(
    tool: str = typer.Option("taskledger", "--tool"),
    validator_repo: Path = typer.Option(..., "--validator-repo"),  # noqa: B008
    wheelhouse: Path = typer.Option(..., "--wheelhouse"),  # noqa: B008
    work_root: Path = typer.Option(Path(".ledgermigrate-bench"), "--work-root"),  # noqa: B008
    keep: bool = typer.Option(False, "--keep"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """Run Taskledger synthetic recovery fixtures and validate with current doctor."""
    try:
        results = run_recovery_suite(
            tool=tool,
            validator_repo=validator_repo.resolve(),
            work_root=work_root.resolve(),
            wheelhouse=wheelhouse.resolve(),
            keep=keep,
        )
        rows = [
            {
                "tool": result.tool,
                "fixture": result.tag,
                "status": result.status,
                "workspace": result.workspace,
                "message": result.message,
                "log_path": result.log_path,
            }
            for result in results
        ]
        _emit(rows, as_json)
        if any(result.status != "passed" for result in results):
            raise typer.Exit(1)
    except (LedgerMigrateError, KeyError, ValueError, OSError, RuntimeError) as exc:
        _emit_error(
            _normalize_error(exc, "LEDGERMIGRATE_RECOVERY_BENCHMARK_FAILED"),
            as_json,
        )
        raise typer.Exit(2) from exc


@benchmark_app.command("all")
def benchmark_all_command(
    tool: str = typer.Option(..., "--tool"),
    repo: Path = typer.Option(..., "--repo"),  # noqa: B008
    validator_repo: Path = typer.Option(..., "--validator-repo"),  # noqa: B008
    wheelhouse: Path = typer.Option(..., "--wheelhouse"),  # noqa: B008
    recipes: Path | None = typer.Option(None, "--recipes"),  # noqa: B008
    python_for: list[str] = typer.Option([], "--python-for"),  # noqa: B008
    work_root: Path = typer.Option(Path(".ledgermigrate-bench"), "--work-root"),  # noqa: B008
    keep: bool = typer.Option(False, "--keep"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """Run each local release tag using its explicit benchmark support policy."""
    try:
        get_provider(tool)
        loaded, policies = load_benchmark_catalog(tool, recipes)
        python_rules = parse_python_rules(python_for)
        tags = release_tags(repo.resolve())
        rows: list[dict[str, object]] = []
        failed = 0
        for tag in tags:
            support: TagSupport | None = None
            if policies:
                try:
                    support = classify_tag(policies, loaded, tag)
                except ValueError as exc:
                    failed += 1
                    rows.append(
                        {
                            "tool": tool,
                            "tag": tag,
                            "status": "missing_policy",
                            "message": str(exc),
                            "log_path": None,
                        }
                    )
                    continue
                if support.status in (
                    "current",
                    "unsupported",
                    "infrastructure_unsupported",
                ):
                    row: dict[str, object] = support.to_dict()
                    row.update(
                        {
                            "tool": tool,
                            "message": support.reason,
                            "log_path": None,
                            "classification": support.to_dict(),
                        }
                    )
                    rows.append(row)
                    if support.status != "current":
                        failed += 1
                    continue
                recipe = support.recipe
            else:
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
            if recipe is None:
                failed += 1
                rows.append(
                    {
                        "tool": tool,
                        "tag": tag,
                        "status": "missing_policy",
                        "message": "Migration classification has no recipe.",
                        "log_path": None,
                    }
                )
                continue
            classification: dict[str, object] = (
                support.to_dict()
                if support is not None
                else {
                    "tag": tag,
                    "status": "migrate",
                    "recipe": recipe.name,
                    "format_family": None,
                    "reason": None,
                }
            )
            python_executable, python_error = _python_override_for_tag(
                python_rules, tag
            )
            if python_error is not None:
                failed += 1
                classification["status"] = "infrastructure_unsupported"
                classification["reason"] = python_error
                rows.append(
                    {
                        "tool": tool,
                        "tag": tag,
                        "status": "infrastructure_unsupported",
                        "message": python_error,
                        "log_path": None,
                        "classification": classification,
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
                wheelhouse=wheelhouse.resolve(),
                keep=keep,
                python_executable=python_executable,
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
                    "recipe": recipe.name,
                    "classification": classification,
                }
            )
        payload = {
            "tool": tool,
            "total": len(rows),
            "passed": sum(1 for row in rows if row["status"] in ("passed", "current")),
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
