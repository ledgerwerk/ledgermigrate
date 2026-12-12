from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .backup import create_backup
from .errors import ApplyError, PlanError
from .models import (
    ApplyResult,
    Detection,
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)
from .provider import ToolProvider
from .receipts import write_receipt


def inspect(provider: ToolProvider, project_root: Path) -> Detection:
    return provider.detect(project_root.resolve())


def _route(provider: ToolProvider, source_format: str) -> tuple[StepSpec, ...]:
    if source_format == provider.current_format:
        return ()
    by_source: dict[str, list[StepSpec]] = {}
    for step in provider.steps():
        by_source.setdefault(step.source_format, []).append(step)

    # Deterministic breadth-first search. Multiple routes are allowed only if the
    # shortest route is unique by exact step IDs.
    queue: list[tuple[str, tuple[StepSpec, ...]]] = [(source_format, ())]
    visited_depth: dict[str, int] = {source_format: 0}
    winners: list[tuple[StepSpec, ...]] = []
    shortest: int | None = None
    while queue:
        current, path = queue.pop(0)
        if shortest is not None and len(path) >= shortest:
            continue
        for step in sorted(by_source.get(current, []), key=lambda item: item.step_id):
            next_path = (*path, step)
            if step.target_format == provider.current_format:
                shortest = len(next_path) if shortest is None else shortest
                if len(next_path) == shortest:
                    winners.append(next_path)
                continue
            depth = len(next_path)
            if visited_depth.get(step.target_format, depth + 1) < depth:
                continue
            visited_depth[step.target_format] = depth
            queue.append((step.target_format, next_path))
    if not winners:
        raise PlanError(
            f"No migration route for {provider.name}: {source_format} -> "
            f"{provider.current_format}."
        )
    unique = {tuple(item.step_id for item in winner): winner for winner in winners}
    if len(unique) != 1:
        raise PlanError(
            f"Ambiguous migration graph for {provider.name} from {source_format}: "
            + ", ".join(" -> ".join(ids) for ids in sorted(unique))
        )
    return next(iter(unique.values()))


def _resolve_source(
    provider: ToolProvider, project_root: Path
) -> tuple[Detection, tuple[StepSpec, ...]]:
    detection = inspect(provider, project_root)
    if detection.status == "not_found":
        raise PlanError(f"No {provider.name} project found at {project_root}.")
    if detection.status == "unsupported" or detection.format_id is None:
        raise PlanError(
            f"{provider.name} storage was detected but its format is not recognized: "
            f"{detection.details}"
        )
    return detection, _route(provider, detection.format_id)


def _json_object(value: Mapping[str, Any], label: str) -> dict[str, Any]:
    try:
        encoded = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        normalized = json.loads(encoded)
    except (TypeError, ValueError) as exc:
        raise PlanError(
            f"{label} must contain only JSON-serializable values.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"field": label, "error": str(exc)},
        ) from exc
    if not isinstance(normalized, dict):
        raise PlanError(
            f"{label} must be a JSON object.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"field": label},
        )
    return normalized


def _plan_digest(unsigned: dict[str, Any]) -> str:
    canonical = json.dumps(
        unsigned,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _stored_plan_id(plan: MigrationPlan) -> str:
    unsigned = {
        "schema_version": plan.schema_version,
        "tool": plan.tool,
        "project_root": plan.project_root,
        "source_format": plan.source_format,
        "target_format": plan.target_format,
        "source_fingerprint": plan.source_fingerprint,
        "steps": [step.to_dict() for step in plan.steps],
        "blockers": list(plan.blockers),
        "warnings": list(plan.warnings),
        "provider_data": _json_object(plan.provider_data, "provider_data"),
        "backup_mode": plan.backup_mode,
    }
    return _plan_digest(unsigned)


def _make_plan(
    provider: ToolProvider,
    project_root: Path,
    detection: Detection,
    route: tuple[StepSpec, ...],
    provider_result: ProviderPlanResult,
) -> MigrationPlan:
    if provider_result.backup_mode not in ("engine", "provider"):
        raise PlanError(
            f"Provider {provider.name} returned unsupported backup mode.",
            code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            details={"backup_mode": provider_result.backup_mode},
        )
    provider_data = _json_object(provider_result.provider_data, "provider_data")
    blockers = [dict(item) for item in provider_result.blockers]
    blockers.extend(
        {
            "code": "LEDGERMIGRATE_STEP_UNIMPLEMENTED",
            "step_id": step.step_id,
            "message": f"Migration step {step.step_id} has not been ported yet.",
        }
        for step in route
        if step.status != "implemented"
    )
    warnings = tuple(provider_result.warnings)
    unsigned = {
        "schema_version": 1,
        "tool": provider.name,
        "project_root": str(project_root.resolve()),
        "source_format": detection.format_id,
        "target_format": provider.current_format,
        "source_fingerprint": provider_result.source_fingerprint,
        "steps": [step.to_dict() for step in route],
        "blockers": blockers,
        "warnings": list(warnings),
        "provider_data": provider_data,
        "backup_mode": provider_result.backup_mode,
    }
    plan_id = _plan_digest(unsigned)
    return MigrationPlan(
        schema_version=1,
        tool=provider.name,
        project_root=str(project_root.resolve()),
        source_format=detection.format_id or "",
        target_format=provider.current_format,
        source_fingerprint=provider_result.source_fingerprint,
        steps=route,
        plan_id=plan_id,
        blockers=tuple(blockers),
        provider_data=provider_data,
        warnings=warnings,
        backup_mode=provider_result.backup_mode,
    )


def build_plan(
    provider: ToolProvider,
    project_root: Path,
    inputs: Mapping[str, object] | None = None,
) -> MigrationPlan:
    root = project_root.resolve()
    detection, route = _resolve_source(provider, root)
    provider_result = provider.build_step_plan(
        project_root=root,
        detection=detection,
        route=route,
        inputs={} if inputs is None else inputs,
    )
    return _make_plan(provider, root, detection, route, provider_result)


def _revalidate_plan(
    provider: ToolProvider, plan: MigrationPlan, root: Path
) -> MigrationPlan:
    detection, route = _resolve_source(provider, root)
    provider_result = provider.revalidate_step_plan(
        project_root=root,
        detection=detection,
        route=route,
        provider_data=plan.provider_data,
    )
    return _make_plan(provider, root, detection, route, provider_result)


def apply_plan(provider: ToolProvider, plan: MigrationPlan) -> ApplyResult:
    root = Path(plan.project_root).resolve()
    if plan.tool != provider.name:
        raise ApplyError(
            f"Plan is for {plan.tool!r}, but provider {provider.name!r} was selected.",
            code="LEDGERMIGRATE_PLAN_TOOL_MISMATCH",
        )
    if plan.schema_version != 1:
        raise ApplyError(
            f"Unsupported migration plan schema {plan.schema_version}.",
            code="LEDGERMIGRATE_INVALID_PLAN",
            details={"schema_version": plan.schema_version},
        )
    if _stored_plan_id(plan) != plan.plan_id:
        raise ApplyError(
            "Migration plan contents do not match its plan ID.",
            code="LEDGERMIGRATE_INVALID_PLAN",
            details={"plan_id": plan.plan_id},
        )
    already_applied = provider.apply_already_applied(plan)
    if already_applied is not None:
        return already_applied
    current = _revalidate_plan(provider, plan, root)
    if current.plan_id != plan.plan_id:
        raise ApplyError(
            "Migration plan is stale. Source state, migration graph, or reviewed "
            "provider decisions changed; regenerate the plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"planned_id": plan.plan_id, "current_id": current.plan_id},
            remediation=("Regenerate and review the migration plan.",),
        )
    if not plan.steps:
        return ApplyResult(
            tool=provider.name,
            project_root=str(root),
            plan_id=plan.plan_id,
            status="up_to_date",
            receipt_path=None,
            backup_path=None,
            steps=(),
        )

    unimplemented = [
        step.step_id for step in plan.steps if step.status != "implemented"
    ]
    if unimplemented:
        raise ApplyError(
            "Migration cannot be applied because these steps are not implemented: "
            + ", ".join(unimplemented),
            code="LEDGERMIGRATE_STEP_UNIMPLEMENTED",
            details={"step_ids": unimplemented},
        )
    if plan.blockers:
        raise ApplyError(
            "Migration plan contains blockers and cannot be applied.",
            code="LEDGERMIGRATE_MIGRATION_BLOCKED",
            details={"blockers": list(plan.blockers)},
        )

    detection = provider.detect(root)
    backup: Path | None = None
    backup_paths: list[str] = []
    if plan.backup_mode == "engine":
        backup = create_backup(
            root, plan.plan_id, provider.owned_source_paths(detection)
        )
        backup_paths.append(str(backup))
    context = MigrationContext(root, plan, backup)
    applied: list[str] = []
    step_results: list[StepApplyResult] = []
    for step in plan.steps:
        result = provider.apply_step(context, step) or StepApplyResult()
        step_results.append(result)
        backup_paths.extend(result.backup_paths)
        applied.append(step.step_id)

    backup_paths = list(dict.fromkeys(backup_paths))
    provider_receipts = list(
        dict.fromkeys(
            result.provider_receipt_path
            for result in step_results
            if result.provider_receipt_path is not None
        )
    )
    provider_receipt_path = (
        provider_receipts[0] if len(provider_receipts) == 1 else None
    )
    verified = provider.verify_local(root)
    if verified.status != "current":
        raise ApplyError(
            f"Post-migration verification did not reach {provider.current_format}: "
            f"{verified.to_dict()}",
            code="LEDGERMIGRATE_POST_VERIFY_FAILED",
            details={"verification": verified.to_dict()},
        )
    receipt = write_receipt(
        root,
        plan,
        backup_path=backup,
        backup_paths=tuple(backup_paths),
        provider_receipt_path=provider_receipt_path,
        step_results=tuple(step_results),
        applied_steps=tuple(applied),
    )
    return ApplyResult(
        tool=provider.name,
        project_root=str(root),
        plan_id=plan.plan_id,
        status="applied",
        receipt_path=str(receipt),
        backup_path=backup_paths[0] if backup_paths else None,
        steps=tuple(applied),
        backup_paths=tuple(backup_paths),
        provider_receipt_path=provider_receipt_path,
        details={"step_results": [item.to_dict() for item in step_results]},
    )
