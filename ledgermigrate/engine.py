from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .backup import create_backup
from .errors import ApplyError, PlanError
from .fingerprints import fingerprint_paths
from .models import ApplyResult, Detection, MigrationContext, MigrationPlan, StepSpec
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


def build_plan(provider: ToolProvider, project_root: Path) -> MigrationPlan:
    detection = inspect(provider, project_root)
    if detection.status == "not_found":
        raise PlanError(f"No {provider.name} project found at {project_root}.")
    if detection.status == "unsupported" or detection.format_id is None:
        raise PlanError(
            f"{provider.name} storage was detected but its format is not recognized: "
            f"{detection.details}"
        )
    route = _route(provider, detection.format_id)
    sources = provider.owned_source_paths(detection)
    fingerprint = fingerprint_paths(project_root.resolve(), sources)
    blockers = tuple(
        {
            "code": "LEDGERMIGRATE_STEP_UNIMPLEMENTED",
            "step_id": step.step_id,
            "message": f"Migration step {step.step_id} has not been ported yet.",
        }
        for step in route
        if step.status != "implemented"
    )
    unsigned = {
        "schema_version": 1,
        "tool": provider.name,
        "project_root": str(project_root.resolve()),
        "source_format": detection.format_id,
        "target_format": provider.current_format,
        "source_fingerprint": fingerprint,
        "steps": [step.to_dict() for step in route],
        "blockers": list(blockers),
    }
    canonical = json.dumps(unsigned, sort_keys=True, separators=(",", ":"))
    plan_id = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return MigrationPlan(
        schema_version=1,
        tool=provider.name,
        project_root=str(project_root.resolve()),
        source_format=detection.format_id,
        target_format=provider.current_format,
        source_fingerprint=fingerprint,
        steps=route,
        plan_id=plan_id,
        blockers=blockers,
    )


def apply_plan(provider: ToolProvider, plan: MigrationPlan) -> ApplyResult:
    root = Path(plan.project_root).resolve()
    if plan.tool != provider.name:
        raise ApplyError(
            f"Plan is for {plan.tool!r}, but provider {provider.name!r} was selected."
        )
    current = build_plan(provider, root)
    if current.plan_id != plan.plan_id:
        raise ApplyError(
            "Migration plan is stale. Source state or migration graph changed; "
            "regenerate the plan.",
            code="LEDGERMIGRATE_STALE_PLAN",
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
        )

    detection = provider.detect(root)
    source_paths = provider.owned_source_paths(detection)
    backup = create_backup(root, plan.plan_id, source_paths)
    applied: list[str] = []
    context = MigrationContext(root, plan, backup)
    for step in plan.steps:
        provider.apply_step(context, step)
        applied.append(step.step_id)

    verified = provider.verify_local(root)
    if verified.status != "current":
        raise ApplyError(
            f"Post-migration verification did not reach {provider.current_format}: "
            f"{verified.to_dict()}",
            code="LEDGERMIGRATE_POST_VERIFY_FAILED",
        )
    receipt = write_receipt(
        root,
        plan,
        backup_path=backup,
        applied_steps=tuple(applied),
    )
    return ApplyResult(
        tool=provider.name,
        project_root=str(root),
        plan_id=plan.plan_id,
        status="applied",
        receipt_path=str(receipt),
        backup_path=str(backup),
        steps=tuple(applied),
    )
