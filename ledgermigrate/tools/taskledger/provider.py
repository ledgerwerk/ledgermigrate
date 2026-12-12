from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ledgercore import parse_uuid7

from ...errors import ApplyError, PlanError
from ...models import (
    ApplyResult,
    Detection,
    DetectionStatus,
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)
from ...provider import ToolProvider
from ..common import first_existing, read_yaml
from .context import (
    TaskledgerContext,
    TaskledgerContextError,
    fingerprint_mounts,
    load_taskledger_context,
)
from .migrations.layout6_plan import (
    build_layout6_provider_plan,
    write_layout6_attribution_template_for_context,
)

_LAYOUT6_TO_7_STEP = "taskledger-layout-6-to-7"


def _is_layout6_route(route: Sequence[StepSpec]) -> bool:
    return len(route) == 1 and route[0].step_id == _LAYOUT6_TO_7_STEP


def _active_task_input(value: object) -> str | None:
    if value == "clear":
        return "clear"
    if not isinstance(value, str):
        raise PlanError(
            "Taskledger active_task input must be 'clear' or a UUIDv7.",
            code="TASKLEDGER_INVALID_ACTIVE_TASK_INPUT",
        )
    try:
        parsed = parse_uuid7(value)
    except ValueError as exc:
        raise PlanError(
            "Taskledger active_task input must be 'clear' or a UUIDv7.",
            code="TASKLEDGER_INVALID_ACTIVE_TASK_INPUT",
            details={"value": value},
        ) from exc
    if str(parsed) != value:
        raise PlanError(
            "Taskledger active_task UUIDv7 must use canonical lowercase syntax.",
            code="TASKLEDGER_INVALID_ACTIVE_TASK_INPUT",
            details={"value": value},
        )
    return value


def _context_for_plan(project_root: Path) -> TaskledgerContext:
    context = load_taskledger_context(project_root)
    if context is None:
        raise PlanError(
            "Taskledger Ledgercore project registration is missing.",
            code="TASKLEDGER_CONTEXT_MISSING",
        )
    return context


def _read_attribution_map(value: object, mounts: Mapping[str, Path]) -> bytes:
    if not isinstance(value, (str, Path)):
        raise PlanError(
            "Taskledger attribution_map input must be a file path.",
            code="TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT",
        )
    path = Path(value).expanduser()
    if path.is_symlink():
        raise PlanError(
            "Taskledger attribution map must not be a symlink.",
            code="TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT",
            details={"path": str(path)},
        )
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise PlanError(
            f"Cannot resolve Taskledger attribution map {path}: {exc}",
            code="TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT",
            details={"path": str(path)},
        ) from exc
    if not resolved.is_file():
        raise PlanError(
            "Taskledger attribution map must be a regular file.",
            code="TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT",
            details={"path": str(resolved)},
        )
    for mount in mounts.values():
        managed_root = mount.resolve(strict=False)
        if resolved == managed_root or managed_root in resolved.parents:
            raise PlanError(
                "Taskledger attribution map must be outside managed mounts.",
                code="TASKLEDGER_ATTRIBUTION_MAP_IN_MOUNT",
                details={"path": str(resolved), "mount": str(managed_root)},
            )
    try:
        return resolved.read_bytes()
    except OSError as exc:
        raise PlanError(
            f"Cannot read Taskledger attribution map {resolved}: {exc}",
            code="TASKLEDGER_INVALID_ATTRIBUTION_MAP_INPUT",
            details={"path": str(resolved)},
        ) from exc


class TaskledgerProvider(ToolProvider):
    name = "taskledger"
    current_format = "taskledger:layout-7"
    doctor_command = ("taskledger", "--json", "doctor")

    def detect(self, project_root: Path) -> Detection:
        root = project_root.resolve()
        manifest = root / ".ledger" / "ledger.toml"
        try:
            context = load_taskledger_context(root)
        except TaskledgerContextError as exc:
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {"reason": str(exc), "ledger_manifest": str(manifest)},
                (str(manifest),),
            )

        if context is not None:
            source_paths = tuple(str(path) for path in context.mounts.values())
            details: dict[str, Any] = {
                "ledger_project_uuid": context.project_uuid,
                "config_path": str(context.config_path),
                "mounts": {name: str(path) for name, path in context.mounts.items()},
                "storage_meta": str(context.storage_path),
                "storage_layout_version": context.layout_version,
                "record_schema_version": (
                    None
                    if context.storage_metadata is None
                    else context.storage_metadata.get("record_schema_version")
                ),
            }
            if context.storage_metadata is None:
                details["reason"] = "storage.yaml is missing or invalid"
                return Detection(
                    self.name,
                    str(root),
                    "unsupported",
                    None,
                    self.current_format,
                    details,
                    source_paths,
                )
            if context.layout_version is None:
                details["reason"] = "storage layout version is missing or invalid"
                return Detection(
                    self.name,
                    str(root),
                    "unsupported",
                    None,
                    self.current_format,
                    details,
                    source_paths,
                )

            format_id = f"taskledger:layout-{context.layout_version}"
            status: DetectionStatus = (
                "current" if context.layout_version == 7 else "migration_required"
            )
            return Detection(
                self.name,
                str(root),
                status,
                format_id,
                self.current_format,
                details,
                source_paths,
            )

        candidates = (
            root / ".ledger" / "taskledger" / "data" / "storage.yaml",
            root / ".ledger" / "taskledger" / "storage.yaml",
            root / ".taskledger" / "storage.yaml",
        )
        storage = first_existing(*candidates)
        legacy_config = first_existing(
            root / "taskledger.toml",
            root / ".taskledger.toml",
            root / ".taskledger" / "project.toml",
        )
        legacy_source_paths: list[str] = []
        if storage is not None:
            legacy_source_paths.append(str(storage.parent))
            payload = read_yaml(storage)
            if payload is None:
                return Detection(
                    self.name,
                    str(root),
                    "unsupported",
                    None,
                    self.current_format,
                    {"reason": "invalid storage.yaml", "path": str(storage)},
                    tuple(legacy_source_paths),
                )
            value = payload.get("storage_layout_version")
            if isinstance(value, int) and not isinstance(value, bool):
                format_id = f"taskledger:layout-{value}"
                legacy_status: DetectionStatus = (
                    "current" if value == 7 else "migration_required"
                )
                return Detection(
                    self.name,
                    str(root),
                    legacy_status,
                    format_id,
                    self.current_format,
                    {
                        "storage_layout_version": value,
                        "record_schema_version": payload.get("record_schema_version"),
                        "storage_meta": str(storage),
                    },
                    tuple(legacy_source_paths),
                )
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {"reason": "storage layout version missing", "path": str(storage)},
                tuple(legacy_source_paths),
            )

        if legacy_config is not None or (root / ".taskledger").is_dir():
            source = (
                root / ".taskledger"
                if (root / ".taskledger").exists()
                else legacy_config
            )
            assert source is not None
            legacy_source_paths.append(str(source))
            if legacy_config is not None:
                legacy_source_paths.append(str(legacy_config))
            return Detection(
                self.name,
                str(root),
                "migration_required",
                "taskledger:pre-storage-meta",
                self.current_format,
                {
                    "legacy_config": (
                        None if legacy_config is None else str(legacy_config)
                    )
                },
                tuple(dict.fromkeys(legacy_source_paths)),
            )

        tool_config = root / ".ledger" / "taskledger" / "config.toml"
        if tool_config.exists():
            legacy_source_paths.extend(
                str(path) for path in (manifest, tool_config) if path.exists()
            )
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {
                    "reason": (
                        "Taskledger registration exists but storage metadata "
                        "was not located"
                    )
                },
                tuple(legacy_source_paths),
            )
        return Detection(
            self.name,
            str(root),
            "not_found",
            None,
            self.current_format,
            {},
            (),
        )

    def owned_source_paths(self, detection: Detection) -> tuple[Path, ...]:
        raw_mounts = detection.details.get("mounts")
        if isinstance(raw_mounts, dict):
            return tuple(Path(path) for path in raw_mounts.values())
        return super().owned_source_paths(detection)

    def build_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        inputs: Mapping[str, object],
    ) -> ProviderPlanResult:
        if not _is_layout6_route(route) or not isinstance(
            detection.details.get("mounts"), dict
        ):
            raw_mounts = detection.details.get("mounts")
            if not isinstance(raw_mounts, dict):
                result = super().build_step_plan(
                    project_root=project_root,
                    detection=detection,
                    route=route,
                    inputs=inputs,
                )
                if _is_layout6_route(route):
                    return ProviderPlanResult(
                        source_fingerprint=result.source_fingerprint,
                        blockers=({"code": "taskledger_context_missing"},),
                        provider_data=result.provider_data,
                        backup_mode="provider",
                    )
                return result
            if inputs:
                raise PlanError(
                    "Taskledger provider inputs are not implemented for this format.",
                    code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                    details={"keys": sorted(inputs)},
                )
            mounts = {name: Path(path) for name, path in raw_mounts.items()}
            return ProviderPlanResult(
                source_fingerprint=fingerprint_mounts(mounts),
                provider_data={
                    "ledger_project_uuid": detection.details["ledger_project_uuid"],
                    "mounts": raw_mounts,
                    "storage_meta": detection.details["storage_meta"],
                },
                backup_mode="provider" if route else "engine",
            )
        unknown = set(inputs) - {"active_task", "attribution_map"}
        if unknown:
            raise PlanError(
                "Taskledger layout-6 plan received unknown inputs.",
                code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                details={"keys": sorted(unknown)},
            )
        active_task = (
            _active_task_input(inputs["active_task"])
            if "active_task" in inputs
            else None
        )
        context = _context_for_plan(project_root)
        attribution_content = (
            _read_attribution_map(inputs["attribution_map"], context.mounts)
            if "attribution_map" in inputs
            else None
        )
        return build_layout6_provider_plan(
            context,
            active_task=active_task,
            attribution_map_content=attribution_content,
        )

    def revalidate_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        provider_data: Mapping[str, object],
    ) -> ProviderPlanResult:
        if not _is_layout6_route(route) or not isinstance(
            detection.details.get("mounts"), dict
        ):
            return super().revalidate_step_plan(
                project_root=project_root,
                detection=detection,
                route=route,
                provider_data=provider_data,
            )
        plan_inputs = provider_data.get("plan_inputs")
        expected_keys = {
            "active_task",
            "attribution_map_content",
            "attribution_map_sha256",
        }
        if not isinstance(plan_inputs, Mapping) or set(plan_inputs) != expected_keys:
            raise PlanError(
                "Stored Taskledger plan inputs are invalid.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        active_task_value = plan_inputs["active_task"]
        active_task = (
            None if active_task_value is None else _active_task_input(active_task_value)
        )
        raw_content = plan_inputs["attribution_map_content"]
        raw_digest = plan_inputs["attribution_map_sha256"]
        if raw_content is None:
            if raw_digest is not None:
                raise PlanError(
                    "Stored Taskledger attribution digest has no content.",
                    code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
                )
            attribution_content = None
        elif isinstance(raw_content, str) and isinstance(raw_digest, str):
            attribution_content = raw_content.encode("utf-8")
            if hashlib.sha256(attribution_content).hexdigest() != raw_digest:
                raise PlanError(
                    "Stored Taskledger attribution content digest is invalid.",
                    code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
                )
        else:
            raise PlanError(
                "Stored Taskledger attribution input is invalid.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        try:
            return build_layout6_provider_plan(
                _context_for_plan(project_root),
                active_task=active_task,
                attribution_map_content=attribution_content,
            )
        except PlanError as exc:
            if (
                exc.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"
                and "expected_source_fingerprint" in exc.details
            ):
                raise ApplyError(
                    "Reviewed Taskledger attribution is stale; regenerate the plan.",
                    code="LEDGERMIGRATE_STALE_PLAN",
                    details=exc.details,
                ) from exc
            raise

    def write_attribution_template(
        self, project_root: Path, output: Path
    ) -> Mapping[str, object]:
        detection = self.detect(project_root)
        if detection.format_id != "taskledger:layout-6":
            raise PlanError(
                "Attribution templates are available only for Taskledger layout 6.",
                code="TASKLEDGER_ATTRIBUTION_TEMPLATE_UNAVAILABLE",
                details={"detected_format": detection.format_id},
            )
        return write_layout6_attribution_template_for_context(
            _context_for_plan(project_root), output
        )

    def steps(self) -> tuple[StepSpec, ...]:
        # These explicit boundaries are the first porting targets from the current
        # Taskledger migration subsystem. Split/refine as historical benchmarks prove
        # earlier layouts need additional exact transitions.
        return (
            StepSpec(
                "taskledger-pre-meta-to-layout-4",
                "taskledger:pre-storage-meta",
                "taskledger:layout-4",
                "Port legacy project/config/storage migration into canonical "
                "storage metadata.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-4-to-5",
                "taskledger:layout-4",
                "taskledger:layout-5",
                "Port canonical internal layout migration to layout 5.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-5-to-6",
                "taskledger:layout-5",
                "taskledger:layout-6",
                "Port UUID task-directory migration, receipts, recovery and "
                "attribution history.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-6-to-7",
                "taskledger:layout-6",
                "taskledger:layout-7",
                "Port final branch-scoped layout 6 to project layout 7 migration.",
                "implemented",
            ),
        )

    def apply_step(
        self, context: MigrationContext, step: StepSpec
    ) -> StepApplyResult | None:
        if step.step_id != _LAYOUT6_TO_7_STEP:
            return super().apply_step(context, step)
        from .migrations.layout6_apply import apply_layout6_to_layout7

        return apply_layout6_to_layout7(context, step)

    def apply_already_applied(self, plan: MigrationPlan) -> ApplyResult | None:
        if (
            not _is_layout6_route(plan.steps)
            or plan.tool != self.name
            or plan.source_format != "taskledger:layout-6"
            or plan.target_format != self.current_format
        ):
            return None
        try:
            context = _context_for_plan(Path(plan.project_root))
        except (PlanError, TaskledgerContextError):
            return None
        if context.layout_version != 7:
            return None
        from .migrations.layout6_apply import (
            cleanup_completed_stage,
            matching_layout7_receipt,
            verify_taskledger_layout7,
        )

        provider_receipt = matching_layout7_receipt(context, plan)
        if provider_receipt is None:
            return None
        cleanup_completed_stage(context, plan)
        errors = verify_taskledger_layout7(context)
        if errors:
            raise ApplyError(
                "Previously applied Taskledger migration failed verification.",
                code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
                details={"errors": errors},
            )
        receipt = json.loads(provider_receipt.read_text(encoding="utf-8"))
        raw_backups = receipt.get("backup_paths", {})
        backup_paths = (
            tuple(str(path) for path in raw_backups.values())
            if isinstance(raw_backups, dict)
            else ()
        )
        return ApplyResult(
            tool=self.name,
            project_root=plan.project_root,
            plan_id=plan.plan_id,
            status="already_applied",
            receipt_path=None,
            backup_path=backup_paths[0] if backup_paths else None,
            steps=tuple(step.step_id for step in plan.steps),
            backup_paths=backup_paths,
            provider_receipt_path=str(provider_receipt),
            details={"already_applied": True},
        )

    def verify_local(self, project_root: Path) -> Detection:
        root = project_root.resolve()
        try:
            context = _context_for_plan(root)
        except (PlanError, TaskledgerContextError):
            return self.detect(root)
        if context.layout_version != 7:
            return self.detect(root)
        from .migrations.layout6_apply import verify_taskledger_layout7

        errors = verify_taskledger_layout7(context)
        metadata = context.storage_metadata
        details: dict[str, Any] = {
            "storage_layout_version": context.layout_version,
            "mounts": {name: str(path) for name, path in context.mounts.items()},
        }
        if isinstance(metadata, dict):
            details["record_schema_version"] = metadata.get("record_schema_version")
        if errors:
            details["errors"] = errors
        return Detection(
            tool=self.name,
            project_root=str(root),
            status="unsupported" if errors else "current",
            format_id="taskledger:layout-7",
            target_format_id=self.current_format,
            details=details,
            source_paths=tuple(str(path) for path in context.mounts.values()),
        )
