from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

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
from .migrations.layout4_topology_migration import (
    apply_layout4_to_layout5,
    build_layout4_topology_plan,
)
from .migrations.layout5_lock_review import lock_resolution_template
from .migrations.layout5_uuid_migration import (
    apply_layout5_to_layout6,
    build_layout5_provider_plan,
)
from .migrations.layout6_plan import (
    build_layout6_provider_plan,
    write_layout6_attribution_template_for_context,
)
from .migrations.premeta_migration import (
    apply_premeta_to_layout4,
    build_premeta_provider_plan,
    mark_premeta_complete,
    mark_premeta_nested,
    resume_premeta_plan,
)

_LAYOUT6_TO_7_STEP = "taskledger-layout-6-to-7"
_PREMETA_TO_LAYOUT4_STEP = "taskledger-pre-meta-to-layout-4"
_LAYOUT4_TO_5_STEP = "taskledger-layout-4-to-5"
_LAYOUT5_TO_6_STEP = "taskledger-layout-5-to-6"


def _is_layout6_route(route: Sequence[StepSpec]) -> bool:
    return len(route) == 1 and route[0].step_id == _LAYOUT6_TO_7_STEP


def _is_layout5_route(route: Sequence[StepSpec]) -> bool:
    return (
        len(route) == 2
        and route[0].step_id == _LAYOUT5_TO_6_STEP
        and route[1].step_id == _LAYOUT6_TO_7_STEP
    )


def _is_layout4_route(route: Sequence[StepSpec]) -> bool:
    return (
        len(route) == 3
        and route[0].step_id == _LAYOUT4_TO_5_STEP
        and route[1].step_id == _LAYOUT5_TO_6_STEP
        and route[2].step_id == _LAYOUT6_TO_7_STEP
    )


def _is_premeta_route(route: Sequence[StepSpec]) -> bool:
    return (
        len(route) == 4
        and route[0].step_id == _PREMETA_TO_LAYOUT4_STEP
        and route[0].source_format == "taskledger:pre-storage-meta"
        and route[1].step_id == _LAYOUT4_TO_5_STEP
        and route[2].step_id == _LAYOUT5_TO_6_STEP
        and route[3].step_id == _LAYOUT6_TO_7_STEP
    )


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


def _read_lock_resolution(value: object, mounts: Mapping[str, Path]) -> str:
    if not isinstance(value, (str, Path)):
        raise PlanError(
            "Taskledger lock_resolution input must be a file path.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
        )
    path = Path(value).expanduser()
    if path.is_symlink():
        raise PlanError(
            "Taskledger lock resolution must not be a symlink.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            details={"path": str(path)},
        )
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise PlanError(
            f"Cannot resolve Taskledger lock resolution {path}: {exc}",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            details={"path": str(path)},
        ) from exc
    if not resolved.is_file():
        raise PlanError(
            "Taskledger lock resolution must be a regular file.",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            details={"path": str(resolved)},
        )
    for mount in mounts.values():
        managed_root = mount.resolve(strict=False)
        if resolved == managed_root or managed_root in resolved.parents:
            raise PlanError(
                "Taskledger lock resolution must be outside managed mounts.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_IN_MOUNT",
                details={"path": str(resolved), "mount": str(managed_root)},
            )
    try:
        return resolved.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise PlanError(
            f"Cannot read Taskledger lock resolution {resolved}: {exc}",
            code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_INVALID",
            details={"path": str(resolved)},
        ) from exc


class TaskledgerProvider(ToolProvider):
    name = "taskledger"
    current_format = "taskledger:layout-7"
    doctor_command = ("taskledger", "--json", "doctor")

    def validate_doctor_output(self, output: str) -> None:
        payload = json.loads(output)
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict) or result.get("healthy") is not True:
            raise RuntimeError("Taskledger doctor reported unhealthy status.")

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
                format_id = (
                    "taskledger:pre-storage-meta"
                    if value < 4
                    else f"taskledger:layout-{value}"
                )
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
        if _is_premeta_route(route):
            return build_premeta_provider_plan(project_root, detection, inputs)
        if _is_layout4_route(route):
            if not isinstance(detection.details.get("mounts"), dict):
                result = super().build_step_plan(
                    project_root=project_root,
                    detection=detection,
                    route=route,
                    inputs=inputs,
                )
                return ProviderPlanResult(
                    source_fingerprint=result.source_fingerprint,
                    blockers=({"code": "taskledger_context_missing"},),
                    provider_data=result.provider_data,
                    backup_mode="provider",
                )
            if inputs:
                raise PlanError(
                    "Taskledger layout-4 plans do not accept provider inputs.",
                    code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                    details={"keys": sorted(inputs)},
                )
            context = _context_for_plan(project_root)
            downstream = build_layout5_provider_plan(context, expected_layout_version=4)
            return build_layout4_topology_plan(context, downstream)
        if _is_layout5_route(route):
            unknown = set(inputs) - {"lock_resolution"}
            if unknown:
                raise PlanError(
                    "Taskledger layout-5 plan received unknown inputs.",
                    code="LEDGERMIGRATE_UNKNOWN_PLAN_INPUT",
                    details={"keys": sorted(unknown)},
                )
            context = _context_for_plan(project_root)
            lock_resolution_content = (
                _read_lock_resolution(inputs["lock_resolution"], context.mounts)
                if "lock_resolution" in inputs
                else None
            )
            return build_layout5_provider_plan(
                context, lock_resolution_content=lock_resolution_content
            )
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
        if _is_premeta_route(route):
            raw = provider_data.get("premeta")
            plan_inputs = raw.get("plan_inputs") if isinstance(raw, Mapping) else None
            if not isinstance(plan_inputs, Mapping):
                raise PlanError(
                    "Taskledger pre-meta plan inputs are missing.",
                    code="TASKLEDGER_PREMETA_PLAN_INVALID",
                )
            return build_premeta_provider_plan(project_root, detection, plan_inputs)
        if _is_layout4_route(route):
            if not isinstance(detection.details.get("mounts"), dict):
                result = super().revalidate_step_plan(
                    project_root=project_root,
                    detection=detection,
                    route=route,
                    provider_data=provider_data,
                )
                return ProviderPlanResult(
                    source_fingerprint=result.source_fingerprint,
                    blockers=({"code": "taskledger_context_missing"},),
                    provider_data=result.provider_data,
                    backup_mode="provider",
                )
            context = _context_for_plan(project_root)
            downstream = build_layout5_provider_plan(context, expected_layout_version=4)
            return build_layout4_topology_plan(context, downstream)
        if _is_layout5_route(route):
            plan_inputs = provider_data.get("plan_inputs")
            if not isinstance(plan_inputs, Mapping) or set(plan_inputs) != {
                "lock_resolution_content",
                "lock_resolution_sha256",
            }:
                raise PlanError(
                    "Stored Taskledger layout-5 plan inputs are invalid.",
                    code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
                )
            content = plan_inputs["lock_resolution_content"]
            digest = plan_inputs["lock_resolution_sha256"]
            if content is None:
                if digest is not None:
                    raise PlanError(
                        "Stored Taskledger lock resolution digest has no content.",
                        code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
                    )
            elif (
                not isinstance(content, str)
                or not isinstance(digest, str)
                or hashlib.sha256(content.encode("utf-8")).hexdigest() != digest
            ):
                raise PlanError(
                    "Stored Taskledger lock resolution content is invalid.",
                    code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
                )
            try:
                return build_layout5_provider_plan(
                    _context_for_plan(project_root),
                    lock_resolution_content=content,
                )
            except PlanError as exc:
                if exc.code == "TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_STALE":
                    raise ApplyError(
                        "Reviewed Taskledger lock resolution is stale; "
                        "regenerate the plan.",
                        code="LEDGERMIGRATE_STALE_PLAN",
                        details=exc.details,
                    ) from exc
                raise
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

    def build_lock_resolution_template(
        self, project_root: Path
    ) -> Mapping[str, object]:
        context = _context_for_plan(project_root)
        if context.layout_version != 5:
            raise PlanError(
                "Legacy lock resolution templates are available only for "
                "Taskledger layout 5.",
                code="TASKLEDGER_LAYOUT5_LOCK_RESOLUTION_UNAVAILABLE",
                details={"layout_version": context.layout_version},
            )
        return lock_resolution_template(context)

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
                "implemented",
            ),
            StepSpec(
                "taskledger-layout-4-to-5",
                "taskledger:layout-4",
                "taskledger:layout-5",
                "Validate the canonical storage-topology boundary; "
                "fold its metadata update into the next transactional migration.",
                "implemented",
            ),
            StepSpec(
                "taskledger-layout-5-to-6",
                "taskledger:layout-5",
                "taskledger:layout-6",
                "Port UUID task-directory migration, receipts, recovery and "
                "attribution history.",
                "implemented",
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
        if _is_premeta_route(context.plan.steps):
            if step.step_id != _PREMETA_TO_LAYOUT4_STEP:
                return StepApplyResult(
                    status="already_applied",
                    details={"migrated_by": _PREMETA_TO_LAYOUT4_STEP},
                )
            premeta_result = apply_premeta_to_layout4(context)
            from ...engine import apply_plan, build_plan

            nested_plan = build_plan(self, context.project_root)
            if nested_plan.blockers:
                raise ApplyError(
                    "Taskledger layout migration after pre-meta "
                    "finalization is blocked",
                    code="LEDGERMIGRATE_MIGRATION_BLOCKED",
                    details={"blockers": list(nested_plan.blockers)},
                )
            if nested_plan.source_format != "taskledger:layout-4":
                raise ApplyError(
                    "Taskledger pre-meta migration did not produce layout 4.",
                    code="TASKLEDGER_PREMETA_VERIFY_FAILED",
                    details={"detected_format": nested_plan.source_format},
                )
            mark_premeta_nested(context.project_root, context.plan.plan_id, nested_plan)
            nested_result = apply_plan(self, nested_plan)
            if self.detect(context.project_root).format_id != self.current_format:
                raise ApplyError(
                    "Taskledger pre-meta migration did not reach the current format.",
                    code="TASKLEDGER_PREMETA_VERIFY_FAILED",
                )
            mark_premeta_complete(
                context.project_root, context.plan.plan_id, nested_plan.plan_id
            )
            return StepApplyResult(
                status="applied",
                backup_paths=premeta_result.backup_paths,
                provider_receipt_path=premeta_result.provider_receipt_path,
                details={"nested_apply": nested_result.to_dict()},
            )
        if step.step_id == _LAYOUT4_TO_5_STEP:
            return apply_layout4_to_layout5(context)
        if step.step_id == _LAYOUT5_TO_6_STEP:
            return apply_layout5_to_layout6(context)
        if step.step_id != _LAYOUT6_TO_7_STEP:
            return super().apply_step(context, step)
        from .migrations.layout6_apply import apply_layout6_to_layout7

        if context.plan.source_format in {
            "taskledger:layout-4",
            "taskledger:layout-5",
        }:
            from ...engine import build_plan

            nested_plan = build_plan(self, context.project_root)
            if nested_plan.blockers:
                raise ApplyError(
                    "Taskledger layout-6 planning found blockers "
                    "after layout-5 migration.",
                    code="LEDGERMIGRATE_MIGRATION_BLOCKED",
                    details={"blockers": list(nested_plan.blockers)},
                )
            if nested_plan.source_format != "taskledger:layout-6":
                raise ApplyError(
                    "Taskledger layout-5 migration did not produce layout 6.",
                    code="TASKLEDGER_LAYOUT5_VERIFY_FAILED",
                    details={"detected_format": nested_plan.source_format},
                )
            nested_context = MigrationContext(
                context.project_root, nested_plan, context.backup_root
            )
            return apply_layout6_to_layout7(nested_context, step)
        return apply_layout6_to_layout7(context, step)

    def apply_already_applied(self, plan: MigrationPlan) -> ApplyResult | None:
        if plan.tool == self.name and _is_premeta_route(plan.steps):
            premeta_result = resume_premeta_plan(self, plan)
            if premeta_result is not None:
                return premeta_result
        if (
            (_is_layout4_route(plan.steps) or _is_layout5_route(plan.steps))
            and plan.tool == self.name
            and plan.source_format in {"taskledger:layout-4", "taskledger:layout-5"}
            and plan.target_format == self.current_format
        ):
            try:
                context = _context_for_plan(Path(plan.project_root))
            except (PlanError, TaskledgerContextError):
                return None
            if context.layout_version != 7:
                return None
            journal_path = (
                context.mounts["data"]
                / "migrations"
                / "taskledger-layout5-to-layout6.json"
            )
            try:
                journal = json.loads(journal_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                return None
            if (
                not isinstance(journal, dict)
                or journal.get("plan_id") != plan.plan_id
                or journal.get("status") != "complete"
            ):
                return None
            from .migrations.layout6_apply import verify_taskledger_layout7

            errors = verify_taskledger_layout7(context)
            if errors:
                raise ApplyError(
                    "Previously applied Taskledger migration failed verification.",
                    code="TASKLEDGER_LAYOUT7_VERIFY_FAILED",
                    details={"errors": errors},
                )
            raw_backups = journal.get("backup_paths")
            backup_paths = (
                tuple(dict.fromkeys(str(path) for path in raw_backups.values()))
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
                provider_receipt_path=str(journal_path),
                details={"already_applied": True},
            )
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
        if context.layout_version not in (6, 7):
            return None
        from .migrations.layout6_apply import (
            cleanup_completed_stage,
            matching_layout7_receipt,
            pending_layout7_journal,
            pending_layout7_receipt,
            repair_completed_layout7_bindings,
            resume_layout7_finalization,
            resume_layout7_transaction,
            verify_taskledger_layout7,
        )

        pending_journal = pending_layout7_journal(context, plan)
        if pending_journal is not None:
            resumed = resume_layout7_transaction(context, plan, pending_journal)
            if resumed.status == "rolled_back":
                try:
                    context = _context_for_plan(Path(plan.project_root))
                except (PlanError, TaskledgerContextError):
                    return None
            else:
                status: Literal["applied", "already_applied"]
                if resumed.status == "already_applied":
                    status = "already_applied"
                else:
                    status = "applied"
                return ApplyResult(
                    tool=self.name,
                    project_root=plan.project_root,
                    plan_id=plan.plan_id,
                    status=status,
                    receipt_path=None,
                    backup_path=(
                        resumed.backup_paths[0] if resumed.backup_paths else None
                    ),
                    steps=tuple(step.step_id for step in plan.steps),
                    backup_paths=resumed.backup_paths,
                    provider_receipt_path=resumed.provider_receipt_path,
                    details={"recovered": True, **resumed.details},
                )
        pending_receipt = pending_layout7_receipt(context, plan)
        if pending_receipt is not None:
            resumed = resume_layout7_finalization(context, plan, pending_receipt)
            return ApplyResult(
                tool=self.name,
                project_root=plan.project_root,
                plan_id=plan.plan_id,
                status="applied",
                receipt_path=None,
                backup_path=resumed.backup_paths[0] if resumed.backup_paths else None,
                steps=tuple(step.step_id for step in plan.steps),
                backup_paths=resumed.backup_paths,
                provider_receipt_path=resumed.provider_receipt_path,
                details={"recovered": True, **resumed.details},
            )
        if context.layout_version != 7:
            return None
        provider_receipt = matching_layout7_receipt(context, plan)
        if provider_receipt is None:
            return None
        repair_details = repair_completed_layout7_bindings(
            context, plan, provider_receipt
        )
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
            receipt_path=None,
            backup_path=backup_paths[0] if backup_paths else None,
            steps=tuple(step.step_id for step in plan.steps),
            backup_paths=backup_paths,
            status=(
                "applied" if repair_details["repair_performed"] else "already_applied"
            ),
            provider_receipt_path=str(provider_receipt),
            details={
                "already_applied": not repair_details["repair_performed"],
                "recovered": repair_details["repair_performed"],
                "binding_repair": repair_details,
            },
        )

    def build_recovery_plan(self, migration_plan: MigrationPlan) -> Mapping[str, Any]:
        from .recovery import (
            build_layout6_preflight_recovery_plan,
            build_layout7_recovery_plan,
        )

        context = _context_for_plan(Path(migration_plan.project_root))
        if (
            context.layout_version == 6
            and migration_plan.source_format == "taskledger:layout-6"
            and migration_plan.target_format == "taskledger:layout-7"
        ):
            return build_layout6_preflight_recovery_plan(context, migration_plan)
        return build_layout7_recovery_plan(context, migration_plan)

    def apply_recovery_plan(
        self,
        recovery_plan: Mapping[str, Any],
        migration_plan: MigrationPlan,
        *,
        accept_backup_drift: bool = False,
    ) -> Mapping[str, Any]:
        from .recovery import apply_layout7_recovery_plan

        context = _context_for_plan(Path(migration_plan.project_root))
        return apply_layout7_recovery_plan(
            context,
            dict(recovery_plan),
            migration_plan,
            accept_backup_drift=accept_backup_drift,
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
