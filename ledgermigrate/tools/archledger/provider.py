from __future__ import annotations

import json
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml
from ledgercore.atomic import atomic_create_text
from ledgercore.errors import StorageBindingError
from ledgercore.storage_binding import read_storage_binding

from ...cleanup import (
    apply_cleanup_plan,
    build_cleanup_plan,
    verify_cleanup,
)
from ...errors import ApplyError
from ...fingerprints import fingerprint_paths
from ...models import (
    ApplyResult,
    Detection,
    MigrationContext,
    MigrationPlan,
    ProviderPlanResult,
    StepApplyResult,
    StepSpec,
)
from ...provider import ToolProvider
from ..common import read_toml
from .context import ArchledgerContext, LegacyCandidate, discover_archledger_context
from .migrations import (
    build_project_layout_plan,
    build_project_layout_stage,
    is_project_layout_route,
    project_layout_step,
    revalidate_project_layout_plan,
    validate_activated_project_layout,
    validate_project_layout_stage,
)
from .migrations.project_layout_v10 import (
    archledger_required_directories,
    is_real_directory,
)

EXACT_STEP_ID = "archledger-project-layout-v10-to-current"
EXACT_SOURCE_FORMAT = "archledger:project-layout-v10-source-4"
RECEIPT_SCHEMA = "ledgermigrate.archledger.receipt.v1"


class ArchledgerProvider(ToolProvider):
    name = "archledger"
    current_format = "archledger:config-12-layout-3-source-4"
    doctor_command = ("archledger", "--json", "doctor")

    def validate_doctor_output(self, output: str) -> None:
        payload = json.loads(output)
        result = payload.get("result") if isinstance(payload, dict) else None
        if (
            not isinstance(result, dict)
            or result.get("schema") != "archledger.doctor.v1"
            or result.get("errors") != []
            or result.get("state", "canonical") != "canonical"
            or result.get("initialized", True) is not True
            or result.get("valid", True) is not True
        ):
            raise RuntimeError("Archledger doctor reported an invalid project.")

    def detect(self, project_root: Path) -> Detection:
        context = discover_archledger_context(project_root)
        root = context.project_root
        canonical_config = read_toml(context.canonical_config_path)
        canonical_data = context.canonical_data_root
        marker = read_toml(canonical_data / ".ledger-project.toml")
        config_marker = read_toml(
            context.canonical_config_path.parent / ".ledger-project.toml"
        )
        manifest_project = (
            context.manifest.get("project") if context.manifest is not None else None
        )
        manifest_uuid = (
            manifest_project.get("uuid") if isinstance(manifest_project, dict) else None
        )
        current_state = self._current_state(
            canonical_config, marker, config_marker, manifest_uuid
        )
        if current_state is not None and not self._has_current_manifest_registration(
            context.manifest
        ):
            current_state = None
        exact_candidates = [
            candidate
            for candidate in context.legacy_candidates
            if self._is_exact_source(root, candidate)
        ]
        source_paths = self._source_paths(context)

        if len(exact_candidates) == 1:
            candidate = exact_candidates[0]
            matching_receipt, stale_receipt = self._find_receipt(
                context, candidate, manifest_uuid
            )
            if current_state is not None and matching_receipt is not None:
                return Detection(
                    self.name,
                    str(root),
                    "current",
                    self.current_format,
                    self.current_format,
                    {
                        **current_state,
                        "legacy_source_retained": True,
                        "migration_receipt": self._relative_path(
                            root, matching_receipt[0]
                        ),
                        "legacy_source_fingerprint": matching_receipt[1],
                    },
                    source_paths,
                )
            details: dict[str, Any] = {
                "config_path": self._relative_path(root, candidate.config_path),
                "data_root": self._relative_path(root, candidate.data_root),
                "config_version": 10,
                "source_schema_version": 4,
                "source_format": "markdown",
            }
            if current_state is not None:
                details["destination_state"] = current_state
            if stale_receipt is not None:
                details["warning"] = {
                    "code": "ARCHLEDGER_RETAINED_LEGACY_SOURCE_CHANGED",
                    "message": (
                        "The retained Archledger source differs from its migration "
                        "receipt."
                    ),
                    "migration_receipt": self._relative_path(root, stale_receipt),
                }
            return Detection(
                self.name,
                str(root),
                "migration_required",
                EXACT_SOURCE_FORMAT,
                self.current_format,
                details,
                source_paths,
            )

        if current_state is not None and not context.legacy_candidates:
            return Detection(
                self.name,
                str(root),
                "current",
                self.current_format,
                self.current_format,
                current_state,
                source_paths,
            )

        if context.legacy_candidates:
            return Detection(
                self.name,
                str(root),
                "migration_required",
                "archledger:legacy-project",
                self.current_format,
                {
                    "legacy_configs": [
                        self._relative_path(root, item.config_path)
                        for item in context.legacy_candidates
                    ]
                },
                source_paths,
            )

        if context.canonical_config_path.exists():
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {"reason": "invalid or inconsistent canonical Archledger store"},
                source_paths,
            )
        return Detection(self.name, str(root), "not_found", None, self.current_format)

    def steps(self) -> tuple[StepSpec, ...]:
        return (
            project_layout_step(),
            StepSpec(
                "archledger-legacy-project-to-current",
                "archledger:legacy-project",
                self.current_format,
                "Port project-layout, storage, identity and metadata migrations "
                "into ledgermigrate.",
                "unimplemented",
            ),
        )

    def build_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        inputs: Mapping[str, object],
    ) -> ProviderPlanResult:
        if is_project_layout_route(route):
            return build_project_layout_plan(project_root, detection, inputs)
        return super().build_step_plan(
            project_root=project_root,
            detection=detection,
            route=route,
            inputs=inputs,
        )

    def revalidate_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        provider_data: Mapping[str, object],
    ) -> ProviderPlanResult:
        if is_project_layout_route(route):
            return revalidate_project_layout_plan(
                project_root, detection, provider_data
            )
        return super().revalidate_step_plan(
            project_root=project_root,
            detection=detection,
            route=route,
            provider_data=provider_data,
        )

    def apply_step(
        self, context: MigrationContext, step: StepSpec
    ) -> StepApplyResult | None:
        if step.step_id != EXACT_STEP_ID:
            return super().apply_step(context, step)
        stage = build_project_layout_stage(context.project_root, context.plan)
        return self._activate_project_layout(context, stage)

    def _provider_receipt_path(self, root: Path, plan: MigrationPlan) -> Path:
        base = root / ".ledgermigrate"
        providers = base / "providers"
        receipt_dir = providers / "archledger"
        for path in (base, providers, receipt_dir):
            if path.is_symlink() or (path.exists() and not path.is_dir()):
                raise ApplyError(
                    "Archledger provider receipt path is not a real directory.",
                    code="ARCHLEDGER_RECEIPT_PATH_INVALID",
                )
        receipt_dir.mkdir(parents=True, exist_ok=True)
        receipt = receipt_dir / f"{plan.plan_id}.json"
        if receipt.exists() or receipt.is_symlink():
            raise ApplyError(
                "Archledger provider receipt already exists without an applied plan.",
                code="ARCHLEDGER_RECEIPT_CONFLICT",
            )
        return receipt

    def _provider_receipt_data(self, root: Path, plan: MigrationPlan) -> dict[str, Any]:
        provider_data = plan.provider_data
        source = provider_data.get("source")
        identity = provider_data.get("identity")
        inputs = provider_data.get("plan_inputs")
        inventory = provider_data.get("inventory")
        actions = provider_data.get("actions")
        journal_findings = provider_data.get("journal_findings")
        journal_set_sha256 = provider_data.get("journal_set_sha256")
        if (
            not isinstance(source, Mapping)
            or not isinstance(identity, Mapping)
            or not isinstance(inputs, Mapping)
            or not isinstance(inventory, Mapping)
            or not isinstance(actions, list)
            or not isinstance(journal_findings, list)
            or not isinstance(journal_set_sha256, str)
            or not journal_set_sha256.startswith("sha256:")
        ):
            raise ApplyError(
                "Archledger provider plan is malformed.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        config_path = source.get("config_path")
        data_root = source.get("data_root")
        legacy_uuid = identity.get("legacy_uuid")
        target_uuid = identity.get("target_uuid")
        legacy_fingerprint = provider_data.get("legacy_source_fingerprint")
        if (
            not isinstance(config_path, str)
            or not isinstance(data_root, str)
            or not isinstance(legacy_uuid, str)
            or not isinstance(target_uuid, str)
            or not isinstance(legacy_fingerprint, str)
        ):
            raise ApplyError(
                "Archledger provider plan identity or source is malformed.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        source_fingerprint = fingerprint_paths(
            root, (root / config_path, root / data_root)
        )
        if source_fingerprint != legacy_fingerprint:
            raise ApplyError(
                "Retained Archledger source changed during apply.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        output_fingerprint = fingerprint_paths(
            root,
            (
                root / ".ledger" / "ledger.toml",
                root / ".ledger" / "archledger" / "config.toml",
                root / ".ledger" / "archledger" / ".ledger-project.toml",
                root / ".ledger" / "archledger" / "data",
            ),
        )
        return {
            "schema": RECEIPT_SCHEMA,
            "plan_id": plan.plan_id,
            "step_id": EXACT_STEP_ID,
            "plan_source_fingerprint": plan.source_fingerprint,
            "legacy_source_fingerprint": legacy_fingerprint,
            "legacy_config": config_path,
            "legacy_data_root": data_root,
            "legacy_uuid": legacy_uuid,
            "target_uuid": target_uuid,
            "identity_policy": inputs.get("identity_policy"),
            "destination_policy": inputs.get("destination_policy"),
            "source_preserved": True,
            "actions": actions,
            "journal_set_sha256": journal_set_sha256,
            "journal_findings": journal_findings,
            "output_inventory": inventory,
            "output_fingerprint_at_apply": output_fingerprint,
        }

    @staticmethod
    def _rollback_project_layout(
        *,
        target: Path,
        stage: Path,
        target_backup: Path,
        target_moved: bool,
        target_installed: bool,
        manifest: Path,
        staged_manifest: Path,
        manifest_backup: Path,
        manifest_moved: bool,
        manifest_installed: bool,
        receipt: Path,
        receipt_written: bool,
    ) -> list[str]:
        errors: list[str] = []
        operations: list[tuple[str, Callable[[], None]]] = []
        if receipt_written:
            operations.append(("remove provider receipt", lambda: receipt.unlink()))
        if manifest_installed:
            operations.append(
                (
                    "restore staged manifest",
                    lambda: os.replace(manifest, staged_manifest),
                )
            )
        if manifest_moved:
            operations.append(
                (
                    "restore original manifest",
                    lambda: os.replace(manifest_backup, manifest),
                )
            )
        if target_installed:
            operations.append(
                ("restore staged target", lambda: os.replace(target, stage))
            )
        if target_moved:
            operations.append(
                ("restore original target", lambda: os.replace(target_backup, target))
            )
        for description, operation in operations:
            try:
                operation()
            except OSError as exc:
                errors.append(f"{description}: {exc}")
        return errors

    def _activate_project_layout(
        self, context: MigrationContext, stage: Path
    ) -> StepApplyResult:
        root = context.project_root
        plan = context.plan
        stage_parent = stage.parent
        target = root / ".ledger" / "archledger"
        manifest = root / ".ledger" / "ledger.toml"
        target_backup = stage_parent / "archledger.rollback"
        manifest_backup = stage_parent / "ledger.toml.rollback"
        staged_manifest = stage_parent / "ledger.toml"
        actions = plan.provider_data.get("actions")
        manifest_action = (
            next(
                (
                    action
                    for action in actions
                    if isinstance(action, Mapping)
                    and action.get("kind") in {"merge-manifest", "verify-registration"}
                ),
                None,
            )
            if isinstance(actions, list)
            else None
        )
        if manifest_action is None:
            raise ApplyError(
                "Archledger plan has no manifest action.",
                code="LEDGERMIGRATE_INVALID_PROVIDER_PLAN",
            )
        try:
            if stage_parent.stat().st_dev != target.parent.stat().st_dev:
                raise ApplyError(
                    "Archledger staging and destination are on different filesystems.",
                    code="ARCHLEDGER_STAGE_CROSS_DEVICE",
                )
        except OSError as exc:
            raise ApplyError(
                f"Archledger activation paths cannot be inspected: {exc}",
                code="ARCHLEDGER_STAGE_INVALID",
            ) from exc
        if target_backup.exists() or manifest_backup.exists():
            raise ApplyError(
                "Archledger rollback evidence already exists.",
                code="ARCHLEDGER_RECOVERY_REQUIRED",
            )
        if manifest.is_symlink() or not manifest.is_file():
            raise ApplyError(
                "Ledgercore manifest is missing or unsafe.",
                code="ARCHLEDGER_DESTINATION_CONTENT_CONFLICT",
            )
        detection = self.detect(root)
        current_fingerprint = fingerprint_paths(
            root, (Path(path) for path in detection.source_paths)
        )
        if (
            detection.status != "migration_required"
            or detection.format_id != EXACT_SOURCE_FORMAT
            or current_fingerprint != plan.source_fingerprint
        ):
            raise ApplyError(
                "Archledger sources or destinations changed during apply.",
                code="LEDGERMIGRATE_STALE_PLAN",
            )
        validate_project_layout_stage(root, stage, plan)
        receipt = self._provider_receipt_path(root, plan)
        target_moved = False
        target_installed = False
        manifest_moved = False
        manifest_installed = False
        receipt_written = False
        try:
            if target.exists():
                os.replace(target, target_backup)
                target_moved = True
            os.replace(stage, target)
            target_installed = True
            if manifest_action.get("kind") == "merge-manifest":
                os.replace(manifest, manifest_backup)
                manifest_moved = True
                os.replace(staged_manifest, manifest)
                manifest_installed = True
            validate_activated_project_layout(root, target, plan)
            receipt_data = self._provider_receipt_data(root, plan)
            atomic_create_text(
                receipt,
                json.dumps(
                    receipt_data,
                    sort_keys=True,
                    indent=2,
                    ensure_ascii=False,
                )
                + "\n",
            )
            receipt_written = True
            verified = self.verify_local(root)
            if verified.status != "current":
                raise ApplyError(
                    "Activated Archledger project failed provider verification.",
                    code="ARCHLEDGER_POST_VERIFY_FAILED",
                    details={"verification": verified.to_dict()},
                )
        except BaseException as exc:
            rollback_errors = self._rollback_project_layout(
                target=target,
                stage=stage,
                target_backup=target_backup,
                target_moved=target_moved,
                target_installed=target_installed,
                manifest=manifest,
                staged_manifest=staged_manifest,
                manifest_backup=manifest_backup,
                manifest_moved=manifest_moved,
                manifest_installed=manifest_installed,
                receipt=receipt,
                receipt_written=receipt_written,
            )
            if rollback_errors:
                raise ApplyError(
                    "Archledger apply failed and rollback was incomplete.",
                    code="ARCHLEDGER_ROLLBACK_FAILED",
                    details={"cause": str(exc), "rollback_errors": rollback_errors},
                ) from exc
            raise ApplyError(
                "Archledger apply failed; the prior target was restored.",
                code="ARCHLEDGER_APPLY_FAILED",
                details={"cause": str(exc)},
            ) from exc
        try:
            shutil.rmtree(stage_parent)
        except OSError:
            pass
        return StepApplyResult(
            status="applied",
            provider_receipt_path=str(receipt),
            details={
                "output_fingerprint_at_apply": receipt_data[
                    "output_fingerprint_at_apply"
                ],
                "inventory": receipt_data["output_inventory"],
            },
        )

    def apply_already_applied(self, plan: MigrationPlan) -> ApplyResult | None:
        root = Path(plan.project_root)
        detection = self.detect(root)
        receipt_relative = detection.details.get("migration_receipt")
        if detection.status != "current" or not isinstance(receipt_relative, str):
            return None
        receipt_path = root / receipt_relative
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        if (
            not isinstance(receipt, dict)
            or receipt.get("schema") != RECEIPT_SCHEMA
            or receipt.get("plan_id") != plan.plan_id
            or receipt.get("step_id") != EXACT_STEP_ID
        ):
            return None
        return ApplyResult(
            tool=self.name,
            project_root=str(root),
            plan_id=plan.plan_id,
            status="already_applied",
            receipt_path=None,
            backup_path=None,
            steps=tuple(step.step_id for step in plan.steps),
            provider_receipt_path=str(receipt_path),
            details={"already_applied": True},
        )

    def verify_local(self, project_root: Path) -> Detection:
        detection = self.detect(project_root)
        if detection.status != "current":
            return detection
        context = discover_archledger_context(project_root)
        manifest_project = (
            context.manifest.get("project") if context.manifest is not None else None
        )
        manifest_uuid = (
            manifest_project.get("uuid")
            if isinstance(manifest_project, Mapping)
            else None
        )
        if not is_real_directory(
            context.canonical_data_root, context.canonical_data_root
        ):
            return self._invalid_current_detection(
                detection, "canonical data root is missing or is not a real directory"
            )
        if (
            context.canonical_config_path.parent.is_symlink()
            or context.canonical_config_path.is_symlink()
            or not context.canonical_config_path.is_file()
        ):
            return self._invalid_current_detection(
                detection, "canonical Archledger config is missing or unsafe"
            )
        canonical_config = read_toml(context.canonical_config_path)
        if canonical_config is None:
            return self._invalid_current_detection(
                detection, "canonical Archledger config is invalid"
            )
        try:
            config_binding = read_storage_binding(context.canonical_config_path.parent)
            binding = read_storage_binding(context.canonical_data_root)
            metadata = yaml.safe_load(
                (context.canonical_data_root / "storage.yaml").read_text(
                    encoding="utf-8"
                )
            )
        except (
            OSError,
            StorageBindingError,
            UnicodeDecodeError,
            yaml.YAMLError,
        ) as exc:
            return self._invalid_current_detection(detection, str(exc))
        if not isinstance(manifest_uuid, str) or not isinstance(metadata, Mapping):
            return self._invalid_current_detection(
                detection, "missing project manifest UUID or storage metadata"
            )
        if (
            binding.layout_version != 3
            or binding.project_uuid != manifest_uuid
            or binding.tool != "archledger"
            or binding.mount != "data"
            or binding.storage != "project"
            or config_binding.layout_version != 3
            or config_binding.project_uuid != manifest_uuid
            or config_binding.tool != "archledger"
            or config_binding.mount != "config"
            or config_binding.storage != "project"
            or metadata.get("storage_version") != 3
            or metadata.get("project_uuid") != manifest_uuid
            or not isinstance(metadata.get("created_with_archledger"), str)
            or not isinstance(metadata.get("version"), int)
            or isinstance(metadata.get("version"), bool)
            or not isinstance(metadata.get("next_number"), int)
            or isinstance(metadata.get("next_number"), bool)
        ):
            return self._invalid_current_detection(
                detection, "canonical storage binding or metadata is inconsistent"
            )
        try:
            required_directories = archledger_required_directories(
                canonical_config, context.canonical_data_root
            )
        except (TypeError, ValueError) as exc:
            return self._invalid_current_detection(detection, str(exc))
        for directory in required_directories:
            if not is_real_directory(directory, context.canonical_data_root):
                return self._invalid_current_detection(
                    detection,
                    f"required Archledger directory is missing or unsafe: {directory}",
                )
        return detection

    def _invalid_current_detection(
        self, detection: Detection, reason: str
    ) -> Detection:
        return Detection(
            tool=self.name,
            project_root=detection.project_root,
            status="unsupported",
            format_id=None,
            target_format_id=self.current_format,
            details={"reason": reason},
            source_paths=detection.source_paths,
        )

    @staticmethod
    def _has_current_manifest_registration(
        manifest: dict[str, Any] | None,
    ) -> bool:
        ledgers = manifest.get("ledgers") if manifest is not None else None
        ledgers = manifest.get("ledgers") if manifest is not None else None
        registration = (
            ledgers.get("archledger") if isinstance(ledgers, Mapping) else None
        )
        mounts = (
            registration.get("mounts") if isinstance(registration, Mapping) else None
        )
        data_mount = mounts.get("data") if isinstance(mounts, Mapping) else None
        return (
            isinstance(mounts, Mapping)
            and set(mounts) == {"data"}
            and isinstance(data_mount, Mapping)
            and data_mount.get("storage") == "project"
            and "root" not in data_mount
        )

    @staticmethod
    def _current_state(
        config: dict[str, Any] | None,
        marker: dict[str, Any] | None,
        config_marker: dict[str, Any] | None,
        manifest_uuid: object,
    ) -> dict[str, Any] | None:
        if config is None or marker is None or config_marker is None:
            return None
        source = config.get("source")
        source_format = source.get("format") if isinstance(source, dict) else None
        source_schema = (
            source.get("schema_version") if isinstance(source, dict) else None
        )
        marker_uuid = marker.get("project_uuid")
        if (
            config.get("config_version") != 12
            or source_format != "markdown"
            or source_schema != 4
            or marker.get("schema_version") != 1
            or marker.get("layout_version") != 3
            or marker.get("tool") != "archledger"
            or marker.get("mount") != "data"
            or marker.get("storage") != "project"
            or config_marker.get("schema_version") != 1
            or config_marker.get("layout_version") != 3
            or config_marker.get("tool") != "archledger"
            or config_marker.get("mount") != "config"
            or config_marker.get("storage") != "project"
            or not isinstance(marker_uuid, str)
            or config_marker.get("project_uuid") != marker_uuid
            or (isinstance(manifest_uuid, str) and marker_uuid != manifest_uuid)
        ):
            return None
        return {
            "config_version": 12,
            "source_schema_version": 4,
            "layout_version": 3,
            "project_uuid": marker_uuid,
        }

    @staticmethod
    def _is_exact_source(root: Path, candidate: LegacyCandidate) -> bool:
        config = candidate.config
        if (
            candidate.config_path != root / ".ledger" / "arch" / "archledger.toml"
            or candidate.data_root is None
            or not candidate.data_root.is_dir()
            or config is None
        ):
            return False
        source = config.get("source")
        return (
            config.get("config_version") == 10
            and isinstance(source, dict)
            and source.get("format") == "markdown"
            and source.get("schema_version") == 4
        )

    @staticmethod
    def _source_paths(context: ArchledgerContext) -> tuple[str, ...]:
        paths = [
            context.manifest_path,
            context.canonical_config_path,
            context.canonical_config_path.parent / ".ledger-project.toml",
            context.canonical_data_root,
        ]
        for candidate in context.legacy_candidates:
            paths.append(candidate.config_path)
            if candidate.data_root is not None:
                paths.append(candidate.data_root)
        return tuple(str(path) for path in paths)

    @staticmethod
    def _relative_path(root: Path, path: Path | None) -> str | None:
        if path is None:
            return None
        return path.relative_to(root).as_posix()

    @classmethod
    def _find_receipt(
        cls,
        context: ArchledgerContext,
        candidate: LegacyCandidate,
        manifest_uuid: object,
    ) -> tuple[tuple[Path, str] | None, Path | None]:
        if candidate.data_root is None or not isinstance(manifest_uuid, str):
            return None, None
        receipt_dir = (
            context.project_root / ".ledgermigrate" / "providers" / "archledger"
        )
        if receipt_dir.is_symlink() or not receipt_dir.is_dir():
            return None, None
        source_fingerprint = fingerprint_paths(
            context.project_root, (candidate.config_path, candidate.data_root)
        )
        config_relative = cls._relative_path(
            context.project_root, candidate.config_path
        )
        data_relative = cls._relative_path(context.project_root, candidate.data_root)
        stale_receipt: Path | None = None
        for receipt_path in sorted(receipt_dir.glob("*.json")):
            try:
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(receipt, dict) or (
                receipt.get("schema") != RECEIPT_SCHEMA
                or receipt.get("step_id") != EXACT_STEP_ID
                or receipt.get("legacy_config") != config_relative
                or receipt.get("legacy_data_root") != data_relative
                or receipt.get("target_uuid") != manifest_uuid
                or receipt.get("source_preserved") is not True
                or not isinstance(receipt.get("plan_source_fingerprint"), str)
                or not isinstance(receipt.get("actions"), list)
                or not isinstance(receipt.get("output_inventory"), dict)
                or not isinstance(receipt.get("output_fingerprint_at_apply"), str)
                or receipt.get("identity_policy") not in {"strict", "adopt-project"}
                or receipt.get("destination_policy")
                not in {"block", "replace-placeholders"}
            ):
                continue
            if receipt.get("legacy_source_fingerprint") == source_fingerprint:
                return (receipt_path, source_fingerprint), None
            stale_receipt = receipt_path
        return None, stale_receipt

    def build_cleanup_plan(
        self,
        *,
        project_root: Path,
        migration_receipt: Path,
        inputs: Mapping[str, object],
    ) -> Mapping[str, Any]:
        root = project_root.resolve()
        receipt_path = migration_receipt
        if not receipt_path.is_absolute():
            receipt_path = root / receipt_path
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            receipt = None
        valid = (
            isinstance(receipt, dict)
            and receipt.get("schema") == RECEIPT_SCHEMA
            and receipt.get("step_id") == EXACT_STEP_ID
            and receipt.get("source_preserved") is True
            and isinstance(receipt.get("legacy_config"), str)
            and isinstance(receipt.get("legacy_data_root"), str)
        )
        source_paths: tuple[Path, ...]
        target_paths: tuple[Path, ...]
        if valid:
            source_paths = (
                root / receipt["legacy_config"],
                root / receipt["legacy_data_root"],
            )
            context = discover_archledger_context(root)
            target_paths = (
                context.manifest_path,
                context.canonical_config_path,
                context.canonical_config_path.parent / ".ledger-project.toml",
                context.canonical_data_root,
            )
        else:
            source_paths = ()
            target_paths = ()
        return build_cleanup_plan(
            self,
            project_root=root,
            migration_receipt=receipt_path,
            source_paths=source_paths,
            target_paths=target_paths,
            inputs=inputs,
        )

    def apply_cleanup_plan(
        self,
        cleanup_plan: Mapping[str, Any],
        *,
        confirmation: str,
    ) -> Mapping[str, Any]:
        return apply_cleanup_plan(self, cleanup_plan, confirmation=confirmation)

    def verify_cleanup(self, project_root: Path) -> Mapping[str, Any]:
        return verify_cleanup(self, project_root)
