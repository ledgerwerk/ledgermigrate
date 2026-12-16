from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ledgercore.errors import StorageBindingError
from ledgercore.storage_binding import read_storage_binding

from ...cleanup import (
    apply_cleanup_plan,
    build_cleanup_plan,
    verify_cleanup,
)
from ...errors import PlanError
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
from .context import ReleaseledgerContext, discover_releaseledger_context
from .journal import (
    apply_journal_recovery_plan,
    build_journal_recovery_plan,
    inspect_journals,
    verify_journal_recovery,
)
from .migrations.legacy_to_current import (
    RECEIPT_SCHEMA,
    SOURCE_FORMAT,
    STEP_ID,
    TARGET_FORMAT,
    _activated_fingerprint,
    _indexes_root,
    apply_legacy_plan,
    build_legacy_plan,
    revalidate_legacy_plan,
)


class ReleaseledgerProvider(ToolProvider):
    name = "releaseledger"
    current_format = TARGET_FORMAT
    doctor_command = ("releaseledger", "--json", "doctor")

    def validate_doctor_output(self, output: str) -> None:
        payload = json.loads(output)
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict) or result.get("ok") is not True:
            raise RuntimeError("Releaseledger doctor reported failed checks.")

    @staticmethod
    def _source_paths(context: ReleaseledgerContext) -> tuple[str, ...]:
        paths = [
            context.manifest_path,
            context.canonical_config_path,
            context.canonical_config_path.parent,
            context.canonical_data_root,
        ]
        paths.extend(context.legacy_config_paths)
        if context.legacy_data_root is not None:
            try:
                context.legacy_data_root.resolve(strict=False).relative_to(
                    context.project_root
                )
            except ValueError:
                pass
            else:
                paths.append(context.legacy_data_root)
        journal_dir = context.project_root / ".ledger" / "migrations"
        paths.extend(sorted(journal_dir.glob("*.toml")))
        return tuple(dict.fromkeys(str(path) for path in paths))

    @staticmethod
    def _journal_details(root: Path) -> dict[str, Any]:
        report = inspect_journals(root)
        return {
            "failed_journal_count": report["failed_journal_count"],
            "journal_state": report["journal_state"],
            "journal_set_sha256": report["journal_set_sha256"],
        }

    @staticmethod
    def _current_output_fingerprint(context: ReleaseledgerContext) -> str:
        manifest = context.manifest
        assert manifest is not None
        target = {
            "manifest": context.manifest_path.relative_to(
                context.project_root
            ).as_posix(),
            "config": context.canonical_config_path.relative_to(
                context.project_root
            ).as_posix(),
            "config_directory": context.canonical_config_path.parent.relative_to(
                context.project_root
            ).as_posix(),
            "data": context.canonical_data_root.relative_to(
                context.project_root
            ).as_posix(),
            "indexes": str(_indexes_root(context.project_root, manifest.project_uuid)),
        }
        return _activated_fingerprint(context.project_root, {"target": target})

    @staticmethod
    def _canonical_state(context: ReleaseledgerContext) -> dict[str, Any] | None:
        config = context.canonical_config
        manifest = context.manifest
        if config is None or manifest is None:
            return None
        registration = manifest.ledgers.get("releaseledger")
        if registration is None:
            return None
        mounts = registration.mounts
        if (
            set(mounts) != {"data", "indexes"}
            or mounts["data"].storage != "project"
            or mounts["indexes"].storage != "cache"
        ):
            return None
        if config.get("config_version") != 2:
            return None
        if context.manifest is None:
            return None
        indexes_root = _indexes_root(
            context.project_root, context.manifest.project_uuid
        )
        try:
            config_binding = read_storage_binding(context.canonical_config_path.parent)
            data_binding = read_storage_binding(context.canonical_data_root)
            indexes_binding = read_storage_binding(indexes_root)
        except StorageBindingError:
            return None
        expected_bindings = (
            (config_binding, "config", "project"),
            (data_binding, "data", "project"),
            (indexes_binding, "indexes", "cache"),
        )
        if any(
            binding.layout_version != 3
            or binding.project_uuid != context.manifest.project_uuid
            or binding.tool != "releaseledger"
            or binding.mount != mount
            or binding.storage != storage
            for binding, mount, storage in expected_bindings
        ):
            return None
        return {
            "config_version": 2,
            "layout_version": 3,
            "record_schema_version": 2,
            "project_uuid": context.manifest.project_uuid,
        }

    @staticmethod
    def _matching_receipt(
        context: ReleaseledgerContext, source_fingerprint: str, target_fingerprint: str
    ) -> Path | None:
        receipt_dir = (
            context.project_root / ".ledgermigrate" / "providers" / "releaseledger"
        )
        if receipt_dir.is_symlink() or not receipt_dir.is_dir():
            return None
        for path in sorted(receipt_dir.glob("*.json")):
            try:
                receipt = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if (
                isinstance(receipt, dict)
                and receipt.get("schema") == RECEIPT_SCHEMA
                and receipt.get("source_preserved") is True
                and receipt.get("legacy_source_fingerprint") == source_fingerprint
                and receipt.get("output_fingerprint_at_apply") == target_fingerprint
            ):
                return path
        return None

    def detect(self, project_root: Path) -> Detection:
        context = discover_releaseledger_context(project_root)
        root = context.project_root
        paths = self._source_paths(context)
        journal_details = self._journal_details(root)
        legacy_present = (
            bool(context.legacy_config_paths) or (root / ".releaseledger").exists()
        )
        base_details: dict[str, Any] = {
            **journal_details,
            "legacy_detected": legacy_present,
            "config_version": None,
            "layout_version": None,
            "record_schema_version": None,
        }
        if (
            not legacy_present
            and not context.canonical_config_path.exists()
            and not context.manifest_path.exists()
        ):
            return Detection(
                self.name,
                str(root),
                "not_found",
                None,
                self.current_format,
                base_details,
                paths,
            )

        canonical_invalid = (
            context.manifest_error is not None
            or context.canonical_config_error is not None
        )
        if canonical_invalid:
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {
                    **base_details,
                    "reason": context.manifest_error or context.canonical_config_error,
                    "legacy_relation": "ambiguous" if legacy_present else None,
                },
                paths,
            )

        canonical = self._canonical_state(context)
        if canonical is not None:
            details = {**base_details, **canonical}
            if legacy_present:
                relation = "divergent-or-ambiguous"
                matching_receipt: Path | None = None
                if (
                    len(context.legacy_config_paths) == 1
                    and context.legacy_data_root is not None
                ):
                    try:
                        source_fp = fingerprint_paths(
                            root,
                            (context.legacy_config_paths[0], context.legacy_data_root),
                        )
                        target_fp = self._current_output_fingerprint(context)
                        matching_receipt = self._matching_receipt(
                            context, source_fp, target_fp
                        )
                    except PlanError:
                        pass
                if matching_receipt is not None:
                    relation = "migrated-copy"
                    details["cleanup_safe"] = True
                    details["migration_receipt"] = matching_receipt.relative_to(
                        root
                    ).as_posix()
                details["legacy_relation"] = relation
                if matching_receipt is None:
                    return Detection(
                        self.name,
                        str(root),
                        "unsupported",
                        None,
                        self.current_format,
                        details,
                        paths,
                    )
            else:
                details["legacy_relation"] = "none"
                details["cleanup_safe"] = False
            return Detection(
                self.name,
                str(root),
                "current",
                self.current_format,
                self.current_format,
                details,
                paths,
            )

        if legacy_present:
            details = {**base_details, "legacy_relation": "pending-migration"}
            if context.legacy_config_error:
                details["legacy_error"] = context.legacy_config_error
            if (
                context.canonical_config_path.exists()
                or context.canonical_data_root.exists()
            ):
                details["canonical_shell_present"] = True
            return Detection(
                self.name,
                str(root),
                "migration_required",
                SOURCE_FORMAT,
                self.current_format,
                details,
                paths,
            )
        if context.canonical_config_path.exists() or context.manifest_path.exists():
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {
                    **base_details,
                    "reason": (
                        "canonical Releaseledger store is invalid or inconsistent"
                    ),
                },
                paths,
            )
        return Detection(
            self.name,
            str(root),
            "not_found",
            None,
            self.current_format,
            base_details,
            paths,
        )

    def steps(self) -> tuple[StepSpec, ...]:
        return (
            StepSpec(
                STEP_ID,
                SOURCE_FORMAT,
                self.current_format,
                "Migrate a Releaseledger config-v1 project and durable legacy "
                "data into Ledgercore layout 3.",
                "implemented",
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
        if tuple(step.step_id for step in route) == (STEP_ID,):
            return build_legacy_plan(project_root, detection, inputs)
        return super().build_step_plan(
            project_root=project_root, detection=detection, route=route, inputs=inputs
        )

    def revalidate_step_plan(
        self,
        *,
        project_root: Path,
        detection: Detection,
        route: Sequence[StepSpec],
        provider_data: Mapping[str, object],
    ) -> ProviderPlanResult:
        if tuple(step.step_id for step in route) == (STEP_ID,):
            return revalidate_legacy_plan(project_root, detection, provider_data)
        return super().revalidate_step_plan(
            project_root=project_root,
            detection=detection,
            route=route,
            provider_data=provider_data,
        )

    def apply_step(
        self, context: MigrationContext, step: StepSpec
    ) -> StepApplyResult | None:
        return apply_legacy_plan(context, step)

    def apply_already_applied(self, plan: MigrationPlan) -> ApplyResult | None:
        detection = self.detect(Path(plan.project_root))
        receipt = detection.details.get("migration_receipt")
        if detection.status != "current" or not isinstance(receipt, str):
            return None
        path = Path(plan.project_root) / receipt
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        if (
            not isinstance(data, dict)
            or data.get("plan_id") != plan.plan_id
            or data.get("schema") != RECEIPT_SCHEMA
        ):
            return None

        return ApplyResult(
            tool=self.name,
            project_root=plan.project_root,
            plan_id=plan.plan_id,
            status="already_applied",
            receipt_path=None,
            backup_path=None,
            steps=tuple(step.step_id for step in plan.steps),
            provider_receipt_path=str(path),
            details={"already_applied": True},
        )

    def verify_local(self, project_root: Path) -> Detection:
        detection = self.detect(project_root)
        if detection.status != "current":
            return detection
        context = discover_releaseledger_context(project_root)
        try:
            read_storage_binding(context.canonical_config_path.parent)
            read_storage_binding(context.canonical_data_root)
        except StorageBindingError as exc:
            return Detection(
                self.name,
                str(context.project_root),
                "unsupported",
                None,
                self.current_format,
                {**detection.details, "reason": str(exc)},
                detection.source_paths,
            )
        return detection

    def inspect_journals(self, project_root: Path) -> Mapping[str, Any]:
        return inspect_journals(project_root)

    def build_journal_recovery_plan(
        self, *, project_root: Path, inputs: Mapping[str, object]
    ) -> Mapping[str, Any]:
        return build_journal_recovery_plan(project_root, inputs)

    def apply_journal_recovery_plan(
        self, recovery_plan: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        return apply_journal_recovery_plan(recovery_plan)

    def verify_journal_recovery(self, project_root: Path) -> Mapping[str, Any]:
        return verify_journal_recovery(project_root)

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
            and receipt.get("source_preserved") is True
            and isinstance(receipt.get("source"), dict)
            and isinstance(receipt.get("target"), dict)
        )
        source_paths: tuple[Path, ...]
        target_paths: tuple[Path, ...]
        if valid:
            source = receipt["source"]
            target = receipt["target"]
            source_paths = (
                root / str(source["config_path"]),
                root / str(source["data_root"]),
            )
            target_paths = (
                root / str(target["manifest"]),
                root / str(target["config"]),
                root / str(target["config_directory"]) / ".ledger-project.toml",
                root / str(target["data"]),
                Path(str(target["indexes"])) / ".ledger-project.toml",
            )
        else:
            source_paths = ()
            target_paths = ()
        journal_report = self.verify_journal_recovery(root)
        blockers: list[dict[str, Any]] = []
        if not journal_report.get("recovery_resolved", False):
            blockers.append(
                {
                    "code": "LEDGERMIGRATE_CLEANUP_JOURNAL_BLOCKED",
                    "message": (
                        "Unresolved Releaseledger migration journals block "
                        "source cleanup."
                    ),
                    "journal_report": journal_report,
                }
            )
        return build_cleanup_plan(
            self,
            project_root=root,
            migration_receipt=receipt_path,
            source_paths=source_paths,
            target_paths=target_paths,
            blockers=blockers,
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
