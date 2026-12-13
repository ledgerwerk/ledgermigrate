from __future__ import annotations

import hashlib
import json
from pathlib import Path

from ....errors import ApplyError, PlanError
from ....models import MigrationContext, ProviderPlanResult, StepApplyResult
from ..context import (
    TaskledgerContext,
    TaskledgerContextError,
    fingerprint_mounts,
    load_taskledger_context,
)


def build_layout4_topology_plan(
    context: TaskledgerContext, downstream: ProviderPlanResult
) -> ProviderPlanResult:
    if context.layout_version != 4:
        raise PlanError(
            "Taskledger layout-4 topology planning requires declared layout 4.",
            code="TASKLEDGER_LAYOUT4_SOURCE_INVALID",
            details={"layout_version": context.layout_version},
        )
    if context.storage_path.is_symlink() or not context.storage_path.is_file():
        raise PlanError(
            "Taskledger layout-4 storage metadata is missing or unsafe.",
            code="TASKLEDGER_LAYOUT4_STORAGE_INVALID",
            details={"path": str(context.storage_path)},
        )
    try:
        storage_bytes = context.storage_path.read_bytes()
    except OSError as exc:
        raise PlanError(
            f"Unable to read Taskledger layout-4 storage metadata: {exc}",
            code="TASKLEDGER_SOURCE_UNREADABLE",
            details={"path": str(context.storage_path)},
        ) from exc

    provider_data = dict(downstream.provider_data)
    migration_plan = provider_data.get("layout5_migration_plan")
    if (
        not isinstance(migration_plan, dict)
        or migration_plan.get("source_layout_version") != 4
    ):
        raise PlanError(
            "Taskledger layout-4 topology plan has no matching downstream migration.",
            code="TASKLEDGER_LAYOUT4_PLAN_INVALID",
        )
    provider_data["layout4_to5"] = {
        "storage_meta": str(context.storage_path),
        "storage_sha256": hashlib.sha256(storage_bytes).hexdigest(),
        "source_layout_version": 4,
        "target_layout_version": 5,
        "transition": "canonical-storage-topology",
        "mutation": "folded_into_layout5_to_layout6_transaction",
    }
    return ProviderPlanResult(
        source_fingerprint=downstream.source_fingerprint,
        blockers=downstream.blockers,
        warnings=downstream.warnings,
        provider_data=provider_data,
        backup_mode="provider",
    )


def _has_matching_layout5_journal(
    context: MigrationContext, raw_mounts: dict[str, object]
) -> bool:
    data_mount = raw_mounts.get("data")
    if not isinstance(data_mount, str):
        return False
    journal_path = (
        Path(data_mount) / "migrations" / "taskledger-layout5-to-layout6.json"
    )
    try:
        journal = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(journal, dict):
        return False
    provider_plan = journal.get("provider_plan")
    return (
        journal.get("plan_id") == context.plan.plan_id
        and journal.get("source_fingerprint") == context.plan.source_fingerprint
        and journal.get("status")
        in {"prepared", "in_progress", "interrupted", "complete"}
        and journal.get("migration_plan")
        == context.plan.provider_data.get("layout5_migration_plan")
        and isinstance(provider_plan, dict)
        and provider_plan.get("provider_data") == context.plan.provider_data
        and provider_plan.get("source_fingerprint") == context.plan.source_fingerprint
    )


def apply_layout4_to_layout5(context: MigrationContext) -> StepApplyResult:
    raw_transition = context.plan.provider_data.get("layout4_to5")
    raw_mounts = context.plan.provider_data.get("mounts")
    raw_storage_meta = context.plan.provider_data.get("storage_meta")
    if (
        context.plan.source_format != "taskledger:layout-4"
        or not isinstance(raw_transition, dict)
        or not isinstance(raw_mounts, dict)
        or not isinstance(raw_storage_meta, str)
    ):
        raise ApplyError(
            "Taskledger layout-4 topology plan is invalid.",
            code="TASKLEDGER_LAYOUT4_PLAN_INVALID",
        )
    if (
        raw_transition.get("source_layout_version") != 4
        or raw_transition.get("target_layout_version") != 5
        or raw_transition.get("transition") != "canonical-storage-topology"
        or raw_transition.get("mutation")
        != "folded_into_layout5_to_layout6_transaction"
        or raw_transition.get("storage_meta") != raw_storage_meta
    ):
        raise ApplyError(
            "Taskledger layout-4 topology transition data is invalid.",
            code="TASKLEDGER_LAYOUT4_PLAN_INVALID",
        )

    try:
        current = load_taskledger_context(context.project_root)
    except TaskledgerContextError as exc:
        raise ApplyError(
            f"Taskledger canonical topology changed after planning: {exc}",
            code="LEDGERMIGRATE_STALE_PLAN",
        ) from exc
    if (
        current is None
        or current.layout_version != 4
        or current.project_uuid != context.plan.provider_data.get("ledger_project_uuid")
        or {name: str(path) for name, path in current.mounts.items()} != raw_mounts
        or str(current.storage_path) != raw_storage_meta
    ):
        raise ApplyError(
            "Taskledger canonical topology changed after layout-4 planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    fingerprint_matches = (
        fingerprint_mounts(current.mounts) == context.plan.source_fingerprint
    )
    recovered_transaction = not fingerprint_matches and _has_matching_layout5_journal(
        context, raw_mounts
    )
    if not fingerprint_matches and not recovered_transaction:
        raise ApplyError(
            "Taskledger sources changed after layout-4 planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
        )
    try:
        storage_bytes = current.storage_path.read_bytes()
    except OSError as exc:
        raise ApplyError(
            f"Unable to read Taskledger layout-4 storage metadata: {exc}",
            code="TASKLEDGER_LAYOUT4_STORAGE_INVALID",
            details={"path": str(current.storage_path)},
        ) from exc
    expected_digest = raw_transition.get("storage_sha256")
    if (
        not isinstance(expected_digest, str)
        or hashlib.sha256(storage_bytes).hexdigest() != expected_digest
    ):
        raise ApplyError(
            "Taskledger layout-4 storage metadata changed after planning.",
            code="LEDGERMIGRATE_STALE_PLAN",
            details={"path": str(current.storage_path)},
        )

    return StepApplyResult(
        status="validated",
        details={
            "source_layout_version": 4,
            "target_layout_version": 5,
            "transition": "canonical-storage-topology",
            "changed": False,
            "metadata_update": "folded_into_layout5_to_layout6_transaction",
            "current_format_repair": False,
            "recovered_layout5_transaction": recovered_transaction,
        },
    )
