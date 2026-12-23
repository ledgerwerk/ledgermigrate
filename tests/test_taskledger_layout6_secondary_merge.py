from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

from ledgercore import uuid7

from ledgermigrate.tools.taskledger.migrations.layout6_attribution import (
    ReviewedLayout6Attributions,
    ReviewedLayout6SnapshotAttribution,
)
from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    Layout6Namespace,
)
from ledgermigrate.tools.taskledger.migrations.layout6_identity_resolution import (
    AliasClaim,
    Layout6IdentityResolver,
)
from ledgermigrate.tools.taskledger.migrations.layout6_secondary_merge import (
    _inspect_agent_logs,
    assess_events,
    assess_snapshots,
    collect_repo_registry,
)


def _namespace(root: Path, ref: str) -> Layout6Namespace:
    return Layout6Namespace(
        ref=ref,
        data_dir=root / ref / "data",
        logs_dir=root / ref / "logs",
        indexes_dir=root / ref / "indexes",
        runtime_dir=root / ref / "runtime",
    )


def _resolver(ref: str, aliases: dict[str, UUID]) -> Layout6IdentityResolver:
    return Layout6IdentityResolver(
        tuple(
            AliasClaim(ref, alias, task_uuid, "inventory_alias", Path(str(task_uuid)))
            for alias, task_uuid in aliases.items()
        )
    )


def _event(
    event_id: str,
    task_id: str,
    *,
    task_uuid: UUID | None = None,
    data: dict[str, object] | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": 1,
        "object_type": "event",
        "file_version": "v2",
        "event_id": event_id,
        "ts": "2026-11-13T04:05:06+00:00",
        "event": "task.updated",
        "task_id": task_id,
        "actor": {"actor_type": "agent", "actor_name": "test"},
        "harness": None,
        "data": {} if data is None else data,
    }
    if task_uuid is not None:
        payload["task_uuid"] = str(task_uuid)
    return payload


def _write_event(namespace: Layout6Namespace, payload: dict[str, object]) -> None:
    namespace.events_dir.mkdir(parents=True, exist_ok=True)
    path = namespace.events_dir / "2026-11-13.ndjson"
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True) + "\n")


def test_global_events_preserve_sentinel_and_deduplicate_across_refs(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    payload = _event("evt-global", "*")
    _write_event(main, payload)
    _write_event(feature, payload)

    assessment = assess_events((feature, main), Layout6IdentityResolver(()), {})

    assert assessment.blockers == ()
    assert assessment.event_count == 2
    assert assessment.global_event_count == 2
    assert len(assessment.events_to_write) == 1
    written = assessment.events_to_write[0].to_dict()
    assert written["task_id"] == "*"
    assert "task_uuid" not in written
    assert assessment.deduplications[0]["kind"] == "event"


def test_global_event_with_uuid_and_conflicting_duplicates_block(
    tmp_path: Path,
) -> None:
    namespace = _namespace(tmp_path, "main")
    task_uuid = uuid7()
    _write_event(namespace, _event("evt-global-conflict", "*", task_uuid=task_uuid))

    global_assessment = assess_events(
        (namespace,),
        _resolver("main", {"task-0001": task_uuid}),
        {task_uuid: "task-0001"},
    )
    assert global_assessment.blockers[0]["code"] == "global_event_uuid_conflict"

    second = _namespace(tmp_path, "feature")
    _write_event(namespace, _event("evt-duplicate", "*", data={"value": "one"}))
    _write_event(second, _event("evt-duplicate", "*", data={"value": "two"}))
    conflicting = assess_events((namespace, second), Layout6IdentityResolver(()), {})
    assert any(
        blocker["code"] == "duplicate_event_id" for blocker in conflicting.blockers
    )


def test_ambiguous_event_blocks_and_durable_history_resolves_it(tmp_path: Path) -> None:
    namespace = _namespace(tmp_path, "main")
    first, second = uuid7(), uuid7()
    resolver = Layout6IdentityResolver(
        (
            AliasClaim("main", "task-0042", first, "inventory_alias", Path("first")),
            AliasClaim("main", "task-0042", second, "display_alias", Path("second")),
        )
    )
    payload = _event("evt-ambiguous", "task-0042")
    _write_event(namespace, payload)

    blocked = assess_events(
        (namespace,), resolver, {first: "task-0001", second: "task-0002"}
    )
    assert blocked.unresolved_events[0]["code"] == "ambiguous_task_alias_reference"
    assert blocked.unresolved_events[0]["candidate_task_uuids"] == sorted(
        (str(first), str(second))
    )

    resolved = assess_events(
        (namespace,),
        resolver,
        {first: "task-0001", second: "task-0002"},
        {
            "evt-ambiguous": {
                "task_uuid": str(second),
                "source_legacy_task_id": "task-0042",
                "basis": "reviewed_candidate_boundary",
            }
        },
    )
    assert resolved.blockers == ()
    assert resolved.events_to_write[0].task_id == "task-0002"
    assert resolved.events_to_write[0].task_uuid == str(second)


def test_snapshot_owner_from_run_reference_preserves_exact_bytes(
    tmp_path: Path,
) -> None:
    namespace = _namespace(tmp_path, "main")
    task_uuid = uuid7()
    task_path = namespace.tasks_dir / str(task_uuid)
    runs_dir = task_path / "runs"
    runs_dir.mkdir(parents=True)
    run = runs_dir / "run.md"
    run.write_text(
        "---\nworkspace_snapshot_ref: "
        "runtime/workspace-snapshots/task-0001/snapshot.json\n---\nrun\n",
        encoding="utf-8",
    )
    snapshot = namespace.workspace_snapshots_dir / "task-0001" / "snapshot.json"
    snapshot.parent.mkdir(parents=True)
    original_bytes = b'{"body":"preserve exact bytes"}\n'
    snapshot.write_bytes(original_bytes)
    task_source = SimpleNamespace(
        namespace=namespace, path=task_path, task_uuid=task_uuid
    )

    assessment = assess_snapshots(
        (namespace,),
        (task_source,),
        _resolver("main", {"task-0001": task_uuid}),
        {task_uuid: "task-0001"},
    )

    assert assessment.blockers == ()
    assert assessment.resolved_snapshots[0].basis == "unique_run_reference_owner"
    assert assessment.resolved_snapshots[0].source.content == original_bytes
    assert assessment.resolved_snapshots[0].source.source_sha256


def test_reviewed_snapshot_owner_conflicts_resolve_only_exact_sources(
    tmp_path: Path,
) -> None:
    namespace = _namespace(tmp_path, "main")
    first_legacy_owner, first_run_owner = uuid7(), uuid7()
    second_legacy_owner, second_run_owner = uuid7(), uuid7()
    claims = (
        AliasClaim(
            "main",
            "task-0001",
            first_legacy_owner,
            "authoritative_legacy",
            Path("legacy/task-0001"),
        ),
        AliasClaim(
            "main",
            "task-0057",
            first_run_owner,
            "authoritative_legacy",
            Path("tasks/task-0057"),
        ),
        AliasClaim(
            "main",
            "task-0002",
            second_legacy_owner,
            "authoritative_legacy",
            Path("legacy/task-0002"),
        ),
        AliasClaim(
            "main",
            "task-0058",
            second_run_owner,
            "authoritative_legacy",
            Path("tasks/task-0058"),
        ),
    )
    resolver = Layout6IdentityResolver(claims)
    aliases = {
        first_legacy_owner: "task-0001",
        first_run_owner: "task-0057",
        second_legacy_owner: "task-0002",
        second_run_owner: "task-0058",
    }
    snapshot_bytes = {
        "task-0001/first.json": b'{"snapshot":"first"}\n',
        "task-0002/second.json": b'{"snapshot":"second"}\n',
    }
    task_sources = []
    for relative_path, owner_uuid in (
        ("task-0001/first.json", first_run_owner),
        ("task-0002/second.json", second_run_owner),
    ):
        snapshot_ref = f"runtime/workspace-snapshots/{relative_path}"
        run_path = tmp_path / "source-tasks" / str(owner_uuid) / "runs" / "run.md"
        run_path.parent.mkdir(parents=True)
        run_path.write_text(
            f"---\nworkspace_snapshot_ref: {snapshot_ref}\n---\n",
            encoding="utf-8",
        )
        snapshot_path = namespace.workspace_snapshots_dir / relative_path
        snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        snapshot_path.write_bytes(snapshot_bytes[relative_path])
        task_sources.append(
            SimpleNamespace(
                namespace=namespace,
                path=run_path.parent.parent,
                task_uuid=owner_uuid,
            )
        )

    blocked = assess_snapshots((namespace,), tuple(task_sources), resolver, aliases)
    assert [item["code"] for item in blocked.blockers] == [
        "workspace_snapshot_owner_conflict",
        "workspace_snapshot_owner_conflict",
    ]

    decisions = (
        ReviewedLayout6SnapshotAttribution(
            "main",
            "task-0001/first.json",
            hashlib.sha256(snapshot_bytes["task-0001/first.json"]).hexdigest(),
            first_run_owner,
        ),
    )
    partial_review = ReviewedLayout6Attributions(
        4, "a" * 64, "b" * 64, (), decisions, ()
    )
    partial = assess_snapshots(
        (namespace,), tuple(task_sources), resolver, aliases, partial_review
    )
    assert [item["relative_path"] for item in partial.blockers] == [
        "task-0002/second.json"
    ]
    assert partial.resolved_snapshots[0].task_uuid == first_run_owner
    assert partial.resolved_snapshots[0].basis == "operator_reviewed_layout_migration"
    assert (
        partial.resolved_snapshots[0].source.content
        == snapshot_bytes["task-0001/first.json"]
    )

    complete_review = ReviewedLayout6Attributions(
        4,
        "a" * 64,
        "c" * 64,
        (),
        (
            *decisions,
            ReviewedLayout6SnapshotAttribution(
                "main",
                "task-0002/second.json",
                hashlib.sha256(snapshot_bytes["task-0002/second.json"]).hexdigest(),
                second_run_owner,
            ),
        ),
        (),
    )
    resolved = assess_snapshots(
        (namespace,), tuple(task_sources), resolver, aliases, complete_review
    )
    assert resolved.blockers == ()
    assert [item.task_uuid for item in resolved.resolved_snapshots] == [
        first_run_owner,
        second_run_owner,
    ]
    assert [item.source.content for item in resolved.resolved_snapshots] == [
        snapshot_bytes["task-0001/first.json"],
        snapshot_bytes["task-0002/second.json"],
    ]


def test_reviewed_explicit_snapshot_owner_conflict_selects_a_candidate(
    tmp_path: Path,
) -> None:
    namespace = _namespace(tmp_path, "main")
    explicit_owner, run_owner = uuid7(), uuid7()
    resolver = Layout6IdentityResolver(
        (
            AliasClaim(
                "main",
                "task-0001",
                explicit_owner,
                "authoritative_legacy",
                Path("legacy/task-0001"),
            ),
            AliasClaim(
                "main",
                "task-0057",
                run_owner,
                "authoritative_legacy",
                Path("tasks/task-0057"),
            ),
        )
    )
    aliases = {explicit_owner: "task-0001", run_owner: "task-0057"}
    relative_path = "task-0001/snapshot.json"
    snapshot_bytes = json.dumps({"task_uuid": str(explicit_owner)}).encode("utf-8")
    snapshot_path = namespace.workspace_snapshots_dir / relative_path
    snapshot_path.parent.mkdir(parents=True)
    snapshot_path.write_bytes(snapshot_bytes)

    run_path = tmp_path / "source-task" / str(run_owner) / "runs" / "run.md"
    run_path.parent.mkdir(parents=True)
    run_path.write_text(
        "---\nworkspace_snapshot_ref: "
        "runtime/workspace-snapshots/task-0001/snapshot.json\n---\n",
        encoding="utf-8",
    )
    task_sources = (
        SimpleNamespace(
            namespace=namespace,
            path=run_path.parent.parent,
            task_uuid=run_owner,
        ),
    )

    blocked = assess_snapshots((namespace,), task_sources, resolver, aliases)
    assert blocked.blockers[0]["code"] == "workspace_snapshot_owner_conflict"
    assert blocked.blockers[0]["candidate_task_uuids"] == sorted(
        (str(explicit_owner), str(run_owner))
    )

    reviewed = ReviewedLayout6Attributions(
        4,
        "a" * 64,
        "b" * 64,
        (),
        (
            ReviewedLayout6SnapshotAttribution(
                "main",
                relative_path,
                hashlib.sha256(snapshot_bytes).hexdigest(),
                run_owner,
            ),
        ),
        (),
    )
    resolved = assess_snapshots((namespace,), task_sources, resolver, aliases, reviewed)
    assert resolved.blockers == ()
    assert resolved.resolved_snapshots[0].task_uuid == run_owner
    assert resolved.resolved_snapshots[0].basis == "operator_reviewed_layout_migration"
    assert resolved.resolved_snapshots[0].source.content == snapshot_bytes


def test_agent_logs_deduplicate_equal_bytes_and_block_conflicts(tmp_path: Path) -> None:
    first = _namespace(tmp_path, "main")
    second = _namespace(tmp_path, "feature")
    for namespace, content in ((first, b"same"), (second, b"same")):
        namespace.agent_logs_dir.mkdir(parents=True)
        (namespace.agent_logs_dir / "agent.log").write_bytes(content)

    logs: dict[str, bytes] = {}
    sources: dict[str, tuple[str, str]] = {}
    _count, blockers, _deduplications = _inspect_agent_logs(first, logs, sources)
    _count, next_blockers, deduplications = _inspect_agent_logs(second, logs, sources)
    assert blockers == []
    assert next_blockers == []
    assert deduplications[0]["kind"] == "agent_log"

    (second.agent_logs_dir / "agent.log").write_bytes(b"different")
    logs.clear()
    sources.clear()
    _inspect_agent_logs(first, logs, sources)
    _count, blockers, _deduplications = _inspect_agent_logs(second, logs, sources)
    assert blockers[0]["code"] == "conflicting_agent_log"


def test_repository_registry_only_deduplicates_identical_bytes(tmp_path: Path) -> None:
    first = _namespace(tmp_path, "main")
    second = _namespace(tmp_path, "feature")
    first.data_dir.mkdir(parents=True)
    second.data_dir.mkdir(parents=True)
    first.repo_registry_path.write_bytes(b'{"repos":[]}\n')
    second.repo_registry_path.write_bytes(b'{"repos":[]}\n')

    content, blockers, deduplications = collect_repo_registry((second, first))

    assert content == b'{"repos":[]}\n'
    assert blockers == []
    assert deduplications[0]["deduplicated_count"] == 1

    second.repo_registry_path.write_bytes(b'{"repos":["different"]}\n')
    content, blockers, deduplications = collect_repo_registry((first, second))
    assert content is None
    assert blockers[0]["code"] == "conflicting_repo_registry"
    assert deduplications == []
