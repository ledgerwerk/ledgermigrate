from __future__ import annotations

from pathlib import Path
from uuid import UUID

from ledgercore import uuid7

from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    Layout6Namespace,
)
from ledgermigrate.tools.taskledger.migrations.layout6_primary import (
    collect_introductions,
    collect_releases,
    reconcile_duplicate_identities,
    rewrite_task_metadata,
    scan_layout6_tasks,
)

_PROJECT_UUID = "5c7db1cc-1b4e-4ab8-9d8a-f270695846ad"


def _namespace(root: Path, ref: str) -> Layout6Namespace:
    return Layout6Namespace(
        ref=ref,
        data_dir=root / ref / "data",
        logs_dir=root / ref / "logs",
        indexes_dir=root / ref / "indexes",
        runtime_dir=root / ref / "runtime",
    )


def _write_task(
    namespace: Layout6Namespace,
    task_uuid: UUID,
    *,
    task_id: str,
    body: str = "Task body.",
    extra: str = "",
) -> Path:
    task_dir = namespace.tasks_dir / str(task_uuid)
    task_dir.mkdir(parents=True, exist_ok=True)
    path = task_dir / "task.md"
    path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        f"id: {task_id}\n"
        f"title: {task_id}\n"
        f"slug: {task_id}\n"
        "status_stage: draft\n"
        f"{extra}"
        "---\n"
        f"{body}\n",
        encoding="utf-8",
    )
    return path


def _write_intro(
    namespace: Layout6Namespace,
    name: str,
    *,
    intro_id: str,
    slug: str,
    title: str,
    body: str,
) -> Path:
    namespace.introductions_dir.mkdir(parents=True, exist_ok=True)
    path = namespace.introductions_dir / name
    path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: intro\n"
        f"id: {intro_id}\n"
        f"slug: {slug}\n"
        f"title: {title}\n"
        "labels: []\n"
        "created_at: '2025-01-01T00:00:00Z'\n"
        "updated_at: '2025-01-01T00:00:00Z'\n"
        "---\n"
        f"{body}\n",
        encoding="utf-8",
    )
    return path


def test_scans_all_namespaces_and_rewrites_uuid_qualified_relationships(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    first, second = sorted((uuid7(), uuid7()), key=lambda value: value.int)
    first_path = _write_task(
        main,
        first,
        task_id="task-0001",
        extra=f"parent_task_id: task-0002\nparent_task_uuid: {second}\n",
    )
    _write_task(main, second, task_id="task-0002")
    _write_task(feature, first, task_id="task-0001")

    inventory = scan_layout6_tasks((feature, main), _PROJECT_UUID)

    assert inventory.blockers == ()
    assert len(inventory.identities) == 3
    assert inventory.project_aliases[first] == "task-0001"
    assert inventory.project_aliases[second] == "task-0002"
    source = next(task for task in inventory.tasks if task.task_path == first_path)
    blockers: list[dict[str, object]] = []
    rewritten = rewrite_task_metadata(
        source.metadata,
        task=source,
        aliases=inventory.project_aliases,
        resolver=inventory.resolver,
        introduction_map={},
        blockers=blockers,
    )

    assert blockers == []
    assert rewritten["parent_task_id"] == inventory.project_aliases[second]
    assert rewritten["parent_task_uuid"] == str(second)


def test_ambiguous_alias_only_relationship_blocks_without_guessing(
    tmp_path: Path,
) -> None:
    namespace = _namespace(tmp_path, "main")
    first, second, owner = uuid7(), uuid7(), uuid7()
    _write_task(namespace, first, task_id="task-0042")
    _write_task(namespace, second, task_id="task-0042")
    owner_path = _write_task(
        namespace,
        owner,
        task_id="task-0001",
        extra="parent_task_id: task-0042\n",
    )

    inventory = scan_layout6_tasks((namespace,), _PROJECT_UUID)
    source = next(task for task in inventory.tasks if task.task_path == owner_path)
    blockers: list[dict[str, object]] = []
    rewrite_task_metadata(
        source.metadata,
        task=source,
        aliases=inventory.project_aliases,
        resolver=inventory.resolver,
        introduction_map={},
        blockers=blockers,
    )

    assert any(
        blocker["code"] == "ambiguous_task_alias_reference" for blocker in blockers
    )

    external_blockers: list[dict[str, object]] = []
    rewrite_task_metadata(
        {"schema_version": 1, "object_type": "change", "task_id": "task-0042"},
        task=source,
        aliases=inventory.project_aliases,
        resolver=inventory.resolver,
        introduction_map={},
        blockers=external_blockers,
        is_task_record=False,
    )
    assert any(
        blocker["code"] == "ambiguous_task_alias_reference"
        and blocker["field"] == "task_id"
        for blocker in external_blockers
    )


def test_ambiguous_owner_task_id_resolves_to_owning_task(tmp_path: Path) -> None:
    namespace = _namespace(tmp_path, "main")
    owner, other = uuid7(), uuid7()
    owner_path = _write_task(namespace, owner, task_id="task-0042")
    _write_task(namespace, other, task_id="task-0042")
    inventory = scan_layout6_tasks((namespace,), _PROJECT_UUID)
    source = next(task for task in inventory.tasks if task.task_path == owner_path)
    blockers: list[dict[str, object]] = []

    rewritten = rewrite_task_metadata(
        {"schema_version": 1, "object_type": "change", "task_id": "task-0042"},
        task=source,
        aliases=inventory.project_aliases,
        resolver=inventory.resolver,
        introduction_map={},
        blockers=blockers,
        is_task_record=False,
    )

    assert blockers == []
    assert rewritten["task_id"] == inventory.project_aliases[owner]
    assert rewritten["task_uuid"] == str(owner)


def test_duplicate_task_bundles_dedupe_only_when_semantically_equal(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    task_uuid = uuid7()
    _write_task(main, task_uuid, task_id="task-0001")
    feature_task = _write_task(feature, task_uuid, task_id="task-0001")

    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)
    (
        blockers,
        deduplications,
        tombstone_deduplications,
        _,
    ) = reconcile_duplicate_identities(inventory, {})
    assert blockers == []
    assert deduplications[0]["kind"] == "task_bundle"
    assert tombstone_deduplications == []

    feature_task.write_text(feature_task.read_text(encoding="utf-8") + "Changed.\n")
    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)
    blockers, deduplications, _, _ = reconcile_duplicate_identities(inventory, {})
    assert deduplications == []
    assert blockers[0]["code"] == "divergent_task_uuid"


def test_duplicate_task_bundles_normalize_unquoted_yaml_timestamps(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    task_uuid = uuid7()
    main_task = _write_task(main, task_uuid, task_id="task-0001")
    feature_task = _write_task(feature, task_uuid, task_id="task-0001")
    change = (
        "---\n"
        "schema_version: 1\n"
        "object_type: change\n"
        "change_id: change-0001\n"
        "task_id: task-0001\n"
        "timestamp: 2026-06-13T08:12:11Z\n"
        "---\n"
        "Updated the task.\n"
    )
    for task_path in (main_task, feature_task):
        changes = task_path.parent / "changes"
        changes.mkdir()
        (changes / "change-0001.md").write_text(change, encoding="utf-8")

    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)
    blockers, deduplications, _, _ = reconcile_duplicate_identities(inventory, {})

    assert blockers == []
    assert deduplications[0]["kind"] == "task_bundle"


def test_introductions_deduplicate_semantically_and_block_same_scope_conflicts(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    _write_intro(
        main,
        "one.md",
        intro_id="intro-1",
        slug="overview",
        title="Overview",
        body="Shared body.",
    )
    _write_intro(
        feature,
        "copy.md",
        intro_id="intro-copy",
        slug="overview-copy",
        title="Overview",
        body="Shared body.",
    )

    assessment = collect_introductions((feature, main))
    assert assessment.blockers == ()
    assert len(assessment.deduplications) == 1
    assert assessment.id_map[("feature", "intro-copy")] == "intro-copy"

    _write_intro(
        main,
        "conflict.md",
        intro_id="intro-1",
        slug="conflict",
        title="Different",
        body="Different body.",
    )
    conflicted = collect_introductions((main,))
    assert any(
        blocker["code"] == "ambiguous_introduction_identity"
        for blocker in conflicted.blockers
    )


def _write_release(
    namespace: Layout6Namespace,
    name: str,
    *,
    boundary_task_id: str,
    boundary_task_uuid: UUID,
    body: str = "Release notes.",
) -> Path:
    namespace.releases_dir.mkdir(parents=True, exist_ok=True)
    path = namespace.releases_dir / name
    path.write_text(
        "---\n"
        "schema_version: 1\n"
        "object_type: release\n"
        "file_version: v2\n"
        "version: 1.0.0\n"
        f"boundary_task_id: {boundary_task_id}\n"
        f"boundary_task_uuid: {boundary_task_uuid}\n"
        "created_at: '2025-01-01T00:00:00Z'\n"
        "created_by:\n"
        "  actor_type: agent\n"
        "  actor_name: test\n"
        "---\n"
        f"{body}\n",
        encoding="utf-8",
    )
    return path


def test_release_versions_deduplicate_and_conflicting_copies_block(
    tmp_path: Path,
) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    task_uuid = uuid7()
    _write_task(main, task_uuid, task_id="task-0001")
    _write_task(feature, task_uuid, task_id="task-0001")
    _write_release(
        main,
        "release.md",
        boundary_task_id="task-0001",
        boundary_task_uuid=task_uuid,
    )
    feature_release = _write_release(
        feature,
        "release.md",
        boundary_task_id="task-0001",
        boundary_task_uuid=task_uuid,
    )
    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)

    assessment = collect_releases((feature, main), inventory.resolver)
    assert assessment.blockers == ()
    assert len(assessment.summaries) == 2
    assert assessment.deduplications[0]["kind"] == "release"

    _write_release(
        feature,
        "release.md",
        boundary_task_id="task-0001",
        boundary_task_uuid=task_uuid,
        body="Changed release notes.",
    )
    assert feature_release.exists()
    conflicted = collect_releases((main, feature), inventory.resolver)
    assert any(
        blocker["code"] == "divergent_release_version"
        for blocker in conflicted.blockers
    )


def _write_tombstone(
    namespace: Layout6Namespace,
    task_uuid: UUID,
    *,
    reason: str = "deleted",
) -> Path:
    namespace.tombstones_dir.mkdir(parents=True, exist_ok=True)
    path = namespace.tombstones_dir / f"{task_uuid}.toml"
    path.write_text(
        "schema_version = 2\n"
        'object_type = "task_identity_tombstone"\n'
        f'task_uuid = "{task_uuid}"\n'
        f'reason = "{reason}"\n'
        'created_at = "2025-01-01T00:00:00Z"\n'
        f'source_ledger_ref = "{namespace.ref}"\n'
        'source_legacy_task_id = "task-0001"\n',
        encoding="utf-8",
    )
    return path


def test_tombstones_dedupe_only_when_identity_evidence_matches(tmp_path: Path) -> None:
    main = _namespace(tmp_path, "main")
    feature = _namespace(tmp_path, "feature")
    task_uuid = uuid7()
    _write_tombstone(main, task_uuid)
    _write_tombstone(feature, task_uuid)

    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)
    (
        blockers,
        deduplications,
        tombstone_deduplications,
        _,
    ) = reconcile_duplicate_identities(inventory, {})
    assert blockers == []
    assert deduplications == []
    assert tombstone_deduplications[0]["deduplicated_count"] == 1

    _write_tombstone(feature, task_uuid, reason="different deletion evidence")
    inventory = scan_layout6_tasks((main, feature), _PROJECT_UUID)
    blockers, _deduplications, tombstone_deduplications, _ = (
        reconcile_duplicate_identities(inventory, {})
    )
    assert tombstone_deduplications == []
    assert blockers[0]["code"] == "duplicate_tombstone_uuid"


def test_task_bundle_symlinks_are_reported_as_blockers(tmp_path: Path) -> None:
    namespace = _namespace(tmp_path, "main")
    task_uuid = uuid7()
    task_path = _write_task(namespace, task_uuid, task_id="task-0001")
    outside = tmp_path / "outside.md"
    outside.write_text("outside", encoding="utf-8")
    (task_path.parent / "sidecar.md").symlink_to(outside)

    inventory = scan_layout6_tasks((namespace,), _PROJECT_UUID)

    assert any(blocker["code"] == "symlink_source" for blocker in inventory.blockers)
