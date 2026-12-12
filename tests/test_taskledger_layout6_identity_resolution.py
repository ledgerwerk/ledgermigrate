from __future__ import annotations

from pathlib import Path

from ledgercore import uuid7

from ledgermigrate.tools.taskledger.migrations.layout6_identity_resolution import (
    AliasClaim,
    Layout6IdentityResolver,
    reference_blocker,
    resolve_task_uuid,
)


def test_weak_alias_collision_and_uuid_disambiguation() -> None:
    first, second = uuid7(), uuid7()
    resolver = Layout6IdentityResolver(
        (
            AliasClaim(
                "main", "task-0037", first, "inventory_alias", Path("first/task.md")
            ),
            AliasClaim(
                "main", "task-0037", second, "display_alias", Path("second/task.md")
            ),
        )
    )

    collision = resolver.collisions()[0]
    assert collision["kind"] == "display_alias_collision"
    assert collision["blocking"] is False
    assert resolver.resolve("main", "task-0037", str(first)).task_uuid == first

    ambiguous = resolver.resolve("main", "task-0037", None)
    assert ambiguous.status == "ambiguous"
    assert ambiguous.candidates == tuple(
        sorted((first, second), key=lambda item: item.int)
    )
    blocker = reference_blocker(
        ambiguous,
        source_scope="main",
        path=Path("task.md"),
        field="parent_task_id",
        task_id="task-0037",
        task_uuid=None,
    )
    assert blocker == {
        "code": "ambiguous_task_alias_reference",
        "source_ledger_ref": "main",
        "path": "task.md",
        "field": "parent_task_id",
        "task_id": "task-0037",
        "task_uuid": None,
        "candidate_task_uuids": [str(item) for item in ambiguous.candidates],
    }


def test_valid_uuid_survives_unrecognized_alias_and_mismatch_is_blocked() -> None:
    first, second = uuid7(), uuid7()
    resolver = Layout6IdentityResolver(
        (
            AliasClaim("main", "task-0001", first, "inventory_alias", Path("first")),
            AliasClaim("main", "task-0002", second, "inventory_alias", Path("second")),
        )
    )

    stale = resolver.resolve("main", "task-stale", str(first))
    assert stale.status == "resolved"
    assert stale.task_uuid == first
    assert stale.warning == "unrecognized_alias"

    mismatch = resolver.resolve("main", "task-0002", str(first))
    assert mismatch.status == "uuid_alias_mismatch"
    assert mismatch.candidates == (second,)


def test_duplicate_authoritative_claims_remain_blocking() -> None:
    first, second = uuid7(), uuid7()
    resolver = Layout6IdentityResolver(
        (
            AliasClaim(
                "main", "task-0037", first, "authoritative_legacy", Path("first")
            ),
            AliasClaim(
                "main", "task-0037", second, "authoritative_legacy", Path("second")
            ),
        )
    )

    collision = resolver.collisions()[0]
    assert collision["kind"] == "authoritative_legacy_collision"
    assert collision["blocking"] is True
    assert collision["candidate_task_uuids"] == [
        str(item) for item in sorted((first, second), key=lambda item: item.int)
    ]


def test_task_reference_warning_is_recorded_with_source_context() -> None:
    first = uuid7()
    resolver = Layout6IdentityResolver(
        (AliasClaim("main", "task-0001", first, "inventory_alias", Path("task.md")),)
    )

    assert (
        resolve_task_uuid(
            "main",
            "task-stale",
            str(first),
            resolver,
            path=Path("task.md"),
            field="parent_task_id",
        )
        == first
    )
    assert resolver.reference_warnings == [
        {
            "code": "unrecognized_alias",
            "source_ledger_ref": "main",
            "field": "parent_task_id",
            "task_id": "task-stale",
            "task_uuid": str(first),
            "path": "task.md",
        }
    ]
