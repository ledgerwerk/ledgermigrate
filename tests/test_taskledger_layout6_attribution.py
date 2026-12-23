from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from uuid import UUID

import pytest
import yaml
from ledgercore import uuid7

from ledgermigrate.errors import PlanError
from ledgermigrate.tools.taskledger.migrations.layout6_attribution import (
    ReviewedLayout6Attributions,
    load_layout6_attribution_map,
    load_layout6_attribution_map_bytes,
    load_layout6_incomplete_task_identities_bytes,
    load_layout6_task_identity_groups_bytes,
    render_layout6_attribution_template,
    write_layout6_attribution_template,
)

_SOURCE_FINGERPRINT = "a" * 64
_EVENT_HASH = "b" * 64
_SNAPSHOT_HASH = "c" * 64
_SNAPSHOT_REF = "workspace-snapshots/task-0003/run-0003.workspace-snapshot.json"
_FIRST_UUID = str(uuid7())
_SECOND_UUID = str(uuid7())


def _unresolved_events() -> list[dict[str, object]]:
    return [
        {
            "code": "ambiguous_task_alias_reference",
            "source_ledger_ref": "clean-start",
            "relative_path": "2026-11-13.ndjson",
            "line_number": 7,
            "event_id": "evt-ambiguous-1",
            "raw_sha256": _EVENT_HASH,
            "stored_task_id": "task-0001",
            "timestamp": "2026-11-13T04:05:06+00:00",
            "event": "task.updated",
            "candidate_task_uuids": [_FIRST_UUID, _SECOND_UUID],
            "candidates": [
                {
                    "task_uuid": _FIRST_UUID,
                    "claim_strengths": ["authoritative_legacy"],
                    "source_paths": ["/source/tasks/one/task.md"],
                },
                {
                    "task_uuid": _SECOND_UUID,
                    "claim_strengths": ["inventory_alias"],
                    "source_paths": ["/source/tasks/two/task.md"],
                },
            ],
        }
    ]


def _unresolved_snapshots(
    code: str = "ambiguous_workspace_snapshot_owner",
) -> list[dict[str, object]]:
    return [
        {
            "code": code,
            "source_ledger_ref": "clean-start",
            "relative_path": "task-0003/run-0003.workspace-snapshot.json",
            "source_sha256": _SNAPSHOT_HASH,
            "legacy_task_id": "task-0003",
            "candidate_task_uuids": [_FIRST_UUID, _SECOND_UUID],
            "referenced_by": [
                {
                    "owner_task_uuid": _FIRST_UUID,
                    "run_path": "/source/tasks/one/runs/run-0003.md",
                    "workspace_snapshot_ref": _SNAPSHOT_REF,
                },
                {
                    "owner_task_uuid": _SECOND_UUID,
                    "run_path": "/source/tasks/two/runs/run-0003.md",
                    "workspace_snapshot_ref": _SNAPSHOT_REF,
                },
            ],
            "candidates": [
                {"task_uuid": _FIRST_UUID, "claim_strengths": ["authoritative_legacy"]},
                {"task_uuid": _SECOND_UUID, "claim_strengths": ["inventory_alias"]},
            ],
        }
    ]


def _map_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "kind": "taskledger_layout6_to_layout7_attribution",
        "source_fingerprint": _SOURCE_FINGERPRINT,
        "events": [
            {
                "source_ledger_ref": "clean-start",
                "relative_path": "2026-11-13.ndjson",
                "event_id": "evt-ambiguous-1",
                "raw_sha256": _EVENT_HASH,
                "task_uuid": _FIRST_UUID,
            }
        ],
        "workspace_snapshots": [
            {
                "source_ledger_ref": "clean-start",
                "relative_path": "task-0003/run-0003.workspace-snapshot.json",
                "source_sha256": _SNAPSHOT_HASH,
                "task_uuid": _SECOND_UUID,
            }
        ],
    }


def _load_map(
    tmp_path: Path,
    payload: dict[str, object],
    *,
    fingerprint: str = _SOURCE_FINGERPRINT,
    snapshot_code: str = "ambiguous_workspace_snapshot_owner",
) -> ReviewedLayout6Attributions:
    path = tmp_path / "attributions.yaml"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return load_layout6_attribution_map(
        path,
        source_fingerprint=fingerprint,
        unresolved_events=_unresolved_events(),
        unresolved_snapshots=_unresolved_snapshots(snapshot_code),
    )


def test_layout6_attribution_loader_normalizes_and_hashes_reviewed_decisions(
    tmp_path: Path,
) -> None:
    payload = _map_payload()
    contents = json.dumps(payload).encode()
    loaded = _load_map(tmp_path, payload)

    assert loaded.source_fingerprint == _SOURCE_FINGERPRINT
    assert loaded.content_sha256 == hashlib.sha256(contents).hexdigest()
    assert loaded.events[0].task_uuid == UUID(_FIRST_UUID)
    assert loaded.workspace_snapshots[0].task_uuid == UUID(_SECOND_UUID)
    assert loaded.summary()["event_decision_count"] == 1
    assert loaded.summary()["snapshot_decision_count"] == 1


def test_layout6_attribution_loader_accepts_reviewed_snapshot_owner_conflict(
    tmp_path: Path,
) -> None:
    snapshot_code = "workspace_snapshot_owner_conflict"
    loaded = _load_map(tmp_path, _map_payload(), snapshot_code=snapshot_code)
    assert loaded.workspace_snapshots[0].task_uuid == UUID(_SECOND_UUID)

    payload = _map_payload()
    payload["workspace_snapshots"][0]["source_sha256"] = "d" * 64
    with pytest.raises(PlanError, match="currently unresolved snapshot"):
        _load_map(tmp_path, payload, snapshot_code=snapshot_code)

    payload = _map_payload()
    payload["workspace_snapshots"][0]["task_uuid"] = str(uuid7())
    with pytest.raises(PlanError, match="not a current candidate"):
        _load_map(tmp_path, payload, snapshot_code=snapshot_code)

    with pytest.raises(PlanError, match="source fingerprint is stale"):
        _load_map(
            tmp_path,
            _map_payload(),
            fingerprint="d" * 64,
            snapshot_code=snapshot_code,
        )


def test_layout6_attribution_bytes_loader_uses_shared_validation(
    tmp_path: Path,
) -> None:
    payload = _map_payload()
    contents = json.dumps(payload).encode("utf-8")
    path_loaded = _load_map(tmp_path, payload)
    bytes_loaded = load_layout6_attribution_map_bytes(
        contents,
        source_label="embedded map",
        source_fingerprint=_SOURCE_FINGERPRINT,
        unresolved_events=_unresolved_events(),
        unresolved_snapshots=_unresolved_snapshots(),
    )

    assert bytes_loaded.summary() == path_loaded.summary()


def test_layout6_attribution_loader_rejects_unknown_fields(tmp_path: Path) -> None:
    payload = _map_payload()
    payload["extra"] = "not allowed"

    with pytest.raises(PlanError) as error:
        _load_map(tmp_path, payload)

    assert error.value.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"


@pytest.mark.parametrize(
    ("field", "value"),
    [("schema_version", 4), ("schema_version", True), ("kind", "wrong")],
)
def test_layout6_attribution_loader_rejects_unsupported_schema(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    payload = _map_payload()
    payload[field] = value

    with pytest.raises(PlanError) as error:
        _load_map(tmp_path, payload)

    assert error.value.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("relative_path", "../events.ndjson"),
        ("relative_path", "/events.ndjson"),
        ("relative_path", "events\\2026-11-13.ndjson"),
        ("relative_path", "C:events.ndjson"),
        ("raw_sha256", "not-a-hash"),
    ],
)
def test_layout6_attribution_loader_rejects_invalid_event_locators_and_hashes(
    tmp_path: Path,
    field: str,
    value: str,
) -> None:
    payload = _map_payload()
    event = payload["events"][0]
    event[field] = value

    with pytest.raises(PlanError) as error:
        _load_map(tmp_path, payload)

    assert error.value.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"


def test_layout6_attribution_loader_rejects_non_v7_and_non_candidate_uuids(
    tmp_path: Path,
) -> None:
    payload = _map_payload()
    payload["events"][0]["task_uuid"] = str(
        UUID("00000000-0000-0000-0000-000000000001")
    )

    with pytest.raises(PlanError, match="UUIDv7"):
        _load_map(tmp_path, payload)

    payload = _map_payload()
    payload["events"][0]["task_uuid"] = str(uuid7())
    with pytest.raises(PlanError, match="not a current candidate"):
        _load_map(tmp_path, payload)


def test_layout6_attribution_loader_rejects_duplicate_event_and_snapshot_keys(
    tmp_path: Path,
) -> None:
    payload = _map_payload()
    payload["events"].append(copy.deepcopy(payload["events"][0]))
    with pytest.raises(PlanError, match="repeats event"):
        _load_map(tmp_path, payload)

    payload = _map_payload()
    payload["workspace_snapshots"].append(
        copy.deepcopy(payload["workspace_snapshots"][0])
    )
    with pytest.raises(PlanError, match="repeats a workspace snapshot"):
        _load_map(tmp_path, payload)


def test_layout6_attribution_loader_rejects_stale_source_fingerprint(
    tmp_path: Path,
) -> None:
    with pytest.raises(PlanError, match="source fingerprint is stale"):
        _load_map(tmp_path, _map_payload(), fingerprint="d" * 64)


def test_layout6_attribution_loader_rejects_symlink_map(tmp_path: Path) -> None:
    target = tmp_path / "target.yaml"
    target.write_text(json.dumps(_map_payload()), encoding="utf-8")
    link = tmp_path / "attributions.yaml"
    link.symlink_to(target)

    with pytest.raises(PlanError, match="regular file") as error:
        load_layout6_attribution_map(
            link,
            source_fingerprint=_SOURCE_FINGERPRINT,
            unresolved_events=_unresolved_events(),
            unresolved_snapshots=_unresolved_snapshots(),
        )

    assert error.value.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"


def test_layout6_attribution_loader_rejects_stale_records_and_wrong_scope(
    tmp_path: Path,
) -> None:
    payload = _map_payload()
    payload["events"][0]["raw_sha256"] = "d" * 64
    with pytest.raises(PlanError, match="currently unresolved event"):
        _load_map(tmp_path, payload)

    payload = _map_payload()
    payload["workspace_snapshots"][0]["source_ledger_ref"] = "main"
    with pytest.raises(PlanError, match="currently unresolved snapshot"):
        _load_map(tmp_path, payload)


def test_layout6_attribution_template_contains_all_reviewable_records() -> None:
    events = _unresolved_events()
    events.append(
        {
            **events[0],
            "event_id": "evt-ambiguous-2",
            "line_number": 8,
        }
    )
    snapshots = _unresolved_snapshots()
    conflict = _unresolved_snapshots("workspace_snapshot_owner_conflict")[0]
    conflict["relative_path"] = "task-0004/run-0003.workspace-snapshot.json"
    conflict["source_sha256"] = "d" * 64
    snapshots.append(conflict)

    rendered = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT,
        events,
        snapshots,
    )
    payload = yaml.safe_load(rendered)

    assert len(payload["events"]) == 2
    assert [row["event_id"] for row in payload["events"]] == [
        "evt-ambiguous-1",
        "evt-ambiguous-2",
    ]
    assert all(row["task_uuid"] == "" for row in payload["events"])
    assert payload["schema_version"] == 4
    assert payload["task_identity_groups"] == []
    assert len(payload["workspace_snapshots"]) == 2
    assert [row["relative_path"] for row in payload["workspace_snapshots"]] == [
        "task-0003/run-0003.workspace-snapshot.json",
        "task-0004/run-0003.workspace-snapshot.json",
    ]
    assert all(row["task_uuid"] == "" for row in payload["workspace_snapshots"])
    assert payload["workspace_snapshots"][1]["source_sha256"] == "d" * 64
    assert "claim_strengths" in rendered
    assert "run-0003.md" in rendered
    assert _EVENT_HASH in rendered
    assert _SNAPSHOT_HASH in rendered
    assert "d" * 64 in rendered


def test_layout6_attribution_reviews_cross_namespace_task_identities() -> None:
    candidates = [
        {
            "task_id": "task-0001",
            "candidate_sources": [
                {"source_ledger_ref": "feature", "task_uuid": _SECOND_UUID},
                {"source_ledger_ref": "main", "task_uuid": _FIRST_UUID},
            ],
            "candidate_task_uuids": [_FIRST_UUID, _SECOND_UUID],
            "candidates": [
                {
                    "source_ledger_ref": "feature",
                    "task_uuid": _SECOND_UUID,
                    "slug": "task-0001",
                    "title": "task-0001",
                    "source_path": "/feature/task.md",
                },
                {
                    "source_ledger_ref": "main",
                    "task_uuid": _FIRST_UUID,
                    "slug": "task-0001",
                    "title": "task-0001",
                    "source_path": "/main/task.md",
                },
            ],
        }
    ]
    rendered = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT,
        _unresolved_events(),
        _unresolved_snapshots(),
        candidates,
    )
    payload = yaml.safe_load(rendered)
    assert payload["schema_version"] == 4
    assert payload["task_identity_groups"][0]["canonical_task_uuid"] == ""
    assert payload["task_identity_groups"][0]["canonical_source_ledger_ref"] == ""

    empty_decisions = load_layout6_attribution_map_bytes(
        rendered.encode("utf-8"),
        source_label="template",
        source_fingerprint=_SOURCE_FINGERPRINT,
        unresolved_events=_unresolved_events(),
        unresolved_snapshots=_unresolved_snapshots(),
        task_identity_candidates=candidates,
    )
    assert empty_decisions.events == ()
    assert empty_decisions.workspace_snapshots == ()
    assert empty_decisions.task_identity_groups == ()
    assert (
        load_layout6_task_identity_groups_bytes(
            rendered.encode("utf-8"),
            source_label="template",
            source_fingerprint=_SOURCE_FINGERPRINT,
            task_identity_candidates=candidates,
        )
        == ()
    )

    payload["task_identity_groups"][0]["canonical_task_uuid"] = _FIRST_UUID
    payload["task_identity_groups"][0]["canonical_source_ledger_ref"] = "main"
    reviewed = yaml.safe_dump(payload).encode("utf-8")
    loaded = load_layout6_attribution_map_bytes(
        reviewed,
        source_label="reviewed map",
        source_fingerprint=_SOURCE_FINGERPRINT,
        unresolved_events=_unresolved_events(),
        unresolved_snapshots=_unresolved_snapshots(),
        task_identity_candidates=candidates,
    )
    assert loaded.task_identity_groups[0].task_id == "task-0001"
    assert loaded.task_identity_groups[0].canonical_task_uuid == UUID(_FIRST_UUID)
    assert loaded.task_identity_groups[0].canonical_source_ledger_ref == "main"

    wrong_source = copy.deepcopy(payload)
    wrong_source["task_identity_groups"][0]["canonical_source_ledger_ref"] = "feature"
    with pytest.raises(PlanError):
        load_layout6_task_identity_groups_bytes(
            yaml.safe_dump(wrong_source).encode("utf-8"),
            source_label="mismatched canonical bundle source",
            source_fingerprint=_SOURCE_FINGERPRINT,
            task_identity_candidates=candidates,
        )

    missing_source_uuid = copy.deepcopy(payload)
    missing_source_uuid["task_identity_groups"][0]["canonical_task_uuid"] = ""
    with pytest.raises(PlanError):
        load_layout6_task_identity_groups_bytes(
            yaml.safe_dump(missing_source_uuid).encode("utf-8"),
            source_label="canonical bundle source without UUID",
            source_fingerprint=_SOURCE_FINGERPRINT,
            task_identity_candidates=candidates,
        )

    legacy_v2 = copy.deepcopy(payload)
    legacy_v2["schema_version"] = 2
    legacy_v2.pop("incomplete_task_identities")
    legacy_v2["task_identity_groups"][0].pop("canonical_source_ledger_ref")
    legacy_decisions = load_layout6_task_identity_groups_bytes(
        yaml.safe_dump(legacy_v2).encode("utf-8"),
        source_label="legacy v2 map",
        source_fingerprint=_SOURCE_FINGERPRINT,
        task_identity_candidates=candidates,
    )
    assert legacy_decisions[0].canonical_source_ledger_ref is None

    payload["task_identity_groups"][0]["candidate_sources"][0]["task_uuid"] = str(
        uuid7()
    )
    with pytest.raises(PlanError) as error:
        load_layout6_task_identity_groups_bytes(
            yaml.safe_dump(payload).encode("utf-8"),
            source_label="stale candidate map",
            source_fingerprint=_SOURCE_FINGERPRINT,
            task_identity_candidates=candidates,
        )
    assert error.value.code == "TASKLEDGER_LAYOUT7_ATTRIBUTION_MAP_INVALID"


def test_layout6_attribution_template_is_deterministic_and_read_only() -> None:
    events = _unresolved_events()
    snapshots = _unresolved_snapshots()
    original_events = copy.deepcopy(events)
    original_snapshots = copy.deepcopy(snapshots)

    rendered = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT, events, snapshots
    )
    reordered = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT, list(reversed(events)), list(reversed(snapshots))
    )

    assert rendered == reordered
    assert events == original_events
    assert snapshots == original_snapshots


def _two_unresolved_events() -> list[dict[str, object]]:
    first = _unresolved_events()[0]
    return [
        first,
        {
            **first,
            "line_number": 8,
            "event_id": "evt-ambiguous-2",
            "raw_sha256": "d" * 64,
        },
    ]


def test_grouped_event_attribution_is_deterministic_and_durably_expanded() -> None:
    from ledgermigrate.tools.taskledger.migrations.layout6_attribution import (
        reviewable_event_groups,
    )

    events = _two_unresolved_events()
    groups = reviewable_event_groups(events)
    assert groups == reviewable_event_groups(list(reversed(events)))
    assert len(groups) == 1
    assert groups[0]["event_ids"] == ["evt-ambiguous-1", "evt-ambiguous-2"]
    assert groups[0]["event_count"] == 2
    gapped = [events[0], {**events[1], "line_number": 9}]
    assert len(reviewable_event_groups(gapped)) == 2
    changed_candidates = [
        events[0],
        {**events[1], "candidate_task_uuids": [_FIRST_UUID]},
    ]
    assert len(reviewable_event_groups(changed_candidates)) == 2

    template = yaml.safe_load(
        render_layout6_attribution_template(_SOURCE_FINGERPRINT, events, [])
    )
    group = template["event_groups"][0]
    group["task_uuid"] = _FIRST_UUID
    loaded = load_layout6_attribution_map_bytes(
        yaml.safe_dump(template).encode("utf-8"),
        source_label="grouped reviewed map",
        source_fingerprint=_SOURCE_FINGERPRINT,
        unresolved_events=events,
        unresolved_snapshots=[],
    )

    assert len(loaded.events) == 2
    assert all(item.task_uuid == UUID(_FIRST_UUID) for item in loaded.events)
    assert all(item.group_id == group["group_id"] for item in loaded.events)
    assert all(item.event_map_sha256 == loaded.content_sha256 for item in loaded.events)
    assert loaded.summary()["event_group_decision_count"] == 1
    receipt_group = loaded.summary()["event_groups"][0]
    assert receipt_group["event_ids"] == group["event_ids"]
    assert receipt_group["events_sha256"] == group["events_sha256"]


def test_grouped_event_attribution_rejects_stale_coverage_and_overlap() -> None:
    events = _two_unresolved_events()
    template = yaml.safe_load(
        render_layout6_attribution_template(_SOURCE_FINGERPRINT, events, [])
    )
    template["event_groups"][0]["task_uuid"] = _FIRST_UUID
    updated_events = [
        *events,
        {
            **events[-1],
            "line_number": 9,
            "event_id": "evt-ambiguous-3",
            "raw_sha256": "e" * 64,
        },
    ]
    with pytest.raises(PlanError, match="stale or unknown"):
        load_layout6_attribution_map_bytes(
            yaml.safe_dump(template).encode("utf-8"),
            source_label="stale grouped map",
            source_fingerprint=_SOURCE_FINGERPRINT,
            unresolved_events=updated_events,
            unresolved_snapshots=[],
        )

    template["events"][0]["task_uuid"] = _FIRST_UUID
    with pytest.raises(PlanError, match="covers an event more than once"):
        load_layout6_attribution_map_bytes(
            yaml.safe_dump(template).encode("utf-8"),
            source_label="overlapping grouped map",
            source_fingerprint=_SOURCE_FINGERPRINT,
            unresolved_events=events,
            unresolved_snapshots=[],
        )

    template["events"][0]["task_uuid"] = ""
    with pytest.raises(PlanError, match="stale or unknown"):
        load_layout6_attribution_map_bytes(
            yaml.safe_dump(template).encode("utf-8"),
            source_label="previously-attributed event map",
            source_fingerprint=_SOURCE_FINGERPRINT,
            unresolved_events=[],
            unresolved_snapshots=[],
        )


def test_layout6_attribution_template_writer_never_overwrites(
    tmp_path: Path,
) -> None:
    path = tmp_path / "attributions.yaml"
    write_layout6_attribution_template(path, "schema_version: 1\n")
    assert path.read_text(encoding="utf-8") == "schema_version: 1\n"

    with pytest.raises(PlanError, match="already exists"):
        write_layout6_attribution_template(path, "schema_version: 2\n")


def _incomplete_identity_template(
    task_uuid: str,
    source_tree_sha256: str,
) -> tuple[dict[str, object], dict[str, object]]:
    candidate: dict[str, object] = {
        "source_ledger_ref": "main",
        "task_uuid": task_uuid,
        "legacy_task_id": "task-0028",
        "path": "/managed/tasks/incomplete",
        "source_tree_sha256": source_tree_sha256,
        "identity_state": "incomplete",
        "classification": "referenced_missing_record",
        "source_shape": {"file_count": 0, "directories": ["audit"]},
        "reference_summary": {
            "active_task_count": 1,
            "event_count": 2,
            "workspace_snapshot_count": 1,
            "relationship_count": 0,
            "release_count": 0,
        },
        "reference_examples": {
            "active_task": [{"path": "/runtime/active-task.yaml"}],
            "events": [{"path": "events.ndjson", "line_number": 4}],
            "workspace_snapshots": [{"path": "task-0028/run.snapshot.json"}],
            "relationships": [],
            "releases": [],
        },
    }
    rendered = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT,
        [],
        [],
        incomplete_task_candidates=[candidate],
    )
    return yaml.safe_load(rendered), candidate


def _authoritative_task_record(task_uuid: str) -> bytes:
    return (
        "---\n"
        "schema_version: 1\n"
        "object_type: task\n"
        "id: task-0028\n"
        "legacy_task_id: task-0028\n"
        "title: Recovered task\n"
        "slug: recovered-task\n"
        "status_stage: draft\n"
        f"task_uuid: {task_uuid}\n"
        "---\nRecovered body.\n"
    ).encode()


def test_layout6_attribution_v4_binds_reviewed_incomplete_task_record(
    tmp_path: Path,
) -> None:
    task_uuid = str(uuid7())
    tree_sha256 = "d" * 64
    payload, candidate = _incomplete_identity_template(task_uuid, tree_sha256)
    record = _authoritative_task_record(task_uuid)
    record_path = tmp_path / "authoritative-task.md"
    record_path.write_bytes(record)
    row = payload["incomplete_task_identities"][0]
    row.update(
        {
            "decision": "restore_live",
            "task_record_source_path": str(record_path),
            "task_record_source_sha256": hashlib.sha256(record).hexdigest(),
        }
    )
    contents = yaml.safe_dump(payload, sort_keys=False).encode("utf-8")
    managed_mount = tmp_path / "managed"
    managed_mount.mkdir()

    decisions = load_layout6_incomplete_task_identities_bytes(
        contents,
        source_label="reviewed map",
        source_fingerprint=_SOURCE_FINGERPRINT,
        incomplete_task_candidates=[candidate],
        managed_mounts=(managed_mount,),
    )

    assert len(decisions) == 1
    assert decisions[0].decision == "restore_live"
    assert decisions[0].task_uuid == UUID(task_uuid)
    assert decisions[0].task_record_bytes == record
    assert decisions[0].task_record_source_sha256 == hashlib.sha256(record).hexdigest()
    assert payload["schema_version"] == 4
    assert set(payload) == {
        "schema_version",
        "kind",
        "source_fingerprint",
        "task_identity_groups",
        "event_groups",
        "events",
        "workspace_snapshots",
        "incomplete_task_identities",
    }


@pytest.mark.parametrize(
    "invalid_case",
    [
        "tree_digest",
        "record_digest",
        "legacy_alias",
        "record_identity",
        "source_fingerprint",
        "unsupported",
        "empty_reason",
        "unknown",
        "duplicate",
    ],
)
def test_layout6_attribution_v4_rejects_stale_or_ambiguous_incomplete_decisions(
    tmp_path: Path, invalid_case: str
) -> None:
    task_uuid = str(uuid7())
    tree_sha256 = "d" * 64
    payload, candidate = _incomplete_identity_template(task_uuid, tree_sha256)
    record = _authoritative_task_record(task_uuid)
    record_path = tmp_path / "authoritative-task.md"
    record_path.write_bytes(record)
    row = payload["incomplete_task_identities"][0]
    row.update(
        {
            "decision": "restore_live",
            "task_record_source_path": str(record_path),
            "task_record_source_sha256": hashlib.sha256(record).hexdigest(),
        }
    )
    candidates = [candidate]
    rows = payload["incomplete_task_identities"]
    expected_fingerprint = _SOURCE_FINGERPRINT
    if invalid_case == "tree_digest":
        row["source_tree_sha256"] = "e" * 64
    elif invalid_case == "record_digest":
        row["task_record_source_sha256"] = "f" * 64
    elif invalid_case == "legacy_alias":
        row["legacy_task_id"] = "task-0029"
    elif invalid_case == "record_identity":
        record = record.replace(b"id: task-0028", b"id: task-0029")
        record = record.replace(
            b"legacy_task_id: task-0028", b"legacy_task_id: task-0029"
        )
        record_path.write_bytes(record)
        row["task_record_source_sha256"] = hashlib.sha256(record).hexdigest()
    elif invalid_case == "source_fingerprint":
        expected_fingerprint = "e" * 64
    elif invalid_case == "unsupported":
        row["decision"] = "guess"
        row.pop("task_record_source_path")
        row.pop("task_record_source_sha256")
    elif invalid_case == "empty_reason":
        row["decision"] = "preserve_nonlive"
        row["reason"] = ""
        row.pop("task_record_source_path")
        row.pop("task_record_source_sha256")
    elif invalid_case == "unknown":
        candidates = []
    else:
        rows.append(copy.deepcopy(row))
    managed_mount = tmp_path / "managed"
    managed_mount.mkdir()

    with pytest.raises(PlanError):
        load_layout6_incomplete_task_identities_bytes(
            yaml.safe_dump(payload, sort_keys=False).encode("utf-8"),
            source_label="invalid reviewed map",
            source_fingerprint=expected_fingerprint,
            incomplete_task_candidates=candidates,
            managed_mounts=(managed_mount,),
        )


def test_layout6_attribution_v4_rejects_symlink_and_managed_task_record_sources(
    tmp_path: Path,
) -> None:
    task_uuid = str(uuid7())
    tree_sha256 = "d" * 64
    payload, candidate = _incomplete_identity_template(task_uuid, tree_sha256)
    record = _authoritative_task_record(task_uuid)
    actual_path = tmp_path / "actual-task.md"
    actual_path.write_bytes(record)
    linked_path = tmp_path / "linked-task.md"
    linked_path.symlink_to(actual_path)
    managed_mount = tmp_path / "managed"
    managed_mount.mkdir()

    for source_path in (linked_path, managed_mount / "task.md"):
        if source_path.parent == managed_mount:
            source_path.write_bytes(record)
        row = payload["incomplete_task_identities"][0]
        row.update(
            {
                "decision": "restore_live",
                "task_record_source_path": str(source_path),
                "task_record_source_sha256": hashlib.sha256(record).hexdigest(),
            }
        )
        with pytest.raises(PlanError):
            load_layout6_incomplete_task_identities_bytes(
                yaml.safe_dump(payload, sort_keys=False).encode("utf-8"),
                source_label="unsafe task record source",
                source_fingerprint=_SOURCE_FINGERPRINT,
                incomplete_task_candidates=[candidate],
                managed_mounts=(managed_mount,),
            )


def test_layout6_attribution_v4_incomplete_template_order_and_evidence() -> None:
    _, first_candidate = _incomplete_identity_template(str(uuid7()), "d" * 64)
    _, second_candidate = _incomplete_identity_template(str(uuid7()), "e" * 64)
    first_candidate["source_ledger_ref"] = "zeta"
    second_candidate["source_ledger_ref"] = "alpha"
    forward = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT,
        [],
        [],
        incomplete_task_candidates=[first_candidate, second_candidate],
    )
    reverse = render_layout6_attribution_template(
        _SOURCE_FINGERPRINT,
        [],
        [],
        incomplete_task_candidates=[second_candidate, first_candidate],
    )

    assert forward == reverse
    rendered_rows = yaml.safe_load(forward)["incomplete_task_identities"]
    assert [row["source_ledger_ref"] for row in rendered_rows] == ["alpha", "zeta"]
    for evidence_label in (
        "active_task_references",
        "event_references",
        "workspace_snapshot_references",
        "relationship_references",
        "release_references",
    ):
        assert evidence_label in forward
