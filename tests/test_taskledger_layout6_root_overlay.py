from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    Layout6Namespace,
)
from ledgermigrate.tools.taskledger.migrations.layout6_root_overlay import (
    ROOT_OVERLAY_REF,
    root_overlay_namespace,
    runtime_control_choices,
    summarize_root_overlay,
)


def _namespace(root: Path, ref: str) -> Layout6Namespace:
    return Layout6Namespace(
        ref=ref,
        data_dir=root / f"{ref}-data",
        logs_dir=root / f"{ref}-logs",
        indexes_dir=root / f"{ref}-indexes",
        runtime_dir=root / f"{ref}-runtime",
    )


def test_root_overlay_summary_counts_and_scope(tmp_path: Path) -> None:
    paths = SimpleNamespace(
        data_root=tmp_path / "data",
        logs_root=tmp_path / "logs",
        indexes_root=tmp_path / "indexes",
        runtime_root=tmp_path / "runtime",
    )
    namespace = root_overlay_namespace(paths)
    assert namespace.ref == ROOT_OVERLAY_REF
    assert namespace.data_dir == paths.data_root

    (namespace.tasks_dir).mkdir(parents=True)
    (namespace.tasks_dir / "task.md").write_text("task", encoding="utf-8")
    (namespace.introductions_dir).mkdir()
    (namespace.introductions_dir / "intro.md").write_text("intro", encoding="utf-8")
    (namespace.events_dir / "2026").mkdir(parents=True)
    (namespace.events_dir / "2026" / "day.ndjson").write_text("event", encoding="utf-8")
    (namespace.active_task_path).parent.mkdir(parents=True)
    namespace.active_task_path.write_text("active", encoding="utf-8")
    task_sources = (
        SimpleNamespace(namespace=SimpleNamespace(ref=ROOT_OVERLAY_REF), state="live"),
        SimpleNamespace(namespace=SimpleNamespace(ref="main"), state="live"),
    )
    active_candidates = [
        {
            "source_ledger_ref": ROOT_OVERLAY_REF,
            "task_uuid": "owner",
            "state": "active",
        },
    ]

    summary = summarize_root_overlay(namespace, task_sources, active_candidates)

    assert summary["present"] is True
    assert summary["task_count"] == 1
    assert summary["introduction_count"] == 1
    assert summary["event_file_count"] == 1
    assert summary["active_task_candidates"] == [
        {"source_ledger_ref": ROOT_OVERLAY_REF, "task_uuid": "owner"}
    ]


def test_runtime_control_precedence_is_deterministic_and_reports_conflict(
    tmp_path: Path,
) -> None:
    overlay = _namespace(tmp_path, ROOT_OVERLAY_REF)
    main = _namespace(tmp_path, "main")
    overlay.runtime_dir.mkdir(parents=True)
    main.runtime_dir.mkdir(parents=True)
    (overlay.runtime_dir / "actor.yaml").write_text("overlay", encoding="utf-8")
    (main.runtime_dir / "actor.yaml").write_text("main", encoding="utf-8")

    expected = runtime_control_choices((overlay, main), "main")
    assert runtime_control_choices((main, overlay), "main") == expected

    choices, warnings, blockers = expected
    assert blockers == []
    assert len(choices) == 1
    assert choices[0]["selected_source_ledger_ref"] == "main"
    assert choices[0]["conflicting"] is True
    assert warnings[0]["code"] == "runtime_control_precedence"


def test_runtime_control_symlinks_are_blockers(tmp_path: Path) -> None:
    namespace = _namespace(tmp_path, "main")
    namespace.runtime_dir.mkdir(parents=True)
    target = tmp_path / "actor.yaml"
    target.write_text("actor", encoding="utf-8")
    (namespace.runtime_dir / "actor.yaml").symlink_to(target)

    choices, warnings, blockers = runtime_control_choices((namespace,), "main")

    assert choices[0]["selected_source_ledger_ref"] == "main"
    assert warnings == []
    assert blockers == [
        {"code": "symlink_source", "path": str(namespace.runtime_dir / "actor.yaml")}
    ]
