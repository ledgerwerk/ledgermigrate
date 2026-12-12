from __future__ import annotations

from pathlib import Path

import pytest

from ledgermigrate.errors import PlanError
from ledgermigrate.tools.taskledger.migrations.layout6_branch_layout import (
    discover_layout6_source,
)


def _mounts(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    data, logs, indexes, runtime = (
        tmp_path / name for name in ("data", "logs", "indexes", "runtime")
    )
    for root in (data, logs, indexes, runtime):
        root.mkdir()
    return data, logs, indexes, runtime


def test_layout6_adapter_discovers_all_refs_across_mounts(tmp_path: Path) -> None:
    data, logs, indexes, runtime = _mounts(tmp_path)
    (data / "state.toml").write_text('schema_version = 2\nledger_ref = "main"\n')
    (data / "ledgers" / "main").mkdir(parents=True)
    (logs / "ledgers" / "feature-a").mkdir(parents=True)
    (indexes / "ledgers" / "hotfix").mkdir(parents=True)
    (runtime / "checkouts" / "release").mkdir(parents=True)

    source = discover_layout6_source(data, logs, indexes, runtime)

    assert source.selected_ref == "main"
    assert source.refs == ("feature-a", "hotfix", "main", "release")
    feature = source.namespace("feature-a")
    assert feature.events_dir == logs / "ledgers" / "feature-a" / "events"
    assert feature.tasks_dir == data / "ledgers" / "feature-a" / "tasks"
    assert feature.locks_dir == runtime / "checkouts" / "feature-a" / "locks"
    assert feature.workspace_snapshots_dir == (
        runtime / "checkouts" / "feature-a" / "workspace-snapshots"
    )


def test_layout6_adapter_preserves_selected_ref_from_state(tmp_path: Path) -> None:
    data, logs, indexes, runtime = _mounts(tmp_path)
    (data / "state.toml").write_text(
        'schema_version = 2\nledger_ref = "feature"\n'
        'ledger_parent_ref = "main"\nledger_branch_guard = "warn"\n'
    )

    source = discover_layout6_source(data, logs, indexes, runtime)

    assert source.selected_ref == "feature"
    assert source.refs == ("feature",)


def test_layout6_adapter_rejects_escaping_ref(tmp_path: Path) -> None:
    data, logs, indexes, runtime = _mounts(tmp_path)
    (data / "state.toml").write_text('schema_version = 2\nledger_ref = "../outside"\n')

    with pytest.raises(PlanError) as error:
        discover_layout6_source(data, logs, indexes, runtime)

    assert error.value.code == "TASKLEDGER_LAYOUT6_STATE_INVALID"
