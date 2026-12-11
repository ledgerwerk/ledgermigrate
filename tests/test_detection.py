from __future__ import annotations

from pathlib import Path

from ledgermigrate.tools.archledger.provider import ArchledgerProvider
from ledgermigrate.tools.releaseledger.provider import ReleaseledgerProvider
from ledgermigrate.tools.taskledger.provider import TaskledgerProvider


def test_taskledger_legacy_detection(tmp_path: Path) -> None:
    (tmp_path / ".taskledger").mkdir()
    result = TaskledgerProvider().detect(tmp_path)
    assert result.status == "migration_required"
    assert result.format_id == "taskledger:pre-storage-meta"


def test_releaseledger_legacy_detection(tmp_path: Path) -> None:
    (tmp_path / ".releaseledger.toml").write_text(
        "config_version = 1\n", encoding="utf-8"
    )
    result = ReleaseledgerProvider().detect(tmp_path)
    assert result.status == "migration_required"
    assert result.format_id == "releaseledger:legacy-project"


def test_archledger_legacy_detection(tmp_path: Path) -> None:
    (tmp_path / ".archledger.toml").write_text("config_version = 7\n", encoding="utf-8")
    result = ArchledgerProvider().detect(tmp_path)
    assert result.status == "migration_required"
