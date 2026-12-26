from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from typer.testing import CliRunner

from ledgermigrate import cli
from ledgermigrate.errors import PlanError


def test_plan_cli_transports_provider_inputs_and_file_paths(
    tmp_path: Path, monkeypatch: Any
) -> None:
    reviewed_file = tmp_path / "review.json"
    reviewed_file.write_text('{"decision":"clear"}', encoding="utf-8")
    reviewed_link = tmp_path / "review-link.json"
    reviewed_link.symlink_to(reviewed_file)
    captured: dict[str, object] = {}

    class Plan:
        blockers: tuple[object, ...] = ()

        def to_dict(self) -> dict[str, object]:
            return {"provider_data": captured["inputs"]}

    monkeypatch.setattr(cli, "get_provider", lambda name: name)

    def fake_build_plan(
        provider: object, project: Path, *, inputs: dict[str, object]
    ) -> Plan:
        captured["provider"] = provider
        captured["project"] = project
        captured["inputs"] = inputs
        return Plan()

    monkeypatch.setattr(cli, "build_plan", fake_build_plan)
    result = CliRunner().invoke(
        cli.app,
        [
            "plan",
            "--tool",
            "demo",
            "--project",
            str(tmp_path),
            "--input",
            "active_task=clear",
            "--input-file",
            f"attribution_map={reviewed_link}",
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["provider_data"] == {
        "active_task": "clear",
        "attribution_map": str(reviewed_link),
    }
    assert captured["provider"] == "demo"


def test_cli_json_errors_include_code_details_and_remediation(
    tmp_path: Path, monkeypatch: Any
) -> None:
    monkeypatch.setattr(cli, "get_provider", lambda name: name)

    def fail_build_plan(
        provider: object, project: Path, *, inputs: dict[str, object]
    ) -> None:
        raise PlanError(
            "ambiguous migration source",
            code="TASKLEDGER_AMBIGUOUS_IDENTITY",
            details={"record": "tasks/example.md"},
            remediation=("Review the attribution template.",),
        )

    monkeypatch.setattr(cli, "build_plan", fail_build_plan)
    result = CliRunner().invoke(
        cli.app,
        ["plan", "--tool", "demo", "--project", str(tmp_path), "--json"],
    )

    assert result.exit_code == 2
    payload = json.loads(result.stdout)
    assert payload == {
        "error": {
            "code": "TASKLEDGER_AMBIGUOUS_IDENTITY",
            "details": {"record": "tasks/example.md"},
            "message": "ambiguous migration source",
            "remediation": ["Review the attribution template."],
        },
        "ok": False,
    }


def test_attribution_template_cli_dispatches_to_provider(
    tmp_path: Path, monkeypatch: Any
) -> None:
    captured: dict[str, object] = {}

    class Provider:
        def write_attribution_template(
            self, project: Path, output: Path
        ) -> dict[str, object]:
            captured["project"] = project
            captured["output"] = output
            return {"output": str(output), "event_decision_count": 2}

    monkeypatch.setattr(cli, "get_provider", lambda _name: Provider())
    output = tmp_path / "review.yaml"
    result = CliRunner().invoke(
        cli.app,
        [
            "attribution-template",
            "--tool",
            "taskledger",
            "--project",
            str(tmp_path),
            "--output",
            str(output),
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "ok": True,
        "output": str(output),
        "event_decision_count": 2,
    }
    assert captured == {"project": tmp_path, "output": output}


def test_lock_resolution_template_cli_writes_and_dispatches(
    tmp_path: Path, monkeypatch: Any
) -> None:
    captured: dict[str, object] = {}

    class Provider:
        def build_lock_resolution_template(self, project: Path) -> dict[str, object]:
            captured["project"] = project
            return {"project_uuid": "project-uuid", "decisions": []}

    monkeypatch.setattr(cli, "get_provider", lambda _name: Provider())
    output = tmp_path / "lock-review.json"
    result = CliRunner().invoke(
        cli.app,
        [
            "lock-resolution-template",
            "--tool",
            "taskledger",
            "--project",
            str(tmp_path),
            "--output",
            str(output),
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["ok"] is True
    assert payload["output"] == str(output)
    assert payload["template"]["project_uuid"] == "project-uuid"
    assert json.loads(output.read_text(encoding="utf-8")) == payload["template"]
    assert captured == {"project": tmp_path}
