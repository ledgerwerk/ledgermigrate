from __future__ import annotations

import json
from pathlib import Path

from ...models import Detection, StepSpec
from ...provider import ToolProvider
from ..common import first_existing, read_toml


class ArchledgerProvider(ToolProvider):
    name = "archledger"
    current_format = "archledger:config-12-layout-3-source-4"
    doctor_command = ("archledger", "--json", "doctor")

    def validate_doctor_output(self, output: str) -> None:
        payload = json.loads(output)
        result = payload.get("result") if isinstance(payload, dict) else None
        if (
            not isinstance(result, dict)
            or result.get("schema") != "archledger.doctor.v1"
            or result.get("errors") != []
            or result.get("state", "canonical") != "canonical"
            or result.get("initialized", True) is not True
            or result.get("valid", True) is not True
        ):
            raise RuntimeError("Archledger doctor reported an invalid project.")

    def detect(self, project_root: Path) -> Detection:
        root = project_root.resolve()
        canonical = root / ".ledger" / "archledger" / "config.toml"
        legacy = first_existing(root / ".archledger.toml", root / "archledger.toml")
        config = canonical if canonical.exists() else legacy
        if config is None:
            return Detection(
                self.name, str(root), "not_found", None, self.current_format
            )
        payload = read_toml(config)
        if payload is None:
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {"reason": "invalid Archledger config", "path": str(config)},
                (str(config),),
            )
        config_version = payload.get("config_version")
        source = (
            payload.get("source") if isinstance(payload.get("source"), dict) else {}
        )
        source_schema = (
            source.get("schema_version") if isinstance(source, dict) else None
        )
        data_root = root / ".ledger" / "archledger" / "data"
        marker = (
            read_toml(data_root / ".ledger-project.toml")
            if data_root.exists()
            else None
        )
        layout_version = marker.get("layout_version") if marker else None
        sources = [str(config)]
        if data_root.exists():
            sources.append(str(data_root))

        if (
            canonical.exists()
            and config_version == 12
            and source_schema == 4
            and layout_version == 3
        ):
            return Detection(
                self.name,
                str(root),
                "current",
                self.current_format,
                self.current_format,
                {"config_version": 12, "source_schema_version": 4, "layout_version": 3},
                tuple(sources),
            )
        if legacy is not None and not canonical.exists():
            format_id = "archledger:legacy-project"
        elif isinstance(config_version, int):
            format_id = f"archledger:config-{config_version}"
        else:
            format_id = "archledger:legacy-project"
        return Detection(
            self.name,
            str(root),
            "migration_required",
            format_id,
            self.current_format,
            {
                "config_version": config_version,
                "source_schema_version": source_schema,
                "layout_version": layout_version,
            },
            tuple(sources),
        )

    def steps(self) -> tuple[StepSpec, ...]:
        # Archledger has several orthogonal historical migrations (metadata,
        # identity, project layout, storage layout). Start with an umbrella edge
        # for pre-canonical projects; replace it with exact benchmark-proven edges.
        return (
            StepSpec(
                "archledger-legacy-project-to-current",
                "archledger:legacy-project",
                self.current_format,
                "Port project-layout, storage, identity and metadata migrations "
                "into ledgermigrate.",
                "unimplemented",
            ),
        )
