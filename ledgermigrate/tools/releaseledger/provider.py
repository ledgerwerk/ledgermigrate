from __future__ import annotations

import json
from pathlib import Path

from ...models import Detection, StepSpec
from ...provider import ToolProvider
from ..common import first_existing, read_toml


class ReleaseledgerProvider(ToolProvider):
    name = "releaseledger"
    current_format = "releaseledger:config-2-layout-3-schema-2"
    doctor_command = ("releaseledger", "--json", "doctor")

    def validate_doctor_output(self, output: str) -> None:
        payload = json.loads(output)
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict) or result.get("ok") is not True:
            raise RuntimeError("Releaseledger doctor reported failed checks.")

    def detect(self, project_root: Path) -> Detection:
        root = project_root.resolve()
        canonical_config = root / ".ledger" / "releaseledger" / "config.toml"
        legacy_config = first_existing(
            root / ".releaseledger.toml",
            root / "releaseledger.toml",
        )
        config = canonical_config if canonical_config.exists() else legacy_config
        legacy_dir = root / ".releaseledger"
        if config is None and not legacy_dir.exists():
            return Detection(
                self.name, str(root), "not_found", None, self.current_format
            )

        sources: list[str] = []
        if config is not None:
            sources.append(str(config))
        if legacy_dir.exists():
            sources.append(str(legacy_dir))
        data_root = root / ".ledger" / "releaseledger" / "data"
        if data_root.exists():
            sources.append(str(data_root))

        if canonical_config.exists():
            payload = read_toml(canonical_config)
            marker = (
                read_toml(data_root / ".ledger-project.toml")
                if data_root.exists()
                else None
            )
            if payload is None:
                return Detection(
                    self.name,
                    str(root),
                    "unsupported",
                    None,
                    self.current_format,
                    {"reason": "invalid canonical config"},
                    tuple(sources),
                )
            config_version = payload.get("config_version")
            layout_version = marker.get("layout_version") if marker else None
            # Record schema is validated by current Releaseledger doctor; detection
            # keeps the format boundary based on canonical config/mount layout.
            if config_version == 2 and layout_version == 3:
                return Detection(
                    self.name,
                    str(root),
                    "current",
                    self.current_format,
                    self.current_format,
                    {
                        "config_version": 2,
                        "layout_version": 3,
                        "record_schema_version": 2,
                    },
                    tuple(sources),
                )
            return Detection(
                self.name,
                str(root),
                "migration_required",
                f"releaseledger:config-{config_version or 'unknown'}-"
                f"layout-{layout_version or 'unknown'}",
                self.current_format,
                {"config_version": config_version, "layout_version": layout_version},
                tuple(sources),
            )

        return Detection(
            self.name,
            str(root),
            "migration_required",
            "releaseledger:legacy-project",
            self.current_format,
            {"legacy_config": None if legacy_config is None else str(legacy_config)},
            tuple(sources),
        )

    def steps(self) -> tuple[StepSpec, ...]:
        return (
            StepSpec(
                "releaseledger-legacy-to-current",
                "releaseledger:legacy-project",
                self.current_format,
                "Port Releaseledger legacy/canonical storage migration "
                "and reliability recovery.",
                "unimplemented",
            ),
            # Keep wildcard-ish historical canonical variants explicit in provider
            # code once benchmarks identify exact producer versions. Do not guess here.
        )
