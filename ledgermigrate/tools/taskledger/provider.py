from __future__ import annotations

from pathlib import Path

from ...models import Detection, StepSpec
from ...provider import ToolProvider
from ..common import first_existing, read_yaml


class TaskledgerProvider(ToolProvider):
    name = "taskledger"
    current_format = "taskledger:layout-7"
    doctor_command = ("taskledger", "--json", "doctor")

    def detect(self, project_root: Path) -> Detection:
        root = project_root.resolve()
        candidates = (
            root / ".ledger" / "taskledger" / "data" / "storage.yaml",
            root / ".ledger" / "taskledger" / "storage.yaml",
            root / ".taskledger" / "storage.yaml",
        )
        storage = first_existing(*candidates)
        legacy_config = first_existing(
            root / "taskledger.toml",
            root / ".taskledger.toml",
            root / ".taskledger" / "project.toml",
        )
        source_paths: list[str] = []
        if storage is not None:
            source_paths.append(str(storage.parent))
            payload = read_yaml(storage)
            if payload is None:
                return Detection(
                    self.name,
                    str(root),
                    "unsupported",
                    None,
                    self.current_format,
                    {"reason": "invalid storage.yaml", "path": str(storage)},
                    tuple(source_paths),
                )
            value = payload.get("storage_layout_version")
            if isinstance(value, int) and not isinstance(value, bool):
                format_id = f"taskledger:layout-{value}"
                status = "current" if value == 7 else "migration_required"
                return Detection(
                    self.name,
                    str(root),
                    status,
                    format_id,
                    self.current_format,
                    {
                        "storage_layout_version": value,
                        "record_schema_version": payload.get("record_schema_version"),
                        "storage_meta": str(storage),
                    },
                    tuple(source_paths),
                )
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {"reason": "storage layout version missing", "path": str(storage)},
                tuple(source_paths),
            )

        if legacy_config is not None or (root / ".taskledger").is_dir():
            source = (
                root / ".taskledger"
                if (root / ".taskledger").exists()
                else legacy_config
            )
            assert source is not None
            source_paths.append(str(source))
            if legacy_config is not None:
                source_paths.append(str(legacy_config))
            return Detection(
                self.name,
                str(root),
                "migration_required",
                "taskledger:pre-storage-meta",
                self.current_format,
                {
                    "legacy_config": None
                    if legacy_config is None
                    else str(legacy_config)
                },
                tuple(dict.fromkeys(source_paths)),
            )

        manifest = root / ".ledger" / "ledger.toml"
        tool_config = root / ".ledger" / "taskledger" / "config.toml"
        if manifest.exists() or tool_config.exists():
            source_paths.extend(str(p) for p in (manifest, tool_config) if p.exists())
            return Detection(
                self.name,
                str(root),
                "unsupported",
                None,
                self.current_format,
                {
                    "reason": "Taskledger registration exists but storage metadata was not located"
                },
                tuple(source_paths),
            )
        return Detection(
            self.name,
            str(root),
            "not_found",
            None,
            self.current_format,
            {},
            (),
        )

    def steps(self) -> tuple[StepSpec, ...]:
        # These explicit boundaries are the first porting targets from the current
        # Taskledger migration subsystem. Split/refine as historical benchmarks prove
        # earlier layouts need additional exact transitions.
        return (
            StepSpec(
                "taskledger-pre-meta-to-layout-4",
                "taskledger:pre-storage-meta",
                "taskledger:layout-4",
                "Port legacy project/config/storage migration into canonical storage metadata.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-4-to-5",
                "taskledger:layout-4",
                "taskledger:layout-5",
                "Port canonical internal layout migration to layout 5.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-5-to-6",
                "taskledger:layout-5",
                "taskledger:layout-6",
                "Port UUID task-directory migration, receipts, recovery and attribution history.",
                "unimplemented",
            ),
            StepSpec(
                "taskledger-layout-6-to-7",
                "taskledger:layout-6",
                "taskledger:layout-7",
                "Port final branch-scoped layout 6 to project layout 7 migration.",
                "unimplemented",
            ),
        )
