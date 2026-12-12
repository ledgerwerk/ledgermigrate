from __future__ import annotations

import ast
from pathlib import Path


def test_taskledger_migration_modules_do_not_import_taskledger() -> None:
    migration_dir = (
        Path(__file__).parents[1]
        / "ledgermigrate"
        / "tools"
        / "taskledger"
        / "migrations"
    )
    violations: list[str] = []
    for path in sorted(migration_dir.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            else:
                continue
            if any(
                module == "taskledger" or module.startswith("taskledger.")
                for module in modules
            ):
                violations.append(path.name)

    assert violations == []
