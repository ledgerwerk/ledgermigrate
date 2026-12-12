from __future__ import annotations

import ast
from pathlib import Path


def test_runtime_does_not_import_product_packages() -> None:
    root = Path(__file__).parents[1] / "ledgermigrate"
    forbidden = {"taskledger", "releaseledger", "archledger"}
    failures: list[str] = []
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for item in node.names:
                    if item.name.split(".", 1)[0] in forbidden:
                        failures.append(f"{path}: import {item.name}")
            elif (
                isinstance(node, ast.ImportFrom)
                and node.module
                and node.module.split(".", 1)[0] in forbidden
            ):
                failures.append(f"{path}: from {node.module} import ...")
    assert not failures, "\n".join(failures)
