from __future__ import annotations

from collections.abc import Sequence
from importlib.resources import files
from pathlib import Path
from typing import cast

import tomllib
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version

from .models import (
    PythonRule,
    Recipe,
    RecoveryFixture,
    TagPolicy,
    TagSupport,
    TagSupportStatus,
)

_TAG_STATUSES = {
    "migrate",
    "current",
    "unsupported",
    "infrastructure_unsupported",
}


def normalized_version(tag: str) -> Version:
    value = tag.removeprefix("v")
    try:
        return Version(value)
    except InvalidVersion as exc:
        raise ValueError(
            f"Tag {tag!r} is not a PEP 440-compatible release tag."
        ) from exc


def _parse_catalog(content: str) -> tuple[tuple[Recipe, ...], tuple[TagPolicy, ...]]:
    data = tomllib.loads(content)
    recipes: list[Recipe] = []
    for row in data.get("recipe", []):
        commands = tuple(
            tuple(str(part) for part in command) for command in row["commands"]
        )
        plan_inputs = row.get("plan_inputs", {})
        if not isinstance(plan_inputs, dict):
            raise TypeError("Benchmark recipe plan_inputs must be a TOML table.")
        recipes.append(
            Recipe(
                name=str(row["name"]),
                specifier=str(row["versions"]),
                commands=commands,
                assertions=tuple(str(item) for item in row.get("assertions", [])),
                plan_inputs=tuple(sorted(plan_inputs.items())),
                extra_packages=tuple(
                    str(item) for item in row.get("extra_packages", [])
                ),
            )
        )
    policies: list[TagPolicy] = []
    for row in data.get("tag_policy", []):
        status = str(row["status"])
        if status not in _TAG_STATUSES:
            raise ValueError(f"Unsupported benchmark tag status: {status!r}.")
        policies.append(
            TagPolicy(
                specifier=str(row["versions"]),
                status=cast(TagSupportStatus, status),
                recipe=str(row["recipe"]) if "recipe" in row else None,
                format_family=(
                    str(row["format_family"]) if "format_family" in row else None
                ),
                reason=str(row["reason"]) if "reason" in row else None,
            )
        )
    return tuple(recipes), tuple(policies)


def load_benchmark_catalog(
    tool: str, path: Path | None = None
) -> tuple[tuple[Recipe, ...], tuple[TagPolicy, ...]]:
    if path is None:
        resource = files("ledgermigrate").joinpath("benchmark", "data", f"{tool}.toml")
        content = resource.read_text(encoding="utf-8")
    else:
        content = path.read_text(encoding="utf-8")
    return _parse_catalog(content)


_RECOVERY_EXPECTATIONS = {"apply", "block", "rollback_then_apply", "resume"}


def load_recovery_fixtures(tool: str) -> tuple[RecoveryFixture, ...]:
    if tool != "taskledger":
        raise ValueError(f"Recovery benchmarks are not defined for {tool!r}.")
    resource = files("ledgermigrate").joinpath(
        "benchmark", "data", "taskledger_recovery.toml"
    )
    data = tomllib.loads(resource.read_text(encoding="utf-8"))
    fixtures: list[RecoveryFixture] = []
    for row in data.get("fixture", []):
        expected = str(row["expected"])
        if expected not in _RECOVERY_EXPECTATIONS:
            raise ValueError(f"Unsupported recovery fixture expectation: {expected!r}.")
        fixtures.append(
            RecoveryFixture(
                name=str(row["name"]),
                scenario=str(row["scenario"]),
                expected=expected,
                blocker=str(row["blocker"]) if "blocker" in row else None,
                assertions=tuple(str(item) for item in row.get("assertions", [])),
                synthetic_reason=str(row.get("synthetic_reason", "")),
            )
        )
    if not fixtures:
        raise ValueError("The Taskledger recovery benchmark catalog is empty.")
    return tuple(fixtures)


def load_recipes(path: Path) -> tuple[Recipe, ...]:
    return _parse_catalog(path.read_text(encoding="utf-8"))[0]


def load_builtin_recipes(tool: str) -> tuple[Recipe, ...]:
    return load_benchmark_catalog(tool)[0]


def choose_recipe(recipes: tuple[Recipe, ...], tag: str) -> Recipe:
    version = normalized_version(tag)
    matches = [
        recipe for recipe in recipes if version in SpecifierSet(recipe.specifier)
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one benchmark recipe for {tag}; matched "
            f"{[item.name for item in matches]}."
        )
    return matches[0]


def classify_tag(
    policies: tuple[TagPolicy, ...], recipes: tuple[Recipe, ...], tag: str
) -> TagSupport:
    version = normalized_version(tag)
    matches = [
        policy for policy in policies if version in SpecifierSet(policy.specifier)
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one explicit benchmark policy for {tag}; "
            f"matched {[item.specifier for item in matches]}."
        )
    policy = matches[0]
    if policy.status == "migrate":
        if policy.recipe is None:
            raise ValueError(f"Migration policy for {tag} does not name a recipe.")
        matching_recipes = [item for item in recipes if item.name == policy.recipe]
        if len(matching_recipes) != 1:
            raise ValueError(
                f"Migration policy for {tag} names missing or duplicate recipe "
                f"{policy.recipe!r}."
            )
        recipe = matching_recipes[0]
        if version not in SpecifierSet(recipe.specifier):
            raise ValueError(
                f"Recipe {recipe.name!r} does not cover migration-policy tag {tag}."
            )
        return TagSupport(
            tag=tag,
            status=policy.status,
            recipe=recipe,
            format_family=policy.format_family,
            reason=policy.reason,
        )
    if policy.recipe is not None or not policy.reason:
        raise ValueError(
            f"Non-migration policy for {tag} must have a reason and no recipe."
        )
    return TagSupport(
        tag=tag,
        status=policy.status,
        format_family=policy.format_family,
        reason=policy.reason,
    )


def parse_python_rules(values: Sequence[str]) -> tuple[PythonRule, ...]:
    rules: list[PythonRule] = []
    for value in values:
        specifier, separator, executable = value.rpartition("=")
        if not separator or not specifier or not executable:
            raise ValueError(
                "Python overrides must use VERSION_SPECIFIER=EXECUTABLE syntax."
            )
        try:
            SpecifierSet(specifier)
        except InvalidSpecifier as exc:
            raise ValueError(
                f"Invalid Python override specifier: {specifier!r}."
            ) from exc
        rules.append(PythonRule(specifier=specifier, executable=executable))
    return tuple(rules)


def choose_python_executable(rules: tuple[PythonRule, ...], tag: str) -> str | None:
    version = normalized_version(tag)
    matches = [rule for rule in rules if version in SpecifierSet(rule.specifier)]
    if len(matches) > 1:
        raise ValueError(
            f"Expected at most one Python override for {tag}; matched "
            f"{[item.specifier for item in matches]}."
        )
    return matches[0].executable if matches else None
