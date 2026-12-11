from __future__ import annotations

from pathlib import Path

import tomllib
from packaging.specifiers import SpecifierSet
from packaging.version import InvalidVersion, Version

from .models import Recipe


def normalized_version(tag: str) -> Version:
    value = tag.removeprefix("v")
    try:
        return Version(value)
    except InvalidVersion as exc:
        raise ValueError(
            f"Tag {tag!r} is not a PEP 440-compatible release tag."
        ) from exc


def load_recipes(path: Path) -> tuple[Recipe, ...]:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    rows = data.get("recipe", [])
    recipes: list[Recipe] = []
    for row in rows:
        commands = tuple(
            tuple(str(part) for part in command) for command in row["commands"]
        )
        recipes.append(
            Recipe(
                name=str(row["name"]),
                specifier=str(row["versions"]),
                commands=commands,
                assertions=tuple(str(item) for item in row.get("assertions", [])),
            )
        )
    return tuple(recipes)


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
