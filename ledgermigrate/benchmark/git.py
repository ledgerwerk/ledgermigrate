from __future__ import annotations

import subprocess
from pathlib import Path


def run_git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        text=True,
        capture_output=True,
    )
    return result.stdout.strip()


def release_tags(repo: Path) -> tuple[str, ...]:
    lines = run_git(repo, "tag", "--list", "v*", "--sort=version:refname").splitlines()
    return tuple(line.strip() for line in lines if line.strip())


def add_worktree(repo: Path, tag: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "-C", str(repo), "worktree", "add", "--detach", str(destination), tag],
        check=True,
    )


def remove_worktree(repo: Path, destination: Path) -> None:
    subprocess.run(
        ["git", "-C", str(repo), "worktree", "remove", "--force", str(destination)],
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
