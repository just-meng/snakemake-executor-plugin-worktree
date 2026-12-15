"""
Build each uv project's environment once per run and link it into every job.

A job's fresh worktree has no virtual environments, so every job would build
its own: create the venv, link the packages, build the project's local
packages. Instead, the run builds each project's environment once, before any
job starts, and each job's ``<project>/.venv`` links to it. Every job then
also runs on the same environment, Python included.

What keeps this correct:

- The environment is built from a ``git archive`` of HEAD, so it holds the
  committed code, and the run's checkout is left untouched (a non-editable
  setuptools build leaves ``build/`` and ``*.egg-info`` in its source).
- Its local packages are installed non-editable. Editable, every job would
  import the run checkout's working copy, edits included.
- A job uses it only if its project's tree is the one it was built from.
  Jobs check out HEAD when they start, and HEAD moves as other jobs'
  results are fetched.
- Jobs that use it run with ``UV_NO_SYNC=1``. Otherwise ``uv run`` sees the
  local packages installed from another path than the job's worktree and
  reinstalls them, into the environment every other job imports from.
- ``.venv`` is a directory of symlinks, not one symlink, holding a
  ``.gitignore`` of ``*`` as uv writes into the environments it creates. A
  ``.venv/`` ignore pattern matches only directories, so a symlinked
  ``.venv`` would be committed by ``datalad run``.

The projects are the ones the scripts' shebangs name, for example
``#!/usr/bin/env -S uv run --project code``.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

SHEBANG = re.compile(rb"#!.*\buv run\b.*?--project[= ](\S+)")


@dataclass
class SharedEnv:
    project: str  # relative to the workdir, as the shebang names it
    tree: str  # the project's tree at HEAD
    path: Path


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def uv_projects(workdir: Path) -> list[str]:
    """The uv projects named by the shebangs of the tracked executable files."""
    listing = _git(workdir, "ls-files", "--recurse-submodules", "--stage", "-z")
    projects = set()
    for entry in listing.split("\0"):
        meta, _, path = entry.partition("\t")
        if not meta.startswith("100755"):
            continue
        try:
            with open(workdir / path, "rb") as script:
                first_line = script.readline(512)
        except FileNotFoundError:  # deleted, not yet committed
            continue
        if match := SHEBANG.match(first_line):
            projects.add(os.fsdecode(match.group(1)))
    return sorted(projects)


def build(workdir: Path, root: Path, projects: list[str]) -> list[SharedEnv]:
    """
    Build each project's environment into ``root``, from HEAD.

    Raises CalledProcessError if one can't be built.
    """
    envs = []
    for i, project in enumerate(projects):
        source = workdir / project
        top = Path(_git(source, "rev-parse", "--show-toplevel"))
        within = _git(source, "rev-parse", "--show-prefix")
        env = root / str(i)
        with tempfile.TemporaryDirectory() as tmp:
            _git(top, "archive", "-o", f"{tmp}/head.tar", "HEAD")
            subprocess.run(["tar", "-xf", "head.tar"], cwd=tmp, check=True)
            subprocess.run(
                [
                    "uv",
                    "sync",
                    "--frozen",
                    "--no-editable",
                    "--project",
                    str(Path(tmp) / within),
                ],
                env=os.environ
                | {"UV_PROJECT_ENVIRONMENT": str(env), "UV_LINK_MODE": "symlink"},
                capture_output=True,
                text=True,
                check=True,
            )
        envs.append(SharedEnv(project, _git(source, "rev-parse", "HEAD:./"), env))
    return envs


def link_command(envs: list[SharedEnv]) -> str:
    """
    Shell that links ``envs`` into the job's worktree, to run before the job.

    Only if every project's tree is the one its environment was built from:
    otherwise the job builds its own, as it would without this. Whatever
    ``.venv`` the worktree holds is replaced: datalad-worktree's exec reuses
    worktrees, and keeps ignored files, so it may be a previous job's.
    """
    if not envs:
        return ""
    checks = [
        f'[ "$(git -C {shlex.quote(e.project)} rev-parse HEAD:./)" = {e.tree} ]'
        for e in envs
    ]
    links = []
    for e in envs:
        venv = shlex.quote(f"{e.project}/.venv")
        links.append(
            f"rm -rf {venv} && mkdir {venv} && echo '*' > {venv}/.gitignore"
            f" && ln -s {shlex.quote(str(e.path))}/* {venv}/"
        )
    return (
        f"if {' && '.join(checks)}; then {' && '.join(links)} || exit 1;"
        " export UV_NO_SYNC=1; fi; "
    )
