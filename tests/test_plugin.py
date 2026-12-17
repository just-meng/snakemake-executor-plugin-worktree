"""
The executor on a DataLad hierarchy like a real pipeline's: a superdataset
with code/ and inputs/ subdatasets, annexed outputs written to the
superdataset by plain `datalad run` rules.
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from datalad.api import create

from snakemake_executor_plugin_worktree.uv_envs import SharedEnv, link_command

N = 4

SNAKEFILE = f"""
X = [f"x{{i}}" for i in range(1, {N} + 1)]
rule all:
    input: expand("results/{{x}}.out", x=X)
rule proc:
    input:
        data="inputs/{{x}}.bin",
        script="code/proc.sh",
    output: "results/{{x}}.out"
    shell:
        "datalad run --explicit -m 'proc {{wildcards.x}}' -i {{input.data}} -o {{output}} "
        "'bash {{input.script}} {{{{inputs}}}} {{{{outputs}}}}'"
"""

# Logs each job's start and end, so the test can see them overlap.
PROC = """#!/bin/bash
echo "start $(date +%s.%N)" >> "$TIMELINE"
sleep 2
mkdir -p "$(dirname "$2")"; gzip -nc "$1" > "$2"
echo "end $(date +%s.%N)" >> "$TIMELINE"
"""

# A tool that does nothing when its output already exists.
SKIPPING_PROC = PROC.replace("#!/bin/bash\n", '#!/bin/bash\n[ -e "$2" ] && exit 0\n')


def sh(cwd: Path, *cmd: str) -> str:
    return subprocess.run(
        cmd, cwd=cwd, check=True, capture_output=True, text=True
    ).stdout


def save(ds: Path, message: str) -> None:
    sh(ds, "datalad", "save", "-r", "-m", message)


def write_inputs(ds: Path) -> None:
    for i in range(1, N + 1):
        path = ds / "inputs" / f"x{i}.bin"
        if path.is_symlink():
            path.unlink()
        path.write_bytes(os.urandom(4096))


def snakemake(ds: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "snakemake", "-s", "code/Snakefile", *args],
        cwd=ds,
        capture_output=True,
        text=True,
        check=False,
    )


def run_watching_main(ds: Path) -> tuple[subprocess.CompletedProcess, set[str]]:
    """
    Run the workflow while recording any output that goes missing in main.

    Missing means at two polls in a row. A fetch replaces an output by
    removing it and writing the new one, a gap a single poll catches now and
    then; an output Snakemake deleted in main would stay gone for the whole
    job.
    """
    missing: set[str] = set()
    done = threading.Event()

    def watch():
        gone = dict.fromkeys(range(1, N + 1), 0)
        while not done.is_set():
            for i in gone:
                exists = os.path.lexists(ds / "results" / f"x{i}.out")
                gone[i] = 0 if exists else gone[i] + 1
                if gone[i] >= 2:
                    missing.add(f"x{i}.out")
            time.sleep(0.1)

    watcher = threading.Thread(target=watch)
    watcher.start()
    try:
        result = snakemake(ds, "--executor", "worktree", "-j", str(N))
    finally:
        done.set()
        watcher.join()
    return result, missing


def max_overlap(timeline: Path) -> int:
    events = sorted(
        (float(t), kind)
        for kind, t in (line.split() for line in timeline.read_text().splitlines())
    )
    running = peak = 0
    for _, kind in events:
        running += 1 if kind == "start" else -1
        peak = max(peak, running)
    return peak


@pytest.fixture()
def pipeline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for var, value in [
        ("GIT_AUTHOR_NAME", "t"),
        ("GIT_AUTHOR_EMAIL", "t@t"),
        ("GIT_COMMITTER_NAME", "t"),
        ("GIT_COMMITTER_EMAIL", "t@t"),
        ("TIMELINE", str(tmp_path / "timeline")),
    ]:
        monkeypatch.setenv(var, value)
    ds = Path(
        create(
            str(tmp_path / "super"), cfg_proc="text2git", result_renderer="disabled"
        ).path
    )
    create(
        str(ds / "code"),
        dataset=str(ds),
        cfg_proc="text2git",
        result_renderer="disabled",
    )
    create(str(ds / "inputs"), dataset=str(ds), result_renderer="disabled")
    (ds / "code" / "Snakefile").write_text(SNAKEFILE)
    (ds / "code" / "proc.sh").write_text(PROC)
    (ds / ".gitignore").write_text(".snakemake/\n")
    write_inputs(ds)
    save(ds, "pipeline")
    return ds


@pytest.mark.parametrize(
    "case",
    [
        "first run",
        "rerun, inputs changed",
        "rerun, code changed, identical outputs",
        "rerun, tool skips existing outputs",
    ],
)
def test_jobs_run_in_parallel_worktrees(pipeline: Path, case: str):
    """
    Every job's results arrive in the main checkout from jobs that ran in
    parallel, and Snakemake then considers the workflow up to date, also
    when an output came out byte-identical and so made no commit. On a
    rerun, main never loses an output: Snakemake deletes the stale ones in
    each job's worktree. That is also why a tool that skips existing outputs
    still recomputes.
    """
    ds = pipeline
    if case != "first run":
        result, _ = run_watching_main(ds)
        assert result.returncode == 0, result.stderr
        if "identical" in case:
            # A change to the code that doesn't change results: Snakemake
            # reruns, and the byte-identical outputs make no commit.
            (ds / "code" / "proc.sh").write_text(PROC + "# a comment\n")
            save(ds, "comment")
        else:
            if "skips" in case:
                (ds / "code" / "proc.sh").write_text(SKIPPING_PROC)
            write_inputs(ds)
            save(ds, "new inputs")
    timeline = Path(os.environ["TIMELINE"])
    timeline.write_text("")

    result, missing = run_watching_main(ds)

    assert result.returncode == 0, result.stderr
    stale = [
        i
        for i in range(1, N + 1)
        if gzip.decompress((ds / "results" / f"x{i}.out").read_bytes())
        != (ds / "inputs" / f"x{i}.bin").read_bytes()
    ]
    # A stale output comes with a successful run, so say which, and how the
    # run went: Snakemake's log isn't shown otherwise.
    assert stale == [], (
        sh(ds, "git", "log", "--stat", "--format=%h %s", "-12") + result.stderr
    )
    if case != "first run":
        assert missing == set()
    assert max_overlap(timeline) > 1
    assert sh(ds, "git", "status", "--porcelain") == ""
    assert sh(ds, "git", "worktree", "list").count("\n") == 1
    assert "Nothing to be done" in snakemake(ds, "-n").stdout


def test_a_failing_job_fails_the_workflow(pipeline: Path):
    """
    On a rerun, a job whose tool fails leaves the previous run's output in
    main. Snakemake must still see the job fail, not accept that output.
    A run deletes its jobs' worktrees when it ends, unless a job failed:
    then they stay for inspection.
    """
    ds = pipeline
    result, _ = run_watching_main(ds)
    assert result.returncode == 0, result.stderr
    assert "worktree-exec" not in sh(ds, "git", "worktree", "list")
    (ds / "code" / "proc.sh").write_text("#!/bin/bash\nexit 1\n")
    write_inputs(ds)
    save(ds, "failing tool")

    result = snakemake(ds, "--executor", "worktree", "-j", str(N))

    assert result.returncode != 0
    kept = sh(ds, "git", "worktree", "list").count("worktree-exec/pool-")
    assert kept > 0, result.stderr


def test_jobs_read_the_committed_snakefile(pipeline: Path):
    """
    A job runs the rule as committed, not main's uncommitted edit of it,
    which no run record would describe.
    """
    ds = pipeline
    snakefile = ds / "code" / "Snakefile"
    snakefile.write_text(
        snakefile.read_text().replace(
            "'bash {input.script}", "'echo uncommitted > {{outputs}}; true"
        )
    )

    result, _ = run_watching_main(ds)

    assert result.returncode == 0, result.stderr
    for i in range(1, N + 1):
        assert (
            gzip.decompress((ds / "results" / f"x{i}.out").read_bytes())
            == (ds / "inputs" / f"x{i}.bin").read_bytes()
        )


def run_in_terminal(ds: Path, *args: str) -> str:
    """Run Snakemake with a pseudo-terminal as its stdout and stderr; return what it wrote."""
    import pty

    main, child = pty.openpty()
    process = subprocess.Popen(
        [sys.executable, "-m", "snakemake", "-s", "code/Snakefile", *args],
        cwd=ds,
        stdout=child,
        stderr=child,
    )
    os.close(child)
    out = b""
    while True:
        try:
            chunk = os.read(main, 65536)
        except OSError:  # the terminal closes once Snakemake exits
            break
        if not chunk:
            break
        out += chunk
    os.close(main)
    assert process.wait() == 0, out.decode(errors="replace")
    return out.decode(errors="replace")


@pytest.mark.parametrize(
    "terminal, flags, coloured",
    [
        (True, [], True),
        (True, ["--nocolor"], False),
        (False, [], False),
    ],
    ids=["terminal", "terminal, --nocolor", "piped"],
)
def test_jobs_colour_their_output_like_the_main_run(
    pipeline: Path, terminal, flags, coloured
):
    """
    A job's own Snakemake output is coloured when the main run's is: in a
    terminal, unless the run has --nocolor. A log piped to a file stays plain.
    """
    args = ["--executor", "worktree", "-j", str(N), *flags]
    if terminal:
        out = run_in_terminal(pipeline, *args)
    else:
        result = snakemake(pipeline, *args)
        assert result.returncode == 0, result.stderr
        out = result.stdout + result.stderr

    # Job ids restart at 0 in each job's own Snakemake, where 0 is the rule
    # itself; in the main run, 0 is `all`. So this line is the job's.
    finished = "Finished jobid: 0 (Rule: proc)"
    assert finished in out
    assert (finished + "\x1b[0m" in out) == coloured


@pytest.mark.parametrize("user_mode", [None, "copy"])
def test_jobs_link_their_uv_environments(tmp_path: Path, monkeypatch, user_mode):
    """
    A job runs with UV_LINK_MODE=symlink, so the environment uv builds in
    its fresh worktree links to uv's cache instead of copying it, whatever
    the user set for their own environments.
    """
    monkeypatch.setenv("GIT_AUTHOR_NAME", "t")
    monkeypatch.setenv("GIT_AUTHOR_EMAIL", "t@t")
    monkeypatch.setenv("GIT_COMMITTER_NAME", "t")
    monkeypatch.setenv("GIT_COMMITTER_EMAIL", "t@t")
    if user_mode is None:
        monkeypatch.delenv("UV_LINK_MODE", raising=False)
    else:
        monkeypatch.setenv("UV_LINK_MODE", user_mode)
    ds = Path(
        create(
            str(tmp_path / "ds"), cfg_proc="text2git", result_renderer="disabled"
        ).path
    )
    (ds / "code").mkdir()
    (ds / "code" / "Snakefile").write_text(
        "rule seen:\n"
        '    output: "seen.txt"\n'
        "    shell: \"datalad run --explicit -o {output} 'sh code/seen.sh {output}'\"\n"
    )
    (ds / "code" / "seen.sh").write_text('printf %s "$UV_LINK_MODE" > "$1"\n')
    (ds / ".gitignore").write_text(".snakemake/\n")
    save(ds, "workflow")

    result = snakemake(ds, "--executor", "worktree", "-j", "1")

    assert result.returncode == 0, result.stderr
    assert (ds / "seen.txt").read_text() == "symlink"


WHERE = """#!/usr/bin/env -S uv run --project code
import json, os, sys
import pkg
env = os.path.realpath(os.path.join(sys.prefix, "pyvenv.cfg"))
json.dump({"env": env, "X": pkg.X}, open(sys.argv[1], "w"))
"""


def test_jobs_share_one_uv_environment(tmp_path: Path, monkeypatch):
    """
    Each uv project a script's shebang names is built once per run, from the
    committed code, and every job runs on it: an uncommitted edit reaches no
    job, the run checkout is left as it was, and the environment is deleted
    when the run ends. A plain `datalad run` refuses a dirty dataset, so the
    jobs passing also shows that the linked .venv is ignored.
    """
    for var in ("GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"):
        monkeypatch.setenv(var, "t")
    for var in ("GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"):
        monkeypatch.setenv(var, "t@t")
    for var in ("UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV", "UV_NO_SYNC"):
        monkeypatch.delenv(var, raising=False)
    ds = tmp_path / "ds"
    create(str(ds), cfg_proc="text2git", result_renderer="disabled")
    create(
        str(ds / "code"),
        dataset=str(ds),
        cfg_proc="text2git",
        result_renderer="disabled",
    )
    code = ds / "code"
    (code / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["setuptools>=61"]\n'
        'build-backend = "setuptools.build_meta"\n'
        '[project]\nname = "pkg"\nversion = "0.1"\ndependencies = []\n'
    )
    (code / "src" / "pkg").mkdir(parents=True)
    init = code / "src" / "pkg" / "__init__.py"
    init.write_text('X = "committed"\n')
    (code / "where.py").write_text(WHERE)
    (code / "where.py").chmod(0o755)
    (code / "Snakefile").write_text(
        'rule all:\n    input: "a.json", "b.json"\n'
        'rule where:\n    output: "{x}.json"\n'
        "    shell: \"datalad run -m where -o {output} './code/where.py {output}'\"\n"
    )
    (code / ".gitignore").write_text("*.egg-info/\n")
    (ds / ".gitignore").write_text(".snakemake/\n")
    sh(code, "uv", "lock", "-q")
    save(ds, "workflow")
    init.write_text('X = "edited"\n')
    envs = (
        Path(
            sh(
                ds, "git", "rev-parse", "--path-format=absolute", "--git-common-dir"
            ).strip()
        )
        / "worktree-exec"
        / "envs"
    )

    result = snakemake(ds, "--executor", "worktree", "-j", "2")

    assert result.returncode == 0, result.stdout + result.stderr
    seen = [json.loads((ds / f"{x}.json").read_text()) for x in "ab"]
    assert [s["X"] for s in seen] == ["committed"] * 2
    assert seen[0]["env"] == seen[1]["env"]
    assert Path(seen[0]["env"]).is_relative_to(envs)
    assert not any(envs.iterdir())
    assert sh(code, "git", "status", "--porcelain") == " M src/pkg/__init__.py\n"


@pytest.mark.parametrize("pooled", [False, True], ids=["fresh", "pooled"])
@pytest.mark.parametrize("same_tree", [True, False], ids=["same", "changed"])
def test_a_job_links_the_environment_only_for_its_tree(
    tmp_path: Path, same_tree, pooled
):
    """
    A job links the shared environment, and turns off uv's sync, only if its
    project is the tree the environment was built from. HEAD moves during a
    run; a job whose project changed builds its own environment. exec reuses
    worktrees, so a job may find the previous job's environment there.
    """
    repo = tmp_path / "job"
    (repo / "code").mkdir(parents=True)
    (repo / "code" / "f").write_text("built\n")
    sh(repo, "git", "init", "-q")
    sh(repo, "git", "add", ".")
    sh(repo, "git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "1")
    tree = sh(repo, "git", "rev-parse", "HEAD:code").strip()
    if not same_tree:
        (repo / "code" / "f").write_text("changed\n")
        sh(
            repo,
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-qam",
            "2",
        )
    env = tmp_path / "env"
    (env / "bin").mkdir(parents=True)
    link = link_command([SharedEnv("code", tree, env)])
    if pooled:
        (repo / "code" / ".venv" / "bin").mkdir(parents=True)
        (repo / "code" / ".venv" / "bin" / "python").write_text("previous job's\n")

    seen = sh(repo, "sh", "-c", link + 'echo "${UV_NO_SYNC:-}"').strip()

    assert seen == ("1" if same_tree else "")
    venv = repo / "code" / ".venv"
    assert (venv / "bin").is_symlink() == same_tree
    if same_tree:
        assert (venv / ".gitignore").read_text() == "*\n"
