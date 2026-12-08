"""
The executor on a DataLad hierarchy like a real pipeline's: a superdataset
with code/ and inputs/ subdatasets, annexed outputs written to the
superdataset by plain `datalad run` rules.
"""

from __future__ import annotations

import gzip
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from datalad.api import create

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
    """
    ds = pipeline
    result, _ = run_watching_main(ds)
    assert result.returncode == 0, result.stderr
    (ds / "code" / "proc.sh").write_text("#!/bin/bash\nexit 1\n")
    write_inputs(ds)
    save(ds, "failing tool")

    result = snakemake(ds, "--executor", "worktree", "-j", str(N))

    assert result.returncode != 0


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


@pytest.mark.parametrize(
    ("user_mode", "seen"), [(None, "symlink"), ("hardlink", "hardlink")]
)
def test_jobs_link_their_uv_environments(tmp_path: Path, monkeypatch, user_mode, seen):
    """
    A job runs with UV_LINK_MODE=symlink, so the environment uv builds in
    its fresh worktree links to uv's cache instead of copying it; a mode the
    user set wins.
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
    assert (ds / "seen.txt").read_text() == seen
