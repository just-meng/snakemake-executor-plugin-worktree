### Usage

```bash
snakemake --executor worktree -j 8
```

Rules stay plain `datalad run`:

```python
rule fissa:
    input:
        data="rois/{s}.npz",
        script="code/run_fissa.py",
    output: "fissa/{s}/F.npy"
    shell:
        "datalad run --explicit -i {input.data} -o {output} "
        "'python {input.script} {{inputs}} {{outputs}}'"
```

### How it works

Each job's own Snakemake process (`--mode remote`) runs inside the job's worktree. So Snakemake deletes the rule's stale outputs *there*, as it would in place, and the main checkout never loses an output. A tool that skips existing outputs still recomputes. An output that comes out byte-identical, after a code change that doesn't change results, makes no commit, and it still ends up up to date: `worktree fetch` copies the worktree's mtimes for identical content.

Only creating, fetching and deleting worktrees take a lock, so the jobs themselves run in parallel. Jobs reuse a pool of worktrees in `.git/worktree-exec/`, and the run deletes it when it ends (`worktree delete --exec`, which skips worktrees whose job still runs, another run's included). If a job failed, the run keeps the pool, so the failed job's worktree stays for inspection.

A job's fresh worktree has no virtual environments. So before any job starts, the run builds the environment of each uv project that a script's shebang names (`#!/usr/bin/env -S uv run --project code`) once, from the committed code, and links it into every job's worktree as `<project>/.venv`. Every job then runs on the same environment, Python included, and none builds its own. It is deleted when the run ends. The local packages are installed non-editable, so an edit in your checkout reaches no job, and jobs run with `UV_NO_SYNC=1`, so none of them changes the environment the others use. A job whose project differs from the one built, because a commit changed it during the run, builds its own environment instead. Environments are linked to uv's cache (`UV_LINK_MODE=symlink`, whatever you set for your own environments), not copied into it. If an environment can't be built, the run says why, and each job builds its own.

### Requirements and caveats

- **A job runs on the committed state (HEAD).** Uncommitted edits in the main checkout, the Snakefile included, don't reach the jobs, so a run record never describes code a job didn't see. Commit before you run.
- One machine. The worktrees share the main repository's git dir and annex object store.
- DataLad and git-annex on your `PATH`. [datalad-worktree](https://github.com/just-meng/datalad-worktree), which provides `worktree exec`, is installed with the plugin.
- After a failed job, the run keeps its worktrees, and the failed job's path is logged. Delete them with `uvx --from datalad-worktree worktree delete --exec`.
