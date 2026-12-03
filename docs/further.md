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

Only creating, fetching and deleting worktrees take a lock, so the jobs themselves run in parallel. A failed job's worktree is kept in `.git/worktree-exec/` for inspection.

### Requirements and caveats

- **A job runs on the committed state (HEAD).** Uncommitted edits in the main checkout, the Snakefile included, don't reach the jobs, so a run record never describes code a job didn't see. Commit before you run.
- One machine. The worktrees share the main repository's git dir and annex object store.
- DataLad and git-annex on your `PATH`. [datalad-worktree](https://github.com/just-meng/datalad-worktree), which provides `worktree exec`, is installed with the plugin.
- A failed job's worktree is kept and its path logged. Delete it with `uvx --from datalad-worktree worktree delete exec-<id>`.
