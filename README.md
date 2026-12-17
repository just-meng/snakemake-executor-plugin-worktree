# snakemake-executor-plugin-worktree

A [Snakemake](https://snakemake.readthedocs.io) executor for [DataLad](https://www.datalad.org/) pipelines: it runs each job in a throwaway git worktree, so `datalad run` rules can run in parallel.

## Why

Parallel `datalad run`s in one checkout fail. Their commits collide on git's index lock, and each `datalad run` mistakes another job's commit for its own. With this executor, every job gets its own worktree (subdatasets included), and its commits are merged back into your checkout when it finishes. Details: [docs/further.md](docs/further.md).

## Install

Install it into Snakemake's environment. It brings [datalad-worktree](https://github.com/just-meng/datalad-worktree) along. DataLad and git-annex must be on your `PATH`.

```bash
uv tool install snakemake --with snakemake-executor-plugin-worktree
# or, in an existing environment:
pip install snakemake-executor-plugin-worktree
```

`uv tool install` replaces packages added earlier with `--with`. `uv tool list --show-with` lists them, so you can add them again.

## Use

Rules stay plain `datalad run`:

```python
rule process:
    input: data="inputs/{s}.bin", script="code/process.py"
    output: "results/{s}.out"
    shell:
        "datalad run --explicit -i {input.data} -o {output} "
        "'python {input.script} {{inputs}} {{outputs}}'"
```

Jobs run on the last commit, so commit before you run:

```bash
datalad save -m "..."
snakemake --executor worktree -j 8
```

Jobs reuse a pool of worktrees, which is deleted when the run ends. If a job fails, the run keeps the pool, so the failed job's worktree stays for inspection and its path is logged. Delete them with:

```bash
uvx --from datalad-worktree worktree delete --exec
```

## Limits

- One machine only: the worktrees share the dataset's git directory and annex.
- Tested on Linux. Windows is not supported.
