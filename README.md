# snakemake-executor-plugin-worktree

Run `datalad run` rules in parallel: each Snakemake job gets its own git worktree. [How it works](docs/further.md).

```bash
uv tool install snakemake --with snakemake-executor-plugin-worktree
datalad save -m "..."            # jobs run on the last commit
snakemake --executor worktree -j 8
```

Needs DataLad and git-annex. A failed job's worktree is kept; remove it with `uvx --from datalad-worktree worktree delete exec-<id>`.
