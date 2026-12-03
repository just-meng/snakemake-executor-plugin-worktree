# snakemake-executor-plugin-worktree

A [Snakemake](https://snakemake.readthedocs.io) executor that runs each job in a throwaway git worktree, so that `datalad run` rules can run in parallel in one [DataLad](https://www.datalad.org/) dataset hierarchy.

```bash
snakemake --executor worktree -j 8
```

See [docs/intro.md](docs/intro.md) and [docs/further.md](docs/further.md), which the [Snakemake plugin catalog](https://snakemake.github.io/snakemake-plugin-catalog/) renders.

## Development

```bash
uv run pytest tests/test_plugin.py
uv run ruff check src tests
```
