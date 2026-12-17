"""
Run each Snakemake job in a throwaway git worktree of its own.

Several `datalad run` jobs can't run in parallel in one checkout: their
commits collide on the index lock, and `datalad run` mistakes another job's
commit for one its own command made. `worktree exec` (datalad-worktree)
gives a command a nested worktree of its own and fetches its commits back.

This executor runs each job's own Snakemake process through `worktree exec`.
That is the point of being an executor rather than a wrapper in the rules:
the job's Snakemake process deletes the rule's stale outputs in the
directory it runs in, here the job's worktree, so the main checkout never
loses an output, a tool that skips existing outputs still recomputes, and a
byte-identical result arrives fresh through fetch's mtime copy.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncGenerator
from pathlib import Path

from snakemake_interface_executor_plugins.executors.base import SubmittedJobInfo
from snakemake_interface_executor_plugins.executors.remote import RemoteExecutor
from snakemake_interface_executor_plugins.jobs import JobExecutorInterface
from snakemake_interface_executor_plugins.settings import CommonSettings

from snakemake_executor_plugin_worktree import uv_envs

common_settings = CommonSettings(
    non_local_exec=True,
    # Same machine, same filesystem: the worktree shares the annex.
    implies_no_shared_fs=False,
    job_deploy_sources=False,
    pass_default_storage_provider_args=True,
    pass_default_resources_args=True,
    pass_envvar_declarations_to_cmd=True,
    auto_deploy_default_storage_provider=False,
    init_seconds_before_status_checks=0,
)


# A job's fresh worktree has no virtual environments, so a script run with
# `uv run --project` builds its own, from the job's commit's uv.lock. With
# uv's cache on another filesystem than the dataset, uv copies every package
# into it: measured 7 s for 400 MB and 36 s for a 4.2 GB suite2p environment,
# per job. Symlinks into the cache take 0.3 s. A symlinked environment breaks
# if the cache is cleaned meanwhile, which can't matter for one that lives as
# long as the job. So this overrides the user's UV_LINK_MODE: it is chosen for
# environments that last, often as `copy` just to silence uv's warning that
# hardlinking failed, which is this very case.
JOB_ENV = {"UV_LINK_MODE": "symlink"}


class Executor(RemoteExecutor):
    def __post_init__(self):
        # Relative, so the job reads the worktree's committed Snakefile, not
        # the main checkout's working copy, whose edits no run record holds.
        self.snakefile = os.path.relpath(
            self.workflow.main_snakefile,
            self.workflow.workdir_init,
        )
        # Local processes: no remote API to spare, so check every second.
        self.next_seconds_between_status_checks = 1
        self.envs_root: Path | None = None
        self.link_envs = ""
        self.failed_jobs = 0
        self._build_shared_envs(Path(self.workflow.workdir_init))

    def _build_shared_envs(self, workdir: Path):
        """Build each uv project's environment once; see uv_envs."""
        root = None
        try:
            projects = uv_envs.uv_projects(workdir)
            if not projects:
                return
            git_dir = subprocess.run(
                ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
                cwd=workdir,
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            root = Path(git_dir) / "worktree-exec" / "envs" / uuid.uuid4().hex[:8]
            start = time.monotonic()
            envs = uv_envs.build(workdir, root, projects)
        except subprocess.CalledProcessError as e:
            self.logger.warning(
                f"Not sharing uv environments between jobs; each job builds its "
                f"own. {e}\n{e.stderr or ''}".rstrip()
            )
            if root is not None:
                shutil.rmtree(root, ignore_errors=True)
            return
        self.envs_root = root
        self.link_envs = uv_envs.link_command(envs)
        self.logger.info(
            f"Built the uv environments for {', '.join(projects)} in "
            f"{time.monotonic() - start:.1f} s; jobs share them."
        )

    def shutdown(self):
        super().shutdown()
        if self.envs_root is not None:
            shutil.rmtree(self.envs_root, ignore_errors=True)
        self._delete_pool()

    def _delete_pool(self):
        """
        Delete the worktrees `worktree exec` pooled for this run's jobs, so
        none is left once the run ends. `delete --exec` would delete a failed
        job's worktree too, so after a failure the run keeps them all. It
        skips worktrees whose job still runs, another run's included.
        """
        if self.failed_jobs:
            self.logger.info(
                f"Kept the jobs' worktrees in .git/worktree-exec/, since "
                f"{self.failed_jobs} job(s) failed. Delete them with "
                f"`worktree delete --exec`."
            )
            return
        try:
            result = subprocess.run(
                [sys.executable, "-m", "datalad_worktree", "delete", "--exec"],
                cwd=self.workflow.workdir_init,
                capture_output=True,
                text=True,
                check=False,
            )
        except OSError as e:
            reason = str(e)
        else:
            if result.returncode == 0:
                return
            reason = (result.stderr or result.stdout).strip()
        self.logger.warning(f"Could not delete the jobs' worktrees: {reason}")

    def job_command(self, job: JobExecutorInterface) -> str:
        """
        The job's Snakemake command, coloured like the main run. Snakemake
        spawns every job with --nocolor, made for cluster jobs that log to
        files; these share the main run's terminal. Without the flag the job
        colours only a terminal, so a log redirected to a file stays plain.
        """
        command = self.format_job_exec(job)
        if getattr(self.workflow.output_settings, "nocolor", True):
            return command
        return re.sub(r"(?<!\S)--nocolor(?!\S)", "", command)

    def run_job(self, job: JobExecutorInterface):
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "datalad_worktree",
                "exec",
                "--",
                "sh",
                "-c",
                self.link_envs + self.job_command(job),
            ],
            cwd=self.workflow.workdir_init,
            env=os.environ | JOB_ENV,
            start_new_session=True,  # so cancel_jobs can stop the whole job
        )
        self.report_job_submission(
            SubmittedJobInfo(
                job,
                external_jobid=str(process.pid),
                aux={"process": process},
            )
        )

    async def check_active_jobs(
        self,
        active_jobs: list[SubmittedJobInfo],
    ) -> AsyncGenerator[SubmittedJobInfo, None]:
        for job_info in active_jobs:
            code = job_info.aux["process"].poll()
            if code is None:
                yield job_info
            elif code == 0:
                self.report_job_success(job_info)
            else:
                self.failed_jobs += 1
                self.report_job_error(job_info, msg=f"worktree exec exited {code}")

    def cancel_jobs(self, active_jobs: list[SubmittedJobInfo]):
        for job_info in active_jobs:
            try:
                os.killpg(job_info.aux["process"].pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
