"""DbtRunJobComponent.

Run a `dbt` command (run, build, test, snapshot) as a Dagster job — no asset modeling.

The op runs dbt through the inlined "shared dbt CLI" block, identical in
`resources/dbt_command_resource` and `assets/infrastructure/dbt_command_asset` (kept in step by
tests/test_dbt_cli_drift.py): output streams into the run log line by line, relative
project/profiles paths resolve against the working directory, `source` runs `dbt source freshness`,
and a non-zero exit fails the op with the exit code, command and stderr as metadata.
"""

from typing import Optional

import dagster as dg
from pydantic import Field



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


# BEGIN shared dbt CLI (inlined per component; keep copies identical — see tests/test_dbt_cli_drift.py)
# The one dbt CLI implementation, inlined into resources/dbt_command_resource,
# assets/infrastructure/dbt_command_asset and jobs/dbt_run_job so each component.py works on its own.
import json  # noqa: E402,F401,F811
import os  # noqa: E402,F401,F811
import subprocess  # noqa: E402,F401,F811
import sys  # noqa: E402,F401,F811
import threading  # noqa: E402,F401,F811
from typing import Any, Dict, List, Optional  # noqa: E402,F401,F811

import dagster as dg  # noqa: E402,F401,F811

_PROBLEM_STATUSES = ("error", "fail", "runtime error", "warn")


def summarise_dbt_artifact(path: str, min_mtime: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Summarise a run_results.json / sources.json file: node_count, status_counts,
    elapsed_seconds and `problems` (up to 50 nodes whose status is error/fail/runtime
    error/warn, with unique_id and a 500-character message). Returns None when the file is
    missing, unreadable, or older than `min_mtime` (1-second tolerance) -- never raises,
    since this is metadata enrichment, not a correctness requirement."""
    try:
        if min_mtime is not None and os.path.getmtime(path) < (min_mtime - 1.0):
            return None
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    results = data.get("results") or []
    counts: Dict[str, int] = {}
    problems: List[Dict[str, Any]] = []
    for node in results:
        status = str(node.get("status", "unknown"))
        counts[status] = counts.get(status, 0) + 1
        if status in _PROBLEM_STATUSES:
            problems.append({
                "unique_id": node.get("unique_id"),
                "status": status,
                "message": (str(node.get("message") or node.get("error") or ""))[:500],
            })
    elapsed = data.get("elapsed_time")
    return {
        "node_count": len(results),
        "status_counts": counts,
        "elapsed_seconds": float(elapsed) if elapsed is not None else None,
        "problems": problems[:50],
    }


def build_dbt_args(
    command_parts: List[str],
    project_dir: str,
    *,
    macro: Optional[str] = None,
    profiles_dir: Optional[str] = None,
    profile: Optional[str] = None,
    target: Optional[str] = None,
    select: Optional[List[str]] = None,
    exclude: Optional[List[str]] = None,
    selector: Optional[str] = None,
    vars_json: Optional[str] = None,
    macro_args_json: Optional[str] = None,
    full_refresh: bool = False,
    fail_fast: bool = False,
    threads: Optional[int] = None,
    target_path: Optional[str] = None,
    extra_args: Optional[List[str]] = None,
) -> List[str]:
    """The dbt argument list after the executable (also what dbtRunner.invoke takes).
    Every flag lands AFTER the full subcommand path (`docs generate --project-dir P`, never
    `docs --project-dir P generate`, which dbt rejects). `select`/`exclude` are lists of
    tokens (`--select a b`); `vars_json`/`macro_args_json` are already-serialised JSON."""
    args: List[str] = list(command_parts)
    if macro:
        args.append(macro)
    args += ["--project-dir", project_dir]
    if profiles_dir:
        args += ["--profiles-dir", profiles_dir]
    if profile:
        args += ["--profile", profile]
    if target:
        args += ["--target", target]
    if select:
        args += ["--select", *select]
    if exclude:
        args += ["--exclude", *exclude]
    if selector:
        args += ["--selector", selector]
    if vars_json:
        args += ["--vars", vars_json]
    if macro_args_json:
        args += ["--args", macro_args_json]
    if full_refresh:
        args.append("--full-refresh")
    if fail_fast:
        args.append("--fail-fast")
    if threads is not None:
        args += ["--threads", str(threads)]
    if target_path:
        args += ["--target-path", target_path]
    args += [str(a) for a in (extra_args or [])]
    return args


def run_dbt_process(
    cmd: List[str],
    *,
    cwd: str,
    env: Dict[str, str],
    timeout_seconds: Optional[float] = None,
    log: Any = None,
    merge_stderr: bool = False,
) -> Dict[str, Any]:
    """Run a dbt command line, streaming each output line LIVE to `log.info` (or to
    sys.stdout/sys.stderr when no log is given). Kills the process after `timeout_seconds`.
    Returns {exit_code, stdout (raw text), lines (stripped output lines), stderr,
    timed_out}. `merge_stderr=True` folds stderr into the same stream (and `lines`);
    otherwise stderr is read once stdout drains (dbt writes almost everything to stdout)."""

    def _emit(line: str, is_err: bool) -> None:
        if log is not None:
            log.info(line)
        elif is_err:
            sys.stderr.write(line + "\n")
            sys.stderr.flush()
        else:
            sys.stdout.write(line + "\n")
            sys.stdout.flush()

    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT if merge_stderr else subprocess.PIPE,
        text=True, bufsize=1, encoding="utf-8", errors="replace",
    )
    timed_out = {"flag": False}
    timer: Optional[threading.Timer] = None
    if timeout_seconds:
        def _kill():
            timed_out["flag"] = True
            proc.kill()
        timer = threading.Timer(timeout_seconds, _kill)
        timer.start()

    raw_lines: List[str] = []
    lines: List[str] = []
    stderr_text = ""
    try:
        for raw_line in proc.stdout or []:
            stripped = raw_line.rstrip("\n")
            raw_lines.append(raw_line)
            lines.append(stripped)
            _emit(stripped, is_err=False)
        if not merge_stderr:
            stderr_text = (proc.stderr.read() if proc.stderr else "") or ""
            if stderr_text:
                _emit(stderr_text.rstrip("\n"), is_err=True)
        proc.wait()
    finally:
        if timer:
            timer.cancel()
    return {
        "exit_code": proc.returncode,
        "stdout": "".join(raw_lines),
        "lines": lines,
        "stderr": stderr_text,
        "timed_out": timed_out["flag"],
    }


def run_dbt_in_process(args: List[str], env_overrides: Optional[Dict[str, str]] = None, log: Any = None) -> Dict[str, Any]:
    """Run dbt in-process through dbt-core's programmatic `dbtRunner` (dbt-core >= 1.5).
    `env_overrides` is applied to os.environ for the call only. Returns the same shape as
    `run_dbt_process` (exit_code 0 on success, else 1; timed_out is always False)."""
    try:
        from dbt.cli.main import dbtRunner
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise dg.Failure(description=f"use_dbt_runner: true needs dbt-core installed ({exc}).") from exc
    env_overrides = env_overrides or {}
    saved = {k: os.environ.get(k) for k in env_overrides}
    os.environ.update(env_overrides)
    try:
        res = dbtRunner().invoke(args)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    if res.exception is not None and log is not None:
        log.error(f"dbt raised: {res.exception}")
    lines = [str(res.exception)] if res.exception else []
    return {
        "exit_code": 0 if res.success else 1,
        "stdout": "\n".join(lines),
        "lines": lines,
        "stderr": "",
        "timed_out": False,
    }
# END shared dbt CLI


class DbtRunJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a `dbt` command (run, build, test, snapshot) as a Dagster job — no asset modeling."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    project_dir: str = Field(description="Path to dbt project root (where dbt_project.yml lives)")
    profiles_dir: Optional[str] = Field(default=None, description="Path to profiles.yml (default: ~/.dbt)")
    target: Optional[str] = Field(default=None, description="dbt target name (overrides default)")
    command: str = Field(default="run", description="dbt subcommand: run | build | test | snapshot | seed | source")
    select: Optional[str] = Field(default=None, description="--select expression")
    exclude: Optional[str] = Field(default=None, description="--exclude expression")
    full_refresh: bool = Field(default=False)
    vars: Optional[dict] = Field(default=None, description="--vars passed as JSON")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dbt Run Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            project_dir = os.path.abspath(self.project_dir)
            profiles_dir = os.path.abspath(self.profiles_dir) if self.profiles_dir else None
            command_parts = ["source", "freshness"] if self.command == "source" else self.command.split()
            cmd = ["dbt", *build_dbt_args(
                command_parts, project_dir,
                profiles_dir=profiles_dir, target=self.target,
                select=[self.select] if self.select else None,
                exclude=[self.exclude] if self.exclude else None,
                vars_json=json.dumps(self.vars) if self.vars else None,
                full_refresh=self.full_refresh,
            )]
            context.log.info(" ".join(cmd))
            outcome = run_dbt_process(cmd, cwd=project_dir, env=dict(os.environ), log=context.log)
            if outcome["timed_out"] or outcome["exit_code"] != 0:
                raise dg.Failure(
                    description=f"dbt {self.command} failed, exit={outcome['exit_code']}",
                    metadata={
                        "exit_code": dg.MetadataValue.int(int(outcome["exit_code"] if outcome["exit_code"] is not None else -1)),
                        "command": dg.MetadataValue.text(" ".join(cmd)),
                        "stderr": dg.MetadataValue.text(outcome["stderr"][:2000]),
                    },
                )
            context.log.info(f"dbt {self.command} finished: exit=0")

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)
