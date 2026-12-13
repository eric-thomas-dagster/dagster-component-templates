"""DbtCommandAssetComponent.

Run ONE `dbt <command>` as ONE Dagster asset -- the Airflow `BashOperator(bash_command="dbt run --select ...")`
pattern. The whole invocation is a single node in the asset graph: this is not the dagster-dbt per-model asset
graph (`enriched_dbt_project` does that), and not dbt Cloud (`dbt_cloud_trigger_job`).

Builds `dbt <command> --project-dir <dir> [--profiles-dir ...] [--target ...] [--select ...] [--exclude ...]
[--selector ...] [--vars '<json>'] [--full-refresh] [--threads N] [--args '<json>'] <extra_args>` and runs it with
the dbt CLI (subprocess, output streamed into the Dagster log) or, with `use_dbt_runner: true`, in-process through
dbt's programmatic `dbtRunner` (lazy import of dbt-core). A non-zero exit fails the asset. After `run`, `build`,
`test`, `seed` and `snapshot` the fresh `target/run_results.json` is summarised into metadata (node count, status
counts, elapsed seconds, failing nodes); after `source freshness`, `target/sources.json` is summarised the same way.
"""
import json
import os
import shlex
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, field_validator, model_validator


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


# Commands whose run_results.json reflects real per-node execution (compile/docs/run-operation also write it, but
# with "success" for nodes that merely compiled; deps/ls/parse never write it).
_RUN_RESULTS_COMMANDS = frozenset({"run", "build", "test", "seed", "snapshot"})


def _tokens(value: Union[None, str, List[str]]) -> List[str]:
    """A select/exclude value as CLI tokens: 'a b' or ['a', 'b'] -> ['a', 'b'] (dbt takes them space-separated)."""
    if value is None:
        return []
    if isinstance(value, str):
        return shlex.split(value)
    out: List[str] = []
    for v in value:
        out.extend(shlex.split(str(v)))
    return out


def _build_dbt_args(component) -> List[str]:
    """The dbt argument list after the executable (also what dbtRunner.invoke takes)."""
    args: List[str] = shlex.split(component.command)
    if component.macro:
        args.append(component.macro)
    args += ["--project-dir", component.project_dir]
    if component.profiles_dir:
        args += ["--profiles-dir", component.profiles_dir]
    if component.target:
        args += ["--target", component.target]
    select = _tokens(component.select)
    if select:
        args += ["--select", *select]
    exclude = _tokens(component.exclude)
    if exclude:
        args += ["--exclude", *exclude]
    if component.selector:
        args += ["--selector", component.selector]
    if component.vars:
        args += ["--vars", json.dumps(component.vars, sort_keys=True)]
    if component.macro_args:
        args += ["--args", json.dumps(component.macro_args, sort_keys=True)]
    if component.full_refresh:
        args.append("--full-refresh")
    if component.fail_fast:
        args.append("--fail-fast")
    if component.threads is not None:
        args += ["--threads", str(component.threads)]
    if component.target_path:
        args += ["--target-path", component.target_path]
    args += list(component.extra_args or [])
    return args


def _target_dir(component) -> str:
    target_path = component.target_path or "target"
    if os.path.isabs(target_path):
        return target_path
    return os.path.join(component.project_dir, target_path)


def _summarise_artifact(path: str, min_mtime: float) -> Optional[Dict[str, Any]]:
    """Status counts from run_results.json / sources.json written by THIS invocation; None if absent, stale or
    unreadable (metadata enrichment never fails the asset)."""
    try:
        if os.path.getmtime(path) < min_mtime - 1.0:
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
        if status in ("error", "fail", "runtime error", "warn"):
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


def _run_subprocess(cmd: List[str], cwd: str, env: Dict[str, str], timeout_seconds: Optional[float], log) -> Dict[str, Any]:
    """Run cmd, streaming each output line into the Dagster log; kill it after timeout_seconds."""
    import subprocess
    import threading

    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
    )
    timed_out = {"flag": False}
    timer = None
    if timeout_seconds:
        def _kill():
            timed_out["flag"] = True
            proc.kill()
        timer = threading.Timer(timeout_seconds, _kill)
        timer.start()
    lines: List[str] = []
    try:
        for line in proc.stdout or []:
            line = line.rstrip("\n")
            lines.append(line)
            log.info(line)
        proc.wait()
    finally:
        if timer:
            timer.cancel()
    return {"exit_code": proc.returncode, "lines": lines, "timed_out": timed_out["flag"]}


def _run_dbt_runner(args: List[str], env_overrides: Dict[str, str], log) -> Dict[str, Any]:
    """Run dbt in-process via dbtRunner (dbt-core >= 1.5). env is applied to os.environ for the call only."""
    try:
        from dbt.cli.main import dbtRunner
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise dg.Failure(description=f"use_dbt_runner: true needs dbt-core installed ({exc}).") from exc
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
    if res.exception is not None:
        log.error(f"dbt raised: {res.exception}")
    return {"exit_code": 0 if res.success else 1, "lines": [str(res.exception)] if res.exception else [], "timed_out": False}


class DbtCommandAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a single `dbt <command>` (build, run, test, seed, snapshot, run-operation, source freshness, ...) as one
    Dagster asset.

    ```yaml
    type: dagster_community_components.DbtCommandAssetComponent
    attributes:
      asset_name: dbt_daily_marts
      command: build
      project_dir: /opt/dbt/analytics
      profiles_dir: /opt/dbt/profiles
      target: prod
      select: "tag:daily"
      exclude: "tag:slow"
      vars:
        run_date: "2026-12-12"
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the dbt invocation.")
    command: str = Field(
        default="build",
        description=(
            "dbt subcommand: build, run, test, seed, snapshot, run-operation, 'source freshness', compile, "
            "'docs generate', deps, ... Multi-word subcommands are written with a space."
        ),
    )
    project_dir: str = Field(description="Path to the dbt project (the folder with dbt_project.yml). Also the working directory.")
    profiles_dir: Optional[str] = Field(default=None, description="Folder holding profiles.yml (dbt's default: the project folder, then ~/.dbt).")
    target: Optional[str] = Field(default=None, description="dbt target (profiles.yml output) to use, e.g. 'prod'.")
    select: Optional[Union[str, List[str]]] = Field(default=None, description="--select: a node selection, e.g. 'tag:daily +orders' or a list of selectors.")
    exclude: Optional[Union[str, List[str]]] = Field(default=None, description="--exclude: nodes to leave out, e.g. 'tag:slow' or a list.")
    selector: Optional[str] = Field(default=None, description="--selector: a named selector from selectors.yml.")
    vars: Optional[Dict[str, Any]] = Field(default=None, description="--vars: project variables as a mapping, passed as JSON.")
    macro: Optional[str] = Field(default=None, description="For command 'run-operation': the macro name.")
    macro_args: Optional[Dict[str, Any]] = Field(default=None, description="For command 'run-operation': the macro's --args as a mapping, passed as JSON.")
    full_refresh: bool = Field(default=False, description="Add --full-refresh (rebuild incremental models and seeds from scratch).")
    fail_fast: bool = Field(default=False, description="Add --fail-fast (stop at the first failure).")
    threads: Optional[int] = Field(default=None, description="--threads: number of concurrent dbt threads (default: the profile's).")
    target_path: Optional[str] = Field(default=None, description="--target-path: where dbt writes artifacts (default 'target' inside project_dir). run_results.json is read from here.")
    extra_args: Optional[List[str]] = Field(default=None, description="Extra CLI arguments appended as-is, e.g. ['--warn-error', '--no-partial-parse'].")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra environment variables for dbt (e.g. DBT_ENV_SECRET_* names that profiles.yml reads with env_var()). Use Dagster env templating for secret values.")
    dbt_executable: str = Field(default="dbt", description="dbt executable (name on PATH or full path) for subprocess mode.")
    use_dbt_runner: bool = Field(default=False, description="Run dbt in-process through dbt-core's dbtRunner instead of a subprocess (needs dbt-core and the adapter installed in the code location).")
    parse_run_results: bool = Field(default=True, description="Summarise target/run_results.json (or sources.json for 'source freshness') into metadata.")
    log_tail_lines: int = Field(default=200, description="How many trailing output lines to keep in the dbt_log_tail metadata (and in the failure message).")
    dry_run: bool = Field(default=False, description="Log and record the dbt command without running it.")

    group_name: str = Field(default="dbt", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this dbt run waits for (e.g. the load that fills its sources).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['dbt']).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Kill the dbt process and fail the asset after this many seconds (subprocess mode).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",), strs=("env",))
        if isinstance(data, dict) and isinstance(data.get("extra_args"), (list, tuple)):  # YAML numbers -> strings
            data["extra_args"] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data["extra_args"]]
        return data

    @field_validator("command")
    @classmethod
    def _command_not_empty(cls, v):
        if not str(v).strip():
            raise ValueError("DbtCommandAssetComponent: command must not be empty.")
        parts = shlex.split(v)
        if parts and parts[0] == "dbt":
            parts = parts[1:]
        return " ".join(parts)

    @model_validator(mode="after")
    def _validate(self):
        first = self.command.split()[0]
        if self.macro and first != "run-operation":
            raise ValueError("DbtCommandAssetComponent: macro is only used with command 'run-operation'.")
        if first == "run-operation" and not self.macro and len(self.command.split()) == 1:
            raise ValueError("DbtCommandAssetComponent: command 'run-operation' needs macro (or command 'run-operation <macro>').")
        if self.log_tail_lines < 0:
            raise ValueError("DbtCommandAssetComponent: log_tail_lines must be >= 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="dbt Command", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"dbt {component.command} in {component.project_dir}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"dbt"},
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _dbt_command(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            args = _build_dbt_args(component)
            command_line = " ".join(shlex.quote(a) for a in [component.dbt_executable, *args])
            metadata: Dict[str, Any] = {
                "dbt_command": dg.MetadataValue.text(command_line),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if component.dry_run:
                context.log.info(f"[dry_run] would run: {command_line}")
                return dg.MaterializeResult(metadata=metadata)

            context.log.info(f"$ {command_line}")
            started = time.time()
            env_overrides = {k: str(v) for k, v in (component.env or {}).items()}
            if component.use_dbt_runner:
                outcome = _run_dbt_runner(args, env_overrides, context.log)
            else:
                outcome = _run_subprocess(
                    [component.dbt_executable, *args], component.project_dir,
                    {**os.environ, **env_overrides}, component.timeout_seconds, context.log,
                )

            summary = None
            first = component.command.split()[0]
            if component.parse_run_results:
                if first in _RUN_RESULTS_COMMANDS:
                    summary = _summarise_artifact(os.path.join(_target_dir(component), "run_results.json"), started)
                elif component.command.startswith("source freshness"):
                    summary = _summarise_artifact(os.path.join(_target_dir(component), "sources.json"), started)

            tail = "\n".join(outcome["lines"][-component.log_tail_lines:]) if component.log_tail_lines else ""
            metadata["exit_code"] = dg.MetadataValue.int(int(outcome["exit_code"] if outcome["exit_code"] is not None else -1))
            metadata["duration_seconds"] = dg.MetadataValue.float(round(time.time() - started, 3))
            if tail:
                metadata["dbt_log_tail"] = dg.MetadataValue.text(tail)
            if summary is not None:
                metadata["dbt_node_count"] = dg.MetadataValue.int(summary["node_count"])
                metadata["dbt_status_counts"] = dg.MetadataValue.json(summary["status_counts"])
                if summary["elapsed_seconds"] is not None:
                    metadata["dbt_elapsed_seconds"] = dg.MetadataValue.float(summary["elapsed_seconds"])
                if summary["problems"]:
                    metadata["dbt_problems"] = dg.MetadataValue.json(summary["problems"])

            if outcome["timed_out"]:
                raise dg.Failure(description=f"dbt {component.command} timed out after {component.timeout_seconds}s and was killed.", metadata=metadata)
            if outcome["exit_code"] != 0:
                failed = ""
                if summary and summary["problems"]:
                    failed = " Failing nodes: " + ", ".join(str(p["unique_id"]) for p in summary["problems"][:10]) + "."
                raise dg.Failure(
                    description=f"dbt {component.command} exited with code {outcome['exit_code']}.{failed}",
                    metadata=metadata,
                )
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_dbt_command])
