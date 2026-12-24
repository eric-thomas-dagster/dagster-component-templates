"""DbtCommandResource component.

Reusable `dbt` CLI execution as a Dagster `ConfigurableResource`. Call `.run(...)`
from your own `@dg.asset`/`@dg.op` body when you want this wired into your
pipeline (with your own partitioning, retries, freshness policy, pool,
schedule); this component only registers the resource, it does not
materialize anything on its own. See `resources/http_resource` for the same
pattern.

This module is also the ONE dbt CLI implementation in the library: the module-level
`build_dbt_args`, `run_dbt_process`, `run_dbt_in_process` and `summarise_dbt_artifact`
functions (the "shared dbt CLI" block) are inlined byte-for-byte into
`assets/infrastructure/dbt_command_asset` and `jobs/dbt_run_job` (kept identical by
tests/test_dbt_cli_drift.py), so argument building, output streaming, timeouts and
run_results.json parsing behave the same in all three while each component.py stays standalone.

Runs `dbt <command> --project-dir <dir> [--profiles-dir ...] [--target ...]
[--select ...] [--exclude ...] [--full-refresh] [--vars ...]` via
`subprocess.Popen` (output streams live). `<command>` can be a single word
(`run`, `build`, `deps`, `compile`, `ls`, `parse`, `run-operation`) or a
multi-word dbt subcommand path (`docs generate`) -- `--project-dir` etc.
always land AFTER the full subcommand path, never between a command GROUP
and its leaf subcommand (confirmed live: `dbt docs --project-dir P generate`
fails, `dbt docs generate --project-dir P` works). `project_dir`/
`profiles_dir` passed to `.run(...)` override the resource's own config for
just that call, so one resource instance can serve several dbt projects.
Exit code -> raises `dagster.Failure` on non-zero. Best-effort: if the
command produced a `target/run_results.json` (every
`dbt run|build|test|snapshot|seed` invocation does -- always read from the
PROJECT directory, never an arbitrary subprocess cwd), its per-node `status`
counts are returned -- `pass`/`error`/`skip`/`warn` node counts and total
elapsed seconds -- without requiring a full manifest-based asset graph.
"""
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field


# --------------------------------------------------------------------------
# profile_mapping_for_connection -- Cosmos-style connection-to-dbt-profile
# mapping. Field names confirmed against dbt's own adapter setup docs
# (docs.getdbt.com/reference/warehouse-setups/<adapter>-setup), not guessed:
#   - Snowflake: account/user/password/role/database/warehouse/schema
#   - BigQuery: dbt's own profile field for "GCP project" is literally
#     `database` (not `project`), and for "dataset" is literally `schema`
#     (not `dataset`) -- confirmed from the setup page's own example YAML.
#     This function's ENV VAR names use PROJECT/DATASET for readability at
#     the call site, then map them onto dbt's actual field names.
#   - Postgres: host/user/password/port/dbname/schema (dbt's setup page's
#     own full field template -- the most complete of the four).
#   - Databricks: host/http_path/token/schema, and (same naming quirk as
#     BigQuery) dbt's field for what Databricks' own UI calls "Catalog" is
#     also literally `database` -- the setup page's examples never use a
#     `catalog` key, and the page explicitly does not confirm one as valid.
# Redshift, Spark, Trino, and every other dbt adapter are NOT covered -- an
# honest gap (ValueError naming exactly what's covered), not a silent wrong
# mapping for an adapter this function was never checked against.
# --------------------------------------------------------------------------

_SUPPORTED_PROFILE_CONNECTION_TYPES = ("snowflake", "bigquery", "postgres", "databricks")


def _env(prefix: str, suffix: str) -> Optional[str]:
    return os.environ.get(f"{prefix}_{suffix}")


def _require_env(prefix: str, suffix: str, conn_type: str) -> str:
    val = _env(prefix, suffix)
    if not val:
        raise ValueError(
            f"profile_mapping_for_connection({conn_type!r}, {prefix!r}): "
            f"required environment variable {prefix}_{suffix} is unset/empty."
        )
    return val


def profile_mapping_for_connection(conn_type: str, env_prefix: str) -> Dict[str, Any]:
    """Cosmos-style profile_mapping: given a connection TYPE and an env-var prefix, read the
    matching env vars and return a ready-to-use dbt `profiles.yml` target dict for that
    connection's adapter -- "take a connection, produce the right profile fields for its
    database type." There is no connection object here: env vars ARE the connection, the same
    convention every other resource in this library already uses.

    Supported `conn_type` values: 'snowflake', 'bigquery', 'postgres', 'databricks'. Any other
    value raises `ValueError` naming exactly what's supported -- never a silently-wrong mapping
    for an adapter this function hasn't been checked against.

    Env vars read (prefix is `env_prefix`, e.g. `env_prefix='SNOWFLAKE'` reads
    `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, etc.) -- required ones raise a clear `ValueError`
    naming exactly which one is missing; optional ones are simply omitted from the result dict
    when unset, same as leaving them out of a hand-written `profiles.yml` target:
      - snowflake:  ACCOUNT*, USER*, DATABASE*, WAREHOUSE*, SCHEMA* (required); PASSWORD, ROLE
        (optional -- omit PASSWORD if using a non-password authenticator)
      - bigquery:   PROJECT*, DATASET* (required -- mapped onto dbt's own `database`/`schema`
        fields); METHOD (default 'service-account' if KEYFILE is set, else 'oauth'), KEYFILE,
        LOCATION (optional)
      - postgres:   HOST*, USER*, DBNAME*, SCHEMA* (required); PASSWORD, PORT (optional)
      - databricks: HOST*, HTTP_PATH*, SCHEMA* (required); TOKEN, CATALOG (mapped onto dbt's own
        `database` field), AUTH_TYPE (optional -- TOKEN isn't required when AUTH_TYPE is an
        OAuth/OIDC mode instead of a personal access token)

    ```python
    from dagster_community_components import profile_mapping_for_connection

    target = profile_mapping_for_connection("snowflake", "MY_SNOWFLAKE_CONN")
    # -> {"type": "snowflake", "account": ..., "user": ..., "password": ...,
    #     "database": ..., "warehouse": ..., "schema": ...}
    ```
    """
    if conn_type not in _SUPPORTED_PROFILE_CONNECTION_TYPES:
        raise ValueError(
            f"profile_mapping_for_connection: conn_type must be one of "
            f"{_SUPPORTED_PROFILE_CONNECTION_TYPES}; got {conn_type!r}."
        )
    p = env_prefix

    if conn_type == "snowflake":
        target: Dict[str, Any] = {
            "type": "snowflake",
            "account": _require_env(p, "ACCOUNT", conn_type),
            "user": _require_env(p, "USER", conn_type),
            "database": _require_env(p, "DATABASE", conn_type),
            "warehouse": _require_env(p, "WAREHOUSE", conn_type),
            "schema": _require_env(p, "SCHEMA", conn_type),
        }
        if _env(p, "PASSWORD"):
            target["password"] = _env(p, "PASSWORD")
        if _env(p, "ROLE"):
            target["role"] = _env(p, "ROLE")
        return target

    if conn_type == "bigquery":
        keyfile = _env(p, "KEYFILE")
        target = {
            "type": "bigquery",
            "method": _env(p, "METHOD") or ("service-account" if keyfile else "oauth"),
            # dbt's own profile field names for "GCP project"/"dataset" are literally
            # `database`/`schema` -- NOT `project`/`dataset` -- confirmed against
            # docs.getdbt.com/reference/warehouse-setups/bigquery-setup's own example YAML.
            "database": _require_env(p, "PROJECT", conn_type),
            "schema": _require_env(p, "DATASET", conn_type),
        }
        if keyfile:
            target["keyfile"] = keyfile
        if _env(p, "LOCATION"):
            target["location"] = _env(p, "LOCATION")
        return target

    if conn_type == "postgres":
        target = {
            "type": "postgres",
            "host": _require_env(p, "HOST", conn_type),
            "user": _require_env(p, "USER", conn_type),
            "dbname": _require_env(p, "DBNAME", conn_type),
            "schema": _require_env(p, "SCHEMA", conn_type),
        }
        if _env(p, "PASSWORD"):
            target["password"] = _env(p, "PASSWORD")
        if _env(p, "PORT"):
            target["port"] = int(_env(p, "PORT"))
        return target

    # databricks
    target = {
        "type": "databricks",
        "host": _require_env(p, "HOST", conn_type),
        "http_path": _require_env(p, "HTTP_PATH", conn_type),
        "schema": _require_env(p, "SCHEMA", conn_type),
    }
    if _env(p, "TOKEN"):
        target["token"] = _env(p, "TOKEN")
    if _env(p, "CATALOG"):
        # dbt's own profile field for what Databricks' UI calls "Catalog" is literally
        # `database` -- confirmed against docs.getdbt.com/reference/warehouse-setups/
        # databricks-setup's own example YAML, which never uses a `catalog` key.
        target["database"] = _env(p, "CATALOG")
    if _env(p, "AUTH_TYPE"):
        target["auth_type"] = _env(p, "AUTH_TYPE")
    return target


# Commands whose `target/run_results.json` reflects REAL per-node execution status (an actual
# pass/fail/skip/error outcome of materializing or testing a node), confirmed live against a
# real dbt-core 1.12.5 + dbt-duckdb 1.11.0 install, not assumed:
#   - run/build/test/seed/snapshot: each writes run_results.json with `args.which` equal to the
#     command itself, and per-node `status` genuinely reflects whether that node's execution
#     passed/failed this invocation.
# Commands confirmed to NEVER make run_results.json worth reporting as node-execution metadata:
#   - deps/ls/parse: confirmed live they never touch target/run_results.json at all (a fresh
#     project that never ran `run`/`build`/etc has no such file after any of these).
#   - source freshness ('source' shorthand): confirmed live it writes a SEPARATE artifact,
#     target/sources.json -- it never creates or touches run_results.json, even when sources
#     are actually configured and checked (not just a "nothing to do" no-op).
#   - compile/docs generate/run-operation: confirmed live these DO write/overwrite
#     run_results.json (so an mtime-staleness check alone would wrongly call it "fresh"), but
#     with MISLEADING semantics -- `compile` and `docs generate` both record `status: "success"`
#     for every node that merely PARSED/COMPILED, including one (`failing_model` in this
#     component's own test fixture) that fails at actual execution time; `run-operation`'s
#     "node" is the macro itself, not a dbt model/test. Reporting any of these as
#     dbt_node_count/dbt_status_counts would misrepresent compile-success as execution-success.
_RUN_RESULTS_PRODUCING_COMMANDS = frozenset({"run", "build", "test", "snapshot", "seed"})


def _parse_run_results(
    project_dir: str, target_path: Optional[str], min_mtime: Optional[float] = None
) -> Optional[Dict[str, Any]]:
    """Best-effort parse of dbt's own `target/run_results.json` artifact. Returns a summary dict
    of per-status node counts + total elapsed seconds, or None if the file doesn't exist, isn't
    parseable, or (when `min_mtime` is given) is STALE -- never raises, since this is metadata
    enrichment, not a correctness requirement.

    `min_mtime`, when given, is a timestamp captured right before the subprocess that's supposed
    to produce a fresh run_results.json was launched. If the file's own mtime is older than that
    (with a 1-second tolerance for coarse filesystem clock resolution), it's treated as stale --
    e.g. the command crashed before dbt got around to writing a new run_results.json at all,
    leaving an older file from a prior, unrelated invocation sitting in target/. This is a
    secondary safety net; the primary guard against reporting misleading metadata is the caller
    only calling this at all for commands in `_RUN_RESULTS_PRODUCING_COMMANDS`."""
    candidate = os.path.join(project_dir, target_path or "target", "run_results.json")
    summary = summarise_dbt_artifact(candidate, min_mtime)
    if summary is None:
        return None
    return {k: summary[k] for k in ("node_count", "status_counts", "elapsed_seconds")}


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


class DbtCommandResource(dg.ConfigurableResource):
    """Run an arbitrary `dbt` CLI command. Raises `dagster.Failure` on a non-zero exit code."""

    project_dir: str = Field(description="Path to the dbt project root (where dbt_project.yml lives).")
    profiles_dir: Optional[str] = Field(default=None, description="Path to profiles.yml (default: ~/.dbt).")

    def run(
        self,
        command: Literal[
            "run", "build", "test", "snapshot", "seed", "source",
            "deps", "compile", "ls", "parse", "run-operation", "docs generate",
        ] = "run",
        select: Optional[str] = None,
        exclude: Optional[str] = None,
        full_refresh: bool = False,
        target: Optional[str] = None,
        vars: Optional[dict] = None,
        extra_args: Optional[List[str]] = None,
        cwd: Optional[str] = None,
        env_vars: Optional[Dict[str, str]] = None,
        timeout_seconds: Optional[int] = None,
        dry_run: bool = False,
        parse_run_results: bool = True,
        target_path: Optional[str] = None,
        project_dir: Optional[str] = None,
        profiles_dir: Optional[str] = None,
        log: Any = None,
        profile: Optional[str] = None,
        selector: Optional[str] = None,
        macro: Optional[str] = None,
        macro_args: Optional[dict] = None,
        fail_fast: bool = False,
        threads: Optional[int] = None,
        dbt_executable: str = "dbt",
        use_dbt_runner: bool = False,
    ) -> Dict[str, Any]:
        """Run `dbt <command>`. 'source' runs `dbt source freshness`. `command` may be a
        multi-word dbt subcommand path (e.g. 'docs generate') -- confirmed live against a
        real dbt-core 1.12.5 + dbt-duckdb install that `--project-dir`/`--profiles-dir`/etc.
        must come AFTER the full subcommand path, never between a command GROUP ('docs',
        'source') and its leaf subcommand ('generate', 'freshness): `dbt docs --project-dir P
        generate` fails with "No such option '--project-dir'" (click resolves --project-dir
        against the 'docs' GROUP's own options, which doesn't have one -- only 'docs generate'
        the leaf does), while `dbt docs generate --project-dir P` works. `run-operation` (a
        macro name + `--args` belong in `extra_args`) already worked before this fix since
        it's a single-word subcommand; it's now just a documented value instead of an
        undocumented one. Returns {exit_code, dry_run, command, stdout, stderr}, plus
        dbt_node_count/dbt_status_counts/dbt_elapsed_seconds -- but ONLY for `command` in
        {'run', 'build', 'test', 'snapshot', 'seed'}, the commands confirmed live to write a
        `run_results.json` whose per-node status reflects a real execution outcome. For
        'deps'/'ls'/'parse' (confirmed live: never touch run_results.json) and 'source'
        (confirmed live: writes a separate sources.json, never run_results.json), those three
        keys are omitted entirely. For 'compile'/'docs generate'/'run-operation' (confirmed
        live: these DO write/overwrite run_results.json, so a naive "does the file exist"
        or mtime-freshness check would wrongly call it usable) those three keys are also
        omitted, because that file's `status: "success"` there means "parsed/compiled", not
        "executed successfully" -- reporting it as dbt_status_counts would misrepresent a
        model that will actually fail at runtime as a passing one. Raises `dagster.Failure` on a
        non-zero exit code or timeout (never on dry_run, which skips the subprocess).

        `project_dir`/`profiles_dir` passed here override the resource's own config for just
        this call -- lets one resource instance serve several dbt projects, or the same
        project with and without a `--profiles-dir`, instead of needing one resource key per
        (project_dir, profiles_dir) pair. Both (whether set via the resource's own config or
        as a per-call override here) are resolved to absolute paths against this process's own
        cwd before the dbt CLI ever sees them -- confirmed live that dbt's own `--profiles-dir`
        has no special case for "relative to --project-dir": a relative value is a plain click
        Path option resolved against whatever OS cwd the dbt subprocess actually has, which
        defaults to `effective_project_dir`, not to this component's caller's cwd. Left
        unresolved, a relative `profiles_dir` would silently be reinterpreted as "inside the
        project directory" instead of the caller's intended location (the same class of bug
        `project_dir` itself had before its own fix).

        dbt's own output streams LIVE as it runs (subprocess.Popen, read line-by-line),
        not only after the whole command finishes -- matches dagster-dbt's native
        integration and `shell_command_asset`'s own streaming precedent, instead of
        `subprocess.run(capture_output=True)`'s batch-at-the-end behavior. Pass
        `log=context.log` (from your calling asset/op) to route each line through
        Dagster's structured logging; omitted, lines go to sys.stdout/sys.stderr
        directly (still captured by Dagster's own compute-log manager during a run).
        The full text is still captured and returned in `stdout`/`stderr` exactly as
        before -- streaming is additive, not a change to the return shape.

        Optional extras (all off by default): `profile` (--profile), `selector`
        (--selector), `macro` + `macro_args` (for 'run-operation': the macro name and its
        --args mapping, sent as JSON), `fail_fast` (--fail-fast), `threads` (--threads),
        `dbt_executable` (the dbt binary to run, default 'dbt') and `use_dbt_runner` (run
        in-process through dbt-core's dbtRunner instead of a subprocess; `timeout_seconds`
        and `cwd` then do not apply). When run_results.json is summarised, failing or
        warning nodes are also returned as `dbt_problems` (unique_id, status, message)."""
        # A relative project_dir combined with cwd defaulting to project_dir makes dbt look
        # for the relative path INSIDE ITSELF (confirmed live: cwd="dbt_shell_proj" +
        # --project-dir dbt_shell_proj -> "Path 'dbt_shell_proj' does not exist") -- resolve
        # to an absolute path against the process's own cwd before building anything.
        effective_project_dir = os.path.abspath(project_dir or self.project_dir)
        # Same bug, same fix, for profiles_dir: dbt's own `--profiles-dir` is a plain click
        # Path option with no special-case for "relative to --project-dir" -- a relative value
        # resolves against whatever OS cwd the dbt CLI process actually has at invocation time
        # (confirmed live: `dbt ... --profiles-dir profiles` from cwd X only resolves when
        # "profiles" exists under X, never under --project-dir unless X happens to equal it).
        # Since resolved_cwd (the subprocess's cwd, below) defaults to effective_project_dir --
        # not to this component's own caller's cwd -- a relative profiles_dir left unresolved
        # would be silently reinterpreted against the wrong directory. Resolving it to absolute
        # here, against this process's own cwd (the same base project_dir's fix above already
        # uses), sidesteps that entirely: by the time dbt sees it, it's already absolute, so
        # whatever resolved_cwd turns out to be no longer matters.
        _profiles_dir_in = profiles_dir or self.profiles_dir
        effective_profiles_dir = os.path.abspath(_profiles_dir_in) if _profiles_dir_in else None
        resolved_cwd = cwd or effective_project_dir

        # command may be a multi-word subcommand path ("docs generate"); "source" alone is
        # the documented shorthand for "source freshness" (dbt source is a group, not a
        # runnable command by itself).
        command_parts = ["source", "freshness"] if command == "source" else command.split()

        args = build_dbt_args(
            command_parts, effective_project_dir,
            macro=macro,
            profiles_dir=effective_profiles_dir,
            profile=profile,
            target=target,
            select=[select] if select else None,
            exclude=[exclude] if exclude else None,
            selector=selector,
            vars_json=json.dumps(vars) if vars else None,
            macro_args_json=json.dumps(macro_args) if macro_args else None,
            full_refresh=full_refresh,
            fail_fast=fail_fast,
            threads=threads,
            extra_args=extra_args,
        )
        cmd = [dbt_executable, *args]

        if dry_run:
            return {"dry_run": True, "command": " ".join(cmd), "exit_code": None, "stdout": "", "stderr": ""}

        # Captured right before the subprocess launches, so _parse_run_results can tell a
        # genuinely fresh run_results.json (written by THIS invocation) apart from a stale one
        # left over from an earlier, unrelated run/build/test/snapshot/seed call -- see
        # _RUN_RESULTS_PRODUCING_COMMANDS's docstring above for which commands this even
        # applies to.
        started_at = time.time()

        if use_dbt_runner:
            outcome = run_dbt_in_process(args, env_vars, log)
        else:
            # dbt's own log lines are almost entirely on stdout; stderr is read in one shot
            # once stdout drains (same documented pipe-buffer tradeoff `shell_command_asset`
            # carries for an unbounded stderr stream racing an idle stdout).
            outcome = run_dbt_process(
                cmd, cwd=resolved_cwd, env={**os.environ, **(env_vars or {})},
                timeout_seconds=timeout_seconds, log=log,
            )
        stderr_text = outcome["stderr"]

        if outcome["timed_out"]:
            raise dg.Failure(
                description=f"dbt {command} timed out after {timeout_seconds}s.",
                metadata={"stderr": dg.MetadataValue.text(stderr_text[:2000])},
            )

        result: Dict[str, Any] = {
            "exit_code": outcome["exit_code"],
            "dry_run": False,
            "command": " ".join(cmd),
            "stdout": outcome["stdout"],
            "stderr": stderr_text,
        }
        if parse_run_results and command in _RUN_RESULTS_PRODUCING_COMMANDS:
            # dbt always writes target/run_results.json under the PROJECT directory, never
            # under an arbitrary subprocess cwd (confirmed live: cwd="/tmp",
            # --project-dir=/tmp/proj -> run_results.json lands in /tmp/proj/target/, not
            # /tmp/target/) -- read from effective_project_dir, not resolved_cwd. The
            # `command in _RUN_RESULTS_PRODUCING_COMMANDS` gate is the primary defense against
            # reporting stale/misleading metadata (see that set's docstring); `min_mtime` is a
            # secondary safety net against THIS invocation crashing before writing anything.
            summary = summarise_dbt_artifact(
                os.path.join(effective_project_dir, target_path or "target", "run_results.json"), started_at,
            )
            if summary is not None:
                result["dbt_node_count"] = summary["node_count"]
                result["dbt_status_counts"] = summary["status_counts"]
                result["dbt_elapsed_seconds"] = summary["elapsed_seconds"]
                if summary["problems"]:
                    result["dbt_problems"] = summary["problems"]

        if result["exit_code"] != 0:
            raise dg.Failure(
                description=f"dbt {command} failed, exit={result['exit_code']}",
                metadata={
                    "exit_code": dg.MetadataValue.int(result["exit_code"]),
                    "command": dg.MetadataValue.text(result["command"]),
                    "stderr": dg.MetadataValue.text(result["stderr"][:2000]),
                },
            )
        return result


class DbtCommandResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a `DbtCommandResource` for use by any op/asset in this code location.

    Call `context.resources.<resource_key>.run(command="build", select="my_model")` from your
    own asset/op body -- this is the reusable unit (one dbt action);
    wrap it in your own `@dg.asset` only when you want the run to participate in the Dagster
    asset graph (deps, partitioning, retries, freshness policy, pool, schedule), the same
    relationship `shell_command_asset` has to a full per-step pipeline component. For a
    per-dbt-model asset graph use `assets/dbt/enriched_dbt_project`; for a non-asset job/op use
    `jobs/dbt_run_job`; for triggering an existing dbt Cloud job use `jobs/dbt_cloud_trigger_job`
    or `assets/dbt/enriched_dbt_cloud_workspace`.
    """

    resource_key: str = Field(default="dbt_command_resource", description="Key used to register this resource. Other components/assets reference it via resource_key.")
    project_dir: str = Field(description="Path to the dbt project root (where dbt_project.yml lives).")
    profiles_dir: Optional[str] = Field(default=None, description="Path to profiles.yml (default: ~/.dbt).")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dbt Command Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = DbtCommandResource(project_dir=self.project_dir, profiles_dir=self.profiles_dir)
        return dg.Definitions(resources={self.resource_key: resource})
