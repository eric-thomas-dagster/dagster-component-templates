"""TaskGraphJobComponent.

A Dagster job of several dependent ops declared in YAML -- the Airflow DAG of tasks that saves
nothing (BashOperator / PythonOperator steps wired with `>>`). One op per step; `depends_on`
orders the steps and passes each step's value downstream; Airflow trigger rules, the exit-99
skip, retries, params and TaskGroups (dotted ids) are supported. Optionally a schedule.
"""

import importlib
import inspect
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


TRIGGER_RULES = ("all_success", "all_done", "none_failed", "none_failed_min_one_success", "one_success")

# Same semantics as python_callable_job's retry_policy_backoff: 'fixed' is backoff=None, which
# Dagster's calculate_delay() turns into the same base delay before every retry.
_RETRY_BACKOFFS = {"fixed": None, "linear": dg.Backoff.LINEAR, "exponential": dg.Backoff.EXPONENTIAL}

# Resource key that carries the run's params (defaults from the `params` field merged with run
# config `resources: {params: {config: {...}}}`).
PARAMS_RESOURCE_KEY = "params"

# Exceptions a python step raises to skip itself, matched by class NAME so a callable can define
# its own `class SkipStep(Exception)` (or raise Airflow's AirflowSkipException) without importing
# this module -- the component file may be loaded under a different module name in a project.
_SKIP_EXCEPTION_NAMES = ("SkipStep", "AirflowSkipException")


class SkipStep(Exception):
    """Raise from a python step's callable to skip the step (Airflow's AirflowSkipException).

    The step yields no value: downstream `all_success` steps are skipped, `none_failed` ones run.
    Any exception class named `SkipStep` or `AirflowSkipException` works the same way.
    """


class _Skipped(Exception):
    def __init__(self, reason: str, metadata: Optional[dict] = None):
        super().__init__(reason)
        self.metadata = metadata or {}


def _safe(text: str) -> str:
    """Non-alphanumeric characters -> '_' (kwarg and env var names, Dagster names)."""
    return re.sub(r"[^A-Za-z0-9_]", "_", str(text))


def _flat_name(step_id: str) -> str:
    """'group1.task-1' -> 'group1__task_1': a Dagster-valid name unique per step id."""
    return "__".join(_safe(seg) for seg in step_id.split("."))


def _env_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, default=str)
    except (TypeError, ValueError):
        return str(value)


def _preview(value: Any, limit: int = 500) -> str:
    text = repr(value)
    return text if len(text) <= limit else text[:limit] + "..."


# ---------------------------------------------------------------------------------------------
# step spec
# ---------------------------------------------------------------------------------------------


class _StepSpec(BaseModel):
    """One step of `steps` (validated at load)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    type: Optional[str] = None
    description: Optional[str] = None
    # command
    command: Optional[str] = None
    command_file: Optional[str] = None
    env: Optional[Dict[str, Any]] = None
    cwd: Optional[str] = None
    skip_exit_code: Optional[int] = None
    # python
    callable_path: Optional[str] = None
    kwargs: Optional[Dict[str, Any]] = None
    # wiring
    depends_on: List[str] = Field(default_factory=list)
    trigger_rule: str = "all_success"
    # retries / timeout
    retries: int = 0
    retry_delay_seconds: Optional[float] = None
    retry_backoff: str = "fixed"
    execution_timeout_seconds: Optional[float] = None
    op_tags: Optional[Dict[str, Any]] = None

    @field_validator("id", mode="before")
    @classmethod
    def _check_id(cls, v):
        if v is None or not str(v).strip():
            raise ValueError("every step needs a non-empty `id`")
        v = str(v).strip()
        if any(not seg for seg in v.split(".")):
            raise ValueError(f"step id {v!r}: empty task-group segment (leading, trailing or double '.')")
        return v

    @field_validator("depends_on", mode="before")
    @classmethod
    def _coerce_depends_on(cls, v):
        if v is None:
            return []
        if isinstance(v, str):
            v = v.split(",")
        return [str(x).strip() for x in v if str(x).strip()]

    @field_validator("trigger_rule", mode="before")
    @classmethod
    def _check_trigger_rule(cls, v):
        name = "all_success" if v is None else str(v).strip().lower()
        if name not in TRIGGER_RULES:
            raise ValueError(f"trigger_rule must be one of {list(TRIGGER_RULES)}, got {v!r}")
        return name

    @field_validator("retry_backoff", mode="before")
    @classmethod
    def _check_backoff(cls, v):
        name = "fixed" if v is None else str(v).strip().lower()
        if name not in _RETRY_BACKOFFS:
            raise ValueError(f"retry_backoff must be one of {sorted(_RETRY_BACKOFFS)}, got {v!r}")
        return name

    @field_validator("retries", mode="before")
    @classmethod
    def _check_retries(cls, v):
        v = 0 if v is None else int(v)
        if v < 0:
            raise ValueError("retries must be >= 0")
        return v

    @field_validator("env", "op_tags", mode="before")
    @classmethod
    def _stringify_values(cls, v):
        if v is None:
            return None
        if not isinstance(v, dict):
            raise ValueError("must be a mapping of name -> value")
        return {str(k): ("true" if b is True else "false" if b is False else str(b)) for k, b in v.items() if b is not None}

    @model_validator(mode="after")
    def _check_type(self):
        has_cmd = self.command is not None or self.command_file is not None
        has_py = self.callable_path is not None
        kind = (self.type or "").strip().lower() or ("python" if has_py and not has_cmd else "command")
        if kind not in ("command", "python"):
            raise ValueError(f"step {self.id!r}: type must be 'command' or 'python', got {self.type!r}")
        self.type = kind
        if kind == "command":
            if (self.command is None) == (self.command_file is None):
                raise ValueError(f"step {self.id!r}: a command step needs exactly one of `command` or `command_file`")
            if has_py or self.kwargs is not None:
                raise ValueError(f"step {self.id!r}: `callable_path`/`kwargs` belong to python steps, not command steps")
            if self.skip_exit_code is None:
                self.skip_exit_code = 99
        else:
            if not self.callable_path or ":" not in self.callable_path:
                raise ValueError(f"step {self.id!r}: a python step needs `callable_path: 'module.path:function'`")
            bad = [k for k in ("command", "command_file", "env", "cwd", "skip_exit_code") if getattr(self, k) is not None]
            if bad:
                raise ValueError(
                    f"step {self.id!r}: {bad} only apply to command steps (a python step skips by raising SkipStep)"
                )
        if self.id in self.depends_on:
            raise ValueError(f"step {self.id!r} depends on itself")
        return self


# ---------------------------------------------------------------------------------------------
# running a step
# ---------------------------------------------------------------------------------------------


def _find_bash() -> Optional[str]:
    """bash for `bash -c`: /bin/bash (or PATH) on POSIX; Git for Windows' bash on Windows, skipping
    System32's WSL launcher (same lookup as task_chain_asset)."""
    import shutil

    if os.name != "nt":
        return "/bin/bash" if os.path.exists("/bin/bash") else shutil.which("bash")
    found = shutil.which("bash")
    system_root = (os.environ.get("SystemRoot") or r"C:\Windows").lower()
    if found and not os.path.abspath(found).lower().startswith(os.path.join(system_root, "system32").lower()):
        return found
    for base in (os.environ.get("ProgramFiles"), os.environ.get("ProgramW6432"), os.environ.get("LOCALAPPDATA")):
        if not base:
            continue
        for rel in (("Git", "bin", "bash.exe"), ("Programs", "Git", "bin", "bash.exe")):
            candidate = os.path.join(base, *rel)
            if os.path.isfile(candidate):
                return candidate
    return None


def _kill_process_tree(proc) -> None:
    """Kill a timed-out child; on Windows also its children (taskkill /T), or e.g. `sleep` keeps
    the output pipe open until it finishes on its own."""
    if os.name == "nt":
        try:
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True, timeout=30)
        except Exception:
            pass
    try:
        proc.kill()
    except Exception:
        pass


def _run_command(step: dict, base_dir: str, params: dict, upstream: Dict[str, Any], context) -> Optional[str]:
    """`bash -c` the step's command; returns the last non-empty stdout line (BashOperator XCom)."""
    if step.get("command_file"):
        path = step["command_file"]
        if not os.path.isabs(path):
            path = os.path.join(base_dir, path)
        try:
            with open(path, encoding="utf-8") as fh:
                command = fh.read()
        except OSError as e:
            raise dg.Failure(description=f"step {step['id']!r}: cannot read command_file {path!r}: {e}") from e
    else:
        command = step["command"]
    bash = _find_bash()
    if not bash:
        raise dg.Failure(description=f"step {step['id']!r}: bash was not found (on Windows, install Git for Windows).")

    env = dict(os.environ)
    for name, value in (params or {}).items():
        env[f"PARAM_{_safe(name).upper()}"] = _env_value(value)
    env["PARAMS_JSON"] = _env_value(params or {})
    for up_id, value in upstream.items():
        if value is not None:  # unset when the upstream produced no value
            env[f"UPSTREAM_{_safe(up_id).upper()}"] = _env_value(value)
    env.update(step.get("env") or {})

    timeout = step.get("execution_timeout_seconds")
    tmp = None
    cwd = step.get("cwd")
    if cwd and not os.path.isabs(cwd):
        cwd = os.path.join(base_dir, cwd)
    if not cwd:
        tmp = tempfile.TemporaryDirectory(prefix="task_graph_job_")
        cwd = tmp.name
    timed_out = {"flag": False}
    timer = None
    lines: List[str] = []
    try:
        context.log.info(f"[{step['id']}] $ {command}"[:2000])
        try:
            proc = subprocess.Popen(
                [bash, "-c", command], cwd=cwd, env=env,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                encoding="utf-8", errors="replace", bufsize=1,
            )
        except OSError as e:
            raise dg.Failure(description=f"step {step['id']!r}: could not start bash ({bash!r}): {e}") from e
        if timeout:
            def _kill():
                timed_out["flag"] = True
                _kill_process_tree(proc)

            timer = threading.Timer(float(timeout), _kill)
            timer.daemon = True
            timer.start()
        for line in proc.stdout or []:
            sys.stdout.write(line)
            lines.append(line.rstrip("\r\n"))
        proc.wait()
    finally:
        if timer:
            timer.cancel()
        if tmp is not None:
            try:
                tmp.cleanup()
            except OSError:
                pass

    tail = "\n".join(lines[-20:])
    if timed_out["flag"]:
        raise dg.Failure(
            description=f"step {step['id']!r} exceeded execution_timeout_seconds={timeout} (process killed)",
            metadata={"timed_out": True, "output_tail": dg.MetadataValue.text(tail)},
        )
    code = proc.returncode
    if code == step.get("skip_exit_code"):
        raise _Skipped(f"exit code {code} (skip_exit_code)", {"exit_code": code})
    if code != 0:
        raise dg.Failure(
            description=f"step {step['id']!r} exited with code {code}",
            metadata={"exit_code": code, "output_tail": dg.MetadataValue.text(tail)},
        )
    non_empty = [ln for ln in lines if ln.strip()]
    return non_empty[-1] if non_empty else None


def _run_python(step: dict, params: dict, upstream: Dict[str, Any], context) -> Any:
    mod_path, fn_name = step["callable_path"].split(":", 1)
    fn = getattr(importlib.import_module(mod_path.strip()), fn_name.strip())
    call_kwargs = dict(step.get("kwargs") or {})
    try:
        sig = inspect.signature(fn).parameters
        var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.values())
        names = set(sig)
    except (TypeError, ValueError):  # builtins without a signature
        var_kw, names = False, set()
    for up_id, value in upstream.items():
        name = _safe(up_id)
        if var_kw or name in names:
            call_kwargs[name] = value
    if var_kw or "params" in names:
        call_kwargs["params"] = dict(params or {})
    if step.get("execution_timeout_seconds"):
        context.log.warning(
            f"[{step['id']}] execution_timeout_seconds is only enforced for command steps; not applied to a python step."
        )
    context.log.info(f"[{step['id']}] calling {step['callable_path']}({sorted(call_kwargs)})")
    try:
        return fn(**call_kwargs)
    except Exception as e:
        if type(e).__name__ in _SKIP_EXCEPTION_NAMES:
            raise _Skipped(str(e) or type(e).__name__) from e
        raise


def _decide(rule: str, states: Dict[str, str]) -> str:
    """Airflow trigger rule over upstream final states -> 'run' | 'skipped' | 'upstream_failed'."""
    vals = list(states.values())
    if not vals:
        return "run"
    failed = any(s in ("failed", "upstream_failed") for s in vals)
    success = any(s == "success" for s in vals)
    if rule == "all_done":
        return "run"
    if rule == "all_success":
        if all(s == "success" for s in vals):
            return "run"
        return "upstream_failed" if failed else "skipped"
    if rule == "none_failed":
        return "upstream_failed" if failed else "run"
    if rule == "none_failed_min_one_success":
        if failed:
            return "upstream_failed"
        return "run" if success else "skipped"
    if rule == "one_success":
        if success:
            return "run"
        return "upstream_failed" if failed else "skipped"
    raise ValueError(f"unknown trigger_rule {rule!r}")


def _make_op(step: dict, def_name: str, upstream_ids: List[str], mixed: bool, base_dir: str):
    """One op for `step`. Inputs: one per upstream step (`up_<flat id>`).

    default mode (every rule all_success): inputs are the upstream values themselves, so a
    skipped upstream (no value) makes Dagster skip this step, a failed one keeps it from running.
    mixed mode (some non-default rule; the executor runs a step once its inputs exist, see
    `_mixed_executor`): every op yields an outcome envelope {state, value} as its last act, also
    when it fails (on its final attempt), and evaluates its own trigger rule from its upstreams'.
    """
    in_names = {u: f"up_{_flat_name(u)}" for u in upstream_ids}
    ins = {name: dg.In(dg.Any) for name in in_names.values()}
    if mixed:
        outs = {"result": dg.Out(dg.Any, is_required=False, description="Outcome {state, value}")}
    else:
        outs = {
            "result": dg.Out(dg.Any, is_required=False, description="The step's value"),
            "state": dg.Out(dg.Nothing, is_required=False, description="Emitted when the step skips"),
        }
    retry_policy = None
    if step["retries"]:
        retry_policy = dg.RetryPolicy(
            max_retries=step["retries"],
            delay=step["retry_delay_seconds"] if step.get("retry_delay_seconds") is not None else 1,
            backoff=_RETRY_BACKOFFS[step["retry_backoff"]],
        )
    tags = {"airflow/task_id": step["id"], "airflow/trigger_rule": step["trigger_rule"], **(step.get("op_tags") or {})}

    def _execute(context, upstream_values: Dict[str, Any]):
        params = getattr(context.resources, PARAMS_RESOURCE_KEY, None) or {}
        if step["type"] == "command":
            return _run_command(step, base_dir, params, upstream_values, context)
        return _run_python(step, params, upstream_values, context)

    @dg.op(
        name=def_name,
        ins=ins,
        out=outs,
        retry_policy=retry_policy,
        tags=tags,
        description=step.get("description") or f"Airflow task {step['id']}",
        required_resource_keys={PARAMS_RESOURCE_KEY},
    )
    def _step_op(context, **inputs):
        if not mixed:
            values = {u: inputs[name] for u, name in in_names.items()}
            try:
                value = _execute(context, values)
            except _Skipped as s:
                context.log.info(f"[{step['id']}] skipped: {s}")
                yield dg.Output(None, "state", metadata={"airflow/state": "skipped", "reason": str(s), **s.metadata})
                return
            yield dg.Output(value, "result", metadata={"airflow/state": "success", "value": _preview(value)})
            return

        envelopes = {u: (inputs[name] or {}) for u, name in in_names.items()}
        states = {u: env.get("state", "failed") for u, env in envelopes.items()}
        decision = _decide(step["trigger_rule"], states)
        if decision != "run":
            context.log.info(f"[{step['id']}] not run ({decision}); trigger_rule={step['trigger_rule']}, upstream={states}")
            yield dg.Output(
                {"state": decision, "value": None}, "result",
                metadata={"airflow/state": decision, "upstream_states": dg.MetadataValue.json(states)},
            )
            return
        # upstreams that produced no value (skipped / failed / not run) pass None
        values = {u: (env.get("value") if env.get("state") == "success" else None) for u, env in envelopes.items()}
        try:
            value = _execute(context, values)
        except _Skipped as s:
            context.log.info(f"[{step['id']}] skipped: {s}")
            yield dg.Output(
                {"state": "skipped", "value": None}, "result",
                metadata={"airflow/state": "skipped", "reason": str(s), **s.metadata},
            )
            return
        except Exception as e:
            # Only the final attempt reports `failed` downstream; earlier attempts just retry.
            if context.retry_number >= step["retries"]:
                yield dg.Output(
                    {"state": "failed", "value": None, "error": str(e)[:2000]}, "result",
                    metadata={"airflow/state": "failed", "error": str(e)[:2000]},
                )
            raise
        yield dg.Output(
            {"state": "success", "value": value}, "result",
            metadata={"airflow/state": "success", "value": _preview(value)},
        )

    return _step_op


def _mixed_executor():
    """The default executor (multiprocess, or in_process when selected) with
    step_dependency_config.require_upstream_step_success = false: a step runs once its inputs
    exist even if the upstream step failed afterwards -- which is how all_done / none_failed
    steps run after a failure (the failing op yields its outcome before it raises)."""
    base = dg.multi_or_in_process_executor

    def _force(cfg):
        cfg = dict(cfg or {"multiprocess": {}})
        out = {}
        for key, sub in cfg.items():
            sub = dict(sub or {})
            sub["step_dependency_config"] = {"require_upstream_step_success": False}
            out[key] = sub
        return out

    return base.configured(_force, config_schema=base.config_schema.as_field())


# ---------------------------------------------------------------------------------------------
# component
# ---------------------------------------------------------------------------------------------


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


class TaskGraphJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """A job of dependent command/python steps declared in YAML (an Airflow DAG of tasks)."""

    job_name: str = Field(description="Dagster job name (e.g. the Airflow dag_id).")
    description: Optional[str] = Field(default=None, description="Job description.")
    tags: Optional[Dict[str, str]] = Field(default=None, description="Dagster job tags.")
    cron_schedule: Optional[str] = Field(default=None, description="Cron schedule for the job. Unset: no schedule.")
    execution_timezone: str = Field(default="UTC", description="Timezone the cron schedule runs in.")
    default_schedule_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    params: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Run-time parameters (Airflow `params` / `dag_run.conf`) with their defaults. Override "
            "per run with run config `resources: {params: {config: {name: value}}}`; run values "
            "replace the same keys. Command steps get them as env vars PARAM_<NAME> (and all as "
            "PARAMS_JSON); python steps as the `params` kwarg when they declare it (or **kwargs)."
        ),
    )
    steps: List[Dict[str, Any]] = Field(
        description=(
            "The tasks. Each: id (dots = task groups), type command|python, command or "
            "command_file (+ env, cwd, skip_exit_code) or callable_path (+ kwargs), depends_on, "
            "trigger_rule, retries, retry_delay_seconds, retry_backoff, execution_timeout_seconds, "
            "op_tags, description."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, tags=("tags",))

    @field_validator("default_schedule_status", mode="before")
    @classmethod
    def _check_status(cls, v):
        name = "STOPPED" if v is None else str(v).strip().upper()
        if name not in ("STOPPED", "RUNNING"):
            raise ValueError(f"default_schedule_status must be STOPPED or RUNNING, got {v!r}")
        return name

    @field_validator("steps", mode="before")
    @classmethod
    def _parse_steps(cls, v):
        if not isinstance(v, (list, tuple)) or not v:
            raise ValueError("steps must be a non-empty list of step mappings")
        out = []
        for i, raw in enumerate(v):
            if not isinstance(raw, dict):
                raise ValueError(f"steps[{i}] must be a mapping, got {type(raw).__name__}")
            out.append(_StepSpec.model_validate(raw).model_dump())
        return out

    @model_validator(mode="after")
    def _check_graph(self):
        ids = [s["id"] for s in self.steps]
        seen, dup = set(), set()
        for i in ids:
            (dup if i in seen else seen).add(i)
        if dup:
            raise ValueError(f"duplicate step ids: {sorted(dup)}")
        flat: Dict[str, str] = {}
        for i in ids:
            other = flat.setdefault(_flat_name(i), i)
            if other != i:
                raise ValueError(f"step ids {other!r} and {i!r} map to the same Dagster name {_flat_name(i)!r}")
            # each dotted prefix is a task group; it can't also be a step
            parts = i.split(".")
            for n in range(1, len(parts)):
                prefix = ".".join(parts[:n])
                if prefix in seen:
                    raise ValueError(f"{prefix!r} is both a step id and the task group of {i!r}")
        kw_names: Dict[str, str] = {}
        for i in ids:
            other = kw_names.setdefault(_safe(i).upper(), i)
            if other != i:
                raise ValueError(f"step ids {other!r} and {i!r} map to the same kwarg/env name {_safe(i)!r}")
        for s in self.steps:
            missing = [d for d in s["depends_on"] if d not in seen]
            if missing:
                raise ValueError(f"step {s['id']!r} depends_on unknown step(s) {missing}")
        # cycles (Kahn)
        indeg = {s["id"]: len(set(s["depends_on"])) for s in self.steps}
        children: Dict[str, List[str]] = {i: [] for i in ids}
        for s in self.steps:
            for d in set(s["depends_on"]):
                children[d].append(s["id"])
        ready = [i for i, n in indeg.items() if n == 0]
        done = 0
        while ready:
            node = ready.pop()
            done += 1
            for c in children[node]:
                indeg[c] -= 1
                if indeg[c] == 0:
                    ready.append(c)
        if done != len(ids):
            raise ValueError(f"steps have a dependency cycle among {sorted(i for i, n in indeg.items() if n > 0)}")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Task Graph Job", editable=True)

    # -----------------------------------------------------------------------------------------

    @property
    def uses_non_default_rules(self) -> bool:
        return any(s["trigger_rule"] != "all_success" for s in self.steps)

    def task_groups_nested(self) -> bool:
        """True when the task groups can be nested graphs: no cycle between sibling nodes at any
        level (Airflow allows g1.a >> g2.b >> g1.c; Dagster graphs can't express g1 <-> g2)."""
        deps = {s["id"]: list(dict.fromkeys(s["depends_on"])) for s in self.steps}
        groups = {()}
        for i in deps:
            parts = tuple(i.split("."))
            for n in range(1, len(parts)):
                groups.add(parts[:n])
        for g in groups:
            edges: Dict[str, set] = {}
            for s, ups in deps.items():
                sp = tuple(s.split("."))
                if sp[: len(g)] != g or len(sp) <= len(g):
                    continue
                for u in ups:
                    up = tuple(u.split("."))
                    if up[: len(g)] != g or len(up) <= len(g) or up[len(g)] == sp[len(g)]:
                        continue
                    edges.setdefault(up[len(g)], set()).add(sp[len(g)])
            # DFS cycle check
            state: Dict[str, int] = {}

            def _cyclic(n):
                state[n] = 1
                for m in edges.get(n, ()):
                    if state.get(m) == 1 or (state.get(m) is None and _cyclic(m)):
                        return True
                state[n] = 2
                return False

            if any(state.get(n) is None and _cyclic(n) for n in list(edges)):
                return False
        return True

    def build_job(self, base_dir: Optional[str] = None) -> dg.JobDefinition:
        base_dir = base_dir or os.getcwd()
        mixed = self.uses_non_default_rules
        nested = self.task_groups_nested()
        steps = {s["id"]: s for s in self.steps}
        deps = {i: list(dict.fromkeys(s["depends_on"])) for i, s in steps.items()}
        consumers: Dict[str, List[str]] = {i: [] for i in steps}
        for s, ups in deps.items():
            for u in ups:
                consumers[u].append(s)

        def path_of(i: str):
            return tuple(i.split(".")) if nested else (_flat_name(i),)

        def under(i: str, g: tuple) -> bool:
            p = path_of(i)
            return len(p) > len(g) and p[: len(g)] == g

        def child(i: str, g: tuple) -> str:
            return path_of(i)[len(g)]

        def child_is_leaf(i: str, g: tuple) -> bool:
            return len(path_of(i)) == len(g) + 1

        # ports: the output / input name on the node directly under group g that carries an edge
        def out_port(u: str, g: tuple) -> str:
            return "result" if child_is_leaf(u, g) else f"out_{_flat_name(u)}"

        def in_port(s: str, u: str, g: tuple) -> str:
            return f"up_{_flat_name(u)}" if child_is_leaf(s, g) else f"in_{_flat_name(s)}__{_flat_name(u)}"

        def build_graph(g: tuple) -> dg.GraphDefinition:
            members = [i for i in steps if under(i, g)]
            child_names = list(dict.fromkeys(child(i, g) for i in members))
            node_defs, dependencies = [], {}
            invocations = {}
            for c in child_names:
                leaf = next((i for i in members if child(i, g) == c and child_is_leaf(i, g)), None)
                if leaf is not None:
                    d = _make_op(steps[leaf], _flat_name(leaf), deps[leaf], mixed, base_dir)
                else:
                    d = build_graph(g + (c,))
                node_defs.append(d)
                inv = dg.NodeInvocation(name=d.name, alias=_safe(c))
                invocations[c] = inv
                dependencies[inv] = {}
            input_mappings, output_mappings = [], []
            for s in members:
                cs = child(s, g)
                for u in deps[s]:
                    if under(u, g):
                        cu = child(u, g)
                        if cu == cs:
                            continue  # wired inside that child graph
                        dependencies[invocations[cs]][in_port(s, u, g)] = dg.DependencyDefinition(
                            node=_safe(cu), output=out_port(u, g)
                        )
                    else:
                        input_mappings.append(
                            dg.InputMapping(
                                graph_input_name=f"in_{_flat_name(s)}__{_flat_name(u)}",
                                mapped_node_name=_safe(cs),
                                mapped_node_input_name=in_port(s, u, g),
                            )
                        )
            if g:
                for u in members:
                    if any(not under(c, g) for c in consumers[u]):
                        output_mappings.append(
                            dg.OutputMapping(
                                graph_output_name=f"out_{_flat_name(u)}",
                                mapped_node_name=_safe(child(u, g)),
                                mapped_node_output_name=out_port(u, g),
                            )
                        )
            return dg.GraphDefinition(
                name="__".join(_safe(x) for x in g) if g else self.job_name,
                node_defs=node_defs,
                dependencies=dependencies,
                input_mappings=input_mappings or None,
                output_mappings=output_mappings or None,
                description=None if g else self.description,
            )

        defaults = dict(self.params or {})
        params_resource = dg.ResourceDefinition(
            resource_fn=lambda init_context: {**defaults, **(init_context.resource_config or {})},
            config_schema=dg.Field(dg.Permissive(), is_required=False, default_value={}),
            description="Run-time params (Airflow params / dag_run.conf); override in run config.",
        )
        job_kwargs: Dict[str, Any] = {}
        if mixed:
            job_kwargs["executor_def"] = _mixed_executor()
        return build_graph(()).to_job(
            name=self.job_name,
            description=self.description,
            tags=self.tags or None,
            resource_defs={PARAMS_RESOURCE_KEY: params_resource},
            **job_kwargs,
        )

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        base_dir = None
        path = getattr(context, "path", None) if context is not None else None
        if path is not None:
            base_dir = str(path if os.path.isdir(str(path)) else os.path.dirname(str(path)))
        job = self.build_job(base_dir)
        defs_kwargs: Dict[str, Any] = {"jobs": [job]}
        if self.cron_schedule:
            defs_kwargs["schedules"] = [
                dg.ScheduleDefinition(
                    name=f"{self.job_name}_schedule",
                    cron_schedule=self.cron_schedule,
                    job=job,
                    execution_timezone=self.execution_timezone,
                    default_status=dg.DefaultScheduleStatus[self.default_schedule_status],
                )
            ]
        return dg.Definitions(**defs_kwargs)
