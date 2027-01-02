"""TaskGraphJobComponent.

A Dagster job of several dependent ops declared in YAML -- the Airflow DAG of tasks that saves
nothing (BashOperator / PythonOperator steps wired with `>>`). One op per step; `depends_on`
orders the steps and passes each step's value downstream; Airflow trigger rules, the exit-99
skip, retries, params, TaskGroups (dotted ids), branching, named inputs / multiple outputs,
run-time Jinja templating and callbacks are supported. Optionally a schedule.
"""

import contextvars
import datetime
import hashlib
import importlib
import inspect
import itertools
import json
import logging
import math
import os
import re
import subprocess
import sys
import tempfile
import threading
import types
from typing import Any, Dict, List, Optional, Tuple, Union

import dagster as dg
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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


TRIGGER_RULES = ("all_success", "all_done", "none_failed", "none_failed_min_one_success", "one_success")

# Same semantics as python_callable_job's retry_policy_backoff: 'fixed' is backoff=None, which
# Dagster's calculate_delay() turns into the same base delay before every retry.
_RETRY_BACKOFFS = {"fixed": None, "linear": dg.Backoff.LINEAR, "exponential": dg.Backoff.EXPONENTIAL}

# Resource key that carries the run's params (defaults from the `params` field merged with run
# config `resources: {params: {config: {...}}}`).
PARAMS_RESOURCE_KEY = "params"

# Run tag / op tag / metadata key names. Each is also written under its older `airflow/...` name
# (LEGACY_KEYS) so existing readers keep working; where this module reads a key it accepts either.
TASK_ID_KEY = "task/id"                          # step output, outlet materialization and op tag: the step id
TASK_STATE_KEY = "task/state"                    # step output: success / skipped / failed / upstream_failed / ...
TASK_OUTPUTS_KEY = "task/outputs"                # step output: {key: value} of the step's JSON outputs
TASK_OUTPUTS_PUSHED_KEY = "task/outputs_pushed"  # step output: previews of values pushed during the step
TASK_BRANCH_FOLLOWED_KEY = "task/branch_followed"  # branch step output: the step ids it followed
TASK_BRANCH_TAG = "task/branch"                  # op tag on a branch step
TASK_TRIGGER_RULE_TAG = "task/trigger_rule"      # op tag: the step's trigger_rule
TASK_OUTLET_URI_KEY = "task/outlet_uri"          # outlet materialization: the outlet's name when it isn't the key
TASK_LEAF_STATES_KEY = "task/leaf_states"        # run failure: {leaf step id: state} of the leaves that failed
TRIGGER_EVENTS_TAG = "trigger/asset_events"      # run tag: {asset key: [storage ids]}, set by asset_to_job_trigger_sensor
LEGACY_KEYS = {
    TASK_ID_KEY: "airflow/task_id",
    TASK_STATE_KEY: "airflow/state",
    TASK_OUTPUTS_KEY: "airflow/xcom",
    TASK_OUTPUTS_PUSHED_KEY: "airflow/xcom_pushed",
    TASK_BRANCH_FOLLOWED_KEY: "airflow/followed",
    TASK_BRANCH_TAG: "airflow/branch",
    TASK_TRIGGER_RULE_TAG: "airflow/trigger_rule",
    TASK_OUTLET_URI_KEY: "airflow/uri",
    TASK_LEAF_STATES_KEY: "airflow/leaf_states",
    TRIGGER_EVENTS_TAG: "airflow/triggering_asset_events",
}
_ALL_KEYS = frozenset(LEGACY_KEYS) | frozenset(LEGACY_KEYS.values())


def _with_legacy(d: dict) -> dict:
    """`d` plus, for each neutral key in it, the same value under the key's older `airflow/...` name."""
    out = dict(d)
    for k, v in d.items():
        old = LEGACY_KEYS.get(k)
        if old is not None:
            out[old] = v
    return out


def _key_get(d, key: str, default=None):
    """`d[key]`, else the value under the key's older `airflow/...` name, else `default`."""
    d = d or {}
    if key in d:
        return d[key]
    return d.get(LEGACY_KEYS.get(key, key), default)

# Exceptions a python step raises to skip itself, matched by class NAME so a callable can define
# its own `class SkipStep(Exception)` (or raise Airflow's AirflowSkipException) without importing
# this module -- the component file may be loaded under a different module name in a project.
_SKIP_EXCEPTION_NAMES = ("SkipStep", "AirflowSkipException")

STEP_CALLBACKS = ("on_execute_callback", "on_success_callback", "on_failure_callback", "on_retry_callback")

# Output names a step's `outputs` keys can't take (they are the op's own outputs).
_RESERVED_OUTPUTS = ("result", "state", "return_value")
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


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


def _str_list(v, what: str) -> Optional[List[str]]:
    """None | 'a' | 'a, b' | ['a', 'b'] -> list of non-empty stripped strings (None stays None)."""
    if v is None:
        return None
    if isinstance(v, str):
        v = v.split(",")
    if not isinstance(v, (list, tuple)):
        raise ValueError(f"{what} must be a string or a list of strings")
    return [str(x).strip() for x in v if str(x).strip()]


def _callback_paths(v) -> Optional[List[str]]:
    """A callback field: one dotted path or a list of them (called in order)."""
    paths = _str_list(v, "a callback")
    for p in paths or []:
        if ":" not in p and "." not in p:
            raise ValueError(f"callback {p!r} must be a dotted path: 'module.function' or 'module:function'")
    return paths or None


AIRFLOW_MAX_RETRY_DELAY = 86400  # Airflow's [core] max_task_retry_delay default (24 h)


def run_id_of(context) -> str:
    try:
        return str(context.run_id)
    except Exception:
        return ""


def _airflow_retry_wait(step: dict, job_name: str, run_id: str, try_number: int) -> Optional[float]:
    """Seconds before the next attempt, Airflow's way, or None to leave it to the step's RetryPolicy.

    `exponential` is Airflow's retry_exponential_backoff: the wait after try N is between
    retry_delay * 2**(N-1) and twice that (a deterministic jitter from a hash of dag, task, run and try),
    at most 24 h and at most `max_retry_delay_seconds`. Dagster's own Backoff.EXPONENTIAL waits
    (2**N - 1) * delay instead (60, 180, 420 s for a 60 s delay where Airflow waits about 60, 120, 240 s).
    `max_retry_delay_seconds` also caps `fixed` and `linear` waits."""
    backoff = step.get("retry_backoff") or "fixed"
    cap = step.get("max_retry_delay_seconds")
    if backoff != "exponential" and cap is None:
        return None
    delay = float(step["retry_delay_seconds"]) if step.get("retry_delay_seconds") is not None else 1.0
    if backoff == "exponential":
        min_backoff = max(1, math.ceil(delay * (2 ** (try_number - 1))))
        h = int(hashlib.sha1(f"{job_name}#{step['id']}#{run_id}#{try_number}".encode("utf-8")).hexdigest(), 16)
        wait = float(min(min_backoff + h % min_backoff, AIRFLOW_MAX_RETRY_DELAY))
    elif backoff == "linear":
        wait = delay * try_number
    else:
        wait = delay
    return min(wait, float(cap)) if cap is not None else wait


def _load_callable(path: str):
    """'module.path:function' or 'module.path.function' (attribute paths allowed after ':')."""
    path = str(path).strip()
    if ":" in path:
        mod_path, attr = path.split(":", 1)
    else:
        mod_path, _, attr = path.rpartition(".")
    obj = importlib.import_module(mod_path.strip())
    for part in attr.strip().split("."):
        obj = getattr(obj, part)
    return obj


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
    command_callable: Optional[str] = None
    env: Optional[Dict[str, Any]] = None
    cwd: Optional[str] = None
    skip_exit_code: Optional[int] = None
    airflow_context_env: bool = False
    # python
    callable_path: Optional[str] = None
    kwargs: Optional[Dict[str, Any]] = None
    # component
    component: Optional[str] = None
    attributes: Optional[Dict[str, Any]] = None
    pool: Optional[str] = None
    resources: Optional[Dict[str, str]] = None
    branch: bool = False
    # both
    render_template: bool = False
    inputs: Optional[Dict[str, str]] = None
    outputs: Optional[List[str]] = None
    multiple_outputs: bool = False
    # wiring
    depends_on: List[str] = Field(default_factory=list)
    trigger_rule: str = "all_success"
    # retries / timeout
    retries: int = 0
    retry_delay_seconds: Optional[float] = None
    retry_backoff: str = "fixed"
    max_retry_delay_seconds: Optional[float] = None
    execution_timeout_seconds: Optional[float] = None
    op_tags: Optional[Dict[str, Any]] = None
    # callbacks
    on_execute_callback: Optional[List[str]] = None
    on_success_callback: Optional[List[str]] = None
    on_failure_callback: Optional[List[str]] = None
    on_retry_callback: Optional[List[str]] = None
    # assets / mapping / teardown
    inlets: Optional[Dict[str, str]] = None
    outlets: Optional[Dict[str, str]] = None
    expand: Optional[Dict[str, Any]] = None
    teardown: bool = False

    @field_validator("inlets", "outlets", mode="before")
    @classmethod
    def _coerce_assets(cls, v, info):
        return _asset_map(v, info.field_name)

    @field_validator("expand", mode="before")
    @classmethod
    def _coerce_expand(cls, v):
        """{parameter: a list to map over | 'step_id' / 'step_id.key' whose value is that list}."""
        if v is None:
            return None
        if not isinstance(v, dict) or not v:
            raise ValueError("expand must be a non-empty mapping of parameter name -> list (or upstream step id)")
        out = {}
        for k, val in v.items():
            k = str(k).strip()
            if isinstance(val, (list, tuple)):
                out[k] = list(val)
            elif isinstance(val, str) and val.strip():
                out[k] = val.strip()
            else:
                raise ValueError(f"expand: {k!r} must be a list or an upstream step id ('step_id' / 'step_id.key')")
        return out

    @field_validator("resources")
    @classmethod
    def _check_resources(cls, v):
        """{the callable's argument: the resource key of a connection in the project}."""
        for name, key in (v or {}).items():
            if not _IDENT.match(name):
                raise ValueError(f"resources: {name!r} is not a valid argument name")
            if not _IDENT.match(key):
                raise ValueError(f"resources: {name!r} must name a resource key (letters, digits, underscores), got {key!r}")
            if key == PARAMS_RESOURCE_KEY:
                raise ValueError(f"resources: {key!r} holds the run's params here; give the connection another resource key")
        return v or None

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

    @field_validator("inputs", mode="before")
    @classmethod
    def _coerce_inputs(cls, v):
        """{param: upstream ref}; a list of refs means each under its default kwarg name."""
        if v is None:
            return None
        if isinstance(v, str):
            v = [x for x in v.split(",")]
        if isinstance(v, (list, tuple)):
            v = {_safe(str(x).strip()): str(x).strip() for x in v if str(x).strip()}
        if not isinstance(v, dict):
            raise ValueError("inputs must be a mapping of parameter name -> upstream step id (or 'step_id.key')")
        out = {}
        for k, ref in v.items():
            k = str(k).strip()
            if not _IDENT.match(k):
                raise ValueError(f"inputs: {k!r} is not a valid parameter name")
            if ref is None or not str(ref).strip():
                raise ValueError(f"inputs: {k!r} needs an upstream step id")
            out[k] = str(ref).strip()
        return out

    @field_validator("outputs", mode="before")
    @classmethod
    def _coerce_outputs(cls, v):
        names = _str_list(v, "outputs")
        for n in names or []:
            if not _IDENT.match(n) or n in _RESERVED_OUTPUTS:
                raise ValueError(
                    f"outputs: {n!r} must be a valid identifier and not one of {list(_RESERVED_OUTPUTS)}"
                )
        return list(dict.fromkeys(names)) if names is not None else None

    @field_validator(*STEP_CALLBACKS, mode="before")
    @classmethod
    def _coerce_callbacks(cls, v):
        return _callback_paths(v)

    @model_validator(mode="after")
    def _check_type(self):
        has_cmd = self.command is not None or self.command_file is not None or self.command_callable is not None
        has_py = self.callable_path is not None
        kind = (self.type or "").strip().lower() or ("component" if self.component else "python" if has_py and not has_cmd else "command")
        if kind not in ("command", "python", "component"):
            raise ValueError(f"step {self.id!r}: type must be 'command', 'python' or 'component', got {self.type!r}")
        self.type = kind
        if kind != "component" and (self.component or self.attributes is not None):
            raise ValueError(f"step {self.id!r}: `component` / `attributes` belong to component steps, not {kind} steps")
        if kind == "component":
            if not self.component or "." not in self.component:
                raise ValueError(f"step {self.id!r}: a component step needs `component`, e.g. dagster_community_components.K8sJobAssetComponent")
            bad = [k for k in ("command", "command_file", "command_callable", "env", "cwd", "skip_exit_code", "callable_path", "kwargs", "resources")
                   if getattr(self, k) is not None]
            if self.airflow_context_env:
                bad.append("airflow_context_env")
            if bad:
                raise ValueError(f"step {self.id!r}: {bad} don't apply to a component step: what it does goes in `attributes`")
            if self.branch:
                raise ValueError(f"step {self.id!r}: `branch` is for python steps (the callable returns the task id(s) to follow)")
        elif kind == "command":
            if sum(x is not None for x in (self.command, self.command_file, self.command_callable)) != 1:
                raise ValueError(f"step {self.id!r}: a command step needs exactly one of `command`, `command_file` or `command_callable`")
            if self.command_callable is not None and ":" not in self.command_callable and "." not in self.command_callable:
                raise ValueError(f"step {self.id!r}: `command_callable` must be a dotted path: 'module:function'")
            if has_py or self.kwargs is not None:
                raise ValueError(f"step {self.id!r}: `callable_path`/`kwargs` belong to python steps, not command steps")
            if self.resources:
                raise ValueError(f"step {self.id!r}: `resources` is for python steps (a command step takes `env`)")
            if self.branch:
                raise ValueError(f"step {self.id!r}: `branch` is for python steps (the callable returns the task id(s) to follow)")
            if self.skip_exit_code is None:
                self.skip_exit_code = 99
        else:
            if not self.callable_path or ":" not in self.callable_path:
                raise ValueError(f"step {self.id!r}: a python step needs `callable_path: 'module.path:function'`")
            twice = sorted(set(self.resources or {}) & (set(self.kwargs or {}) | set(self.inputs or {}) | set(self.expand or {})))
            if twice:
                raise ValueError(f"step {self.id!r}: {twice} are given in `resources` and in `kwargs` / `inputs` / `expand`")
            bad = [k for k in ("command", "command_file", "command_callable", "env", "cwd", "skip_exit_code") if getattr(self, k) is not None]
            if self.airflow_context_env:
                bad.append("airflow_context_env")
            if bad:
                raise ValueError(
                    f"step {self.id!r}: {bad} only apply to command steps (a python step skips by raising SkipStep)"
                )
        if self.branch and (self.outputs or self.multiple_outputs):
            raise ValueError(f"step {self.id!r}: a branch step can't have `outputs` / `multiple_outputs`")
        if self.expand:
            if self.branch or self.outputs or self.multiple_outputs:
                raise ValueError(f"step {self.id!r}: a mapped step (`expand`) can't be a branch or have `outputs` / `multiple_outputs`")
            for k, val in self.expand.items():
                if kind == "command":
                    if k not in ("command", "env") and not _ENV_NAME.match(k):
                        raise ValueError(f"step {self.id!r}: expand {k!r}: a command step maps `command`, `env` or an env var name")
                    if k == "command" and self.command is None:
                        raise ValueError(f"step {self.id!r}: expand `command` needs `command`, not `command_file` / `command_callable`")
                elif not _IDENT.match(k):
                    raise ValueError(f"step {self.id!r}: expand {k!r} is not a valid parameter name")
                if isinstance(val, list) and k == "env" and not all(isinstance(x, dict) for x in val):
                    raise ValueError(f"step {self.id!r}: expand `env` must be a list of mappings")
        if self.teardown and "trigger_rule" not in self.model_fields_set:
            self.trigger_rule = "all_done"                 # Airflow runs a teardown whatever happened upstream
        if self.id in self.depends_on:
            raise ValueError(f"step {self.id!r} depends on itself")
        return self


# ---------------------------------------------------------------------------------------------
# graph plan: wiring of inputs / outputs, branches, fan-in
# ---------------------------------------------------------------------------------------------


def _resolve_ref(ref: str, ids) -> Tuple[str, Optional[str]]:
    """'step_id' -> (step_id, None); 'step_id.key' -> (step_id, key). Whole ids win (dots are
    also task groups)."""
    if ref in ids:
        return ref, None
    head, _, key = ref.rpartition(".")
    if head and head in ids:
        return head, key
    raise ValueError(f"unknown upstream {ref!r} (use a step id, or 'step_id.key' for one of its outputs)")


def _plan(steps: List[dict], mixed: bool) -> dict:
    """Wiring for every step. Raises ValueError for bad `inputs` / `outputs` / `branch` use.

    Per step s, `wiring[s]` is a list of (input_name, [(upstream id, output name, key)], fan_in).
    - a plain input carries one upstream output: `result` (the step's value), an `outputs` key, or
      a branch's `to_<child>` output (only yielded when the branch follows that child);
    - in a trigger-rule job, a `none_failed_min_one_success` / `one_success` / `all_done` /
      `none_failed` step below a branch gets one fan-in input `upstreams` over its non-branch
      upstreams: Dagster skips a fan-in only when every source is missing, which is exactly
      "every upstream was skipped". `all_done` / `none_failed` (and steps that also have a branch
      parent) add the branches' `skip_<child>` markers, so they always run.
    """
    by_id = {s["id"]: s for s in steps}
    deps = {i: list(dict.fromkeys(s["depends_on"])) for i, s in by_id.items()}
    consumers: Dict[str, List[str]] = {i: [] for i in by_id}
    for s, ups in deps.items():
        for u in ups:
            consumers[u].append(s)
    branches = {i for i, s in by_id.items() if s.get("branch")}

    keys: Dict[str, List[str]] = {i: list(s.get("outputs") or []) for i, s in by_id.items()}
    refs: Dict[str, Dict[str, Tuple[str, Optional[str]]]] = {}
    for i, s in by_id.items():
        if s.get("inputs") is None:
            continue
        r = {}
        for param, ref in s["inputs"].items():
            u, k = _resolve_ref(ref, by_id)
            if u == i:
                raise ValueError(f"step {i!r}: inputs refer to the step itself")
            if k is not None:
                us = by_id[u]
                if u in branches:
                    raise ValueError(f"step {i!r}: inputs {ref!r}: a branch step has no named outputs")
                if not us.get("outputs") and not us.get("multiple_outputs"):
                    raise ValueError(
                        f"step {i!r}: inputs {ref!r}: step {u!r} declares no `outputs` (or `multiple_outputs: true`)"
                    )
                if us.get("outputs") and not us.get("multiple_outputs") and k not in us["outputs"]:
                    raise ValueError(f"step {i!r}: inputs {ref!r}: {k!r} is not in step {u!r}'s outputs {us['outputs']}")
                if not _IDENT.match(k) or k in _RESERVED_OUTPUTS:
                    raise ValueError(f"step {i!r}: inputs {ref!r}: {k!r} can't be an output name")
                if k not in keys[u]:
                    keys[u].append(k)
            r[param] = (u, k)
        refs[i] = r

    expand_refs: Dict[str, Dict[str, Tuple[str, Optional[str]]]] = {}
    for i, s in by_id.items():
        for param, ref in (s.get("expand") or {}).items():
            if not isinstance(ref, str):
                continue
            u, k = _resolve_ref(ref, by_id)
            if u == i:
                raise ValueError(f"step {i!r}: expand refers to the step itself")
            if k is not None:
                us = by_id[u]
                if u in branches or (not us.get("outputs") and not us.get("multiple_outputs")):
                    raise ValueError(f"step {i!r}: expand {ref!r}: step {u!r} declares no `outputs` (or `multiple_outputs: true`)")
                if us.get("outputs") and not us.get("multiple_outputs") and k not in us["outputs"]:
                    raise ValueError(f"step {i!r}: expand {ref!r}: {k!r} is not in step {u!r}'s outputs {us['outputs']}")
                if k not in keys[u]:
                    keys[u].append(k)
            expand_refs.setdefault(i, {})[param] = (u, k)

    # descendants, for the branch markers
    desc: Dict[str, set] = {}

    def _desc(n):
        if n not in desc:
            out = set()
            for c in consumers[n]:
                out.add(c)
                out |= _desc(c)
            desc[n] = out
        return desc[n]

    markers: Dict[str, set] = {i: set() for i in by_id}
    for b in branches:
        for c in consumers[b]:
            for n in {c} | _desc(c):
                markers[n].add((b, c))

    wiring: Dict[str, list] = {}
    fan_in_sources: set = set()  # (step, key) whose outputs reach a fan-in input
    for s, ups in deps.items():
        rule = by_id[s]["trigger_rule"]
        plain_ups = [u for u in ups if u not in branches]
        key_refs = list(dict.fromkeys(
            (u, k) for u, k in [*(refs.get(s) or {}).values(), *(expand_refs.get(s) or {}).values()] if k is not None
        ))
        fan_in = mixed and rule != "all_success" and any(markers[u] for u in plain_ups)
        w = []
        for u in ups:
            if u in branches:
                w.append((f"up_{_flat_name(u)}", [(u, f"to_{_flat_name(s)}", None)], False))
            elif not fan_in:
                w.append((f"up_{_flat_name(u)}", [(u, "result", None)], False))
        if not fan_in:
            for u, k in key_refs:
                w.append((f"upk_{_flat_name(u)}__{k}", [(u, k, k)], False))
        else:
            sources = [(u, "result", None) for u in plain_ups] + [(u, k, k) for u, k in key_refs]
            for u, _port, k in sources:
                fan_in_sources.add((u, k))
            if rule in ("all_done", "none_failed") or len(plain_ups) < len(ups):
                for b, c in sorted(set().union(*(markers[u] for u in plain_ups))):
                    sources.append((b, f"skip_{_flat_name(c)}", None))
            w.append(("upstreams", sources, True))
        wiring[s] = w

    return {
        "deps": deps,
        "consumers": consumers,
        "branches": branches,
        "keys": keys,
        "refs": refs,
        "expand_refs": expand_refs,
        "wiring": wiring,
        "fan_in_sources": fan_in_sources,
    }


# ---------------------------------------------------------------------------------------------
# Airflow-like template / callback context
# ---------------------------------------------------------------------------------------------


class _Obj:
    """Attribute bag whose str() is a label: `{{ dag }}` renders the job name, `{{ dag.dag_id }}` too."""

    def __init__(self, label, **attrs):
        self._label = label
        self.__dict__.update(attrs)

    def __str__(self):
        return str(self._label)

    def __repr__(self):
        return f"<{self._label}>"


class _VarAccessor:
    """`var.value.<name>` / `var.json.<name>` from env AIRFLOW_VAR_<NAME> (Airflow's env backend)."""

    def __init__(self, as_json: bool):
        self._as_json = as_json

    def get(self, name, default_var=None):
        raw = os.environ.get(f"AIRFLOW_VAR_{str(name).upper()}")
        if raw is None:
            return default_var
        return json.loads(raw) if self._as_json else raw

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        missing = object()
        value = self.get(name, missing)
        if value is missing:
            raise KeyError(f"Airflow variable {name!r} is not set (env AIRFLOW_VAR_{name.upper()})")
        return value


def _ds_add(ds: str, days: int) -> str:
    return (datetime.datetime.strptime(str(ds), "%Y-%m-%d") + datetime.timedelta(days=int(days))).strftime("%Y-%m-%d")


def _ds_format(ds: str, input_format: str, output_format: str) -> str:
    return datetime.datetime.strptime(str(ds), input_format).strftime(output_format)


def _parse_logical_date(v) -> datetime.datetime:
    if isinstance(v, datetime.datetime):
        dt = v
    elif isinstance(v, datetime.date):
        dt = datetime.datetime(v.year, v.month, v.day)
    else:
        dt = datetime.datetime.fromisoformat(str(v).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def _logical_date(context, params: dict) -> datetime.datetime:
    """`logical_date` param if set, else the run's start time (UTC), else now."""
    if params.get("logical_date") not in (None, ""):
        return _parse_logical_date(params["logical_date"])
    try:
        rec = context.instance.get_run_record_by_id(context.run_id)
        if rec is not None and rec.start_time:
            return datetime.datetime.fromtimestamp(rec.start_time, tz=datetime.timezone.utc)
    except Exception:
        pass
    return datetime.datetime.now(datetime.timezone.utc)


def _airflow_context(context, step: dict, job_name: str, params: dict,
                     values: Dict[str, Any], keyvals: Dict[tuple, Any], pushed: Optional[Dict[str, Any]] = None,
                     outlet_events: Optional["_OutletEvents"] = None) -> dict:
    """The template / callback context: params, ds, ts, logical_date, run_id, dag, task, ti, macros, var, and the asset
    accessors inlet_events / outlet_events / triggering_asset_events (`triggering_dataset_events`)."""
    partition_key, window = _run_partition(context)
    if window is not None and params.get("logical_date") in (None, ""):
        dt = _parse_logical_date(window.start)            # a time partition: its window start, as Airflow's logical date
    else:
        dt = _logical_date(context, params)
    interval = (_parse_logical_date(window.start), _parse_logical_date(window.end)) if window is not None else (dt, dt)
    ds = dt.strftime("%Y-%m-%d")
    run_id = context.run_id
    task_id = step["id"]
    group = task_id.rpartition(".")[0]

    def xcom_pull(task_ids=None, key="return_value", dag_id=None, run_id=None, include_prior_dates=False, **_ignored):
        other_run = dag_id not in (None, job_name) or run_id not in (None, context.run_id)

        def one(tid):
            tid = str(tid)
            if other_run:
                return _xcom_from_runs(context, dag_id or job_name, tid, key or "return_value", run_id)
            local = _local(tid)
            if local is None and include_prior_dates:
                return _xcom_from_runs(context, job_name, tid, key or "return_value")
            return local

        def _local(tid):
            if tid not in values and group and f"{group}.{tid}" in values:
                tid = f"{group}.{tid}"
            if key in (None, "return_value"):
                return values.get(tid)
            if (tid, key) in keyvals:
                return keyvals[(tid, key)]
            v = values.get(tid)
            return v.get(key) if isinstance(v, dict) else None

        if task_ids is None:
            return None
        if isinstance(task_ids, (list, tuple)):
            return [one(t) for t in task_ids]
        return one(task_ids)

    pushed = pushed if pushed is not None else {}

    def xcom_push(key, value, **_ignored):
        """Airflow's ti.xcom_push: the value becomes this step's output `key` (when it has one)."""
        pushed[str(key)] = value

    try_number = int(getattr(context, "retry_number", 0) or 0) + 1
    ti = _Obj(f"TaskInstance {job_name}.{task_id}", task_id=task_id, dag_id=job_name, run_id=run_id,
              try_number=try_number, map_index=-1, state="running", xcom_pull=xcom_pull, xcom_push=xcom_push)
    inlets = step.get("inlets") or {}
    outlets = step.get("outlets") or {}
    outlet_events = outlet_events if outlet_events is not None else _OutletEvents(outlets)
    triggering = _triggering_events(context)
    return {
        "params": dict(params),
        "logical_date": dt,
        "execution_date": dt,
        "ds": ds,
        "ds_nodash": dt.strftime("%Y%m%d"),
        "ts": dt.isoformat(),
        "ts_nodash": dt.strftime("%Y%m%dT%H%M%S"),
        "run_id": run_id,
        "dag": _Obj(job_name, dag_id=job_name),
        "task": _Obj(task_id, task_id=task_id),
        "dag_run": _Obj(run_id, run_id=run_id, dag_id=job_name, conf=dict(params), logical_date=dt, run_after=dt,
                        data_interval_start=interval[0], data_interval_end=interval[1], start_date=dt, run_type="manual",
                        partition_key=partition_key),
        "task_instance_key_str": f"{job_name}__{task_id}__{dt.strftime('%Y%m%d')}",
        "macros": types.SimpleNamespace(
            ds_add=_ds_add, ds_format=_ds_format, datetime=datetime.datetime, timedelta=datetime.timedelta,
        ),
        "var": types.SimpleNamespace(value=_VarAccessor(False), json=_VarAccessor(True)),
        "ti": ti,
        "task_instance": ti,
        "inlets": [_asset_obj(n, dg.AssetKey.from_user_string(k)) for n, k in inlets.items()],
        "outlets": [_asset_obj(n, dg.AssetKey.from_user_string(k)) for n, k in outlets.items()],
        "inlet_events": _InletEvents(context, inlets),
        "outlet_events": outlet_events,
        "triggering_asset_events": triggering,
        "triggering_dataset_events": triggering,
    }


# ---------------------------------------------------------------------------------------------
# assets: outlets, inlet / triggering events, XComs of other runs
# ---------------------------------------------------------------------------------------------

INLET_EVENTS_LIMIT = 100                                 # newest materializations `inlet_events[asset]` returns
XCOM_RUNS_LIMIT = 50                                     # runs a cross-run xcom_pull looks back through
XCOM_METADATA_LIMIT = 65536                              # bytes of JSON kept as a step's `task/outputs` metadata


def _asset_map(v, what: str) -> Optional[Dict[str, str]]:
    """`inlets` / `outlets`: a list of asset keys ('a/b'), or {Airflow asset name or uri: asset key}."""
    if v is None:
        return None
    if isinstance(v, str):
        v = v.split(",")
    if isinstance(v, (list, tuple)):
        v = {str(x).strip(): str(x).strip() for x in v if str(x).strip()}
    if not isinstance(v, dict):
        raise ValueError(f"{what} must be a list of asset keys, or a mapping of Airflow asset name / uri -> asset key")
    out = {}
    for name, key in v.items():
        key = str(name if key is None else key).strip()
        if not key:
            raise ValueError(f"{what}: {name!r} needs an asset key")
        out[str(name).strip()] = key
    return out


def _ref_names(ref) -> List[str]:
    """What an Airflow asset reference is looked up by: a string itself, an AssetKey its key, an Asset / Dataset its uri and name."""
    if isinstance(ref, str):
        return [ref.strip()]
    if isinstance(ref, dg.AssetKey):
        return [ref.to_user_string()]
    names = [str(getattr(ref, a)) for a in ("uri", "name") if getattr(ref, a, None)]
    return names or [str(ref)]


def _resolve_asset(ref, declared: Dict[str, str], what: str, strict: bool):
    """-> (Airflow name, AssetKey) of a declared inlet / outlet, matched by Airflow name / uri or by asset key.
    Not strict: a string or AssetKey that is not declared is taken as an asset key itself."""
    names = _ref_names(ref)
    for n in names:
        if n in declared:
            return n, dg.AssetKey.from_user_string(declared[n])
        for airflow_name, key in declared.items():
            if key == n:
                return airflow_name, dg.AssetKey.from_user_string(key)
    if strict or not isinstance(ref, (str, dg.AssetKey)):
        raise KeyError(f"{names[0]!r} is not one of this step's {what} {sorted(declared)}")
    return names[0], dg.AssetKey.from_user_string(names[0])


def _md_python(md) -> dict:
    """Dagster metadata -> plain values (a MetadataValue's `.value`)."""
    return {k: getattr(v, "value", v) for k, v in (md or {}).items()}


def _jsonable(v):
    return json.loads(json.dumps(v, default=str))


def _md_value(v):
    """An Airflow `extra` value -> Dagster metadata."""
    if v is None:
        return dg.MetadataValue.null()
    if isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, (dict, list, tuple)):
        return dg.MetadataValue.json(_jsonable(v))
    return str(v)


def _asset_obj(name: str, key) -> "_Obj":
    return _Obj(f"Asset(uri={name!r})", uri=name, name=name, key=key, asset_key=key.to_user_string())


def _event_obj(instance, record, asset, runs: Dict[str, Optional[str]]) -> "_Obj":
    """An asset materialization as Airflow's AssetEvent / DatasetEvent: `.extra` (its metadata), `.timestamp`,
    `.source_run_id`, `.source_dag_id` (the run's job), `.source_task_id`, `.partition_key`."""
    entry = record.event_log_entry
    mat = entry.asset_materialization
    md = _md_python(mat.metadata if mat else {})
    rid = entry.run_id
    if rid not in runs:
        try:
            run = instance.get_run_by_id(rid)
        except Exception:
            run = None
        runs[rid] = run.job_name if run is not None else None
    return _Obj(
        f"AssetEvent({asset.uri!r}, run {rid})",
        extra={k: v for k, v in md.items() if k not in _ALL_KEYS and not k.startswith(("airflow/", "dagster/"))},
        timestamp=datetime.datetime.fromtimestamp(entry.timestamp, tz=datetime.timezone.utc),
        source_run_id=rid, source_dag_id=runs[rid], source_task_id=_key_get(md, TASK_ID_KEY) or entry.step_key,
        source_map_index=-1, partition_key=getattr(mat, "partition", None), storage_id=record.storage_id,
        asset=asset, dataset=asset, uri=asset.uri,
    )


class _AssetEvents(dict):
    """{asset: [events]}, also looked up by an Asset / Dataset, its uri or name, or an asset key."""

    def __getitem__(self, ref):
        if dict.__contains__(self, ref):
            return dict.__getitem__(self, ref)
        names = set(_ref_names(ref))
        for asset, events in self.items():
            if names & {asset.uri, asset.asset_key}:
                return events
        raise KeyError(ref)

    def __contains__(self, ref):
        try:
            self[ref]
            return True
        except KeyError:
            return False


class _InletEvents:
    """Airflow's `inlet_events[asset]`: the asset's materializations, oldest first (the newest `INLET_EVENTS_LIMIT`)."""

    def __init__(self, context, declared: Dict[str, str]):
        self._context, self._declared, self._cache, self._runs = context, declared, {}, {}

    def __getitem__(self, ref):
        name, key = _resolve_asset(ref, self._declared, "inlets", strict=False)
        ks = key.to_user_string()
        if ks not in self._cache:
            inst = self._context.instance
            records = inst.fetch_materializations(key, limit=INLET_EVENTS_LIMIT).records   # newest first
            asset = _asset_obj(name, key)
            self._cache[ks] = [_event_obj(inst, r, asset, self._runs) for r in reversed(records)]
        return self._cache[ks]


class _OutletEvents:
    """Airflow's `outlet_events[asset]`: `.extra` (a dict) becomes the metadata of that outlet's materialization."""

    def __init__(self, declared: Dict[str, str]):
        self._declared, self.events = declared, {}

    def __getitem__(self, ref):
        if not self._declared:
            raise KeyError("this step declares no `outlets`")
        name, key = _resolve_asset(ref, self._declared, "outlets", strict=True)
        ks = key.to_user_string()
        if ks not in self.events:
            self.events[ks] = _Obj(f"OutletEventAccessor({name!r})", extra={}, key=key, asset=_asset_obj(name, key))
        return self.events[ks]


def _triggering_events(context) -> "_AssetEvents":
    """The materializations that triggered this run (`asset_to_job_trigger_sensor` names them in a run tag); empty
    for a run started any other way (as Airflow's is for a manual run)."""
    out = _AssetEvents()
    try:
        raw = _key_get(context.run.tags, TRIGGER_EVENTS_TAG)
        ids = json.loads(raw) if raw else {}
    except Exception:
        return out
    inst, runs = context.instance, {}
    for ks, storage_ids in (ids or {}).items():
        key = dg.AssetKey.from_user_string(ks)
        sids = [int(x) for x in storage_ids]
        records = inst.fetch_materializations(dg.AssetRecordsFilter(asset_key=key, storage_ids=sids), limit=len(sids)).records
        asset = _asset_obj(ks, key)
        out[asset] = [_event_obj(inst, r, asset, runs) for r in sorted(records, key=lambda r: r.storage_id)]
    return out


def _outlet_materializations(step: dict, outlet_events: "_OutletEvents") -> List["dg.AssetMaterialization"]:
    """One materialization per outlet when the step succeeds, with what the callable put in `outlet_events[...].extra`."""
    out, seen = [], set()
    for name, ks in (step.get("outlets") or {}).items():
        key = dg.AssetKey.from_user_string(ks)
        if key in seen:
            continue
        seen.add(key)
        ev = outlet_events.events.get(key.to_user_string())
        md = {str(k): _md_value(v) for k, v in dict(getattr(ev, "extra", None) or {}).items()}
        md[TASK_ID_KEY] = step["id"]
        if name != ks:
            md[TASK_OUTLET_URI_KEY] = name
        out.append(dg.AssetMaterialization(asset_key=key, metadata=_with_legacy(md)))
    return out


def _xcom_record(value, pushed: Optional[dict], mapping: Optional[dict]) -> Optional[dict]:
    """The step's XComs as JSON for its `task/outputs` metadata ({key: value}, `return_value` included), so a later run
    (`xcom_pull(dag_id=..., include_prior_dates=True)`) can read them. Values that aren't JSON are left out."""
    data = {}
    for k, v in [*(pushed or {}).items(), *(mapping or {}).items(), ("return_value", value)]:
        try:
            data[str(k)] = json.loads(json.dumps(v))
        except (TypeError, ValueError):
            continue
    text = json.dumps(data)
    return data if len(text.encode("utf-8")) <= XCOM_METADATA_LIMIT else None


def _xcom_from_runs(context, dag_id: str, task_id: str, key: str, run_id: Optional[str] = None) -> Any:
    """An XCom of another run: `run_id`'s, else the newest earlier run of job `dag_id` where task `task_id` recorded
    `key` (a task_graph_job step records its XComs as `task/outputs` metadata, and under the older name
    `airflow/xcom`). None when there is none."""
    inst = context.instance
    if run_id:
        run_ids = [str(run_id)]
    else:
        runs = inst.get_runs(dg.RunsFilter(job_name=dag_id), limit=XCOM_RUNS_LIMIT)
        run_ids = [r.run_id for r in runs if r.run_id != context.run_id]
    for rid in run_ids:
        for rec in inst.get_records_for_run(rid, of_type=dg.DagsterEventType.STEP_OUTPUT).records:
            md = _md_python(getattr(rec.event_log_entry.dagster_event.event_specific_data, "metadata", None))
            if _key_get(md, TASK_ID_KEY) != task_id:
                continue
            data = _key_get(md, TASK_OUTPUTS_KEY)
            if isinstance(data, dict) and key in data:
                return data[key]
    return None


def _command_from_callable(step: dict, actx) -> str:
    """BashOperator(bash_command=<callable>): Airflow renders a callable template field as
    `value(context=<task context>, jinja_env=<jinja Environment>)` and runs what it returns, not rendered again."""
    import jinja2

    sid = step["id"]
    try:
        fn = _load_callable(step["command_callable"])
    except Exception as e:
        raise dg.Failure(description=f"step {sid!r}: cannot import command_callable {step['command_callable']!r}: {type(e).__name__}: {e}") from e
    ctx = actx() if actx is not None else {}
    offer = {"context": ctx, "jinja_env": jinja2.Environment(undefined=jinja2.StrictUndefined, keep_trailing_newline=True)}
    try:
        sig = inspect.signature(fn)
        takes_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        kwargs = offer if takes_kw else {k: v for k, v in offer.items() if k in sig.parameters}
    except (TypeError, ValueError):
        kwargs = offer
    command = fn(**kwargs)
    if command is None:
        raise dg.Failure(description=f"step {sid!r}: command_callable returned None (Airflow fails running a None bash_command)")
    return str(command)


def _render(text: str, ctx: dict, step_id: str) -> str:
    import jinja2

    env = jinja2.Environment(undefined=jinja2.StrictUndefined, keep_trailing_newline=True)
    try:
        return env.from_string(text).render(**ctx)
    except Exception as e:
        raise dg.Failure(description=f"step {step_id!r}: render_template failed: {type(e).__name__}: {e}") from e


def _render_deep(value: Any, ctx: dict, step_id: str) -> Any:
    if isinstance(value, str):
        return _render(value, ctx, step_id)
    if isinstance(value, dict):
        return {k: _render_deep(v, ctx, step_id) for k, v in value.items()}
    if isinstance(value, list):
        return [_render_deep(v, ctx, step_id) for v in value]
    return value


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


_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _run_command(step: dict, base_dir: str, params: dict, upstream: Dict[str, Any], context,
                 extra_env: Optional[Dict[str, str]] = None, actx=None) -> Optional[str]:
    """`bash -c` the step's command; returns the last non-empty stdout line (BashOperator XCom)."""
    if step.get("command_callable"):
        command = _command_from_callable(step, actx)
    elif step.get("command_file"):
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
    if step.get("render_template") and not step.get("command_callable"):
        command = _render(command, actx(), step["id"])
    bash = _find_bash()
    if not bash:
        raise dg.Failure(description=f"step {step['id']!r}: bash was not found (on Windows, install Git for Windows).")

    env = dict(os.environ)
    for name, value in (params or {}).items():
        env[f"PARAM_{_safe(name).upper()}"] = _env_value(value)
    env["PARAMS_JSON"] = _env_value(params or {})
    partition_key = _run_partition(context)[0]
    if partition_key is not None:
        env["PARTITION_KEY"] = partition_key
    for up_id, value in upstream.items():
        if value is not None:  # unset when the upstream produced no value
            env[f"UPSTREAM_{_safe(up_id).upper()}"] = _env_value(value)
    env.update(extra_env or {})
    step_env = {k: str(v) for k, v in (step.get("env") or {}).items()}
    if step.get("render_template"):                       # BashOperator renders `env` too (a template field)
        step_env = {k: _render(v, actx(), step["id"]) for k, v in step_env.items()}
    env.update(step_env)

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


def _run_python(step: dict, params: dict, upstream: Dict[str, Any], context,
                mapped: Optional[Dict[str, Any]] = None, actx=None, show_loggers=()) -> Any:
    fn = _load_callable(step["callable_path"])
    call_kwargs = dict(step.get("kwargs") or {})
    if step.get("render_template"):
        call_kwargs = _render_deep(call_kwargs, actx(), step["id"])
    try:
        sig = inspect.signature(fn).parameters
        var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.values())
        names = set(sig)
    except (TypeError, ValueError):  # builtins without a signature
        var_kw, names = False, set()
    if mapped is not None:  # `inputs`: exactly the mapped upstreams, under the given names
        call_kwargs.update(mapped)
    else:
        for up_id, value in upstream.items():
            name = _safe(up_id)
            if var_kw or name in names:
                call_kwargs[name] = value
    if var_kw or "params" in names:
        call_kwargs.setdefault("params", dict(params or {}))
    if actx is not None and (var_kw or names & AIRFLOW_CONTEXT_KEYS):
        for name, v in actx().items():                    # like Airflow: context keys the callable names, all for **kwargs
            if var_kw or name in names:
                call_kwargs.setdefault(name, v)
    for name, key in (step.get("resources") or {}).items():   # connections, as the objects Dagster made
        call_kwargs[name] = _connection_object(context, key)
    context.log.info(f"[{step['id']}] calling {step['callable_path']}({sorted(call_kwargs)})")
    try:
        with _showing_loggers(show_loggers):
            # in the step's own context, so `OpExecutionContext.get()` works in the function with a time limit too
            return _run_with_timeout(contextvars.copy_context().run, step.get("execution_timeout_seconds"), fn, **call_kwargs)
    except Exception as e:
        if type(e).__name__ in _SKIP_EXCEPTION_NAMES:
            raise _Skipped(str(e) or type(e).__name__) from e
        raise


class _StdoutHandler(logging.Handler):
    """Writes each record to whatever sys.stdout is at emit time (the step's captured compute log)."""

    def emit(self, record):
        try:
            sys.stdout.write(self.format(record) + "\n")
            sys.stdout.flush()
        except Exception:
            self.handleError(record)


class _showing_loggers:
    """While a python step runs, records of the named Python loggers (INFO and up) go to the step's stdout, the way
    a scheduler's task log shows them. Python drops INFO records of an unconfigured logger, so its level is lowered to
    INFO for the call when it would drop them; both the handler and the level are put back afterwards."""

    def __init__(self, names):
        self.names = [n for n in (names or ()) if n]
        self.saved = []

    def __enter__(self):
        for name in self.names:
            logger = logging.getLogger(name)
            handler = _StdoutHandler(logging.INFO)
            handler.setFormatter(logging.Formatter("%(levelname)s - %(message)s"))
            level = logger.level
            if logger.getEffectiveLevel() > logging.INFO:
                logger.setLevel(logging.INFO)
            logger.addHandler(handler)
            self.saved.append((logger, handler, level))
        return self

    def __exit__(self, *exc):
        for logger, handler, level in reversed(self.saved):
            logger.removeHandler(handler)
            logger.setLevel(level)
        self.saved = []
        return False


AIRFLOW_CONTEXT_KEYS = frozenset({
    "params", "logical_date", "execution_date", "ds", "ds_nodash", "ts", "ts_nodash", "run_id", "dag", "task", "dag_run",
    "task_instance_key_str", "macros", "var", "ti", "task_instance", "inlets", "outlets", "inlet_events", "outlet_events",
    "triggering_asset_events", "triggering_dataset_events",
})


def _run_mapped(step: dict, lists: Dict[str, list], run_one, context) -> list:
    """`expand`: one call per combination of the mapped lists (Airflow's cross product), in order; the step's value is
    the list of their values. An instance that skips is left out; when every one skips (or a list is empty) the step skips."""
    combos = [dict(zip(lists, c)) for c in itertools.product(*lists.values())]
    if not combos:
        raise _Skipped("expand: nothing to map over (an empty list)")
    results = []
    for i, combo in enumerate(combos):
        try:
            results.append(run_one(i, combo))
        except _Skipped as s:
            context.log.info(f"[{step['id']}] mapped instance {i} skipped: {s}")
    if not results:
        raise _Skipped(f"every one of the {len(combos)} mapped instance(s) skipped")
    return results


def _normalize_branch(step: dict, ret: Any, children: List[str]) -> List[str]:
    """A branch callable's return (task id, list of ids, or None) -> the followed child ids."""
    if ret is None:
        return []
    if isinstance(ret, str):
        chosen = [ret]
    elif isinstance(ret, (list, tuple, set)):
        chosen = list(ret)
    else:
        raise dg.Failure(
            description=f"branch step {step['id']!r} must return a task id, a list of task ids or None; got {type(ret).__name__}"
        )
    group = step["id"].rpartition(".")[0]
    out: List[str] = []
    for x in chosen:
        x = str(x).strip()
        full = x if x in children else (f"{group}.{x}" if group and f"{group}.{x}" in children else None)
        if full is None:
            raise dg.Failure(
                description=(
                    f"branch step {step['id']!r} returned {x!r}, which is not one of its direct "
                    f"downstream steps {children}"
                )
            )
        if full not in out:
            out.append(full)
    return out


def _as_mapping(step: dict, value: Any) -> dict:
    """A step with `outputs` / `multiple_outputs`: its value must be a dict (a command's last stdout
    line is parsed as a JSON object)."""
    if step["type"] == "command" and isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError as e:
            raise dg.Failure(
                description=f"step {step['id']!r} has outputs, but its last stdout line is not JSON: {value[:200]!r}"
            ) from e
    if not isinstance(value, dict):
        raise dg.Failure(
            description=f"step {step['id']!r} has outputs, so it must return a dict; got {type(value).__name__}"
        )
    return value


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


def _fire_callbacks(context, step: dict, kind: str, cb_ctx: dict) -> None:
    """Call each callback in order; one that raises is logged and doesn't change the step result."""
    for path in step.get(kind) or []:
        try:
            _load_callable(path)(cb_ctx)
        except Exception as e:
            context.log.warning(f"[{step['id']}] {kind} {path} raised {type(e).__name__}: {e} (ignored)")


# ---------------------------------------------------------------------------------------------
# component steps: any asset component of the project or the library, run as a step of the job
# ---------------------------------------------------------------------------------------------


def _step_component(step: dict, attributes: Optional[dict] = None):
    """The component a step names, with `attributes`. Its asset name is the step's when none is given."""
    module, _, name = step["component"].rpartition(".")
    try:
        cls = getattr(importlib.import_module(module), name)
    except (ImportError, AttributeError) as e:
        raise ValueError(f"step {step['id']!r}: component {step['component']!r} can't be loaded: {e}") from e
    given = dict(step.get("attributes") or {} if attributes is None else attributes)
    fields = getattr(cls, "model_fields", {})
    for field in ("asset_name", "asset_key"):
        if field in fields and field not in given:
            given[field] = _flat_name(step["id"])
    if step.get("execution_timeout_seconds") and "timeout_seconds" in fields:
        given.setdefault("timeout_seconds", int(step["execution_timeout_seconds"]))
    try:
        return cls(**given)
    except Exception as e:
        raise ValueError(f"step {step['id']!r}: {name}: {e}") from e


def _component_asset(step: dict, component, load_context) -> "dg.AssetsDefinition":
    """The one asset that component makes."""
    made = [a for a in (component.build_defs(load_context).assets or []) if isinstance(a, dg.AssetsDefinition) and a.is_executable]
    if len(made) != 1 or not isinstance(made[0].node_def, dg.OpDefinition) or not hasattr(made[0].op.compute_fn, "decorated_fn"):
        raise ValueError(f"step {step['id']!r}: {step['component']} can't be a step: it has to make exactly one asset with one function")
    return made[0]


class _ComponentContext(dg.AssetExecutionContext):
    """The step's context as the component's asset expects it: that asset, in this step of this run."""

    def __init__(self, op_execution_context, asset):
        super().__init__(op_execution_context=op_execution_context)
        self._step_asset = asset
        self._step_metadata: Dict[str, Any] = {}
        self._step_partition, self._step_window = _run_partition(op_execution_context)

    @property
    def assets_def(self):
        return self._step_asset

    @property
    def asset_key(self):
        return self._step_asset.key

    @property
    def selected_asset_keys(self):
        return {self._step_asset.key}

    @property
    def has_partition_key(self) -> bool:
        return self._step_partition is not None

    @property
    def has_partition_key_range(self) -> bool:
        return self._step_partition is not None

    @property
    def partition_key(self) -> str:
        if self._step_partition is None:
            raise dg.DagsterInvariantViolationError("This run has no partition.")
        return self._step_partition

    @property
    def partition_keys(self):
        return [self.partition_key]

    @property
    def partition_key_range(self):
        return dg.PartitionKeyRange(self.partition_key, self.partition_key)

    @property
    def partition_time_window(self):
        if self._step_window is None:
            raise dg.DagsterInvariantViolationError("This run has no time partition.")
        return self._step_window

    def add_output_metadata(self, metadata, output_name=None, mapping_key=None):
        self._step_metadata.update(metadata)

    def add_asset_metadata(self, metadata, asset_key=None, partition_key=None):
        self._step_metadata.update(metadata)


def _run_component(step: dict, asset_of, context, given: Dict[str, Any], actx, map_index: Optional[int] = None) -> Any:
    """Run the component's asset here. The step's value is what the asset returns, or its `return_value` metadata, or else its
    metadata as a dict. An asset that gives no result (a closed run window) skips the step."""
    attributes = dict(step.get("attributes") or {})
    fields = getattr(type(_step_component(step)), "model_fields", {})
    attributes.update({k: v for k, v in given.items() if k in fields})
    if step.get("render_template"):
        attributes = _render_deep(attributes, actx(), step["id"])
    if map_index is not None and "k8s_job_name" in fields and not attributes.get("k8s_job_name"):
        attributes["k8s_job_name"] = f"{re.sub(r'[^a-z0-9-]+', '-', step['id'].lower()).strip('-')[:35]}-{context.run_id[:8]}-{map_index}"
    asset = asset_of(_step_component(step, attributes))
    fn = asset.op.compute_fn
    call = {name: given[name] for name in asset.op.ins if name in given}
    # `deps` only order assets on the map (Nothing inputs): inside a job there is nothing to load for them.
    missing = [i.name for i in asset.op.input_defs if i.name not in given and not i.has_default_value and not i.dagster_type.is_nothing]
    if missing:
        raise dg.Failure(description=f"step {step['id']!r}: {step['component']} reads {missing}: name the step(s) in `inputs`")
    own = _ComponentContext(context, asset)
    args = [own] if fn.has_context_arg() else []
    if fn.has_config_arg():
        config = fn.get_config_arg()
        call[config.name] = config.annotation()
    context.log.info(f"[{step['id']}] running {step['component']}")
    try:
        result = fn.decorated_fn(*args, **call)
        results = list(result) if inspect.isgenerator(result) else [result]
    except Exception as e:
        if type(e).__name__ in _SKIP_EXCEPTION_NAMES:
            raise _Skipped(str(e) or type(e).__name__) from e
        raise
    value, metadata = None, dict(own._step_metadata)
    finished = not inspect.isgenerator(result)
    checks: List[Any] = []
    for r in results:
        if isinstance(r, dg.AssetCheckResult):
            checks.append(r)
        elif isinstance(r, (dg.MaterializeResult, dg.Output)):
            finished = True
            metadata.update(r.metadata or {})
            checks.extend(getattr(r, "check_results", None) or [])
            if r.value is not None and getattr(r.value, "__name__", "") != "NoValueSentinel":
                value = r.value
        elif r is not None:
            finished = True
            value = r
    for check in checks:
        if not check.passed and check.severity == dg.AssetCheckSeverity.ERROR:
            raise dg.Failure(description=f"step {step['id']!r}: the check {check.check_name or ''} didn't pass: {check.description or ''}")
    if not finished:
        raise _Skipped("the component gave no result")
    plain = {k: _plain_metadata(v) for k, v in metadata.items()}
    if plain:
        context.log.info(f"[{step['id']}] {json.dumps(plain, default=str)[:2000]}")
    if value is None:
        value = plain.get("return_value", plain or None)
    return value


def _plain_metadata(v: Any) -> Any:
    return getattr(v, "value", v) if isinstance(v, dg.MetadataValue) else v


def _make_op(step: dict, def_name: str, plan: dict, mixed: bool, base_dir: str, job_name: str):
    """One op for `step`, with inputs / outputs as `_plan` wired them.

    default mode (every rule all_success): inputs are the upstream values themselves, so a
    skipped upstream (no value) makes Dagster skip this step, a failed one keeps it from running.
    mixed mode (some non-default rule): every op yields an outcome envelope {state, value} as its
    last act, also when it fails (on its final attempt), and evaluates its own trigger rule from its
    upstreams'. Only when some step must run after a failure does the executor also run a step once
    its inputs exist (see `_mixed_executor`); otherwise Dagster's default keeps every step with a
    failed upstream from starting, which is `upstream_failed` for the remaining rules.
    """
    sid = step["id"]
    wiring = plan["wiring"][sid]
    deps = plan["deps"][sid]
    keys = plan["keys"][sid]
    is_branch = sid in plan["branches"]
    children = plan["consumers"][sid] if is_branch else []
    refs = plan["refs"].get(sid)
    expand_refs = plan.get("expand_refs", {}).get(sid) or {}
    tag_envelopes = any(src[0] == sid for src in plan["fan_in_sources"])  # feeds a fan-in: say who we are

    ins = {name: dg.In(dg.Any) for name, _srcs, _fan in wiring}
    if mixed:
        outs = {"result": dg.Out(dg.Any, is_required=False, description="Outcome {state, value}")}
    else:
        outs = {
            "result": dg.Out(dg.Any, is_required=False, description="The step's value"),
            "state": dg.Out(dg.Nothing, is_required=False, description="Emitted when the step skips"),
        }
    for k in keys:
        outs[k] = dg.Out(dg.Any, is_required=False, description=f"Key {k!r} of the returned dict")
    for c in children:
        outs[f"to_{_flat_name(c)}"] = dg.Out(dg.Any, is_required=False, description=f"Emitted when the branch follows {c}")
        if mixed:
            outs[f"skip_{_flat_name(c)}"] = dg.Out(
                dg.Any, is_required=False, description=f"Emitted when the branch does not follow {c}"
            )
    component_keys: set = set()
    if step["type"] == "component":
        # Built here too, so that a wrong setting shows when the project loads, and the job asks for the connections it uses.
        def asset_of(component):
            return _component_asset(step, component, plan.get("load_context"))
        component_keys = set(asset_of(_step_component(step)).op.required_resource_keys) - {"io_manager"}
    retry_policy = None
    if step["retries"]:
        retry_policy = dg.RetryPolicy(
            max_retries=step["retries"],
            delay=step["retry_delay_seconds"] if step.get("retry_delay_seconds") is not None else 1,
            backoff=_RETRY_BACKOFFS[step["retry_backoff"]],
        )
    tags = {**_with_legacy({TASK_ID_KEY: sid, TASK_TRIGGER_RULE_TAG: step["trigger_rule"]}), **(step.get("op_tags") or {})}
    if is_branch:
        tags.update(_with_legacy({TASK_BRANCH_TAG: "true"}))
    if plan.get("fan_in_hook") and any(fan for _n, _s, fan in wiring):
        tags[FAN_IN_TAG] = "true"  # only in jobs that use the readiness hook (see _ensure_fan_in_readiness)

    def _execute(context, values: Dict[str, Any], keyvals: Dict[tuple, Any]):
        params = getattr(context.resources, PARAMS_RESOURCE_KEY, None) or {}
        cache: Dict[str, dict] = {}
        pushed: Dict[str, Any] = {}                       # ti.xcom_push(key, value) during this attempt
        outlet_events = _OutletEvents(step.get("outlets") or {})

        def actx() -> dict:
            if "ctx" not in cache:
                cache["ctx"] = _airflow_context(context, step, job_name, params, values, keyvals, pushed, outlet_events)
            return cache["ctx"]

        def callbacks(kind: str, state: str, exc: Optional[BaseException] = None):
            if not step.get(kind):
                return
            ctx = dict(actx())
            base_ti = ctx["ti"]
            ti = _Obj(str(base_ti), **{k: v for k, v in vars(base_ti).items() if not k.startswith("_")})
            ti.state = state
            ctx["ti"] = ctx["task_instance"] = ti
            if exc is not None:
                ctx["exception"] = exc
            _fire_callbacks(context, step, kind, ctx)

        mapped = None
        if refs is not None:
            mapped = {p: (keyvals.get((u, k)) if k else values.get(u)) for p, (u, k) in refs.items()}

        callbacks("on_execute_callback", "running")
        try:
            if step["type"] == "command":
                extra = {}
                for p_, v_ in (mapped or {}).items():
                    if v_ is None:
                        continue
                    extra[f"UPSTREAM_{_safe(p_).upper()}"] = _env_value(v_)
                    if _ENV_NAME.match(p_):              # also under its own name: Airflow's env={"NAME": XComArg}
                        extra[p_] = _env_value(v_)
                if step.get("airflow_context_env"):
                    c = actx()
                    extra.update({
                        "AIRFLOW_CTX_DAG_ID": job_name,
                        "AIRFLOW_CTX_TASK_ID": sid,
                        "AIRFLOW_CTX_LOGICAL_DATE": c["ts"],
                        "AIRFLOW_CTX_TRY_NUMBER": str(c["ti"].try_number),
                        "AIRFLOW_CTX_DAG_RUN_ID": str(context.run_id),
                    })
                if step.get("expand"):
                    def run_one(i, combo):
                        actx()["ti"].map_index = i
                        s2, env2 = dict(step), dict(extra)
                        for k_, v_ in combo.items():
                            if k_ == "command":
                                s2["command"] = str(v_)
                            elif k_ == "env":
                                env2.update({str(a): _env_value(b) for a, b in (v_ or {}).items()})
                            else:
                                env2[k_] = _env_value(v_)
                        return _run_command(s2, base_dir, params, values, context, env2, actx)
                    value = _run_mapped(step, _expand_lists(values, keyvals), run_one, context)
                else:
                    value = _run_command(step, base_dir, params, values, context, extra, actx)
            elif step["type"] == "component":
                given = dict(mapped or {}) if mapped is not None else {_safe(u): v for u, v in values.items()}
                if step.get("expand"):
                    def run_one(i, combo):
                        actx()["ti"].map_index = i
                        return _run_component(step, asset_of, context, {**given, **combo}, actx, i)
                    value = _run_mapped(step, _expand_lists(values, keyvals), run_one, context)
                else:
                    value = _run_component(step, asset_of, context, given, actx)
            elif step.get("expand"):
                def run_one(i, combo):
                    actx()["ti"].map_index = i
                    s2 = dict(step, kwargs={**(step.get("kwargs") or {}), **combo})
                    return _run_python(s2, params, values, context, mapped, actx, plan.get("show_loggers", ()))
                value = _run_mapped(step, _expand_lists(values, keyvals), run_one, context)
            else:
                value = _run_python(step, params, values, context, mapped, actx, plan.get("show_loggers", ()))
            followed: List[str] = []
            mapping: Dict[str, Any] = {}
            if is_branch:
                followed = _normalize_branch(step, value, children)   # the value stays what the callable returned
            elif keys or step.get("outputs") or step.get("multiple_outputs"):
                try:
                    value = _as_mapping(step, value)
                    returned = value
                except dg.Failure:
                    if not pushed:
                        raise
                    returned = {}                         # a plain return plus pushed keys: the keys come from xcom_push
                mapping = {**pushed, **returned}          # Airflow pushes the returned dict's keys last
                missing = [k for k in keys if k not in mapping]
                if missing:
                    raise dg.Failure(description=f"step {sid!r}: the returned dict (or ti.xcom_push) has no key(s) {missing}")
        except _Skipped:
            raise
        except Exception as e:
            if context.retry_number < step["retries"]:
                callbacks("on_retry_callback", "up_for_retry", e)
                wait = _airflow_retry_wait(step, job_name, run_id_of(context), context.retry_number + 1)
                if wait is not None:
                    context.log.info(f"[{sid}] up for retry in {wait:g} s (attempt {context.retry_number + 1} of {step['retries'] + 1})")
                    raise dg.RetryRequested(max_retries=step["retries"], seconds_to_wait=wait) from e
            else:
                callbacks("on_failure_callback", "failed", e)
            raise
        callbacks("on_success_callback", "success")
        return value, followed, mapping, dict(pushed), _outlet_materializations(step, outlet_events)

    def _expand_lists(values: Dict[str, Any], keyvals: Dict[tuple, Any]) -> Dict[str, list]:
        lists = {}
        for p_, v_ in step["expand"].items():
            if isinstance(v_, str):                       # an upstream's value
                u, k = expand_refs[p_]
                v_ = keyvals.get((u, k)) if k else values.get(u)
                if v_ is None:
                    raise _Skipped(f"expand {p_!r}: upstream {u!r} produced no value")
                if isinstance(v_, str):                   # a command's last stdout line: a JSON list
                    try:
                        v_ = json.loads(v_)
                    except ValueError:
                        pass
                if not isinstance(v_, (list, tuple)):
                    raise dg.Failure(description=f"step {sid!r}: expand {p_!r} needs a list from {u!r}; got {type(v_).__name__}")
            lists[p_] = list(v_)
        return lists

    def _envelope(state: str, value: Any = None, key: Optional[str] = None, **extra) -> dict:
        env = {"state": state, "value": value, **extra}
        if tag_envelopes:
            env["id"] = sid
            if key is not None:
                env["key"] = key
        return env

    def _success_metadata(value, followed=None, pushed=None, mapping=None):
        md = {TASK_STATE_KEY: "success", "value": _preview(value), TASK_ID_KEY: sid}
        xcom = _xcom_record(value, pushed, mapping)
        if xcom is not None:
            md[TASK_OUTPUTS_KEY] = dg.MetadataValue.json(xcom)
        if is_branch:
            md[TASK_BRANCH_FOLLOWED_KEY] = dg.MetadataValue.json(followed or [])
        if pushed:
            md[TASK_OUTPUTS_PUSHED_KEY] = dg.MetadataValue.json({k: _preview(v) for k, v in pushed.items()})
        return _with_legacy(md)

    @dg.op(
        name=def_name,
        ins=ins,
        out=outs,
        retry_policy=retry_policy,
        tags=tags,
        description=step.get("description") or f"Airflow task {sid}",
        required_resource_keys={PARAMS_RESOURCE_KEY, *(step.get("resources") or {}).values(), *component_keys},
        pool=step.get("pool"),
    )
    def _step_op(context, **inputs):
        if not mixed:
            values: Dict[str, Any] = {}
            keyvals: Dict[tuple, Any] = {}
            for name, srcs, _fan in wiring:
                u, _port, k = srcs[0]
                if k is None:
                    values[u] = inputs[name]
                else:
                    keyvals[(u, k)] = inputs[name]
            try:
                value, followed, mapping, pushed, mats = _execute(context, values, keyvals)
            except _Skipped as s:
                context.log.info(f"[{sid}] skipped: {s}")
                yield dg.Output(None, "state", metadata=_with_legacy({TASK_STATE_KEY: "skipped", "reason": str(s), **s.metadata}))
                return
            except Exception as e:
                if not (step.get("teardown") and context.retry_number >= step["retries"]):
                    raise
                context.log.error(f"[{sid}] teardown failed (the run doesn't fail for it, as in Airflow): {type(e).__name__}: {e}")
                yield dg.Output(None, "state", metadata=_with_legacy({TASK_STATE_KEY: "failed", "error": str(e)[:2000]}))
                return
            yield from mats
            if is_branch:
                for c in followed:
                    yield dg.Output(value, f"to_{_flat_name(c)}")
            for k in keys:
                yield dg.Output(mapping[k], k)
            yield dg.Output(value, "result", metadata=_success_metadata(value, followed, pushed, mapping))
            return

        envs: Dict[tuple, dict] = {}
        fan_in_ids = set()
        for name, srcs, fan in wiring:
            if fan:
                fan_in_ids |= {u for u, _p, k in srcs if k is None and not _p.startswith("skip_")}
                for env in inputs[name] or []:
                    if isinstance(env, dict) and "id" in env and not env.get("marker"):
                        envs[(env["id"], env.get("key"))] = env
            else:
                u, _port, k = srcs[0]
                envs[(u, k)] = inputs[name] or {}
        # a fan-in upstream that is missing was skipped by Dagster (a branch didn't follow it)
        states = {
            u: (envs[(u, None)].get("state", "failed") if (u, None) in envs else ("skipped" if u in fan_in_ids else "failed"))
            for u in deps
        }

        def _all_outputs(state: str, md: dict, **extra):
            for c in children:
                yield dg.Output(_envelope(state, None, **extra), f"to_{_flat_name(c)}")
            for k in keys:
                yield dg.Output(_envelope(state, None, key=k, **extra), k)
            yield dg.Output(_envelope(state, None, **extra), "result", metadata=_with_legacy({**md, TASK_ID_KEY: sid}))

        decision = _decide(step["trigger_rule"], states)
        if decision != "run":
            context.log.info(f"[{sid}] not run ({decision}); trigger_rule={step['trigger_rule']}, upstream={states}")
            yield from _all_outputs(decision, {TASK_STATE_KEY: decision, "upstream_states": dg.MetadataValue.json(states)})
            return
        # upstreams that produced no value (skipped / failed / not run) pass None
        values = {u: (envs.get((u, None), {}).get("value") if states[u] == "success" else None) for u in deps}
        keyvals = {
            (u, k): (env.get("value") if env.get("state") == "success" else None)
            for (u, k), env in envs.items() if k is not None
        }
        try:
            value, followed, mapping, pushed, mats = _execute(context, values, keyvals)
        except _Skipped as s:
            context.log.info(f"[{sid}] skipped: {s}")
            yield from _all_outputs("skipped", {TASK_STATE_KEY: "skipped", "reason": str(s), **s.metadata})
            return
        except Exception as e:
            # Only the final attempt reports `failed` downstream; earlier attempts just retry.
            if context.retry_number >= step["retries"]:
                err = str(e)[:2000]
                yield from _all_outputs("failed", {TASK_STATE_KEY: "failed", "error": err}, error=err)
                if step.get("teardown"):              # Airflow doesn't fail the run for a teardown
                    context.log.error(f"[{sid}] teardown failed (the run doesn't fail for it, as in Airflow): {type(e).__name__}: {e}")
                    return
            raise
        yield from mats
        if is_branch:
            for c in children:
                if c in followed:
                    yield dg.Output(_envelope("success", value), f"to_{_flat_name(c)}")
                else:
                    yield dg.Output({"state": "skipped", "value": None, "marker": True}, f"skip_{_flat_name(c)}")
        for k in keys:
            yield dg.Output(_envelope("success", mapping[k], key=k), k)
        yield dg.Output(_envelope("success", value), "result", metadata=_success_metadata(value, followed, pushed, mapping))

    return _step_op


# ---------------------------------------------------------------------------------------------
# executors
# ---------------------------------------------------------------------------------------------


FAN_IN_TAG = "task_graph_job/fan_in"


def _fan_in_hook_problem() -> Optional[str]:
    """Why the private readiness hook can't be installed on this Dagster version (None: it can)."""
    try:
        from dagster._core.execution.plan.active import ActiveExecution
        from dagster._core.execution.plan.inputs import FromMultipleSources  # noqa: F401
    except ImportError as e:
        return f"cannot import ActiveExecution / FromMultipleSources ({e})"
    for name in ("_all_upstream_outputs_produced", "_has_produced_output", "get_step_by_key"):
        if not callable(getattr(ActiveExecution, name, None)):
            return f"ActiveExecution.{name} is missing"
    current = ActiveExecution._all_upstream_outputs_produced
    if getattr(current, "_task_graph_job_fan_in", False):
        return None
    try:
        params = list(inspect.signature(current).parameters)
    except (TypeError, ValueError):
        params = None
    if params != ["self", "step_key"]:
        return f"ActiveExecution._all_upstream_outputs_produced has parameters {params}, expected ['self', 'step_key']"
    try:
        init_src = inspect.getsource(ActiveExecution.__init__)
    except (OSError, TypeError):
        init_src = None
    if init_src is not None and not all(a in init_src for a in ("self._success", "self._skipped")):
        return "ActiveExecution no longer tracks finished steps in _success / _skipped"
    return None


def _fan_in_hook_installed() -> bool:
    try:
        from dagster._core.execution.plan.active import ActiveExecution
    except ImportError:
        return False
    current = getattr(ActiveExecution, "_all_upstream_outputs_produced", None)
    return bool(getattr(current, "_task_graph_job_fan_in", False))


def _ensure_fan_in_readiness(job_name: str, fan_in_steps: List[str], tolerant_steps: List[str]) -> None:
    """Let a partial fan-in run under require_upstream_step_success=false.

    Only called (lazily, while building the job) for a job that needs that executor setting (some
    step must run after an upstream failure: all_done, or one_success with several upstreams) AND
    has a trigger-rule join below a branch (a fan-in input). In that mode Dagster starts a step only
    when every upstream output exists, and skips a fan-in step only when every source is missing --
    a fan-in with some sources skipped is never started (the run waits forever). For steps tagged
    FAN_IN_TAG only, a fan-in source also counts as ready once its step has finished (succeeded
    without yielding it, or was skipped). Every other step keeps Dagster's own rule, and Dagster
    only consults this check under require_upstream_step_success=false.

    This touches private Dagster (`ActiveExecution`); if it isn't shaped as expected, the job fails
    to build with a clear error instead of hanging or misbehaving at run time.
    """
    if _fan_in_hook_installed():
        return
    problem = _fan_in_hook_problem()
    if problem is not None:
        raise RuntimeError(
            f"task_graph_job {job_name!r}: this job has a trigger-rule join below a branch "
            f"(fan-in step(s) {fan_in_steps}) AND step(s) that must run after an upstream failure "
            f"({tolerant_steps}: all_done, or one_success with several upstreams). That combination "
            f"relies on a private Dagster hook that Dagster {dg.__version__} doesn't provide as "
            f"expected: {problem}. Use none_failed_min_one_success / none_failed for those steps, "
            f"or a Dagster version this component supports."
        )
    from dagster._core.execution.plan.active import ActiveExecution
    from dagster._core.execution.plan.inputs import FromMultipleSources

    original = ActiveExecution._all_upstream_outputs_produced

    def _all_upstream_outputs_produced(self, step_key):
        step = self.get_step_by_key(step_key)
        if (getattr(step, "tags", None) or {}).get(FAN_IN_TAG) != "true":
            return original(self, step_key)
        finished = self._success | self._skipped
        for step_input in step.step_inputs:
            fan_in = isinstance(step_input.source, FromMultipleSources)
            for handle in step_input.get_step_output_handle_dependencies():
                if self._has_produced_output(handle):
                    continue
                if fan_in and handle.step_key in finished:
                    continue
                return False
        return True

    _all_upstream_outputs_produced._task_graph_job_fan_in = True
    _all_upstream_outputs_produced._task_graph_job_original = original
    ActiveExecution._all_upstream_outputs_produced = _all_upstream_outputs_produced


def _mixed_executor(base=None):
    """The default executor (multiprocess, or in_process when selected) with
    step_dependency_config.require_upstream_step_success = false: a step runs once its inputs
    exist even if the upstream step failed afterwards -- which is how all_done / one_success
    steps run after a failure (the failing op yields its outcome before it raises). Used only for
    jobs with such a step (`TaskGraphJobComponent.failure_tolerant_steps`)."""
    base = base or dg.multi_or_in_process_executor

    def _force(cfg):
        cfg = dict(cfg or {"multiprocess": {}})
        out = {}
        for key, sub in cfg.items():
            sub = dict(sub or {})
            sub["step_dependency_config"] = {"require_upstream_step_success": False}
            out[key] = sub
        return out

    return base.configured(_force, config_schema=base.config_schema.as_field())


class _LeafRunStateExecutor(dg.Executor):
    """Wraps the job's executor and fails the run the way Airflow decides a DAG run's state: from
    its leaf tasks. A step that ends `upstream_failed` (or declares `failed`) under a non-default
    trigger rule still ends a successful Dagster step, so without this a run whose last task never
    ran would succeed. Needed only where a failure doesn't fail the run by itself: a teardown that
    fails (Airflow ignores that failure) with tasks after it. `leaves` are Airflow's effective leaf
    tasks: those with nothing downstream but teardowns, teardowns themselves not counted."""

    def __init__(self, inner, job_name: str, leaves: List[str]):
        self._inner = inner
        self._job_name = job_name
        self._leaves = set(leaves)

    @property
    def retries(self):
        return self._inner.retries

    @property
    def step_dependency_config(self):
        return self._inner.step_dependency_config

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def execute(self, plan_context, execution_plan):
        bad: Dict[str, str] = {}
        for event in self._inner.execute(plan_context, execution_plan):
            if event.is_successful_output:
                data = event.step_output_data
                md = getattr(data, "metadata", None) or {}
                tid = _key_get(md, TASK_ID_KEY)
                tid = getattr(tid, "value", tid)
                st = _key_get(md, TASK_STATE_KEY)
                st = getattr(st, "value", st)
                if data.output_name == "result" and tid in self._leaves and st in ("failed", "upstream_failed"):
                    bad[tid] = st
            yield event
        if bad:
            raise dg.Failure(
                description=(
                    f"[{self._job_name}] the run fails as the Airflow DAG run would: leaf task(s) "
                    + ", ".join(f"{t} ended {s}" for t, s in sorted(bad.items()))
                ),
                metadata=_with_legacy({TASK_LEAF_STATES_KEY: dg.MetadataValue.json(bad)}),
            )


def _leaf_run_state_executor(base, job_name: str, leaves: List[str]):
    def _create(init_context):
        return _LeafRunStateExecutor(base.executor_creation_fn(init_context), job_name, leaves)

    return dg.ExecutorDefinition(
        name=base.name,
        config_schema=base.config_schema.as_field(),
        requirements=base.get_requirements,
        executor_creation_fn=_create,
        description="The default executor, failing the run when a leaf task ends failed / upstream_failed (Airflow's DAG run state).",
    )


class _DagCallbackExecutor(dg.Executor):
    """Wraps the job's executor and, in the run process once every step has finished, calls the
    job-level (Airflow DAG-level) on_success_callback / on_failure_callback."""

    def __init__(self, inner, job_name: str, on_success: List[str], on_failure: List[str], defaults: dict):
        self._inner = inner
        self._job_name = job_name
        self._on_success = on_success or []
        self._on_failure = on_failure or []
        self._defaults = defaults

    @property
    def retries(self):
        return self._inner.retries

    @property
    def step_dependency_config(self):
        return self._inner.step_dependency_config

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def execute(self, plan_context, execution_plan):
        failed: List[str] = []
        finished: Dict[str, str] = {}                     # step key -> end state, in finishing order
        try:
            for event in self._inner.execute(plan_context, execution_plan):
                if event.step_key and (event.is_step_failure or event.is_step_success):
                    finished.pop(event.step_key, None)
                    finished[event.step_key] = "failed" if event.is_step_failure else "success"
                    if event.is_step_failure:
                        failed.append(event.step_key)
                yield event
        except Exception as e:
            self._fire(plan_context, failed, e, finished)
            raise
        self._fire(plan_context, failed, None, finished)

    def _fire(self, plan_context, failed: List[str], exc: Optional[BaseException], finished: Optional[Dict[str, str]] = None) -> None:
        ok = not failed and exc is None
        paths = self._on_success if ok else self._on_failure
        if not paths:
            return
        run_id = plan_context.run_id
        run_config = getattr(plan_context, "run_config", None) or {}
        overrides = (((run_config.get("resources") or {}).get(PARAMS_RESOURCE_KEY) or {}).get("config")) or {}
        params = {**self._defaults, **overrides}
        state = "success" if ok else "failed"
        reason = None if ok else (f"task failed: {sorted(set(failed))}" if failed else f"{type(exc).__name__}: {exc}")
        ctx = {
            "dag_id": self._job_name,
            "run_id": run_id,
            "dag": _Obj(self._job_name, dag_id=self._job_name),
            "dag_run": _Obj(run_id, run_id=run_id, dag_id=self._job_name, state=state, conf=params),
            "params": params,
            "reason": reason,
            "failed_tasks": sorted(set(failed)),
            "exception": exc,
        }
        finished = finished or {}
        # Airflow passes DAG-level callbacks a task instance: the last failed task on failure, the last
        # task to finish otherwise. Here: the step that finished last in that state (None if none ran).
        pick = next((k for k in reversed(list(finished)) if ok or finished[k] == "failed"), None)
        ti = None if pick is None else _Obj(pick, task_id=pick, dag_id=self._job_name, run_id=run_id, state=finished[pick])
        ctx.update(ti=ti, task_instance=ti, task_instances={
            k: _Obj(k, task_id=k, dag_id=self._job_name, run_id=run_id, state=v) for k, v in finished.items()})
        kind = "on_success_callback" if ok else "on_failure_callback"
        for path in paths:
            try:
                _load_callable(path)(ctx)
            except Exception as e:
                plan_context.log.warning(f"[{self._job_name}] {kind} {path} raised {type(e).__name__}: {e} (ignored)")


def _dag_callback_executor(base, job_name: str, on_success, on_failure, defaults: dict):
    def _create(init_context):
        return _DagCallbackExecutor(base.executor_creation_fn(init_context), job_name, on_success, on_failure, defaults)

    return dg.ExecutorDefinition(
        name=base.name,
        config_schema=base.config_schema.as_field(),
        requirements=base.get_requirements,
        executor_creation_fn=_create,
        description="The default executor, calling the job-level callbacks when the run finishes.",
    )


# ---------------------------------------------------------------------------------------------
# component
# ---------------------------------------------------------------------------------------------


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


# BEGIN job partition helpers (inlined in task_graph_job and python_callable_job; keep copies identical)
def _job_partitions_def(c):
    return _build_partitions_def(
        c.partition_type, c.partition_start, c.partition_values, c.dynamic_partition_name, c.partition_dimensions,
        cron_schedule=c.partition_cron_schedule, cron_fmt=c.partition_cron_fmt or "%Y-%m-%d",
        end_offset=c.partition_end_offset or 0, timezone=c.partition_timezone,
    )


def _job_schedule(name, cron_schedule, job, partitions_def, execution_timezone, default_status):
    """A plain cron schedule; on a time-partitioned job each tick runs the newest partition that has ended by then
    (Airflow's data interval ending at the tick)."""
    if partitions_def is None:
        return dg.ScheduleDefinition(
            name=name, cron_schedule=cron_schedule, job=job,
            execution_timezone=execution_timezone, default_status=default_status,
        )
    if not isinstance(partitions_def, dg.TimeWindowPartitionsDefinition):
        raise ValueError(
            "a cron schedule needs time-based partitions (daily, weekly, monthly, hourly or cron) to know which "
            "partition a tick runs; for static, dynamic or multi partitions use a sensor instead."
        )

    @dg.schedule(name=name, cron_schedule=cron_schedule, job=job,
                 execution_timezone=execution_timezone, default_status=default_status)
    def _partition_schedule(context):
        keys = partitions_def.get_partition_keys(current_time=context.scheduled_execution_time)
        if not keys:
            return dg.SkipReason("no partition has ended yet")
        return dg.RunRequest(run_key=keys[-1], partition_key=keys[-1])

    return _partition_schedule


def _run_partition(context):
    """(partition key, time window or None) of the run; (None, None) when it has no partition."""
    try:
        if not context.has_partition_key:
            return None, None
        key = str(context.partition_key)
    except Exception:
        return None, None
    try:
        window = context.partition_time_window
    except Exception:
        window = None
    return key, window
# END job partition helpers


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


# BEGIN connection object (inlined per component; keep copies identical, see tests/test_connection_objects.py)
def _connection_object(context, key):
    """The connection itself, as an asset with a typed parameter gets it. `context.resources.<key>` is the bare client for
    Dagster's own S3, Cloud Storage and BigQuery connections, without `.get_client()`."""
    kept = getattr(context.resources, "original_resource_dict", None) or {}
    return kept[key] if key in kept else getattr(context.resources, key)
# END connection object


class TaskGraphJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """A job of dependent command/python steps declared in YAML (an Airflow DAG of tasks)."""

    job_name: str = Field(description="Dagster job name (e.g. the Airflow dag_id).")
    description: Optional[str] = Field(default=None, description="Job description.")
    tags: Optional[Union[Dict[str, str], List[str]]] = Field(
        default=None, description="Dagster job tags: a mapping, or a list of 'key=value' strings."
    )
    cron_schedule: Optional[str] = Field(default=None, description="Cron schedule for the job. Unset: no schedule.")
    execution_timezone: str = Field(default="UTC", description="Timezone the cron schedule runs in.")
    default_schedule_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition the job: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic' or 'multi'. "
            "Unset: not partitioned. Each run is then for one partition key (the launchpad asks for it)."
        ),
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="First partition, ISO date (e.g. '2024-01-01'). Required for the time-based types.",
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description="With partition_type 'cron': the cron expression of the partition windows, e.g. '0 0 * * 1' for weeks starting Monday.",
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="With partition_type 'cron': strftime format of the partition keys, e.g. '%Y-%m-%dT%H:%M:%S'.",
    )
    partition_end_offset: int = Field(
        default=0,
        description="Time-based types: 0 holds only finished windows (today's daily partition appears tomorrow); 1 adds the current one.",
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="Time-based types: IANA timezone of the windows (default UTC).",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="With partition_type 'static' (or 'multi'): the keys, as a list or a comma-separated string.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="With partition_type 'dynamic': the name of the dynamic partition set, e.g. 'regions'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Several axes instead of the flat fields: a list of {name, type, start, values, dynamic_partition_name, cron_schedule, fmt}.",
    )
    params: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Run-time parameters (Airflow `params` / `dag_run.conf`) with their defaults. Override "
            "per run with run config `resources: {params: {config: {name: value}}}`; run values "
            "replace the same keys. Command steps get them as env vars PARAM_<NAME> (and all as "
            "PARAMS_JSON); python steps as the `params` kwarg when they declare it (or **kwargs)."
        ),
    )
    on_success_callback: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Job-level (DAG-level) callback(s), 'module.function' paths called with a context dict "
            "when the run succeeds; run in the run process after the last step."
        ),
    )
    on_failure_callback: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Job-level (DAG-level) callback(s) called with a context dict when the run fails.",
    )
    outlets_as_assets: bool = Field(
        default=False,
        description="Define each step's `outlets` as an asset of this project, so the tables and files the job writes show in the asset "
        "graph, linked to what they are made from: the step's `inlets` and the outlets of the steps before it. Leave it off when another "
        "component already defines an asset with one of those keys.",
    )
    show_loggers: List[str] = Field(
        default_factory=lambda: ["airflow.task"],
        description=(
            "Python loggers whose records (INFO and up) a python step writes to its stdout, the run's compute log, "
            "while it runs. Code ported from Airflow logs through `airflow.task`, which Dagster shows only when "
            "configured. An empty list shows none."
        ),
    )
    steps: List[Dict[str, Any]] = Field(
        description=(
            "The tasks. Each: id (dots = task groups), type command|python|component, component + attributes (any asset component, "
            "run as this step: K8sJobAssetComponent, DockerContainerAssetComponent, SqlAssetComponent, WaitUntilAssetComponent, "
            "ObjectStoreCopyAssetComponent...), or command or "
            "command_file or command_callable (+ env, cwd, skip_exit_code, airflow_context_env) or callable_path "
            "(+ kwargs, resources: {argument: resource key of a shared connection}, branch), render_template, inputs, outputs / multiple_outputs, depends_on, "
            "trigger_rule, retries, retry_delay_seconds, retry_backoff, max_retry_delay_seconds, execution_timeout_seconds, "
            "pool, op_tags, on_execute/on_success/on_failure/on_retry_callback, description."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @field_validator("tags", mode="before")
    @classmethod
    def _coerce_tags(cls, v):
        if v is None:
            return None
        if isinstance(v, (list, tuple)):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        return {str(a): ("true" if b is True else "false" if b is False else str(b)) for a, b in v.items() if b is not None}

    @field_validator("on_success_callback", "on_failure_callback", mode="before")
    @classmethod
    def _coerce_job_callbacks(cls, v):
        return _callback_paths(v)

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
            # an upstream named in `inputs` is a dependency even when depends_on omits it
            for ref in (s.get("inputs") or {}).values():
                try:
                    u, _k = _resolve_ref(ref, seen)
                except ValueError as e:
                    raise ValueError(f"step {s['id']!r}: inputs: {e}") from None
                if u != s["id"] and u not in s["depends_on"]:
                    s["depends_on"].append(u)
            for param, ref in (s.get("expand") or {}).items():
                if not isinstance(ref, str):
                    continue
                try:
                    u, _k = _resolve_ref(ref, seen)
                except ValueError as e:
                    raise ValueError(f"step {s['id']!r}: expand {param!r}: {e}") from None
                if u != s["id"] and u not in s["depends_on"]:
                    s["depends_on"].append(u)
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
        _plan(self.steps, self.uses_non_default_rules)  # bad inputs / outputs / branch use
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Task Graph Job", editable=True)

    # -----------------------------------------------------------------------------------------

    @property
    def uses_non_default_rules(self) -> bool:
        return any(s["trigger_rule"] != "all_success" for s in self.steps)

    def effective_leaves(self) -> List[str]:
        """Airflow's leaf tasks for the DAG run state (`DagRun.tis_for_dagrun_state`): tasks with
        nothing downstream but teardowns, a teardown itself not counting (Airflow ignores a teardown's
        failure unless on_failure_fail_dagrun, which this component doesn't model)."""
        down: Dict[str, List[str]] = {s["id"]: [] for s in self.steps}
        for s in self.steps:
            for d in set(s["depends_on"]):
                down[d].append(s["id"])
        td = {s["id"] for s in self.steps if s.get("teardown")}
        leaves = [i for i in down if i not in td and all(c in td for c in down[i])]
        return leaves or [i for i in down if not down[i]]

    def failure_tolerant_steps(self) -> List[str]:
        """Steps that must be able to run after an upstream failed: `all_done`, and `one_success`
        with several upstreams (one failed, another succeeded). Only these need the executor's
        require_upstream_step_success=false. Every other rule doesn't run after a failure
        (`upstream_failed`), which is exactly what Dagster's default does: a step with a failed
        upstream is never started, also a fan-in step (which Dagster otherwise runs when at least
        one source produced, and skips when none did)."""
        out = []
        for s in self.steps:
            rule = s["trigger_rule"]
            if rule == "all_done" or (rule == "one_success" and len(set(s["depends_on"])) > 1):
                out.append(s["id"])
        return out

    def task_groups_nested(self) -> bool:
        """True when the task groups can be nested graphs: no cycle between sibling nodes at any
        level (Airflow allows g1.a >> g2.b >> g1.c; Dagster graphs can't express g1 <-> g2), and
        every fan-in input (trigger-rule steps below a branch) has its sources in its own group."""
        deps = {s["id"]: list(dict.fromkeys(s["depends_on"])) for s in self.steps}
        plan = _plan(self.steps, self.uses_non_default_rules)
        for s, w in plan["wiring"].items():
            parent = s.split(".")[:-1]
            for _name, srcs, fan in w:
                if fan and any(u.split(".")[:-1] != parent for u, _p, _k in srcs):
                    return False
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

    def build_job(self, base_dir: Optional[str] = None, load_context=None) -> dg.JobDefinition:
        base_dir = base_dir or os.getcwd()
        mixed = self.uses_non_default_rules
        nested = self.task_groups_nested()
        steps = {s["id"]: s for s in self.steps}
        plan = _plan(self.steps, mixed)
        plan["show_loggers"] = list(self.show_loggers or [])
        plan["load_context"] = load_context
        wiring = plan["wiring"]
        # require_upstream_step_success=false only where some step must run after a failure; then
        # (and only then) a fan-in join needs the private readiness hook.
        tolerant_steps = self.failure_tolerant_steps()
        fan_in_steps = [s for s, w in wiring.items() if any(fan for _n, _s, fan in w)]
        plan["fan_in_hook"] = bool(tolerant_steps and fan_in_steps)
        if plan["fan_in_hook"]:
            _ensure_fan_in_readiness(self.job_name, fan_in_steps, tolerant_steps)

        def path_of(i: str):
            return tuple(i.split(".")) if nested else (_flat_name(i),)

        def under(i: str, g: tuple) -> bool:
            p = path_of(i)
            return len(p) > len(g) and p[: len(g)] == g

        def child(i: str, g: tuple) -> str:
            return path_of(i)[len(g)]

        def child_is_leaf(i: str, g: tuple) -> bool:
            return len(path_of(i)) == len(g) + 1

        # Graph input / output names, unique across the job (memoized so every level agrees).
        names_taken: Dict[str, tuple] = {}
        names_of: Dict[tuple, str] = {}

        def unique(kind: str, base: str, ident: tuple) -> str:
            key = (kind,) + ident
            if key not in names_of:
                name, n = base, 2
                while name in names_taken and names_taken[name] != key:
                    name, n = f"{base}_{n}", n + 1
                names_taken[name] = key
                names_of[key] = name
            return names_of[key]

        def graph_out(u: str, port: str) -> str:
            base = f"out_{_flat_name(u)}" if port == "result" else f"out_{_flat_name(u)}__{port}"
            return unique("out", base, (u, port))

        def graph_in(s: str, in_name: str) -> str:
            base = f"in_{_flat_name(s)}__{in_name[3:]}" if in_name.startswith("up_") else f"in_{_flat_name(s)}__{in_name}"
            return unique("in", base, (s, in_name))

        # the output name on the node directly under group g that carries u's `port`
        def src_port(u: str, port: str, g: tuple) -> str:
            return port if child_is_leaf(u, g) else graph_out(u, port)

        def dst_port(s: str, in_name: str, g: tuple) -> str:
            return in_name if child_is_leaf(s, g) else graph_in(s, in_name)

        plain_edges = [
            (s, in_name, srcs[0][0], srcs[0][1])
            for s, w in wiring.items() for in_name, srcs, fan in w if not fan
        ]

        def build_graph(g: tuple) -> dg.GraphDefinition:
            members = [i for i in steps if under(i, g)]
            child_names = list(dict.fromkeys(child(i, g) for i in members))
            node_defs, dependencies = [], {}
            invocations = {}
            for c in child_names:
                leaf = next((i for i in members if child(i, g) == c and child_is_leaf(i, g)), None)
                if leaf is not None:
                    # Dagster wants one definition per name in the whole project, and two DAGs may both have a `start`.
                    # The step keeps its own id: that is the alias below.
                    d = _make_op(steps[leaf], f"{self.job_name}__{_flat_name(leaf)}", plan, mixed, base_dir, self.job_name)
                else:
                    d = build_graph(g + (c,))
                node_defs.append(d)
                inv = dg.NodeInvocation(name=d.name, alias=_safe(c))
                invocations[c] = inv
                dependencies[inv] = {}
            input_mappings, output_mappings = [], []
            for s in members:
                cs = child(s, g)
                for in_name, srcs, fan in wiring[s]:
                    if fan:
                        # every source is a sibling of s (task_groups_nested checks it; flat: all are)
                        if child_is_leaf(s, g):
                            dependencies[invocations[cs]][in_name] = dg.MultiDependencyDefinition(
                                [dg.DependencyDefinition(node=_safe(child(u, g)), output=port) for u, port, _k in srcs]
                            )
                        continue
                    u, port, _k = srcs[0]
                    if under(u, g):
                        cu = child(u, g)
                        if cu == cs:
                            continue  # wired inside that child graph
                        dependencies[invocations[cs]][dst_port(s, in_name, g)] = dg.DependencyDefinition(
                            node=_safe(cu), output=src_port(u, port, g)
                        )
                    else:
                        input_mappings.append(
                            dg.InputMapping(
                                graph_input_name=graph_in(s, in_name),
                                mapped_node_name=_safe(cs),
                                mapped_node_input_name=dst_port(s, in_name, g),
                            )
                        )
            if g:
                mapped_outs = set()
                for s, _in_name, u, port in plain_edges:
                    if under(u, g) and not under(s, g):
                        name = graph_out(u, port)
                        if name in mapped_outs:
                            continue
                        mapped_outs.add(name)
                        output_mappings.append(
                            dg.OutputMapping(
                                graph_output_name=name,
                                mapped_node_name=_safe(child(u, g)),
                                mapped_node_output_name=src_port(u, port, g),
                            )
                        )
            return dg.GraphDefinition(
                name="__".join([self.job_name, *(_safe(x) for x in g)]),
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
        executor = None
        # A failed teardown doesn't fail the run (as in Airflow); a task after it then ends
        # upstream_failed while its step succeeds, so the run state comes from the leaf tasks.
        if any(s.get("teardown") and any(s["id"] in set(o["depends_on"]) for o in self.steps) for s in self.steps):
            executor = _leaf_run_state_executor(dg.multi_or_in_process_executor, self.job_name, self.effective_leaves())
        if self.on_success_callback or self.on_failure_callback:
            executor = _dag_callback_executor(
                executor or dg.multi_or_in_process_executor, self.job_name,
                self.on_success_callback, self.on_failure_callback, defaults,
            )
        if tolerant_steps:
            executor = _mixed_executor(executor)
        if executor is not None:
            job_kwargs["executor_def"] = executor
        if any(s.get("resources") or s.get("component") for s in self.steps):
            # `to_job` wants every connection in `resource_defs`, but these are the project's: Definitions adds them
            # when it loads (and says which one is missing). The flag tells Dagster that this list isn't complete yet.
            return dg.JobDefinition(
                graph_def=build_graph(()),
                name=self.job_name,
                partitions_def=_job_partitions_def(self),
                description=self.description,
                tags=self.tags or None,
                resource_defs={PARAMS_RESOURCE_KEY: params_resource},
                _was_explicitly_provided_resources=False,
                **job_kwargs,
            )
        return build_graph(()).to_job(
            name=self.job_name,
            partitions_def=_job_partitions_def(self),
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
        job = self.build_job(base_dir, context)
        defs_kwargs: Dict[str, Any] = {"jobs": [job]}
        if self.cron_schedule:
            defs_kwargs["schedules"] = [
                _job_schedule(
                    f"{self.job_name}_schedule", self.cron_schedule, job, job.partitions_def,
                    self.execution_timezone, dg.DefaultScheduleStatus[self.default_schedule_status],
                )
            ]
        if self.outlets_as_assets:
            defs_kwargs["assets"] = self.outlet_specs()
        return dg.Definitions(**defs_kwargs)

    def outlet_specs(self) -> List["dg.AssetSpec"]:
        """An asset for each outlet. A step that writes an asset an earlier step wrote adds nothing, so assets never form a circle."""
        steps = {s["id"]: s for s in self.steps}
        order: List[str] = []

        def visit(sid: str) -> None:
            if sid not in order:
                for before in steps[sid]["depends_on"]:
                    visit(before)
                order.append(sid)

        for sid in steps:
            visit(sid)
        ours = {k for s in self.steps for k in (s.get("outlets") or {}).values()}
        made: Dict[str, dg.AssetSpec] = {}
        nearest: Dict[str, List[str]] = {}                      # step -> the newest assets made up to and including it
        for sid in order:
            step = steps[sid]
            above = [k for before in step["depends_on"] for k in nearest[before]]
            own = list((step.get("outlets") or {}).values())
            nearest[sid] = own or list(dict.fromkeys(above))
            read = [k for k in (step.get("inlets") or {}).values() if k in made or k not in ours]
            new = [k for k in own if k not in made]
            for key in new:
                made[key] = dg.AssetSpec(
                    dg.AssetKey.from_user_string(key),
                    deps=[dg.AssetKey.from_user_string(k) for k in dict.fromkeys(above + read) if k not in own],
                    description=step.get("description") or f"Written by the step {sid} of the job {self.job_name}.",
                    group_name=self.job_name,
                )
        return list(made.values())
