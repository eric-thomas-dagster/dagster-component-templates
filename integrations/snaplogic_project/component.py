"""SnapLogicProjectComponent -- SnapLogic Triggered Tasks as Dagster assets.

SnapLogic is an iPaaS: integration pipelines built in its Designer, exposed
as "Triggered Tasks" with their own HTTP invocation URL. Typical use: a
SnapLogic pipeline loads Workday / Concur / Salesforce data into a
warehouse on a schedule the integration team owns. This component lets
Dagster invoke those tasks (coexistence, not replacement) and observe
their completions -- so the pipelines the SnapLogic team already owns
show up in Dagster's lineage graph, whether Dagster or SnapLogic's own
schedule triggered the run.

## What's verified vs. not, against SnapLogic's own public docs

Verified against docs.snaplogic.com:
  - The runtime/monitoring API is real and documented:
    `GET {controlplane}/api/1/rest/public/runtime/{org}`, filterable by
    `pipe_name`, `project_path`, `invoker`, `state`, `last_hours`,
    `start`/`end` (Unix ms), `limit`/`offset`. Response:
    `response_map.entries[]`, each with `id`, `label`, `state`,
    `state_timestamp`, `create_time`, `duration`, `invoker`, `user_id`.
    (docs.snaplogic.com/public-apis/get-runtime-org.html)
  - Auth: either `Authorization: Basic base64(email:password)` or
    `Authorization: Bearer Token <jwt>` (same page).
  - A Triggered Task can run sync (the HTTP call blocks until the
    pipeline finishes, returns `{http_status_code: 200}`) or async (an
    unlinked output view's data comes back immediately, e.g.
    `{"msg": "Started Ok", "http_status_code": 200}`) -- behavior is a
    property of how the pipeline itself is built, not a request flag.
    (docs.snaplogic.com/manager/triggered-task-execution.html)

NOT verified (SnapLogic's docs don't publish a predictable formula, or
the relevant doc pages weren't reachable during research):
  - There's no documented way to construct a Triggered Task's invocation
    URL from org/project/task names. SnapLogic's own UI shows it per-task
    on the Task Details page ("Cloud URL" / "Snaplex or Alternate URL").
    This component therefore takes `invoke_url` as a REQUIRED per-task
    field -- copy it from that page rather than trusting a guessed
    `.../slsched/feed/...`-style path.
  - No catalog/listing endpoint for enumerating projects or tasks was
    confirmed. This component does NOT attempt live task discovery --
    `tasks:` is declared in YAML (same shape as `controlm_integration`'s
    `jobs:` list), which also sidesteps needing to guess that endpoint.
  - A confirmed run/correlation id from the triggered-task response
    itself (something like a `ruuid`) was not found in what's public.
    `execution_mode: poll` therefore does NOT try to correlate by id --
    it instead polls the VERIFIED runtime API for the newest `Completed`/
    `Failed` entry with `pipe_name=<task.name>` and `create_time` at or
    after the invocation timestamp. This is honest but imperfect: if two
    runs of the same task start in the same sub-second window, the poll
    could in principle match the wrong one. Good enough for the common
    case (Dagster is the only trigger, or runs are sparse); call out this
    limitation before relying on it as an exact audit trail.

## Shape

- `execute(task)` invokes `task.invoke_url`. Non-2xx -> `dg.Failure`
  carrying SnapLogic's response body.
- `execution_mode: sync | poll` (overridable per task):
  - `sync` (default) -- fire the HTTP call, record whatever comes back.
    Matches the docs: for a sync-designed pipeline this already waits for
    completion; for an async-designed one it's fire-and-forget (SnapLogic
    itself runs it to completion, visible only via `observe`).
  - `poll` -- after invoking, poll the runtime API (see caveat above) to
    a terminal state and fail the Dagster run if it ends non-successfully.
- `observe` via `polling_sensor: true` -- a `@dg.sensor` reads the runtime
  API for every declared task and emits `AssetObservation` per newly
  seen terminal run, cursored on `create_time` so it never re-emits.
- `demo_mode: true` (default) -- simulates both the invoke call and the
  runtime API so this works with zero SnapLogic credentials out of the
  box, same convention as `controlm_integration` / `activebatch_integration`.

## Suggested productionization (flagged, not yet built)

An `execution_mode: poll` run that launches a long-running async pipeline
will hit the triggered-task HTTP call's own timeout before the pipeline
finishes, since there's no confirmed run id to immediately disengage
from the initial response and poll separately. If SnapLogic's actual
async response (once confirmed against a live org) does carry a
correlation id, switch the poll loop to filter on it instead of
`create_time` -- tracked as a known gap, not silently worked around.
"""

import base64
import time
from typing import Any, Dict, List, Optional, Union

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


_TERMINAL_STATES = {"Completed", "Failed", "Stopped"}
_SUCCESS_STATES = {"Completed"}


class SnapLogicTriggeredTask(dg.Model, dg.Resolvable):
    """One SnapLogic Triggered Task, declared explicitly (see module docstring
    for why this isn't auto-discovered)."""

    name: str = Field(
        description=(
            "Task/pipeline name exactly as SnapLogic reports it in the runtime "
            "API's `label` field (used to correlate invocations with runtime "
            "history and observations)."
        ),
    )
    invoke_url: str = Field(
        description=(
            "The task's real invocation URL, copied from its Task Details page "
            "in SnapLogic (the 'Cloud URL' or 'Snaplex/Alternate URL'). "
            "SnapLogic does not publish a predictable formula to construct "
            "this -- it must come from the SnapLogic UI."
        ),
    )
    invoke_method: str = Field(
        default="GET",
        description="HTTP method for the invocation call. 'GET' or 'POST'.",
    )
    invoke_params: Optional[Dict[str, str]] = Field(
        default=None,
        description="Query parameters (GET) or form fields (POST) sent on invocation.",
    )
    project_path: Optional[str] = Field(
        default=None,
        description=(
            "SnapLogic project_path for scoping runtime-API lookups, e.g. "
            "'/myorg/projects/finance'. Optional -- narrows observation/polling "
            "queries when multiple projects have same-named tasks."
        ),
    )
    execution_mode: Optional[str] = Field(
        default=None,
        description="Per-task override of the component-level `default_execution_mode`.",
    )
    asset_name: Optional[str] = Field(
        default=None,
        description="Dagster asset name override. Default: sanitized `task.name`.",
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys (e.g. so this task waits on a Dagster-produced input).",
    )


def _sanitize_identifier(name: str) -> str:
    out = "".join(c if (c.isalnum() or c == "_") else "_" for c in name)
    return out if (out and not out[0].isdigit()) else f"t_{out}"


def _auth_headers(auth_mode: str, email: str, password: str, jwt_token: str) -> Dict[str, str]:
    if auth_mode == "jwt":
        if not jwt_token:
            raise ValueError("SnapLogicProjectComponent: auth_mode=jwt requires jwt_token_env_var to resolve to a non-empty value.")
        return {"Authorization": f"Bearer Token {jwt_token}", "Accept": "application/json"}
    if not (email and password):
        raise ValueError("SnapLogicProjectComponent: auth_mode=basic requires email_env_var + password_env_var.")
    token = base64.b64encode(f"{email}:{password}".encode()).decode()
    return {"Authorization": f"Basic {token}", "Content-Type": "application/json", "Accept": "application/json"}


def _invoke_task(task: SnapLogicTriggeredTask, demo_mode: bool, log) -> Dict[str, Any]:
    if demo_mode:
        log.info(f"[demo_mode] SnapLogic: simulated invoke of task {task.name!r}")
        return {"http_status_code": 200, "msg": "Started Ok (demo)"}
    import requests

    method = (task.invoke_method or "GET").upper()
    kwargs: Dict[str, Any] = {"timeout": 60}
    if method == "GET":
        kwargs["params"] = task.invoke_params or {}
    else:
        kwargs["json"] = task.invoke_params or {}
    resp = requests.request(method, task.invoke_url, **kwargs)
    if resp.status_code >= 300:
        raise dg.Failure(
            description=f"SnapLogic task {task.name!r} invocation failed ({resp.status_code}): {resp.text[:300]}",
            metadata={"snaplogic_status_code": resp.status_code},
        )
    try:
        body = resp.json()
    except Exception:  # noqa: BLE001
        body = {"raw_text": resp.text[:500]}
    body.setdefault("http_status_code", resp.status_code)
    return body


def _query_runtime(
    controlplane_url: str,
    org: str,
    headers: Dict[str, str],
    demo_mode: bool,
    *,
    pipe_name: Optional[str] = None,
    project_path: Optional[str] = None,
    state: Optional[str] = None,
    invoker: Optional[str] = None,
    last_hours: Optional[int] = None,
    start_ms: Optional[int] = None,
    limit: int = 50,
    demo_state: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """GET /api/1/rest/public/runtime/{org} -- confirmed against SnapLogic's
    own public-apis docs (see module docstring)."""
    if demo_mode:
        return _simulate_runtime(pipe_name or "unknown_task", demo_state or {})

    import requests

    params: Dict[str, Any] = {"limit": limit}
    if pipe_name:
        params["pipe_name"] = pipe_name
    if project_path:
        params["project_path"] = project_path
    if state:
        params["state"] = state
    if invoker:
        params["invoker"] = invoker
    if last_hours:
        params["last_hours"] = last_hours
    if start_ms is not None:
        params["start"] = start_ms

    url = f"{controlplane_url.rstrip('/')}/api/1/rest/public/runtime/{org}"
    resp = requests.get(url, headers=headers, params=params, timeout=30)
    if resp.status_code >= 300:
        raise dg.Failure(
            description=f"SnapLogic runtime API query failed ({resp.status_code}): {resp.text[:300]}",
            metadata={"snaplogic_status_code": resp.status_code},
        )
    body = resp.json() or {}
    return (body.get("response_map") or {}).get("entries") or []


def _simulate_runtime(pipe_name: str, demo_state: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Deterministic, zero-credential stand-in for the runtime API -- every
    call returns exactly one newly 'Completed' run for the task, timestamped
    strictly after any previously-returned run (so sensors/pollers/tests see
    real forward progress without needing a live SnapLogic org)."""
    counters = demo_state.setdefault("_counters", {})
    n = counters.get(pipe_name, 0) + 1
    counters[pipe_name] = n
    now_ms = int(time.time() * 1000) + n  # monotonic even across same-millisecond calls
    return [{
        "id": f"demo-run-{pipe_name}-{n}",
        "label": pipe_name,
        "state": "Completed",
        "state_timestamp": now_ms,
        "create_time": now_ms,
        "duration": 4.2,
        "invoker": "triggered",
        "user_id": "demo@example.com",
    }]


class SnapLogicProjectComponent(dg.Component, dg.Model, dg.Resolvable):
    """SnapLogic Triggered Tasks as Dagster assets -- invoke + observe,
    coexisting with the integration team's own SnapLogic schedules rather
    than replacing them.

    See the module docstring for exactly what's verified against
    SnapLogic's public docs vs. left as an explicit, documented limitation.

    Example:
        ```yaml
        type: dagster_community_components.SnapLogicProjectComponent
        attributes:
          demo_mode: false
          controlplane_url: https://elastic.snaplogic.com
          org: acme
          auth_mode: basic
          email_env_var: SNAPLOGIC_EMAIL
          password_env_var: SNAPLOGIC_PASSWORD
          default_execution_mode: poll
          tasks:
            - name: Workday_To_Fabric_Load
              invoke_url: "https://elastic.snaplogic.com/api/1/rest/slsched/feed/acme/hr/workday_to_fabric"
              project_path: "/acme/projects/hr"
            - name: Concur_To_Fabric_Load
              invoke_url: "https://elastic.snaplogic.com/api/1/rest/slsched/feed/acme/finance/concur_to_fabric"
              project_path: "/acme/projects/finance"
          polling_sensor: true
          observation_interval_seconds: 300
          group_name: snaplogic
        ```
    """

    demo_mode: bool = Field(
        default=True,
        description=(
            "Simulate SnapLogic's invoke + runtime APIs (no credentials "
            "needed). Set false against a real org."
        ),
    )
    controlplane_url: str = Field(
        default="https://elastic.snaplogic.com",
        description=(
            "SnapLogic control-plane base URL for the runtime API. "
            "'https://elastic.snaplogic.com' (US, default) or "
            "'https://emea.snaplogic.com' (EU) -- confirmed against "
            "SnapLogic's public runtime-API docs."
        ),
    )
    org: str = Field(
        description="SnapLogic org name -- the {env_org} path segment of the runtime API.",
    )
    auth_mode: str = Field(
        default="basic",
        description="'basic' (email+password) or 'jwt' (bearer token) -- both confirmed in SnapLogic's public API docs.",
    )
    email_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account email (auth_mode=basic).")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account password (auth_mode=basic).")
    jwt_token_env_var: Optional[str] = Field(default=None, description="Env var holding a SnapLogic JWT bearer token (auth_mode=jwt).")

    tasks: List[SnapLogicTriggeredTask] = Field(
        description=(
            "Declared Triggered Tasks. Not auto-discovered -- SnapLogic "
            "doesn't publish a confirmed catalog/listing endpoint or a "
            "predictable invocation-URL formula (see module docstring)."
        ),
    )

    default_execution_mode: str = Field(
        default="sync",
        description=(
            "'sync' (default) -- invoke and record the response; correctness "
            "then depends on how the SnapLogic pipeline itself was built "
            "(blocking vs. fire-and-forget). 'poll' -- after invoking, poll "
            "the runtime API to a terminal state and fail the Dagster run on "
            "non-success (see module docstring for the correlation caveat)."
        ),
    )
    poll_interval_seconds: int = Field(default=15, description="Interval between runtime-API polls in execution_mode=poll.")
    poll_timeout_seconds: int = Field(default=1800, description="Hard timeout for execution_mode=poll.")

    asset_key_prefix: List[str] = Field(default_factory=lambda: ["snaplogic"], description="Key prefix for all emitted AssetKeys.")
    group_name: Optional[str] = Field(default=None, description="Group name for all emitted assets.")
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None, description="Default: ['snaplogic', 'etl'].")

    polling_sensor: bool = Field(
        default=False,
        description=(
            "Opt-in sensor that polls the runtime API for every declared task "
            "and emits AssetObservation per newly completed run (covers both "
            "Dagster-triggered and the integration team's own scheduled runs)."
        ),
    )
    observation_interval_seconds: int = Field(default=300, description="Sensor poll cadence.")
    freshness_lag_threshold_seconds: Optional[int] = Field(
        default=None,
        description="If set, adds an asset_check per task failing when the last Completed run is older than this many seconds.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="SnapLogic Project", editable=True)

    def _resolve_auth(self):
        import os
        email = os.environ.get(self.email_env_var, "") if self.email_env_var else ""
        password = os.environ.get(self.password_env_var, "") if self.password_env_var else ""
        jwt_token = os.environ.get(self.jwt_token_env_var, "") if self.jwt_token_env_var else ""
        if self.demo_mode:
            return {"Accept": "application/json"}
        return _auth_headers(self.auth_mode, email, password, jwt_token)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        kinds_set = set(self.kinds or []) | {"snaplogic", "etl"}
        tag_map = dict(self.tags or {})
        demo_state: Dict[str, Any] = {}

        assets: List[Any] = []
        for task in self.tasks:
            assets.append(self._build_task_asset(task, kinds_set, tag_map, demo_state))

        sensors: List[Any] = []
        if self.polling_sensor and self.tasks:
            sensors.append(self._build_observation_sensor(demo_state))

        checks: List[Any] = []
        if self.freshness_lag_threshold_seconds is not None and self.tasks:
            checks.extend(self._build_freshness_checks(demo_state))

        return dg.Definitions(assets=assets, sensors=sensors, asset_checks=checks)

    def _build_task_asset(self, task: SnapLogicTriggeredTask, kinds_set, tag_map, demo_state):
        _self = self
        asset_name = task.asset_name or _sanitize_identifier(task.name)
        key = dg.AssetKey([*self.asset_key_prefix, asset_name])
        deps = [dg.AssetKey.from_user_string(d) for d in (task.deps or [])]

        @dg.asset(
            key=key,
            deps=deps,
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            description=f"SnapLogic Triggered Task {task.name!r}.",
            metadata={
                "snaplogic/task_name": task.name,
                "snaplogic/invoke_url": task.invoke_url,
            },
        )
        def _task_asset(context: dg.AssetExecutionContext):
            headers = _self._resolve_auth()
            start_ms = int(time.time() * 1000)
            result = _invoke_task(task, _self.demo_mode, context.log)
            context.log.info(f"SnapLogic task {task.name!r} invoked: {result}")

            mode = task.execution_mode or _self.default_execution_mode
            if mode not in ("sync", "poll"):
                raise ValueError(f"SnapLogicTriggeredTask.execution_mode must be sync|poll; got {mode!r}")

            metadata = {
                "snaplogic/invoke_response": dg.MetadataValue.json(result),
                "snaplogic/execution_mode": dg.MetadataValue.text(mode),
            }

            if mode == "poll":
                deadline = time.time() + _self.poll_timeout_seconds
                final_state = None
                final_entry = None
                while time.time() < deadline:
                    entries = _query_runtime(
                        _self.controlplane_url, _self.org, headers, _self.demo_mode,
                        pipe_name=task.name, project_path=task.project_path,
                        invoker="triggered", limit=10, demo_state=demo_state,
                    )
                    candidates = [e for e in entries if int(e.get("create_time") or 0) >= start_ms]
                    terminal = [e for e in candidates if str(e.get("state")) in _TERMINAL_STATES]
                    if terminal:
                        final_entry = max(terminal, key=lambda e: int(e.get("create_time") or 0))
                        final_state = str(final_entry.get("state"))
                        break
                    if _self.demo_mode:
                        break  # demo simulation always returns one Completed entry immediately
                    time.sleep(_self.poll_interval_seconds)
                if final_entry is None:
                    raise dg.Failure(
                        description=f"SnapLogic task {task.name!r} did not reach a terminal runtime state within {_self.poll_timeout_seconds}s.",
                    )
                metadata["snaplogic/run_id"] = dg.MetadataValue.text(str(final_entry.get("id") or ""))
                metadata["snaplogic/final_state"] = dg.MetadataValue.text(final_state or "")
                if final_state not in _SUCCESS_STATES:
                    raise dg.Failure(
                        description=f"SnapLogic task {task.name!r} ended in state {final_state!r}.",
                        metadata=metadata,
                    )

            return dg.MaterializeResult(metadata=metadata)

        return _task_asset

    def _build_observation_sensor(self, demo_state: Dict[str, Any]):
        _self = self
        task_by_name = {t.name: t for t in self.tasks}
        key_by_name = {
            t.name: dg.AssetKey([*self.asset_key_prefix, t.asset_name or _sanitize_identifier(t.name)])
            for t in self.tasks
        }

        @dg.sensor(
            name="snaplogic_project_observation_sensor",
            minimum_interval_seconds=self.observation_interval_seconds,
            default_status=dg.DefaultSensorStatus.STOPPED,
            asset_selection=dg.AssetSelection.assets(*key_by_name.values()),
        )
        def _observation_sensor(context: dg.SensorEvaluationContext):
            import json as _json
            cursor = _json.loads(context.cursor) if context.cursor else {}
            headers = _self._resolve_auth()
            observations = []
            new_cursor = dict(cursor)

            for name, task in task_by_name.items():
                last_seen = int(cursor.get(name) or 0)
                entries = _query_runtime(
                    _self.controlplane_url, _self.org, headers, _self.demo_mode,
                    pipe_name=name, project_path=task.project_path,
                    state="Completed", limit=50, demo_state=demo_state,
                )
                newest_seen = last_seen
                for e in entries:
                    ts = int(e.get("create_time") or 0)
                    if ts <= last_seen:
                        continue
                    newest_seen = max(newest_seen, ts)
                    observations.append(
                        dg.AssetObservation(
                            asset_key=key_by_name[name],
                            metadata={
                                "snaplogic/run_id": str(e.get("id") or ""),
                                "snaplogic/state": str(e.get("state") or ""),
                                "snaplogic/invoker": str(e.get("invoker") or ""),
                                "snaplogic/create_time": ts,
                            },
                        )
                    )
                new_cursor[name] = newest_seen

            return dg.SensorResult(asset_events=observations, cursor=_json.dumps(new_cursor))

        return _observation_sensor

    def _build_freshness_checks(self, demo_state: Dict[str, Any]) -> List[Any]:
        _self = self
        threshold = self.freshness_lag_threshold_seconds

        def _make_check(task: SnapLogicTriggeredTask):
            # A true closure over `task` (via this factory's own local scope) --
            # NOT a function default-parameter, which @dg.asset_check would
            # otherwise interpret as an asset INPUT to load from the IO
            # manager (it isn't one; the check never reads the asset's data).
            key = dg.AssetKey([*_self.asset_key_prefix, task.asset_name or _sanitize_identifier(task.name)])

            @dg.asset_check(
                asset=key,
                name="snaplogic_freshness_lag",
                description=f"Fails when the last Completed SnapLogic run of this task is older than {threshold}s.",
            )
            def _check():
                headers = _self._resolve_auth()
                entries = _query_runtime(
                    _self.controlplane_url, _self.org, headers, _self.demo_mode,
                    pipe_name=task.name, project_path=task.project_path,
                    state="Completed", limit=1, demo_state=demo_state,
                )
                if not entries:
                    return dg.AssetCheckResult(passed=False, description="No Completed runs found.")
                latest = entries[0]
                ts_ms = int(latest.get("create_time") or 0)
                lag = time.time() - (ts_ms / 1000.0)
                return dg.AssetCheckResult(
                    passed=lag <= threshold,
                    description=f"lag={int(lag)}s (threshold={threshold}s)",
                    metadata={
                        "snaplogic/last_success_create_time_ms": ts_ms,
                        "snaplogic/lag_seconds": int(lag),
                    },
                )

            return _check

        return [_make_check(task) for task in self.tasks]
