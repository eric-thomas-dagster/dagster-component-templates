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
  - A catalog/listing endpoint DOES exist (an earlier pass on this
    docstring wrongly said it wasn't confirmed -- corrected after the
    user pointed at the doc page directly):
    `GET {controlplane}/api/1/rest/public/catalog/{org}/tasks`, paginated
    via `page` (zero-based, default 0) / `size` (default 20, max 100).
    Response: `{size, page, total_pages, total_elements, sync_status,
    table_last_upd_time, content: [...], summary: {...}}`, each `content[]`
    entry carrying `name`, `path`, `plex_path`, `type` (e.g. `"triggered"`),
    `enabled`, `schedule`, `last_run_date`, `last_run_status`, `job_id`,
    plus more. Requires Environment/Org admin permissions AND the org's
    Asset Catalog feature (`integration_catalog_metadata_collection`) --
    403 otherwise. The catalog is a snapshot refreshed ~every 15 minutes
    (`table_last_upd_time` shows the last sync), so it lags real-time.
    **Crucially, the response has no invocation-URL field of any kind** --
    confirmed by reading the full field list on the doc page -- so this
    does NOT eliminate the `invoke_url` requirement below; it only adds
    opt-in existence/freshness validation (`validate_against_catalog`).
    (docs.snaplogic.com/public-apis/get-catalog-task.html)

NOT verified (SnapLogic's docs don't publish a predictable formula, or
the relevant doc pages weren't reachable during research):
  - There's no documented way to construct a Triggered Task's invocation
    URL from org/project/task names. SnapLogic's own UI shows it per-task
    on the Task Details page ("Cloud URL" / "Snaplex or Alternate URL").
    This component therefore takes `invoke_url` as a REQUIRED per-task
    field -- copy it from that page rather than trusting a guessed
    `.../slsched/feed/...`-style path. The catalog endpoint above was
    checked specifically for this and does NOT carry it.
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
- `validate_against_catalog: false` (default; opt-in, since it needs
  Environment/Org admin permissions) -- at `build_defs` time, queries the
  verified catalog endpoint once and: warns (never silently) if a
  declared task isn't found there, isn't `type: triggered`, or is
  `enabled: false`; and surfaces the catalog's own `schedule` /
  `last_run_status` / `last_run_date` as static asset metadata, giving
  visibility sourced from SnapLogic's own system of record alongside
  this component's runtime-API-based sensor. A 403 raises a clear
  `dg.Failure` naming both possible causes (missing admin permission vs.
  the org's Asset Catalog feature not being enabled) rather than a raw
  traceback.
- `demo_mode: true` (default) -- simulates the invoke call, the runtime
  API, AND the catalog API so this works with zero SnapLogic credentials
  out of the box, same convention as `controlm_integration` /
  `activebatch_integration`.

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
import logging
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field

_logger = logging.getLogger(__name__)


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
        description=(
            "Query parameters (GET) or form fields (POST) sent on invocation. Per-run values come "
            "from run config, merged over these: {ops: {<op name>: {config: {params: {p: x}}}}} "
            "(op name = the asset key joined with '__', e.g. snaplogic__my_task)."
        ),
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


def _invoke_task(task: SnapLogicTriggeredTask, demo_mode: bool, log, run_params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Invoke the task. run_params (from run config) are merged over the static invoke_params."""
    method = (task.invoke_method or "GET").upper()
    params: Dict[str, Any] = dict(task.invoke_params or {})
    for k, v in (run_params or {}).items():
        params[str(k)] = ("" if v is None else str(v)) if method == "GET" else v
    if demo_mode:
        log.info(f"[demo_mode] SnapLogic: simulated invoke of task {task.name!r} with params {params}")
        return {"http_status_code": 200, "msg": "Started Ok (demo)"}
    import requests

    kwargs: Dict[str, Any] = {"timeout": 60}
    if method == "GET":
        kwargs["params"] = params
    else:
        kwargs["json"] = params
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


def _query_catalog(
    controlplane_url: str,
    org: str,
    headers: Dict[str, str],
    demo_mode: bool,
    *,
    page_size: int = 100,
    demo_tasks: Optional[List["SnapLogicTriggeredTask"]] = None,
) -> List[Dict[str, Any]]:
    """GET /api/1/rest/public/catalog/{org}/tasks -- confirmed against
    SnapLogic's own public-apis docs (see module docstring). Paginates via
    `page`/`size` until a page comes back short of `page_size` (or we've
    read `total_pages`). Raises a clear dg.Failure on 403, naming both
    possible causes (the endpoint's own documented prerequisites), rather
    than a raw traceback."""
    if demo_mode:
        return _simulate_catalog(demo_tasks or [])

    import requests

    all_entries: List[Dict[str, Any]] = []
    page = 0
    url = f"{controlplane_url.rstrip('/')}/api/1/rest/public/catalog/{org}/tasks"
    while True:
        resp = requests.get(url, headers=headers, params={"page": page, "size": page_size}, timeout=30)
        if resp.status_code == 403:
            raise dg.Failure(
                description=(
                    "SnapLogic catalog API returned 403 Forbidden. This endpoint "
                    "requires Environment/Org admin permissions AND the org's Asset "
                    "Catalog feature (`integration_catalog_metadata_collection`) to be "
                    "enabled -- ask a SnapLogic administrator to confirm both, or set "
                    f"validate_against_catalog=false. Response: {resp.text[:300]}"
                ),
                metadata={"snaplogic_status_code": 403},
            )
        if resp.status_code >= 300:
            raise dg.Failure(
                description=f"SnapLogic catalog API query failed ({resp.status_code}): {resp.text[:300]}",
                metadata={"snaplogic_status_code": resp.status_code},
            )
        body = resp.json() or {}
        entries = body.get("content") or []
        all_entries.extend(entries)
        total_pages = int(body.get("total_pages") or 1)
        page += 1
        if page >= total_pages or not entries:
            break
    return all_entries


def _simulate_catalog(tasks: List["SnapLogicTriggeredTask"]) -> List[Dict[str, Any]]:
    """Deterministic demo-mode stand-in -- every declared task 'exists' in
    the simulated catalog, enabled and triggered, so validate_against_catalog
    exercises its happy path with zero SnapLogic credentials."""
    return [
        {
            "name": t.name,
            "path": t.project_path or "",
            "plex_path": t.project_path or "",
            "type": "triggered",
            "enabled": True,
            "schedule": None,
            "last_run_date": None,
            "last_run_status": "Completed (demo)",
        }
        for t in tasks
    ]


def _match_catalog_entry(
    task: "SnapLogicTriggeredTask",
    entries_by_name: Dict[str, List[Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    """Match a declared task to its catalog row by `name`, disambiguating
    same-named tasks across projects via `project_path` against the
    catalog's `path`/`plex_path` fields when more than one candidate
    exists."""
    candidates = entries_by_name.get(task.name) or []
    if not candidates:
        return None
    if len(candidates) == 1 or not task.project_path:
        return candidates[0]
    for c in candidates:
        loc = c.get("path") or c.get("plex_path") or ""
        if loc and loc in task.project_path:
            return c
    return candidates[0]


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
          validate_against_catalog: true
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
    email_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account email (auth_mode=basic).", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account password (auth_mode=basic).", json_schema_extra={"ui:widget": "env_var"})
    jwt_token_env_var: Optional[str] = Field(default=None, description="Env var holding a SnapLogic JWT bearer token (auth_mode=jwt).", json_schema_extra={"ui:widget": "env_var"})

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

    validate_against_catalog: bool = Field(
        default=False,
        description=(
            "Opt-in (requires Environment/Org admin permissions): at build_defs "
            "time, query SnapLogic's catalog API once and warn (never silently) "
            "if a declared task isn't found there, isn't type=triggered, or is "
            "disabled -- plus surface the catalog's own schedule/last_run_status/"
            "last_run_date as static asset metadata. The catalog is a ~15-minute-"
            "stale snapshot server-side; a 403 raises a clear error naming both "
            "possible causes instead of a raw traceback."
        ),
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

        catalog_by_task_name: Dict[str, Dict[str, Any]] = {}
        if self.validate_against_catalog and self.tasks:
            catalog_by_task_name = self._validate_and_collect_catalog()

        assets: List[Any] = []
        for task in self.tasks:
            assets.append(
                self._build_task_asset(
                    task, kinds_set, tag_map, demo_state, catalog_by_task_name.get(task.name)
                )
            )

        sensors: List[Any] = []
        if self.polling_sensor and self.tasks:
            sensors.append(self._build_observation_sensor(demo_state))

        checks: List[Any] = []
        if self.freshness_lag_threshold_seconds is not None and self.tasks:
            checks.extend(self._build_freshness_checks(demo_state))

        return dg.Definitions(assets=assets, sensors=sensors, asset_checks=checks)

    def _validate_and_collect_catalog(self) -> Dict[str, Dict[str, Any]]:
        """Query the catalog API once, warn on mismatches, return a
        {task.name: matched catalog entry} map for metadata surfacing."""
        from collections import defaultdict

        headers = self._resolve_auth()
        entries = _query_catalog(
            self.controlplane_url, self.org, headers, self.demo_mode, demo_tasks=self.tasks,
        )
        entries_by_name: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for e in entries:
            name = e.get("name")
            if name:
                entries_by_name[name].append(e)

        matched: Dict[str, Dict[str, Any]] = {}
        for task in self.tasks:
            entry = _match_catalog_entry(task, entries_by_name)
            if entry is None:
                _logger.warning(
                    f"snaplogic_project: task {task.name!r} not found in SnapLogic's "
                    "catalog (validate_against_catalog=true) -- check the name matches "
                    "exactly, or that the catalog's ~15-minute refresh has caught up "
                    "with a newly created/renamed task."
                )
                continue
            matched[task.name] = entry
            if entry.get("type") != "triggered":
                _logger.warning(
                    f"snaplogic_project: task {task.name!r} has catalog type "
                    f"{entry.get('type')!r}, not 'triggered' -- this component assumes "
                    "Triggered Tasks; invocation behavior for other types is unverified."
                )
            if entry.get("enabled") is False:
                _logger.warning(
                    f"snaplogic_project: task {task.name!r} is marked disabled in "
                    "SnapLogic's catalog."
                )
        return matched

    def _build_task_asset(self, task: SnapLogicTriggeredTask, kinds_set, tag_map, demo_state, catalog_entry: Optional[Dict[str, Any]] = None):
        _self = self
        asset_name = task.asset_name or _sanitize_identifier(task.name)
        key = dg.AssetKey([*self.asset_key_prefix, asset_name])
        deps = [dg.AssetKey.from_user_string(d) for d in (task.deps or [])]

        metadata: Dict[str, Any] = {
            "snaplogic/task_name": task.name,
            "snaplogic/invoke_url": task.invoke_url,
        }
        if catalog_entry is not None:
            metadata["snaplogic/catalog_validated"] = True
            if catalog_entry.get("schedule") is not None:
                metadata["snaplogic/catalog_schedule"] = dg.MetadataValue.json(catalog_entry.get("schedule"))
            if catalog_entry.get("last_run_status") is not None:
                metadata["snaplogic/catalog_last_run_status"] = str(catalog_entry.get("last_run_status"))
            if catalog_entry.get("last_run_date") is not None:
                metadata["snaplogic/catalog_last_run_date"] = str(catalog_entry.get("last_run_date"))

        @dg.asset(
            key=key,
            deps=deps,
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            description=f"SnapLogic Triggered Task {task.name!r}.",
            metadata=metadata,
            # Per-run task parameters: run config {ops: {<op>: {config: {params: {p: "x"}}}}},
            # merged over the task's static invoke_params.
            config_schema={"params": dg.Field(dg.Permissive(), is_required=False, default_value={})},
        )
        def _task_asset(context: dg.AssetExecutionContext):
            headers = _self._resolve_auth()
            start_ms = int(time.time() * 1000)
            run_params = dict((context.op_config or {}).get("params") or {})
            result = _invoke_task(task, _self.demo_mode, context.log, run_params=run_params)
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
