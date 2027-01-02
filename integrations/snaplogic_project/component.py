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

  - Task invocation URLs follow documented patterns, so `invoke_url` can be
    derived instead of copied (an explicit `invoke_url` still wins):
      Ultra:     `{feed_master_uri}/api/1/rest/feed-master/queue/{org}/{project_space}/{project}/{task_name}`
                 (verbatim on docs.snaplogic.com/manager/invoke-ultra-pipelines-tasks.html)
      Triggered: `{base}/api/1/rest/slsched/feed/{task_path}`, e.g.
                 `https://elastic.snaplogic.com/api/1/rest/slsched/feed/example/jobs/test-hello`
                 (docs.snaplogic.com/manager/run-triggered-task.html and
                 .../using-triggered-tasks-with-enterprise-scheduler.html); the task
                 path is the asset path `{org}/{project_space}/{project}/{task_name}`.
    SnapLogic's own UI still shows the exact URL per task on the Task Details
    page ("Cloud URL" / "Snaplex or Alternate URL"); prefer copying it when the
    task runs on a Groundplex with its own host. The catalog endpoint above has
    no URL field, so there is still no discovery of task names.

NOT verified (SnapLogic's docs don't publish it, or the relevant doc pages
weren't reachable during research):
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


_TERMINAL_STATES = {"Completed", "Failed", "Stopped"}
_SUCCESS_STATES = {"Completed"}


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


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
    invoke_url: Optional[str] = Field(
        default=None,
        description=(
            "The task's invocation URL, copied from its Task Details page in SnapLogic (the "
            "'Cloud URL' or 'Snaplex/Alternate URL'). Optional when the project space and "
            "project are known (here or at component level): then it is derived from SnapLogic's "
            "documented pattern -- triggered: {base}/api/1/rest/slsched/feed/{org}/{project_space}/"
            "{project}/{name}; ultra: {base}/api/1/rest/feed-master/queue/{org}/{project_space}/"
            "{project}/{name}, base = invoke_base_url or controlplane_url. Set explicitly, it wins."
        ),
    )
    task_type: str = Field(
        default="triggered",
        description=(
            "'triggered' (default) or 'ultra' -- only picks the derived invoke_url pattern "
            "(slsched/feed vs. feed-master/queue). Ignored when invoke_url is set."
        ),
    )
    project_space: Optional[str] = Field(
        default=None,
        description="Project space for the derived invoke_url. Unset: the component-level project_space.",
    )
    project: Optional[str] = Field(
        default=None,
        description="Project for the derived invoke_url. Unset: the component-level project.",
    )
    invoke_base_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL for the derived invoke_url (e.g. a Groundplex FeedMaster host for an Ultra "
            "task, 'https://groundplex.local:8084'). Unset: the component-level invoke_base_url, "
            "then controlplane_url."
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
    for_each_upstream_row: bool = Field(
        default=False,
        description=(
            "Per-document mode (SnapLogic Pipeline Execute running the child once per input "
            "document): invoke the task once per row of upstream_asset_key's value (a DataFrame, "
            "a list of dicts, or one dict), each row's values becoming invoke params. Each "
            "invocation's status/response is collected in metadata (snaplogic/invocations). "
            "Off (default): one invocation per materialization, as before."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Asset whose value supplies the rows for for_each_upstream_row (slash-separated key, "
            "loaded through its IO manager). Required when for_each_upstream_row is true."
        ),
    )
    params_from_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns of each upstream row sent as invoke params in for_each_upstream_row mode. "
            "Unset: every column. Row values win over invoke_params and run-config params."
        ),
    )
    max_concurrency: int = Field(
        default=1,
        description=(
            "Invocations in flight at once in for_each_upstream_row mode. 1 (default): one row "
            "after another, in order. execution_mode=poll needs 1 (runs are matched by start time)."
        ),
    )
    fail_fast: bool = Field(
        default=True,
        description=(
            "for_each_upstream_row mode: true (default) stops at the first failed invocation "
            "(rows not yet started are skipped); false invokes every row, then fails the run if "
            "any invocation failed. Either way the failure lists every invocation's result."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)


def _derive_invoke_url(task_type: str, base_url: str, org: str, project_space: str, project: str, task_name: str) -> str:
    """Build a task's invocation URL from SnapLogic's documented patterns (see module docstring).
    Each path segment is URL-encoded (SnapLogic rejects unencoded characters in task URLs)."""
    from urllib.parse import quote
    kind = (task_type or "triggered").lower()
    if kind not in ("triggered", "ultra"):
        raise ValueError(f"SnapLogicTriggeredTask.task_type must be triggered|ultra; got {task_type!r}")
    route = "slsched/feed" if kind == "triggered" else "feed-master/queue"
    segs = "/".join(quote(str(s), safe="") for s in (org, project_space, project, task_name))
    return f"{base_url.rstrip('/')}/api/1/rest/{route}/{segs}"


def _rows_from_upstream(value: Any) -> List[Dict[str, Any]]:
    """Turn the upstream asset's value into a list of row dicts: a pandas (or polars) DataFrame,
    a list/tuple of dicts, or a single dict. NaN cells become None."""
    import math
    if value is None:
        return []
    if hasattr(value, "to_dict") and hasattr(value, "columns"):
        try:
            rows = value.to_dict(orient="records")  # pandas
        except TypeError:
            rows = value.to_dicts()  # polars
    elif hasattr(value, "to_dicts"):
        rows = value.to_dicts()
    elif isinstance(value, dict):
        rows = [value]
    elif isinstance(value, (list, tuple)):
        rows = list(value)
    else:
        raise dg.Failure(
            description=(
                f"for_each_upstream_row: upstream value is a {type(value).__name__}; expected a "
                "DataFrame, a list of dicts or a dict."
            )
        )
    out: List[Dict[str, Any]] = []
    for i, r in enumerate(rows):
        if not isinstance(r, dict):
            raise dg.Failure(description=f"for_each_upstream_row: row {i} is a {type(r).__name__}, not a dict.")
        out.append({str(k): (None if isinstance(v, float) and math.isnan(v) else v) for k, v in r.items()})
    return out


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


def _invoke_task(task: SnapLogicTriggeredTask, demo_mode: bool, log, run_params: Optional[Dict[str, Any]] = None, url: Optional[str] = None) -> Dict[str, Any]:
    """Invoke the task at url (default task.invoke_url). run_params (from run config) are merged
    over the static invoke_params."""
    url = url or task.invoke_url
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
    resp = requests.request(method, url, **kwargs)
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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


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
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a SnapLogic login in this project (a service_login_resource component). It fills in whichever of these are left empty: email_env_var, password_env_var, jwt_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    email_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account email (auth_mode=basic).", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the SnapLogic account password (auth_mode=basic).", json_schema_extra={"ui:widget": "env_var"})
    jwt_token_env_var: Optional[str] = Field(default=None, description="Env var holding a SnapLogic JWT bearer token (auth_mode=jwt).", json_schema_extra={"ui:widget": "env_var"})

    tasks: List[SnapLogicTriggeredTask] = Field(
        description=(
            "Declared Triggered Tasks. Not auto-discovered -- SnapLogic's catalog endpoint has "
            "no invocation URL (see module docstring). Each task needs invoke_url, or a project "
            "space + project (on the task or here) to derive it."
        ),
    )
    project_space: Optional[str] = Field(
        default=None,
        description="Default project space for tasks without invoke_url (their URL is derived; see tasks[].invoke_url).",
    )
    project: Optional[str] = Field(
        default=None,
        description="Default project for tasks without invoke_url (their URL is derived; see tasks[].invoke_url).",
    )
    invoke_base_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL for derived task invoke URLs (the pod / Snaplex host, e.g. "
            "'https://elastic.snaplogic.com' or a Groundplex FeedMaster). Unset: controlplane_url."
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

    @model_validator(mode="after")
    def _validate_tasks(self):
        for task in self.tasks:
            self._task_invoke_url(task)  # raises when neither given nor derivable
            if task.for_each_upstream_row:
                if not task.upstream_asset_key:
                    raise ValueError(
                        f"SnapLogic task {task.name!r}: for_each_upstream_row needs upstream_asset_key."
                    )
                if task.max_concurrency < 1:
                    raise ValueError(f"SnapLogic task {task.name!r}: max_concurrency must be >= 1.")
                mode = task.execution_mode or self.default_execution_mode
                if mode == "poll" and task.max_concurrency > 1:
                    raise ValueError(
                        f"SnapLogic task {task.name!r}: execution_mode=poll matches runs by start "
                        "time, so for_each_upstream_row needs max_concurrency: 1 with it."
                    )
        return self

    def _task_invoke_url(self, task: SnapLogicTriggeredTask) -> str:
        """The URL to invoke: task.invoke_url, else derived from the documented pattern."""
        if task.invoke_url:
            return task.invoke_url
        space = task.project_space or self.project_space
        project = task.project or self.project
        if not (space and project):
            raise ValueError(
                f"SnapLogic task {task.name!r}: set invoke_url, or project_space + project (on the "
                "task or the component) so it can be derived."
            )
        base = task.invoke_base_url or self.invoke_base_url or self.controlplane_url
        return _derive_invoke_url(task.task_type, base, self.org, space, project, task.name)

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
        self = _use_connection(self, context, {"email_env_var": "username_env_var", "password_env_var": "password_env_var", "jwt_token_env_var": "refresh_token_env_var"}, service="SnapLogic")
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
        invoke_url = self._task_invoke_url(task)
        upstream_key = (
            dg.AssetKey.from_user_string(task.upstream_asset_key)
            if task.for_each_upstream_row else None
        )
        deps = [
            k for k in (dg.AssetKey.from_user_string(d) for d in (task.deps or []))
            if k != upstream_key
        ]
        ins = {"snaplogic_upstream_rows": dg.AssetIn(key=upstream_key)} if upstream_key else None

        metadata: Dict[str, Any] = {
            "snaplogic/task_name": task.name,
            "snaplogic/invoke_url": invoke_url,
        }
        if catalog_entry is not None:
            metadata["snaplogic/catalog_validated"] = True
            if catalog_entry.get("schedule") is not None:
                metadata["snaplogic/catalog_schedule"] = dg.MetadataValue.json(catalog_entry.get("schedule"))
            if catalog_entry.get("last_run_status") is not None:
                metadata["snaplogic/catalog_last_run_status"] = str(catalog_entry.get("last_run_status"))
            if catalog_entry.get("last_run_date") is not None:
                metadata["snaplogic/catalog_last_run_date"] = str(catalog_entry.get("last_run_date"))

        def _poll_to_terminal(headers, start_ms):
            """execution_mode=poll: wait for the newest terminal runtime entry created at or
            after start_ms; returns (entry, state). Raises dg.Failure on timeout."""
            deadline = time.time() + _self.poll_timeout_seconds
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
                    return final_entry, str(final_entry.get("state"))
                if _self.demo_mode:
                    break  # demo simulation always returns one Completed entry immediately
                time.sleep(_self.poll_interval_seconds)
            raise dg.Failure(
                description=f"SnapLogic task {task.name!r} did not reach a terminal runtime state within {_self.poll_timeout_seconds}s.",
            )

        @dg.asset(
            key=key,
            deps=deps,
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            description=f"SnapLogic Triggered Task {task.name!r}.",
            metadata=metadata,
            ins=ins,
            # Per-run task parameters: run config {ops: {<op>: {config: {params: {p: "x"}}}}},
            # merged over the task's static invoke_params.
            config_schema={"params": dg.Field(dg.Permissive(), is_required=False, default_value={})},
        )
        def _task_asset(context: dg.AssetExecutionContext, **upstream_kwargs):
            headers = _self._resolve_auth()
            start_ms = int(time.time() * 1000)
            run_params = dict((context.op_config or {}).get("params") or {})

            mode = task.execution_mode or _self.default_execution_mode
            if mode not in ("sync", "poll"):
                raise ValueError(f"SnapLogicTriggeredTask.execution_mode must be sync|poll; got {mode!r}")

            if task.for_each_upstream_row:
                return _run_per_row(context, headers, run_params, mode, upstream_kwargs.get("snaplogic_upstream_rows"))

            result = _invoke_task(task, _self.demo_mode, context.log, run_params=run_params, url=invoke_url)
            context.log.info(f"SnapLogic task {task.name!r} invoked: {result}")

            metadata = {
                "snaplogic/invoke_response": dg.MetadataValue.json(result),
                "snaplogic/execution_mode": dg.MetadataValue.text(mode),
            }

            if mode == "poll":
                final_entry, final_state = _poll_to_terminal(headers, start_ms)
                metadata["snaplogic/run_id"] = dg.MetadataValue.text(str(final_entry.get("id") or ""))
                metadata["snaplogic/final_state"] = dg.MetadataValue.text(final_state or "")
                if final_state not in _SUCCESS_STATES:
                    raise dg.Failure(
                        description=f"SnapLogic task {task.name!r} ended in state {final_state!r}.",
                        metadata=metadata,
                    )

            return dg.MaterializeResult(metadata=metadata)

        def _run_per_row(context, headers, run_params, mode, upstream_value):
            """for_each_upstream_row: one invocation per upstream row (Pipeline Execute style)."""
            rows = _rows_from_upstream(upstream_value)
            cols = task.params_from_columns

            def _one(index: int, row: Dict[str, Any]) -> Dict[str, Any]:
                if cols:
                    missing = [c for c in cols if c not in row]
                    if missing:
                        return {"row": index, "status": "failed", "error": f"row has no column(s) {missing}"}
                    row_params = {c: row[c] for c in cols}
                else:
                    row_params = dict(row)
                params = {**run_params, **row_params}
                start = int(time.time() * 1000)
                try:
                    response = _invoke_task(task, _self.demo_mode, context.log, run_params=params, url=invoke_url)
                    rec: Dict[str, Any] = {"row": index, "params": params, "status": "succeeded", "response": response}
                    if mode == "poll":
                        entry, state = _poll_to_terminal(headers, start)
                        rec["run_id"] = str(entry.get("id") or "")
                        rec["final_state"] = state
                        if state not in _SUCCESS_STATES:
                            rec["status"] = "failed"
                            rec["error"] = f"ended in state {state!r}"
                    return rec
                except Exception as e:  # noqa: BLE001 -- recorded per invocation
                    desc = getattr(e, "description", None) or str(e)
                    return {"row": index, "params": params, "status": "failed", "error": str(desc)[:500]}

            results: List[Dict[str, Any]] = []
            stopped_early = False
            if task.max_concurrency <= 1:
                for i, row in enumerate(rows):
                    rec = _one(i, row)
                    results.append(rec)
                    if rec["status"] == "failed" and task.fail_fast:
                        stopped_early = i < len(rows) - 1
                        break
            else:
                from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
                pending_rows = list(enumerate(rows))
                with ThreadPoolExecutor(max_workers=task.max_concurrency) as pool:
                    in_flight = set()
                    failed = False
                    while pending_rows or in_flight:
                        while pending_rows and len(in_flight) < task.max_concurrency and not (failed and task.fail_fast):
                            i, row = pending_rows.pop(0)
                            in_flight.add(pool.submit(_one, i, row))
                        if not in_flight:
                            break
                        done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                        for f in done:
                            rec = f.result()
                            results.append(rec)
                            if rec["status"] == "failed":
                                failed = True
                    stopped_early = bool(pending_rows)
                results.sort(key=lambda r: r["row"])

            n_ok = sum(1 for r in results if r["status"] == "succeeded")
            n_failed = len(results) - n_ok
            metadata = {
                "snaplogic/execution_mode": dg.MetadataValue.text(mode),
                "snaplogic/for_each_upstream_row": True,
                "snaplogic/row_count": len(rows),
                "snaplogic/invocations_succeeded": n_ok,
                "snaplogic/invocations_failed": n_failed,
                "snaplogic/invocations_skipped": len(rows) - len(results),
                "snaplogic/invocations": dg.MetadataValue.json(results),
            }
            context.log.info(
                f"SnapLogic task {task.name!r}: {len(results)}/{len(rows)} row invocation(s), "
                f"{n_ok} succeeded, {n_failed} failed"
            )
            if n_failed:
                first = next(r for r in results if r["status"] == "failed")
                raise dg.Failure(
                    description=(
                        f"SnapLogic task {task.name!r}: {n_failed} of {len(results)} row invocation(s) failed"
                        + (" (fail_fast: remaining rows skipped)" if stopped_early else "")
                        + f"; first failure (row {first['row']}): {first.get('error')}"
                    ),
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
