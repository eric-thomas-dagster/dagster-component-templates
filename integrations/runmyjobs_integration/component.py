"""RunMyJobs by Redwood integration component.

Bidirectional integration between Dagster and Redwood RunMyJobs (aka
SAP Redwood Scheduler / RMJ):

  Dagster -> RunMyJobs:
    - Submit a JobDefinition (POST /scheduler/api/submitjob)
    - Poll the resulting Process status (GET /scheduler/api/processes/{id})
    - Retrieve process output / stdout (GET /scheduler/api/processes/{id}/stdout)
    - Kill / hold / release ops for operational control
    - HTTP Basic Auth (username:password in Authorization header)

  RunMyJobs -> Dagster:
    - RunMyJobs job can call Dagster's GraphQL API (launchRun mutation)
    - Parameters passed via runConfigData; partition selected via ODATE-analog

Each declared JobDefinition becomes a daily-partitioned Dagster asset.
Operational tasks (restart / hold / release / kill / reconcile) ship as
Dagster jobs backed by ops so the customer can wire them into the UI or
Dagster+ Automations.

`demo_mode: true` (default) simulates the RMJ REST API on stdout — the
whole component runs end-to-end with zero external dependencies.

Environment variables (production mode only):
  RUNMYJOBS_USER      — REST API username
  RUNMYJOBS_PASSWORD  — REST API password

Terminology map — for teams migrating from Control-M:
  Control-M Job          -> RunMyJobs JobDefinition
  Control-M Folder       -> RunMyJobs Application
  Control-M Agent/Host   -> RunMyJobs Queue
  Control-M ODATE        -> RunMyJobs scheduledTime
  Control-M runId        -> RunMyJobs processId
  "Ended OK" / "Ended Not OK" -> "Completed" / "Error"

API reference:
  https://documentation.runmyjobs.cloud/
  (exact REST paths vary by RMJ version; verify against your instance
  when flipping demo_mode to false — see README).
"""
import base64
import json
import re
import time
import uuid
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from dagster import AssetExecutionContext, RetryPolicy
from pydantic import ConfigDict, Field


# ═════════════════════════════════════════════════════════════════════
# Specs
# ═════════════════════════════════════════════════════════════════════

class RunMyJobsJobSpec(dg.Model, dg.Resolvable):
    """A RunMyJobs JobDefinition wrapped as a daily-partitioned Dagster asset."""

    model_config = ConfigDict(extra="forbid")

    job_definition: str = Field(
        description="RunMyJobs JobDefinition name (as registered in the RMJ scheduler).",
    )
    asset_name: str = Field(description="Dagster asset name that wraps this JobDefinition.")
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    application: str = Field(default="", description="RunMyJobs Application (analog to Control-M Folder).")
    partition_type: str = Field(default="", description="Business tag for the job (e.g. CORE_BANKING).")
    sub_partition_type: str = Field(default="", description="Business sub-tag (e.g. SETTLEMENT).")
    queue: str = Field(default="", description="RunMyJobs Queue the job runs on (analog to Control-M Agent).")
    run_as: str = Field(default="svc_dagster", description="OS user RunMyJobs runs the job as.")
    parameters: Dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "JobDefinition parameters sent in the submit payload's `parameters` object (e.g. "
            "{P_COMPANY: '1000'}). `{partition_key}` in a string value is replaced with the "
            "partition key (or today's date when unpartitioned). Default {} -- the payload is "
            "unchanged from before."
        ),
    )
    deps: List[str] = Field(
        default_factory=list,
        description="Extra upstream asset keys (slash-separated for nested keys) for this job only, on top of the component's upstream_deps.",
    )
    timeout_seconds: Optional[int] = Field(
        default=None,
        description="Seconds to wait for this job's process to reach a terminal status; overrides the component's poll_timeout_seconds for this job.",
    )


class RunMyJobsSourceTableSpec(dg.Model, dg.Resolvable):
    """A table loaded by a RunMyJobs process that Dagster observes."""

    model_config = ConfigDict(extra="forbid")

    table_name: str = Field(description="Fully-qualified table name (SCHEMA.TABLE).")
    asset_name: str = Field(description="Dagster asset name representing the table.")
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    group_name: str = Field(default="runmyjobs_managed_data", description="Dagster asset group for this table.")
    produced_by: Optional[str] = Field(
        default=None,
        description="Asset name of the RunMyJobs job that loads this table (creates lineage).",
    )


class RunMyJobsObservedChainSpec(dg.Model, dg.Resolvable):
    """A RunMyJobs chain for which RunMyJobs (not Dagster) remains the scheduler.

    Unlike `RunMyJobsJobSpec` (which Dagster submits and polls), an observed
    chain is wrapped as a plain external `AssetSpec` -- Dagster never calls
    `/scheduler/api/submitjob` for it. Completions are recorded exclusively by
    `runmyjobs_external_monitor`, which polls RunMyJobs for completed
    processes and emits one `AssetMaterialization` per completed process.
    """

    model_config = ConfigDict(extra="forbid")

    job_definition: str = Field(
        description="RunMyJobs JobDefinition name (as registered in the RMJ scheduler) this external asset tracks.",
    )
    asset_name: str = Field(
        description="Dagster asset name for this RMJ-owned chain (observed-only -- never submitted/executed by Dagster).",
    )
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    application: str = Field(default="", description="RunMyJobs Application (analog to Control-M Folder).")
    group_name: Optional[str] = Field(
        default=None,
        description="Dagster asset group for this chain (defaults to the component's group_name).",
    )
    deps: List[str] = Field(
        default_factory=list,
        description="Upstream asset keys (slash-separated for nested keys), for lineage only -- RunMyJobs still owns scheduling.",
    )


def _resolve_parameters(parameters: Dict[str, Any], scheduled: str) -> Dict[str, Any]:
    """Copy of a job's parameters with `{partition_key}` replaced in string values."""
    return {
        k: (v.replace("{partition_key}", scheduled) if isinstance(v, str) else v)
        for k, v in (parameters or {}).items()
    }


# ═════════════════════════════════════════════════════════════════════
# Demo simulator
# ═════════════════════════════════════════════════════════════════════

def _simulate_runmyjobs(context: AssetExecutionContext, job: RunMyJobsJobSpec, endpoint: str) -> dict:
    """Simulate the REST API lifecycle to stdout — no external deps."""
    process_id = f"RMJ-{uuid.uuid4().hex[:8].upper()}"
    scheduled = context.partition_key if context.has_partition_key else time.strftime("%Y-%m-%d")

    submit_payload = {
        "jobDefinition": job.job_definition,
        "application": job.application,
        "queue": job.queue,
        "scheduledTime": scheduled,
        "parameters": _resolve_parameters(job.parameters, scheduled),
    }
    fake_basic = base64.b64encode(b"svc_dagster:******").decode()

    context.log.info(f"[AUTH]   Authorization: Basic {fake_basic[:12]}... (HTTP Basic)")
    context.log.info(f"[SUBMIT] POST {endpoint}/scheduler/api/submitjob")
    context.log.info(f"  Payload: {json.dumps(submit_payload, indent=2)}")
    context.log.info(f"  Response: 201 Created — processId: {process_id}")

    for state in ["Waiting Time", "Ready", "Running", "Running", "Completed"]:
        context.log.info(f"[POLL]   GET {endpoint}/scheduler/api/processes/{process_id} -> status={state}")

    context.log.info(f"[STDOUT] GET {endpoint}/scheduler/api/processes/{process_id}/stdout -> 623 lines")
    context.log.info(f"[DONE]   {job.job_definition} -> Completed (processId: {process_id}, scheduledTime: {scheduled})")

    feedback = {
        "eventName": "DAGSTER_JOB_COMPLETE",
        "jobDefinition": job.job_definition,
        "processId": process_id,
        "status": "Completed",
        "scheduledTime": scheduled,
        "dagsterRunId": context.run_id,
    }
    context.log.info(f"[EVENT]  POST {endpoint}/scheduler/api/processes/{process_id}/events")
    context.log.info(f"  Payload: {json.dumps(feedback, indent=2)}")

    return {"process_id": process_id, "status": "Completed", "scheduled_time": scheduled, "target": "runmyjobs"}


# ═════════════════════════════════════════════════════════════════════
# Production executor
# ═════════════════════════════════════════════════════════════════════

def _rmj_headers(user: str, password: str) -> dict:
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {
        "Authorization": f"Basic {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }


# REST path presets for the job assets' submit / status / output / event calls.
# {job_definition} and {id} are filled in (URL-quoted); a None path skips that call.
API_STYLE_PATHS = {
    # The JSON REST surface this component has always used (verified against a mock only).
    "scheduler_api": {
        "submit": "/scheduler/api/submitjob",
        "status": "/scheduler/api/processes/{id}",
        "output": "/scheduler/api/processes/{id}/stdout",
        "event": "/scheduler/api/processes/{id}/events",
    },
    # Redwood's Inbound REST extension: POST <base>/rest/v1/Job/<JobDefinition>/submit
    # (documented; a partition-qualified name such as GLOBAL.System_Sleep also works). The
    # status path is this component's best reading of the extension's Job resource -- confirm it
    # against your tenant's Swagger page and override status_path if it differs. No output or
    # event call unless output_path / event_path is set.
    "inbound_rest": {
        "submit": "/rest/v1/Job/{job_definition}/submit",
        "status": "/rest/v1/Job/{id}",
        "output": None,
        "event": None,
    },
}


def _rmj_paths(api_style: str = "scheduler_api", submit_path=None, status_path=None,
               output_path=None, event_path=None) -> dict:
    """The api_style preset with any explicit *_path overrides applied."""
    if api_style not in API_STYLE_PATHS:
        raise ValueError(f"api_style must be one of {sorted(API_STYLE_PATHS)}; got {api_style!r}.")
    paths = dict(API_STYLE_PATHS[api_style])
    for key, val in (("submit", submit_path), ("status", status_path), ("output", output_path), ("event", event_path)):
        if val is not None:
            paths[key] = val or None  # "" disables that call
    if not paths["submit"] or not paths["status"]:
        raise ValueError("submit_path and status_path can't be empty.")
    return paths


def _render_path(template: str, job_definition: str = "", process_id: str = "") -> str:
    from urllib.parse import quote

    return (template.replace("{job_definition}", quote(str(job_definition), safe="."))
                    .replace("{id}", quote(str(process_id), safe="")))


def _submit_payload(job, scheduled: str, api_style: str = "scheduler_api") -> dict:
    """The submit body. scheduler_api: this component's original shape. inbound_rest: the
    definition's parameters under `params` (plus `queue` when set) -- the shape the Inbound REST
    extension's submit takes per third-party clients; confirm against your tenant."""
    params = _resolve_parameters(job.parameters, scheduled)
    if api_style == "inbound_rest":
        body: Dict[str, Any] = {"params": params}
        if job.queue:
            body["queue"] = job.queue
        return body
    return {
        "jobDefinition": job.job_definition,
        "application": job.application,
        "queue": job.queue,
        "scheduledTime": scheduled,
        "parameters": params,
    }


def _process_id_from(data) -> str:
    if not isinstance(data, dict):
        return "unknown"
    for key in ("processId", "id", "uniqueId", "jobId", "UniqueId", "JobId"):
        if data.get(key) not in (None, ""):
            return str(data[key])
    return "unknown"


def _execute_runmyjobs(
    context: AssetExecutionContext,
    job: RunMyJobsJobSpec,
    endpoint: str,
    user_env: str,
    password_env: str,
    poll_interval: int,
    poll_timeout: int,
    stdout_retrieval: bool,
    verify_ssl: bool = False,
    paths: Optional[dict] = None,
    api_style: str = "scheduler_api",
    api_key_env: Optional[str] = None,
) -> dict:
    """Real RunMyJobs REST API v1/v2 lifecycle.

    REST paths vary across RMJ versions; the paths below are the modern
    JSON REST surface. If your RMJ instance uses a different prefix
    (e.g. /RunMyJobs/api-rest/scheduler/api/…), override `endpoint`
    to include the full prefix.
    """
    import os
    import requests
    import urllib3
    if not verify_ssl:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    paths = paths or _rmj_paths(api_style)
    if api_key_env:
        api_key = os.environ.get(api_key_env)
        if not api_key:
            raise RuntimeError(f"Missing {api_key_env} environment variable")
        headers = {"X-API-KEY": api_key, "Accept": "application/json", "Content-Type": "application/json"}
    else:
        user = os.environ.get(user_env)
        password = os.environ.get(password_env)
        if not user or not password:
            raise RuntimeError(f"Missing {user_env} and/or {password_env} environment variables")
        headers = _rmj_headers(user, password)
    scheduled = context.partition_key if context.has_partition_key else time.strftime("%Y-%m-%d")

    submit_payload = _submit_payload(job, scheduled, api_style)
    submit_url = endpoint + _render_path(paths["submit"], job.job_definition)
    context.log.info(f"[SUBMIT] POST {submit_url} — {job.job_definition}")
    resp = requests.post(
        submit_url,
        json=submit_payload, headers=headers, verify=verify_ssl, timeout=30,
    )
    resp.raise_for_status()
    process_id = _process_id_from(resp.json())
    context.log.info(f"  processId: {process_id}")

    start = time.time()
    terminal_states = {"Completed", "Error", "Killed", "Cancelled"}
    status = "UNKNOWN"

    while time.time() - start < poll_timeout:
        resp = requests.get(
            endpoint + _render_path(paths["status"], job.job_definition, process_id),
            headers=headers, verify=verify_ssl, timeout=30,
        )
        resp.raise_for_status()
        status = resp.json().get("status", "UNKNOWN")
        context.log.info(f"[POLL]   {job.job_definition} -> {status}")
        if status in terminal_states:
            break
        time.sleep(poll_interval)
    else:
        raise TimeoutError(f"{job.job_definition} timed out after {poll_timeout}s")

    if status != "Completed":
        raise RuntimeError(f"{job.job_definition} finished: {status}")

    output_lines = 0
    if stdout_retrieval and paths.get("output"):
        try:
            out_resp = requests.get(
                endpoint + _render_path(paths["output"], job.job_definition, process_id),
                headers=headers, verify=verify_ssl, timeout=30,
            )
            if out_resp.ok:
                output_lines = len(out_resp.text.split("\n"))
                context.log.info(f"[STDOUT] {output_lines} lines")
                for line in out_resp.text.split("\n")[:20]:
                    context.log.info(f"    {line}")
        except Exception as e:
            context.log.warning(f"stdout retrieval failed: {e}")

    if paths.get("event"):
        try:
            feedback = {
                "eventName": "DAGSTER_JOB_COMPLETE",
                "jobDefinition": job.job_definition, "processId": process_id,
                "status": "Completed", "scheduledTime": scheduled,
                "dagsterRunId": context.run_id,
            }
            requests.post(
                endpoint + _render_path(paths["event"], job.job_definition, process_id),
                json=feedback, headers=headers, verify=verify_ssl, timeout=30,
            )
            context.log.info(f"[EVENT]  Sent completion event")
        except Exception as e:
            context.log.warning(f"event post failed: {e}")

    return {"process_id": process_id, "status": status, "scheduled_time": scheduled, "output_lines": output_lines, "target": "runmyjobs"}


# ═════════════════════════════════════════════════════════════════════
# Component
# ═════════════════════════════════════════════════════════════════════

def _validated_name_prefix(prefix: Optional[str]) -> str:
    """Return ``name_prefix`` ('' when unset) after checking it keeps every generated
    op / job / schedule / sensor name a valid Dagster name (letters, digits, underscores)."""
    p = prefix or ""
    if p and not re.fullmatch(r"[A-Za-z0-9_]+", p):
        raise ValueError(
            f"name_prefix {p!r} is not valid: use only letters, digits and underscores "
            "(e.g. 'fin_'), since it is prepended to Dagster op, job, schedule and sensor names."
        )
    return p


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


class RunMyJobsIntegrationComponent(dg.Component, dg.Model, dg.Resolvable):
    """Redwood RunMyJobs REST API integration.

    Each declared JobDefinition becomes a daily-partitioned Dagster asset
    with a retry policy. Optional source-table declarations bring
    RunMyJobs-managed tables into Dagster's lineage graph. Operational
    tasks (restart / hold / release / kill / reconcile) ship as Dagster
    jobs.

    `demo_mode: true` (default) simulates the REST API on stdout so the
    whole component runs end-to-end with no RMJ endpoint. Flip to `false`
    and set `RUNMYJOBS_USER` / `RUNMYJOBS_PASSWORD` to hit a real
    RunMyJobs instance.
    """

    demo_mode: bool = Field(
        default=True,
        description="Simulate the REST API on stdout (no external calls).",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a RunMyJobs login in this project (a service_login_resource component). It fills in whichever of these are left empty: endpoint, api_key_env, runmyjobs_user_env, runmyjobs_password_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    endpoint: str = Field(
        default="https://runmyjobs.internal:8443/RunMyJobs/api-rest",
        description="RunMyJobs REST API base URL (used when demo_mode=false).",
    )
    jobs: List[RunMyJobsJobSpec] = Field(
        default_factory=list,
        description="RunMyJobs JobDefinitions to wrap as daily-partitioned Dagster assets.",
    )
    source_tables: List[RunMyJobsSourceTableSpec] = Field(
        default_factory=list,
        description="Tables loaded by RunMyJobs that Dagster observes (adds to lineage).",
    )
    observed_chains: List[RunMyJobsObservedChainSpec] = Field(
        default_factory=list,
        description=(
            "RunMyJobs chains where RMJ stays the master scheduler. Each becomes a "
            "non-executable external AssetSpec; `runmyjobs_external_monitor` records "
            "completions. Use this instead of `jobs:` whenever Dagster should never "
            "submit/execute the chain itself."
        ),
    )
    business_date_parameter: str = Field(
        default="BUSINESS_DATE",
        description=(
            "Name of the RunMyJobs process parameter that carries the business date for a "
            "completed process. Used by `runmyjobs_external_monitor` to derive the Dagster "
            "partition key for an observed-chain completion."
        ),
    )
    include_operations: bool = Field(
        default=False,
        description=(
            "Build the restart/hold/release/kill/reconcile ops+jobs and the reconciliation "
            "schedule. Default False -- most deployments only need the asset(s) and the "
            "external-execution monitor sensor."
        ),
    )
    upstream_deps: List[str] = Field(
        default_factory=list,
        description="Upstream asset keys (slash-separated for nested keys) that must complete before jobs run.",
    )
    group_name: str = Field(
        default="runmyjobs_integration",
        description="Dagster asset group for the job assets.",
    )

    runmyjobs_user_env: str = Field(
        default="RUNMYJOBS_USER",
        description="Env var holding the RunMyJobs REST username.",
    )
    runmyjobs_password_env: str = Field(
        default="RUNMYJOBS_PASSWORD",
        description="Env var holding the RunMyJobs REST password.",
    )

    poll_interval_seconds: int = Field(default=10, description="Seconds between RunMyJobs process status polls.")
    poll_timeout_seconds: int = Field(default=3600, description="Total seconds to wait for terminal status before failing.")
    stdout_retrieval: bool = Field(default=True, description="Retrieve process stdout on completion.")

    max_retries: int = Field(default=2, description="Dagster-side asset retries on failure.")
    retry_delay_seconds: int = Field(default=60, description="Delay between Dagster asset retries.")

    partition_start_date: str = Field(
        default="2024-01-01",
        description="Start date for the daily partitioned assets.",
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the daily partitions definition (defaults to UTC, matching Dagster's own default).",
    )

    partition_type: Optional[Literal["daily", "hourly", "weekly", "monthly"]] = Field(
        default="daily",
        description=(
            "Partitioning of the `jobs:` assets: daily (default, as before), hourly, weekly or "
            "monthly, starting partition_start_date; null for unpartitioned assets (scheduledTime "
            "is then the run's date). observed_chains stay daily-partitioned unless this is null, "
            "in which case they are unpartitioned too."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool for every `jobs:` asset (e.g. a cap on "
            "concurrent RunMyJobs submissions). The pool's slot count is configured at the "
            "deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI)."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the submit payload each `jobs:` asset would send and materialize without any "
            "HTTP call (and without the demo simulator). Output metadata includes dry_run."
        ),
    )
    verify_ssl: bool = Field(
        default=False,
        description=(
            "Verify the RunMyJobs server's TLS certificate on every REST call. Default False "
            "keeps the earlier behaviour (verify=False, warnings suppressed) for self-signed "
            "on-prem endpoints; set True for any endpoint with a trusted certificate."
        ),
    )

    reconciliation_cron: str = Field(
        default="0 * * * *",
        description="Cron for the RunMyJobs vs Dagster state reconciliation job.",
    )

    api_style: Literal["scheduler_api", "inbound_rest"] = Field(
        default="scheduler_api",
        description=(
            "REST path preset for the `jobs:` assets' submit / status / output / event calls. "
            "'scheduler_api' (default, today's paths): POST /scheduler/api/submitjob, GET "
            "/scheduler/api/processes/{id} (+ /stdout, /events). 'inbound_rest': Redwood's "
            "Inbound REST extension, POST /rest/v1/Job/{job_definition}/submit with the "
            "definition's parameters under `params`, status GET /rest/v1/Job/{id} (confirm "
            "against your tenant; override status_path), no output / event call. `endpoint` is "
            "the base URL the paths are appended to. The operational ops keep scheduler_api paths."
        ),
    )
    submit_path: Optional[str] = Field(
        default=None,
        description="Override the preset's submit path; '{job_definition}' is filled in, e.g. '/rest/v1/Job/{job_definition}/submit'.",
    )
    status_path: Optional[str] = Field(
        default=None,
        description="Override the preset's status path; '{id}' is the process id from the submit response, '{job_definition}' also works.",
    )
    output_path: Optional[str] = Field(
        default=None,
        description="Override the preset's output (stdout) path, with '{id}'. '' turns the output call off.",
    )
    event_path: Optional[str] = Field(
        default=None,
        description="Override the preset's completion-event path, with '{id}'. '' turns the event call off.",
    )
    api_key_env: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding an Inbound REST API key, sent as the X-API-KEY header instead of "
            "HTTP Basic auth (runmyjobs_user_env / runmyjobs_password_env) on the `jobs:` assets' calls."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Run My Jobs Integration', editable=True)

    name_prefix: str = Field(
        default="",
        description=(
            "Prefix for this instance's sensor, job, op and schedule names (e.g. 'fin_' -> "
            "'fin_runmyjobs_restart_process'), so two instances in one code location don't collide. "
            "Letters, digits and underscores only. Unset: the fixed names, as before."
        ),
    )

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"endpoint": "base_url", "api_key_env": "secret_env_var", "runmyjobs_user_env": "username_env_var", "runmyjobs_password_env": "password_env_var"}, service="RunMyJobs")
        pfx = _validated_name_prefix(self.name_prefix)
        demo_mode = self.demo_mode
        endpoint = self.endpoint
        group = self.group_name
        user_env = self.runmyjobs_user_env
        password_env = self.runmyjobs_password_env
        poll_interval = self.poll_interval_seconds
        poll_timeout = self.poll_timeout_seconds
        stdout_retrieval = self.stdout_retrieval
        verify_ssl = self.verify_ssl
        dry_run = self.dry_run
        api_style = self.api_style
        api_key_env = self.api_key_env
        paths = _rmj_paths(self.api_style, self.submit_path, self.status_path, self.output_path, self.event_path)

        resolved_upstream = [dg.AssetKey(dep.split("/")) for dep in self.upstream_deps]
        daily_partition = (
            dg.DailyPartitionsDefinition(start_date=self.partition_start_date, timezone=self.partition_timezone)
            if self.partition_type is not None else None
        )
        _partition_classes = {
            "daily": dg.DailyPartitionsDefinition, "hourly": dg.HourlyPartitionsDefinition,
            "weekly": dg.WeeklyPartitionsDefinition, "monthly": dg.MonthlyPartitionsDefinition,
        }
        if self.partition_type is None:
            job_partitions = None
        elif self.partition_type == "hourly":
            _start = self.partition_start_date if len(self.partition_start_date) > 10 else f"{self.partition_start_date}-00:00"
            job_partitions = dg.HourlyPartitionsDefinition(start_date=_start, timezone=self.partition_timezone)
        else:
            job_partitions = _partition_classes[self.partition_type](start_date=self.partition_start_date, timezone=self.partition_timezone)

        retry_policy = RetryPolicy(
            max_retries=self.max_retries,
            delay=self.retry_delay_seconds,
        )

        all_assets: List[dg.AssetsDefinition] = []

        for job in self.jobs:
            def _make_asset(
                _job=job,
                _endpoint=endpoint,
                _demo=demo_mode,
                _group=group,
                _upstream=resolved_upstream + [dg.AssetKey(d.split("/")) for d in job.deps],
            ):
                @dg.asset(
                    name=_job.asset_name,
                    kinds={"python", "runmyjobs"},
                    group_name=_group,
                    deps=_upstream,
                    partitions_def=job_partitions,
                    retry_policy=retry_policy,
                    pool=self.pool,
                    description=_job.description or (
                        f"RunMyJobs JobDefinition: {_job.job_definition}. "
                        f"Submits to {_job.application} (queue: {_job.queue or 'default'}), "
                        f"polls for completion, emits event."
                    ),
                    metadata={
                        "tier": "orchestration",
                        "domain": "runmyjobs",
                        "integration_pattern": "dagster-orchestrates-runmyjobs",
                        "scheduler_owner": "RunMyJobs",
                        "rmj_application": _job.application,
                        "rmj_queue": _job.queue,
                        "deployment_mode": "hybrid",
                    },
                )
                def _asset_fn(context: AssetExecutionContext) -> None:
                    start_time = time.time()
                    if dry_run:
                        scheduled = context.partition_key if context.has_partition_key else time.strftime("%Y-%m-%d")
                        payload = _submit_payload(_job, scheduled, api_style)
                        context.log.info(f"[dry_run] would POST {_endpoint}{_render_path(paths['submit'], _job.job_definition)} {json.dumps(payload)}")
                        context.add_output_metadata({
                            "dry_run": True, "status": "dry_run", "scheduled_time": scheduled, "demo_mode": _demo,
                        })
                        return
                    if _demo:
                        result = _simulate_runmyjobs(context, _job, _endpoint)
                    else:
                        result = _execute_runmyjobs(
                            context, _job, _endpoint,
                            user_env, password_env,
                            poll_interval, _job.timeout_seconds if _job.timeout_seconds is not None else poll_timeout, stdout_retrieval,
                            verify_ssl=verify_ssl, paths=paths, api_style=api_style, api_key_env=api_key_env,
                        )
                    duration = round(time.time() - start_time, 2)
                    context.add_output_metadata({
                        "external_process_id": result.get("process_id", "N/A"),
                        "status": result.get("status", "N/A"),
                        "scheduled_time": result.get("scheduled_time", "N/A"),
                        "duration_seconds": duration,
                        "demo_mode": _demo,
                        "dry_run": False,
                    })

                return _asset_fn

            all_assets.append(_make_asset())

        source_assets: List[dg.AssetsDefinition] = []
        for table in self.source_tables:
            table_deps = [dg.AssetKey(table.produced_by)] if table.produced_by else []

            def _make_source(
                _table=table,
                _deps=table_deps,
            ):
                @dg.asset(
                    name=_table.asset_name,
                    kinds={"runmyjobs", "database"},
                    group_name=_table.group_name,
                    deps=_deps,
                    description=_table.description or (
                        f"Table managed by RunMyJobs: {_table.table_name}. "
                        f"Data is loaded by RunMyJobs processes."
                    ),
                    metadata={
                        "tier": "bronze",
                        "domain": "runmyjobs_managed",
                        "table_name": _table.table_name,
                        "managed_by": "RunMyJobs",
                    },
                )
                def _source_fn(context: AssetExecutionContext) -> None:
                    context.log.info(f"[TABLE]  {_table.table_name}")
                    context.log.info(f"  Managed by: RunMyJobs (external)")
                    context.log.info(f"  Produced by: {_table.produced_by or 'unknown RMJ process'}")
                    context.log.info(f"  This asset represents the output data, visible in Dagster lineage")

                return _source_fn

            source_assets.append(_make_source())

        # Observed chains — RunMyJobs stays the master scheduler. These are
        # plain external AssetSpecs (no @asset body, nothing for Dagster to
        # submit/execute). `runmyjobs_external_monitor` below is the ONLY
        # thing that ever emits an event against them.
        observed_assets: List[dg.AssetSpec] = []
        # job_definition -> (asset_key, has_partitions) used by the sensor to
        # route each completed RunMyJobs process to the right Dagster asset.
        chain_map: dict = {}
        for chain in self.observed_chains:
            chain_deps = [dg.AssetKey(dep.split("/")) for dep in chain.deps]
            asset_key = dg.AssetKey([chain.asset_name])
            observed_assets.append(
                dg.AssetSpec(
                    key=asset_key,
                    description=chain.description or (
                        f"RunMyJobs-owned chain: {chain.job_definition}. RunMyJobs (not Dagster) "
                        f"schedules and executes this chain; Dagster only records completions."
                    ),
                    group_name=chain.group_name or group,
                    kinds={"runmyjobs"},
                    deps=chain_deps,
                    partitions_def=daily_partition,
                    metadata={
                        "dagster.observability_type": "external",
                        "runmyjobs_job_definition": chain.job_definition,
                        "rmj_application": chain.application,
                        "scheduler_owner": "RunMyJobs",
                        "integration_pattern": "runmyjobs-orchestrates-dagster-observes",
                    },
                )
            )
            chain_map[chain.job_definition] = asset_key

        _demo = demo_mode
        _ep = endpoint
        _business_date_param = self.business_date_parameter
        _chain_map = chain_map
        _has_partitions = bool(self.observed_chains) and daily_partition is not None
        _verify = self.verify_ssl

        @dg.sensor(
            name=f"{pfx}runmyjobs_external_execution_monitor",
            minimum_interval_seconds=60,
            default_status=dg.DefaultSensorStatus.STOPPED,
            description=(
                "Polls RunMyJobs for completed processes against `observed_chains` and emits one "
                "AssetMaterialization per completed process RunMyJobs ran -- Dagster never submits "
                "these chains itself."
            ),
        )
        def runmyjobs_external_monitor(context: dg.SensorEvaluationContext):
            if not _chain_map:
                context.log.info(
                    "No observed_chains configured -- nothing for this sensor to monitor. "
                    "Declare observed_chains: [...] to have this sensor record RunMyJobs completions."
                )
                return

            try:
                cursor_state = json.loads(context.cursor) if context.cursor else {}
            except (ValueError, TypeError):
                cursor_state = {}
            seen_ids = set(cursor_state.get("seen_process_ids") or [])
            last_run_end = cursor_state.get("last_run_end")

            events: List[dg.AssetMaterialization] = []
            max_run_end = last_run_end

            def _record(job_definition: str, process_id: str, run_end: Optional[str], business_date: Optional[str]):
                nonlocal max_run_end
                if process_id in seen_ids:
                    return
                asset_key = _chain_map.get(job_definition)
                if asset_key is None:
                    context.log.warning(
                        f"Completed RunMyJobs process for jobDefinition={job_definition!r} does not match "
                        f"any observed_chains entry -- skipping (known chains: {sorted(_chain_map)})"
                    )
                    return
                partition = business_date if (_has_partitions and business_date) else None
                if _has_partitions and not business_date:
                    context.log.warning(
                        f"Completed process {process_id} for {job_definition!r} had no "
                        f"'{_business_date_param}' parameter -- recording materialization without a partition."
                    )
                events.append(
                    dg.AssetMaterialization(
                        asset_key=asset_key,
                        partition=partition,
                        metadata={
                            "external_process_id": dg.MetadataValue.text(process_id),
                            "runmyjobs_job_definition": dg.MetadataValue.text(job_definition),
                            "status": dg.MetadataValue.text("Completed"),
                            "triggered_by": dg.MetadataValue.text("RunMyJobs schedule"),
                        },
                    )
                )
                seen_ids.add(process_id)
                if run_end and (max_run_end is None or run_end > max_run_end):
                    max_run_end = run_end

            if _demo:
                # Deterministic: one completion per declared chain per business date (today,
                # UTC) -- never a random asset, never a random duration. Once a chain's
                # process for today has been recorded it won't be replayed; a later tick
                # only emits again once the (simulated) business date advances.
                business_date = time.strftime("%Y-%m-%d", time.gmtime())
                for job_definition in sorted(_chain_map):
                    process_id = f"RMJ-{job_definition}-{business_date}"
                    context.log.info(
                        f"[DETECTED] {job_definition} Completed (processId={process_id}, "
                        f"{_business_date_param}={business_date}) -- RunMyJobs was the orchestrator"
                    )
                    _record(job_definition, process_id, run_end=f"{business_date}T00:00:00Z", business_date=business_date)
            else:
                import os
                import requests
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                user = os.environ.get(user_env)
                pw = os.environ.get(password_env)
                if not user or not pw:
                    context.log.warning(f"Missing {user_env}/{password_env} -- skipping this tick")
                else:
                    try:
                        headers = _rmj_headers(user, pw)
                        resp = requests.get(
                            f"{_ep}/scheduler/api/processes",
                            params={"status": "Completed", "limit": 100},
                            headers=headers, verify=_verify, timeout=30,
                        )
                        resp.raise_for_status()
                        for p in resp.json().get("processes", []):
                            job_definition = p.get("jobDefinition") or "unknown"
                            process_id = str(p.get("processId") or p.get("id") or "unknown")
                            run_end = p.get("runEnd") or p.get("endTime")
                            business_date = (p.get("parameters") or {}).get(_business_date_param)
                            _record(job_definition, process_id, run_end, business_date)
                    except Exception as e:
                        context.log.warning(f"RunMyJobs monitor failed: {e}")

            new_cursor = json.dumps({
                # Cap to bound cursor size -- a sorted trailing slice is sufficient since
                # process ids embed the business date / are issued in roughly increasing order.
                "seen_process_ids": sorted(seen_ids)[-500:],
                "last_run_end": max_run_end,
            })
            if events:
                yield dg.SensorResult(asset_events=events, cursor=new_cursor)
            else:
                context.update_cursor(new_cursor)

        operation_jobs: List[dg.JobDefinition] = []
        recon_schedules: List[dg.ScheduleDefinition] = []

        if self.include_operations:
            self._build_operation_jobs(operation_jobs, recon_schedules, _demo, _ep, user_env, password_env)

        @dg.sensor(
            name=f"{pfx}runmyjobs_inbound_trigger",
            minimum_interval_seconds=300,
            default_status=dg.DefaultSensorStatus.STOPPED,
            description=(
                "Monitors for RunMyJobs-initiated pipeline triggers. In production, "
                "a RunMyJobs job calls Dagster's GraphQL API (launchRun mutation) to "
                "start runs after a scheduled process completes."
            ),
        )
        def runmyjobs_inbound_trigger(context: dg.SensorEvaluationContext):
            last_cursor = int(context.cursor) if context.cursor else 0
            tick = last_cursor + 1
            if _demo and tick % 3 == 0:
                context.log.info(f"[INBOUND]  RunMyJobs trigger detected (tick {tick})")
                context.log.info(f"  Source: RunMyJobs scheduled process completion")
                context.log.info(f"  Action: In production, RunMyJobs calls:")
                context.log.info(f"    POST https://dagster.cloud/graphql")
                context.log.info(f"    mutation {{ launchRun(executionParams: {{ ... }}) }}")
                context.log.info(f"  This sensor confirms the inbound trigger was received")
            context.update_cursor(str(tick))

        return dg.Definitions(
            assets=[*all_assets, *source_assets, *observed_assets],
            sensors=[runmyjobs_external_monitor, runmyjobs_inbound_trigger],
            jobs=operation_jobs,
            schedules=recon_schedules,
        )

    def _build_operation_jobs(self, operation_jobs, recon_schedules, _demo, _ep, user_env, password_env):
        pfx = _validated_name_prefix(self.name_prefix)
        _verify = self.verify_ssl
        """Build the restart/hold/release/kill/reconcile ops+jobs (opt-in via include_operations)."""

        @dg.op(name=f"{pfx}restart_failed_runmyjobs_process", config_schema={"process_id": dg.Field(str, is_required=False, default_value="RMJ-UNKNOWN")})
        def restart_failed_runmyjobs_process(context: dg.OpExecutionContext):
            """Restart a failed RunMyJobs process. Config: {process_id: "RMJ-ABC"}."""
            process_id = context.op_config.get("process_id", "RMJ-UNKNOWN")
            if _demo:
                context.log.info(f"[RESTART] POST {_ep}/scheduler/api/processes/{process_id}/rerun")
                context.log.info(f"  Response: 200 OK — process resubmitted")
            else:
                import os
                import requests as _req
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                headers = _rmj_headers(u or "", p or "")
                _req.post(
                    f"{_ep}/scheduler/api/processes/{process_id}/rerun",
                    headers=headers, verify=_verify, timeout=30,
                ).raise_for_status()
                context.log.info(f"[RESTART] Process {process_id} resubmitted")

        @dg.op(name=f"{pfx}hold_runmyjobs_application", config_schema={
            "application": dg.Field(str, is_required=False, default_value="DAILY_BATCH"),
            "queue": dg.Field(str, is_required=False, default_value="prod_queue"),
        })
        def hold_runmyjobs_application(context: dg.OpExecutionContext):
            """Hold all processes in an application on a queue. Config: {application, queue}."""
            application = context.op_config.get("application", "DAILY_BATCH")
            queue = context.op_config.get("queue", "prod_queue")
            if _demo:
                context.log.info(f"[HOLD] All processes in {application} held on queue {queue}")
            else:
                import os
                import requests as _req
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                headers = _rmj_headers(u or "", p or "")
                _req.post(
                    f"{_ep}/scheduler/api/applications/{application}/hold",
                    json={"queue": queue}, headers=headers, verify=_verify, timeout=30,
                ).raise_for_status()

        @dg.op(name=f"{pfx}release_held_runmyjobs_processes", config_schema={"application": dg.Field(str, is_required=False, default_value="DAILY_BATCH")})
        def release_held_runmyjobs_processes(context: dg.OpExecutionContext):
            """Release held processes. Config: {application}."""
            application = context.op_config.get("application", "DAILY_BATCH")
            if _demo:
                context.log.info(f"[RELEASE] All held processes in {application} released")
            else:
                import os
                import requests as _req
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                headers = _rmj_headers(u or "", p or "")
                _req.post(
                    f"{_ep}/scheduler/api/applications/{application}/release",
                    headers=headers, verify=_verify, timeout=30,
                ).raise_for_status()

        @dg.op(name=f"{pfx}kill_runmyjobs_process", config_schema={"process_id": dg.Field(str, is_required=False, default_value="RMJ-UNKNOWN")})
        def kill_runmyjobs_process(context: dg.OpExecutionContext):
            """Kill a running process. Config: {process_id}."""
            process_id = context.op_config.get("process_id", "RMJ-UNKNOWN")
            if _demo:
                context.log.info(f"[KILL] Process {process_id} terminated")
            else:
                import os
                import requests as _req
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                headers = _rmj_headers(u or "", p or "")
                _req.post(
                    f"{_ep}/scheduler/api/processes/{process_id}/kill",
                    headers=headers, verify=_verify, timeout=30,
                ).raise_for_status()

        @dg.op(name=f"{pfx}reconcile_runmyjobs_state")
        def reconcile_runmyjobs_state(context: dg.OpExecutionContext):
            """Compare Dagster's view with RunMyJobs' actual state."""
            if _demo:
                context.log.info(f"[RECON] GET {_ep}/scheduler/api/processes?since=1h")
                context.log.info(f"  RunMyJobs: 52 processes — 44 Completed, 3 Error, 4 Running, 1 Waiting Time")
                context.log.info(f"  Dagster: materializations for 42 of 44 'Completed' processes")
                context.log.info(f"  DRIFT: 2 processes completed in RMJ but not in Dagster")
                context.log.info(f"  ALERT: 3 processes in 'Error' — manual review required")
            else:
                import os
                import requests as _req
                import urllib3
                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                headers = _rmj_headers(u or "", p or "")
                resp = _req.get(
                    f"{_ep}/scheduler/api/processes",
                    params={"since": "1h", "limit": 200},
                    headers=headers, verify=_verify, timeout=30,
                )
                resp.raise_for_status()
                processes = resp.json().get("processes", [])
                by_status: dict = {}
                for pr in processes:
                    by_status.setdefault(pr.get("status", "?"), []).append(pr)
                context.log.info(f"[RECON] RunMyJobs: {len(processes)} processes")
                for st, prs in sorted(by_status.items()):
                    context.log.info(f"  {st}: {len(prs)}")
                for pr in by_status.get("Error", []):
                    context.log.warning(f"  ALERT: {pr.get('jobDefinition')} — Error")

        @dg.job(name=f"{pfx}runmyjobs_restart_process", description="Restart a failed RunMyJobs process.")
        def runmyjobs_restart_process():
            restart_failed_runmyjobs_process()

        @dg.job(name=f"{pfx}runmyjobs_hold_application", description="Hold all processes in a RunMyJobs application.")
        def runmyjobs_hold_application():
            hold_runmyjobs_application()

        @dg.job(name=f"{pfx}runmyjobs_release_processes", description="Release held RunMyJobs processes.")
        def runmyjobs_release_processes():
            release_held_runmyjobs_processes()

        @dg.job(name=f"{pfx}runmyjobs_kill_process", description="Kill a running RunMyJobs process.")
        def runmyjobs_kill_process():
            kill_runmyjobs_process()

        @dg.job(name=f"{pfx}runmyjobs_reconciliation", description="Reconcile Dagster state with RunMyJobs — detect drift.")
        def runmyjobs_reconciliation():
            reconcile_runmyjobs_state()

        recon_schedule = dg.ScheduleDefinition(
            name=f"{pfx}runmyjobs_reconciliation_schedule",
            job=runmyjobs_reconciliation,
            cron_schedule=self.reconciliation_cron,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )

        operation_jobs.extend([
            runmyjobs_restart_process, runmyjobs_hold_application,
            runmyjobs_release_processes, runmyjobs_kill_process,
            runmyjobs_reconciliation,
        ])
        recon_schedules.append(recon_schedule)
