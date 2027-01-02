"""Control-M Automation API integration component.

Bidirectional integration between Dagster and BMC Control-M for
distributed / z/OS batch:

  Dagster → Control-M:
    - Submit jobs via Automation API (POST /run/order)
    - Poll job status (GET /run/jobs/status)
    - Retrieve job output (GET {outputURI})
    - Send feedback events (POST /run/event/{runId})
    - Session management (POST /session/login, /session/logout)

  Control-M → Dagster:
    - Control-M calls Dagster's GraphQL API (launchRun mutation)
    - Can target specific partitions (batch date = partition key)
    - Parameters passed via runConfigData

Each declared job becomes a daily-partitioned Dagster asset. Operational
concerns (restart / hold / free / kill / reconcile) ship as jobs backed
by ops so the customer can wire them into Dagster+ Automations, run them
from the UI, or invoke them via the GraphQL API.

Every YAML knob has a `demo_mode` shortcut that simulates the Automation
API on stdout — makes it possible to demo the full Dagster surface with
zero external dependencies, then flip `demo_mode: false` when a real
Control-M endpoint is available.

Environment variables (production mode only):
  CONTROLM_USER          — Automation API username
  CONTROLM_PASSWORD      — Automation API password

API reference:
  https://docs.bmc.com/docs/automation-api
  https://github.com/controlm/automation-api-quickstart
"""
import json
import re
import time
import uuid
from typing import List, Optional

import dagster as dg
from dagster import AssetExecutionContext, RetryPolicy
from pydantic import ConfigDict, Field


# ═════════════════════════════════════════════════════════════════════
# Specs
# ═════════════════════════════════════════════════════════════════════

class ControlMJobSpec(dg.Model, dg.Resolvable):
    """A Control-M job wrapped as a daily-partitioned Dagster asset."""

    model_config = ConfigDict(extra="forbid")

    job_name: str = Field(description="Control-M job name (as it appears in the folder definition).")
    asset_name: str = Field(description="Dagster asset name that wraps this job.")
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    folder: str = Field(default="", description="Control-M folder that owns the job.")
    application: str = Field(default="", description="Control-M application tag (e.g. CORE_BANKING).")
    sub_application: str = Field(default="", description="Control-M sub-application tag (e.g. SETTLEMENT).")
    host: str = Field(
        default="",
        description=(
            "Control-M agent host that runs the job (shown as metadata). Sent as the order's "
            "`ctm` (Control-M server) only when neither this job's nor the component's "
            "ctm_server is set, which keeps older YAML working."
        ),
    )
    ctm_server: str = Field(
        default="",
        description="Control-M server (the order's `ctm`) for this job; overrides the component-level ctm_server.",
    )
    run_as: str = Field(default="svc_dagster", description="OS user Control-M runs the job as.")
    deps: List[str] = Field(
        default_factory=list,
        description=(
            "Upstream asset keys (slash-separated for nested keys) specific to THIS job, "
            "overriding the component-level `upstream_deps`. Leave empty to fall back to "
            "`upstream_deps` -- set this when different Control-M jobs in the same component "
            "instance need different upstreams."
        ),
    )


class ControlMSourceTableSpec(dg.Model, dg.Resolvable):
    """A table loaded by a Control-M job that Dagster observes (not orchestrates)."""

    model_config = ConfigDict(extra="forbid")

    table_name: str = Field(description="Fully-qualified table name (SCHEMA.TABLE).")
    asset_name: str = Field(description="Dagster asset name that represents the table.")
    description: str = Field(default="", description="Prose description shown in the Dagster UI.")
    group_name: str = Field(default="controlm_managed_data", description="Dagster asset group for this table.")
    produced_by: Optional[str] = Field(
        default=None,
        description="Asset name of the Control-M job that loads this table (creates lineage).",
    )


# ═════════════════════════════════════════════════════════════════════
# Order helpers
# ═════════════════════════════════════════════════════════════════════

def _run_logical_date(context):
    """The run's logical date (a datetime.date) from its 'logical_date' tag (cron_schedule's
    add_logical_date_tag) or the schedule's 'dagster/scheduled_execution_time' tag; None
    when the run has neither (a manual launch)."""
    import re
    from datetime import date

    run = getattr(context, "run", None) or getattr(context, "dagster_run", None)
    tags = getattr(run, "tags", None) or {}
    for key in ("logical_date", "dagster/scheduled_execution_time"):
        m = re.match(r"(\d{4})-(\d{2})-(\d{2})", str(tags.get(key) or ""))
        if m:
            return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    return None


def _order_date(context, odate_format: str = "%Y%m%d") -> str:
    """The order's ODATE: the partition's date when the asset is partitioned, else the run's
    logical date, else today (local time, like Control-M's own order date). Formatted with
    odate_format (the Automation API takes YYYYMMDD)."""
    from datetime import date, datetime

    if context.has_partition_key:
        d = datetime.strptime(context.partition_key[:10], "%Y-%m-%d").date()
    else:
        d = _run_logical_date(context) or date.today()
    return d.strftime(odate_format)


def _ctm_for(job, default_ctm_server: str = "") -> str:
    """The order's `ctm` (Control-M server): job.ctm_server, else the component's ctm_server,
    else job.host (the old behaviour, when host held the server name)."""
    return job.ctm_server or default_ctm_server or job.host


def _verify_arg(verify_ssl: bool = True, ca_bundle_path: Optional[str] = None):
    """requests' verify= value: a CA bundle path, True, or False."""
    if ca_bundle_path:
        return ca_bundle_path
    return bool(verify_ssl)


def _quiet_insecure_warning(verify) -> None:
    if verify is False:
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


# ═════════════════════════════════════════════════════════════════════
# Demo simulator
# ═════════════════════════════════════════════════════════════════════

def _simulate_controlm(context: AssetExecutionContext, job: ControlMJobSpec, endpoint: str,
                       odate_format: str = "%Y%m%d", ctm_server: str = "") -> dict:
    """Simulate the full Automation API lifecycle to stdout — zero external deps."""
    job_id = f"CTM-{uuid.uuid4().hex[:8].upper()}"
    odate = _order_date(context, odate_format)

    payload = {
        "ctm": _ctm_for(job, ctm_server), "folder": job.folder, "jobs": job.job_name,
        "hold": "false", "odate": odate,
    }
    context.log.info(f"[LOGIN]    POST {endpoint}/session/login")
    context.log.info(f"  Response: 200 OK — token acquired")
    context.log.info(f"[SUBMIT]   POST {endpoint}/run/order")
    context.log.info(f"  Payload: {json.dumps(payload, indent=2)}")
    context.log.info(f"  Response: 200 OK — runId: {job_id}")

    for state in ["Submitted", "Wait Condition", "Executing", "Executing", "Ended OK"]:
        context.log.info(f"[POLL]     GET {endpoint}/run/jobs/status?runId={job_id} -> {state}")

    context.log.info(f"[OUTPUT]   GET {{outputURI}} -> 847 lines")
    context.log.info(f"[DONE]     {job.job_name} -> Ended OK (runId: {job_id}, ODATE: {odate})")

    feedback = {
        "eventType": "DAGSTER_JOB_COMPLETE",
        "jobName": job.job_name,
        "runId": job_id,
        "status": "SUCCESS",
        "odate": odate,
        "dagsterRunId": context.run_id,
    }
    context.log.info(f"[FEEDBACK] POST {endpoint}/run/event/{job_id}")
    context.log.info(f"  Event: {json.dumps(feedback, indent=2)}")
    context.log.info(f"[LOGOUT]   POST {endpoint}/session/logout")

    return {"run_id": job_id, "status": "Ended OK", "odate": odate, "target": "controlm"}


# ═════════════════════════════════════════════════════════════════════
# Production executor
# ═════════════════════════════════════════════════════════════════════

def _execute_controlm(
    context: AssetExecutionContext,
    job: ControlMJobSpec,
    endpoint: str,
    user_env: str,
    password_env: str,
    poll_interval: int,
    poll_timeout: int,
    spool_retrieval: bool,
    odate_format: str = "%Y%m%d",
    ctm_server: str = "",
    verify=True,
) -> dict:
    """Real Automation API v2 lifecycle. Ref: automation-api-quickstart."""
    import os
    import requests
    _quiet_insecure_warning(verify)

    user = os.environ.get(user_env)
    password = os.environ.get(password_env)
    if not user or not password:
        raise RuntimeError(f"Missing {user_env} and/or {password_env} environment variables")

    odate = _order_date(context, odate_format)

    context.log.info(f"[LOGIN]  POST {endpoint}/session/login")
    login_resp = requests.post(
        f"{endpoint}/session/login",
        json={"username": user, "password": password},
        verify=verify, timeout=30,
    )
    login_resp.raise_for_status()
    login_data = login_resp.json()
    if "errors" in login_data:
        raise RuntimeError(f"Control-M login failed: {login_data['errors']}")
    token = login_data.get("token")
    if not token:
        raise RuntimeError("No token returned from Control-M login")

    headers = {"Authorization": f"Bearer {token}"}
    context.log.info(f"  Token acquired")

    try:
        order_payload = {
            "ctm": _ctm_for(job, ctm_server), "folder": job.folder,
            "jobs": job.job_name, "hold": "false", "odate": odate,
        }
        context.log.info(f"[SUBMIT] POST {endpoint}/run/order — {job.job_name} (ODATE: {odate})")
        resp = requests.post(f"{endpoint}/run/order", json=order_payload, headers=headers, verify=verify, timeout=30)
        resp.raise_for_status()
        run_id = resp.json().get("runId", resp.json().get("jobId", "unknown"))
        context.log.info(f"  runId: {run_id}")

        start = time.time()
        terminal_states = {"Ended OK", "Ended Not OK", "Wait User"}
        status = "UNKNOWN"
        output_uri = None

        while time.time() - start < poll_timeout:
            resp = requests.get(
                f"{endpoint}/run/jobs/status", params={"runId": run_id},
                headers=headers, verify=verify, timeout=30,
            )
            resp.raise_for_status()
            for s in resp.json().get("statuses", []):
                if s.get("jobId") == run_id or s.get("name") == job.job_name:
                    status = s.get("status", "UNKNOWN")
                    output_uri = s.get("outputURI")
                    break
            context.log.info(f"[POLL]   {job.job_name} -> {status}")
            if status in terminal_states:
                break
            time.sleep(poll_interval)
        else:
            raise TimeoutError(f"{job.job_name} timed out after {poll_timeout}s")

        if status != "Ended OK":
            raise RuntimeError(f"{job.job_name} finished: {status}")

        output_lines = 0
        if output_uri and spool_retrieval:
            context.log.info(f"[OUTPUT] GET {output_uri}")
            out_resp = requests.get(output_uri, headers=headers, verify=verify, timeout=30)
            if out_resp.ok:
                output_lines = len(out_resp.text.split("\n"))
                context.log.info(f"  {output_lines} lines")
                for line in out_resp.text.split("\n")[:20]:
                    context.log.info(f"    {line}")

        feedback = {
            "eventType": "DAGSTER_JOB_COMPLETE",
            "jobName": job.job_name, "runId": run_id,
            "status": "SUCCESS", "odate": odate,
            "dagsterRunId": context.run_id,
        }
        requests.post(f"{endpoint}/run/event/{run_id}", json=feedback, headers=headers, verify=verify, timeout=30)
        context.log.info(f"[FEEDBACK] Sent completion event")

        return {"run_id": run_id, "status": status, "odate": odate, "output_lines": output_lines, "target": "controlm"}

    finally:
        try:
            requests.post(f"{endpoint}/session/logout", json={"token": token, "username": user}, verify=verify, timeout=10)
            context.log.info(f"[LOGOUT] Session closed")
        except Exception as e:
            context.log.warning(f"Control-M logout failed: {e}")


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


class ControlMIntegrationComponent(dg.Component, dg.Model, dg.Resolvable):
    """BMC Control-M Automation API integration.

    Each declared job becomes a daily-partitioned Dagster asset with a
    retry policy. Optional source-table declarations bring Control-M-managed
    tables into Dagster's lineage graph. Operational tasks (restart / hold
    / free / kill / reconcile) ship as Dagster jobs.

    `demo_mode: true` simulates the Automation API on stdout so the whole
    component runs end-to-end with no Control-M endpoint (every job "Ends OK").
    The default is false: set `CONTROLM_USER` / `CONTROLM_PASSWORD` to hit a
    real Automation API server.
    """

    demo_mode: bool = Field(
        default=False,
        description=(
            "Simulate the Automation API on stdout (no external calls; every job reports "
            "'Ended OK'). For demos and tests only. Default false (it was true before: a bridge "
            "that silently pretends a job ran is unsafe outside a demo)."
        ),
    )
    ctm_server: str = Field(
        default="",
        description=(
            "Control-M server sent as each order's `ctm` (a job's own ctm_server overrides it). "
            "Unset: the job's `host` is sent, as before."
        ),
    )
    odate_format: str = Field(
        default="%Y%m%d",
        description="strftime format of the order's `odate`. The Automation API takes YYYYMMDD (the default).",
    )
    partition_type: str = Field(
        default="daily",
        description=(
            "'daily' (default): each job asset is daily-partitioned and orders with the "
            "partition's date. 'none': unpartitioned assets that order with the run's logical "
            "date (its 'logical_date' or 'dagster/scheduled_execution_time' tag), else today -- "
            "so a bridged job can ride in an unpartitioned scheduled run."
        ),
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "end_offset of the daily partitions. 0 (default): partitions end yesterday, so a "
            "schedule orders the previous day's ODATE. 1: today's partition exists, so a "
            "schedule ordering the latest partition orders today's ODATE."
        ),
    )
    name_prefix: str = Field(
        default="",
        description=(
            "Prefix for this instance's sensor, job, op and schedule names (e.g. 'fin_' -> "
            "'fin_controlm_restart_job'), so two instances in one code location don't collide. "
            "Unset: the fixed names, as before."
        ),
    )
    verify_ssl: bool = Field(
        default=True,
        description="Verify the Automation API's TLS certificate (default true; it was never verified before). Set false only for a lab server.",
    )
    ca_bundle_path: Optional[str] = Field(
        default=None,
        description="Path to a CA bundle (PEM) used to verify the Automation API's certificate, e.g. an internal CA. Overrides verify_ssl.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Control-M login in this project (a service_login_resource component). It fills in whichever of these are left empty: endpoint, controlm_user_env, controlm_password_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    endpoint: str = Field(
        default="https://controlm.internal:8443/automation-api",
        description="Control-M Automation API base URL (used when demo_mode=false).",
    )
    jobs: List[ControlMJobSpec] = Field(
        default_factory=list,
        description="Control-M jobs to wrap as daily-partitioned Dagster assets.",
    )
    source_tables: List[ControlMSourceTableSpec] = Field(
        default_factory=list,
        description="Tables loaded by Control-M that Dagster observes (adds to lineage).",
    )
    upstream_deps: List[str] = Field(
        default_factory=list,
        description=(
            "Default upstream asset keys (slash-separated for nested keys) that must complete "
            "before jobs run. Applies to every job in `jobs:` EXCEPT a job that sets its own "
            "`deps:` list, which overrides this default for that job only -- use per-job `deps:` "
            "when different Control-M jobs declared from the same component instance need "
            "different upstreams."
        ),
    )
    group_name: str = Field(
        default="controlm_integration",
        description="Dagster asset group for the job assets.",
    )

    controlm_user_env: str = Field(
        default="CONTROLM_USER",
        description="Env var holding the Automation API username.",
    )
    controlm_password_env: str = Field(
        default="CONTROLM_PASSWORD",
        description="Env var holding the Automation API password.",
    )

    poll_interval_seconds: int = Field(default=10, description="Seconds between Control-M status polls.")
    poll_timeout_seconds: int = Field(default=3600, description="Total seconds to wait for terminal status before failing.")
    spool_retrieval: bool = Field(default=True, description="Retrieve job spool output on completion.")

    max_retries: int = Field(default=2, description="Dagster-side asset retries on failure.")
    retry_delay_seconds: int = Field(default=60, description="Delay between Dagster asset retries.")

    partition_start_date: str = Field(
        default="2024-01-01",
        description="Start date for the daily partitioned assets (ODATE origin).",
    )

    reconciliation_cron: str = Field(
        default="0 * * * *",
        description="Cron for the Control-M vs Dagster state reconciliation job.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Control M Integration', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"endpoint": "base_url", "controlm_user_env": "username_env_var", "controlm_password_env": "password_env_var"}, service="Control-M")
        demo_mode = self.demo_mode
        endpoint = self.endpoint
        group = self.group_name
        user_env = self.controlm_user_env
        password_env = self.controlm_password_env
        poll_interval = self.poll_interval_seconds
        poll_timeout = self.poll_timeout_seconds
        spool_retrieval = self.spool_retrieval

        resolved_upstream = [dg.AssetKey(dep.split("/")) for dep in self.upstream_deps]
        if self.partition_type not in ("daily", "none"):
            raise ValueError(f"partition_type must be 'daily' or 'none'; got {self.partition_type!r}.")
        daily_partition = (
            dg.DailyPartitionsDefinition(start_date=self.partition_start_date, end_offset=self.partition_end_offset)
            if self.partition_type == "daily" else None
        )
        odate_format = self.odate_format
        ctm_server = self.ctm_server
        _verify = _verify_arg(self.verify_ssl, self.ca_bundle_path)
        p = _validated_name_prefix(self.name_prefix)

        retry_policy = RetryPolicy(
            max_retries=self.max_retries,
            delay=self.retry_delay_seconds,
        )

        all_assets: List[dg.AssetsDefinition] = []

        for job in self.jobs:
            job_upstream = (
                [dg.AssetKey(dep.split("/")) for dep in job.deps] if job.deps else resolved_upstream
            )

            def _make_asset(
                _job=job,
                _endpoint=endpoint,
                _demo=demo_mode,
                _group=group,
                _upstream=job_upstream,
            ):
                @dg.asset(
                    name=_job.asset_name,
                    kinds={"python", "control-m"},
                    group_name=_group,
                    deps=_upstream,
                    partitions_def=daily_partition,
                    retry_policy=retry_policy,
                    description=_job.description or (
                        f"Control-M job: {_job.job_name}. "
                        f"Submits to {_job.application}/{_job.sub_application}, "
                        f"polls for completion, sends feedback."
                    ),
                    metadata={
                        "tier": "orchestration",
                        "domain": "controlm",
                        "integration_pattern": "dagster-orchestrates-controlm",
                        "scheduler_owner": "Control-M",
                        "controlm_folder": _job.folder,
                        "controlm_application": _job.application,
                        "controlm_server": _ctm_for(_job, ctm_server),
                        "controlm_host": _job.host,
                        "deployment_mode": "hybrid",
                    },
                )
                def _asset_fn(context: AssetExecutionContext) -> None:
                    start_time = time.time()
                    if _demo:
                        result = _simulate_controlm(context, _job, _endpoint, odate_format, ctm_server)
                    else:
                        result = _execute_controlm(
                            context, _job, _endpoint,
                            user_env, password_env,
                            poll_interval, poll_timeout, spool_retrieval,
                            odate_format=odate_format, ctm_server=ctm_server, verify=_verify,
                        )
                    duration = round(time.time() - start_time, 2)
                    context.add_output_metadata({
                        "external_job_id": result.get("run_id", "N/A"),
                        "status": result.get("status", "N/A"),
                        "odate": result.get("odate", "N/A"),
                        "duration_seconds": duration,
                        "demo_mode": _demo,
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
                    kinds={"control-m", "database"},
                    group_name=_table.group_name,
                    deps=_deps,
                    description=_table.description or (
                        f"Table managed by Control-M: {_table.table_name}. "
                        f"Data is loaded by Control-M batch jobs."
                    ),
                    metadata={
                        "tier": "bronze",
                        "domain": "controlm_managed",
                        "table_name": _table.table_name,
                        "managed_by": "Control-M",
                    },
                )
                def _source_fn(context: AssetExecutionContext) -> None:
                    context.log.info(f"[TABLE]  {_table.table_name}")
                    context.log.info(f"  Managed by: Control-M (external)")
                    context.log.info(f"  Produced by: {_table.produced_by or 'unknown Control-M job'}")
                    context.log.info(f"  This asset represents the output data, visible in Dagster lineage")

                return _source_fn

            source_assets.append(_make_source())

        _demo = demo_mode
        _ep = endpoint

        @dg.sensor(
            name=f"{p}controlm_external_execution_monitor",
            minimum_interval_seconds=60,
            default_status=dg.DefaultSensorStatus.STOPPED,
            description="Monitors Control-M for job completions Dagster didn't trigger.",
        )
        def controlm_external_monitor(context: dg.SensorEvaluationContext):
            import random as _rand
            last_cursor = context.cursor or "0|"
            parts = last_cursor.split("|")
            tick = int(parts[0]) + 1

            if _demo:
                run_id = f"ext-{uuid.uuid4().hex[:8]}"
                context.log.info(f"[DETECTED] External Control-M execution")
                context.log.info(f"  Triggered by: Control-M scheduled batch")
                context.log.info(f"  Return code: ENDED_OK")
                context.log.info(f"  Duration: {_rand.randint(60, 600)}s")
                context.log.info(f"  Run ID: {run_id}")
                context.log.info(f"  Dagster was NOT the orchestrator — recording observation")

                first_asset = self.jobs[0].asset_name if self.jobs else "controlm_job"
                observation = dg.AssetObservation(
                    asset_key=dg.AssetKey(first_asset),
                    metadata={
                        "external_run_id": dg.MetadataValue.text(run_id),
                        "platform": dg.MetadataValue.text("controlm"),
                        "triggered_by": dg.MetadataValue.text("Control-M scheduled batch"),
                    },
                )
                context.update_cursor(f"{tick}|{time.strftime('%Y-%m-%dT%H:%M:%SZ')}")
                yield dg.SensorResult(asset_events=[observation])
                return
            else:
                import os
                import requests
                _quiet_insecure_warning(_verify)
                user = os.environ.get(user_env)
                pw = os.environ.get(password_env)
                if user and pw:
                    try:
                        login = requests.post(f"{_ep}/session/login", json={"username": user, "password": pw}, verify=_verify, timeout=30)
                        login.raise_for_status()
                        token = login.json().get("token")
                        headers = {"Authorization": f"Bearer {token}"}
                        resp = requests.get(f"{_ep}/run/jobs/status", params={"status": "Ended OK"}, headers=headers, verify=_verify, timeout=30)
                        resp.raise_for_status()
                        for s in resp.json().get("statuses", []):
                            observation = dg.AssetObservation(
                                asset_key=dg.AssetKey(f"controlm_{s.get('name', 'unknown').lower().replace(' ', '_')}"),
                                metadata={
                                    "external_job_id": dg.MetadataValue.text(s.get("jobId", "unknown")),
                                    "status": dg.MetadataValue.text(s.get("status", "unknown")),
                                },
                            )
                            context.update_cursor(f"{tick}|{time.strftime('%Y-%m-%dT%H:%M:%SZ')}")
                            yield dg.SensorResult(asset_events=[observation])
                            return
                        requests.post(f"{_ep}/session/logout", json={"token": token, "username": user}, verify=_verify, timeout=10)
                    except Exception as e:
                        context.log.warning(f"Control-M monitor failed: {e}")

            context.update_cursor(f"{tick}|{time.strftime('%Y-%m-%dT%H:%M:%SZ')}")

        @dg.op(name=f"{p}restart_failed_controlm_job", config_schema={"run_id": dg.Field(str, is_required=False, default_value="CTM-UNKNOWN")})
        def restart_failed_controlm_job(context: dg.OpExecutionContext):
            """Restart a failed Control-M job. Config: {run_id: "CTM-ABC"}."""
            run_id = context.op_config.get("run_id", "CTM-UNKNOWN")
            if _demo:
                context.log.info(f"[RESTART]  POST {_ep}/run/runNow — runId: {run_id}")
                context.log.info(f"  Response: 200 OK — job resubmitted")
            else:
                import os
                import requests as _req
                _quiet_insecure_warning(_verify)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                login = _req.post(f"{_ep}/session/login", json={"username": u, "password": p}, verify=_verify, timeout=30)
                login.raise_for_status()
                tk = login.json()["token"]
                try:
                    _req.post(f"{_ep}/run/runNow", json={"runId": run_id}, headers={"Authorization": f"Bearer {tk}"}, verify=_verify, timeout=30).raise_for_status()
                    context.log.info(f"[RESTART] Job {run_id} resubmitted")
                finally:
                    _req.post(f"{_ep}/session/logout", json={"token": tk, "username": u}, verify=_verify, timeout=10)

        @dg.op(name=f"{p}hold_controlm_folder", config_schema={
            "folder": dg.Field(str, is_required=False, default_value="DAILY_BATCH"),
            "server": dg.Field(str, is_required=False, default_value="ctm-agent-prod-01"),
        })
        def hold_controlm_folder(context: dg.OpExecutionContext):
            """Hold all jobs in a folder. Config: {folder, server}."""
            folder = context.op_config.get("folder", "DAILY_BATCH")
            server = context.op_config.get("server", "ctm-agent-prod-01")
            if _demo:
                context.log.info(f"[HOLD] All jobs in {folder} held on {server}")
            else:
                import os
                import requests as _req
                _quiet_insecure_warning(_verify)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                login = _req.post(f"{_ep}/session/login", json={"username": u, "password": p}, verify=_verify, timeout=30)
                login.raise_for_status()
                tk = login.json()["token"]
                try:
                    _req.post(f"{_ep}/run/order", json={"ctm": server, "folder": folder, "hold": "true"}, headers={"Authorization": f"Bearer {tk}"}, verify=_verify, timeout=30).raise_for_status()
                finally:
                    _req.post(f"{_ep}/session/logout", json={"token": tk, "username": u}, verify=_verify, timeout=10)

        @dg.op(name=f"{p}free_held_controlm_jobs", config_schema={"folder": dg.Field(str, is_required=False, default_value="DAILY_BATCH")})
        def free_held_controlm_jobs(context: dg.OpExecutionContext):
            """Release held jobs. Config: {folder}."""
            folder = context.op_config.get("folder", "DAILY_BATCH")
            if _demo:
                context.log.info(f"[FREE] All held jobs in {folder} released")
            else:
                import os
                import requests as _req
                _quiet_insecure_warning(_verify)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                login = _req.post(f"{_ep}/session/login", json={"username": u, "password": p}, verify=_verify, timeout=30)
                login.raise_for_status()
                tk = login.json()["token"]
                try:
                    _req.post(f"{_ep}/run/order", json={"folder": folder, "hold": "false"}, headers={"Authorization": f"Bearer {tk}"}, verify=_verify, timeout=30).raise_for_status()
                finally:
                    _req.post(f"{_ep}/session/logout", json={"token": tk, "username": u}, verify=_verify, timeout=10)

        @dg.op(name=f"{p}kill_controlm_job", config_schema={"job_id": dg.Field(str, is_required=False, default_value="CTM-UNKNOWN")})
        def kill_controlm_job(context: dg.OpExecutionContext):
            """Kill a running job. Config: {job_id}."""
            job_id = context.op_config.get("job_id", "CTM-UNKNOWN")
            if _demo:
                context.log.info(f"[KILL] Job {job_id} terminated")
            else:
                import os
                import requests as _req
                _quiet_insecure_warning(_verify)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                login = _req.post(f"{_ep}/session/login", json={"username": u, "password": p}, verify=_verify, timeout=30)
                login.raise_for_status()
                tk = login.json()["token"]
                try:
                    _req.delete(f"{_ep}/run/job/{job_id}/kill", headers={"Authorization": f"Bearer {tk}"}, verify=_verify, timeout=30).raise_for_status()
                finally:
                    _req.post(f"{_ep}/session/logout", json={"token": tk, "username": u}, verify=_verify, timeout=10)

        @dg.op(name=f"{p}reconcile_controlm_state")
        def reconcile_controlm_state(context: dg.OpExecutionContext):
            """Compare Dagster's view with Control-M's actual state."""
            if _demo:
                context.log.info(f"[RECON] GET {_ep}/run/jobs/status")
                context.log.info(f"  Control-M: 47 jobs — 38 Ended OK, 3 Ended Not OK, 4 Executing, 2 Wait Condition")
                context.log.info(f"  Dagster: materializations for 36 of 38 'Ended OK' jobs")
                context.log.info(f"  DRIFT: 2 jobs completed in Control-M but not in Dagster")
                context.log.info(f"  ALERT: 3 jobs in 'Ended Not OK' — manual review required")
            else:
                import os
                import requests as _req
                _quiet_insecure_warning(_verify)
                u, p = os.environ.get(user_env), os.environ.get(password_env)
                login = _req.post(f"{_ep}/session/login", json={"username": u, "password": p}, verify=_verify, timeout=30)
                login.raise_for_status()
                tk = login.json()["token"]
                try:
                    resp = _req.get(f"{_ep}/run/jobs/status", headers={"Authorization": f"Bearer {tk}"}, verify=_verify, timeout=30)
                    resp.raise_for_status()
                    statuses = resp.json().get("statuses", [])
                    by_status: dict = {}
                    for s in statuses:
                        by_status.setdefault(s.get("status", "?"), []).append(s)
                    context.log.info(f"[RECON] Control-M: {len(statuses)} jobs")
                    for st, jobs in sorted(by_status.items()):
                        context.log.info(f"  {st}: {len(jobs)}")
                    for j in by_status.get("Ended Not OK", []):
                        context.log.warning(f"  ALERT: {j.get('name')} — Ended Not OK")
                finally:
                    _req.post(f"{_ep}/session/logout", json={"token": tk, "username": u}, verify=_verify, timeout=10)

        @dg.job(name=f"{p}controlm_restart_job", description="Restart a failed Control-M job.")
        def controlm_restart_job():
            restart_failed_controlm_job()

        @dg.job(name=f"{p}controlm_hold_folder", description="Hold all jobs in a Control-M folder.")
        def controlm_hold_folder():
            hold_controlm_folder()

        @dg.job(name=f"{p}controlm_free_folder", description="Release held Control-M jobs.")
        def controlm_free_folder():
            free_held_controlm_jobs()

        @dg.job(name=f"{p}controlm_kill_job", description="Kill a running Control-M job.")
        def controlm_kill_job():
            kill_controlm_job()

        @dg.job(name=f"{p}controlm_reconciliation", description="Reconcile Dagster state with Control-M — detect drift.")
        def controlm_reconciliation():
            reconcile_controlm_state()

        recon_schedule = dg.ScheduleDefinition(
            name=f"{p}controlm_reconciliation_schedule",
            job=controlm_reconciliation,
            cron_schedule=self.reconciliation_cron,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )

        @dg.sensor(
            name=f"{p}controlm_inbound_trigger",
            minimum_interval_seconds=300,
            default_status=dg.DefaultSensorStatus.STOPPED,
            description=(
                "Monitors for Control-M-initiated pipeline triggers. In production, "
                "Control-M calls Dagster's GraphQL API (launchRun mutation) to start "
                "runs after mainframe batch completion."
            ),
        )
        def controlm_inbound_trigger(context: dg.SensorEvaluationContext):
            last_cursor = int(context.cursor) if context.cursor else 0
            tick = last_cursor + 1
            if _demo and tick % 3 == 0:
                context.log.info(f"[INBOUND]  Control-M trigger detected (tick {tick})")
                context.log.info(f"  Source: Control-M scheduled batch completion")
                context.log.info(f"  Action: In production, Control-M calls:")
                context.log.info(f"    POST https://dagster.cloud/graphql")
                context.log.info(f"    mutation {{ launchRun(executionParams: {{ ... }}) }}")
                context.log.info(f"  This sensor confirms the inbound trigger was received")
            context.update_cursor(str(tick))

        return dg.Definitions(
            assets=[*all_assets, *source_assets],
            sensors=[controlm_external_monitor, controlm_inbound_trigger],
            jobs=[controlm_restart_job, controlm_hold_folder, controlm_free_folder, controlm_kill_job, controlm_reconciliation],
            schedules=[recon_schedule],
        )
