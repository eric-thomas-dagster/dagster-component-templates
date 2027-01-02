"""Prefect Flow Run — Dagster asset that triggers a Prefect deployment.

Materializing this asset creates a Prefect flow run (via
`prefect.deployments.run_deployment`) and — by default — waits for the
flow to complete before returning. Flow run id, state, state message,
and per-parameter values land in the materialization metadata so you
can inspect them from `dg dev`.

The asset works against:
  - Local Prefect server (`prefect server start` — default api_url
    'http://127.0.0.1:4200/api').
  - Prefect Cloud (set api_url + api_key_env_var to your cloud workspace).

For a per-file document processing flow (Dagster owns the partition,
Prefect owns the per-file work), pair with a partitioned upstream that
supplies the parameters — e.g. a partition_static_column pointing at a
`file_path` field in an upstream DataFrame.

Two execution modes (`execution_mode`):
  - "poll" (default) — plain Prefect SDK (`run_deployment` + `get_client`).
    Zero changes to the flow's code. Termination of the Dagster run is
    forwarded as a Prefect flow-run cancellation (`forward_termination`,
    on by default) the same way dagster-prefect's Pipes client does it,
    without requiring dagster-prefect or Pipes instrumentation. Set
    `stream_logs: true` to also forward the flow's own Prefect logs into
    the Dagster run log while it waits (see below).
  - "pipes" — delegates to the official `dagster-prefect` package's
    `PipesPrefectDeploymentClient`. Requires `pip install dagster-prefect`
    AND the flow to open a Pipes session (`open_dagster_pipes()`) so it
    can stream metadata/logs back during the run instead of only a
    terminal-state summary. Opt-in — most flows don't need this.

On `stream_logs`/`stream_artifacts` vs. dagster-prefect's Pipes streaming:
Pipes' default message reader is a temp file, which only works when the
Dagster step and the Prefect worker share a filesystem — not true for
Dagster+ or any worker on separate infrastructure. Without a reachable
message reader, dagster-prefect's docs say the asset still materializes
on success, but silently *without* the metadata/logs/checks the flow
reported — a quiet failure mode, not an error. `stream_logs` and
`stream_artifacts` sidestep this by polling Prefect's own `read_logs` /
`read_artifacts` APIs (the same stores the Prefect UI reads from,
centrally hosted, reachable wherever the Prefect API already is) instead
of needing any shared filesystem or blob store:

  - `stream_logs` forwards the flow's own log lines into the Dagster run
    log as they're written.
  - `stream_artifacts` forwards Prefect artifacts (`create_markdown_artifact`,
    `create_table_artifact`, `create_progress_artifact`, `create_link_artifact`,
    `create_image_artifact` — calls the flow may already be making, with zero
    Dagster-awareness needed) as discrete `AssetObservation` events, mapped
    onto the matching `MetadataValue` type. Combined with `check_names`, an
    artifact whose key matches a declared check name is reported as a real
    `AssetCheckResult` instead — see `check_names` below for the convention.

Both cost one extra API call per poll tick; both default off.

`job_variables` (per-run infra overrides, e.g. `{"env": {"FOO": "bar"}}`),
`work_queue_name` (override the deployment's default work queue), and
`idempotency_key` (dedupe a submission retried while the Prefect flow run is
still in flight — see the field's own docstring for a real, server-source-
verified gotcha: the same key returns the SAME flow run FOREVER once created,
even after it reaches a terminal FAILED/CRASHED/CANCELLED state, so it is
opt-in with no auto-derived default) are all passed straight to
`run_deployment()`.

Docs: https://docs.prefect.io/latest/develop/deployments/
"""
import json
import os
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field


def _parse_table_artifact_data(data: Any) -> Any:
    """Prefect table artifacts store `data` as a JSON-encoded STRING (verified
    against a live server — NOT already a parsed list/dict, unlike e.g.
    progress artifacts, which come back as a plain int/float). Decode it, or
    return as-is if it's already structured (defensive against a future
    Prefect version changing this)."""
    if isinstance(data, str):
        try:
            return json.loads(data)
        except (TypeError, ValueError):
            return data
    return data


def _first_table_row(parsed: Any) -> Dict[str, Any]:
    """Prefect table artifacts are a list of row-dicts even for a single
    logical row (create_table_artifact(table=[{"passed": True, ...}])) —
    verified against a live server. Unwrap the first row for the check
    convention, which only cares about one row's worth of fields."""
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return parsed[0]
    if isinstance(parsed, dict):
        return parsed
    return {}


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Canonical partition builder shared across the registry."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set partition_type OR partition_dimensions, not both.")

    def _axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            n = spec.get("dynamic_partition_name") or spec.get("name")
            return DynamicPartitionsDefinition(name=n)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    _vals = (
        [v.strip() for v in partition_values.split(",") if v.strip()]
        if isinstance(partition_values, str) else list(partition_values or [])
    )
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _vals: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_vals)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _prefect_run_url(api_url: str, ui_url: Optional[str], flow_run_id: Any) -> str:
    """Build a link into the Prefect UI for a flow run.

    Mirrors dagster-prefect's `PrefectResource._run_url`: UI base is `ui_url`
    if set, else `api_url` with its trailing `/api` stripped (correct for a
    local/self-hosted server; Prefect Cloud needs `ui_url` set explicitly
    since it serves the UI from a different host).
    """
    base = (ui_url or api_url).rstrip("/").removesuffix("/api")
    return f"{base}/runs/flow-run/{flow_run_id}"


def _forward_prefect_log(dagster_log: Any, entry: Any) -> None:
    """Re-emit one Prefect `Log` record as a Dagster run-log line.

    Prefect's log levels are plain stdlib logging ints (10/20/30/40/50);
    map them onto the matching DagsterLogManager method so severity is
    preserved in the Dagster UI, not flattened to a single level.
    """
    level = entry.level or 20
    prefix = f"[prefect:{entry.name}]" if getattr(entry, "name", None) else "[prefect]"
    message = f"{prefix} {entry.message}"
    if level >= 50:
        dagster_log.critical(message)
    elif level >= 40:
        dagster_log.error(message)
    elif level >= 30:
        dagster_log.warning(message)
    elif level >= 20:
        dagster_log.info(message)
    else:
        dagster_log.debug(message)


def _artifact_metadata_value(artifact: Any) -> Any:
    """Map a Prefect Artifact's native `type` onto the matching Dagster MetadataValue.

    Verified against prefect.artifacts: create_markdown_artifact AND
    create_link_artifact both produce type='markdown' (a link artifact is just
    markdown `[text](url)` under the hood); create_table_artifact -> 'table';
    create_progress_artifact -> 'progress'; create_image_artifact -> 'image'.
    """
    data = artifact.data
    if artifact.type == "markdown":
        return dg.MetadataValue.md(str(data))
    if artifact.type == "table":
        return dg.MetadataValue.json(_parse_table_artifact_data(data))
    if artifact.type == "progress":
        try:
            return dg.MetadataValue.float(float(data))
        except (TypeError, ValueError):
            return dg.MetadataValue.text(str(data))
    if artifact.type == "image":
        return dg.MetadataValue.url(str(data))
    return dg.MetadataValue.text(str(data))


def _forward_prefect_artifact(
    context: Any, asset_key: Any, artifact: Any, check_names: set,
) -> Optional[Any]:
    """Forward one Prefect Artifact. Returns an AssetCheckResult if the
    artifact's key matches a declared check_names entry (the CALLER is
    responsible for yielding it — Dagster requires check results to be
    yielded from the asset function's own body when check_specs are
    declared; log_event alone doesn't satisfy that, even though it also
    accepts AssetCheckEvaluation — verified directly against a running
    materialize() call, not assumed). Plain (non-check) artifacts are
    logged immediately as an AssetObservation and this returns None —
    observations aren't part of an op's declared Output arity, so they're
    safe to emit eagerly from anywhere, including nested calls like this one.

    Check convention (documented on the `check_names` field): the flow writes
    a table artifact whose key, with dashes read as underscores, matches a
    declared check name, with `data` containing at least `{"passed": bool}`.
    Any other keys in `data` become check metadata. Non-table artifacts
    sharing a check-name key still become observations (the convention only
    claims table artifacts).

    The dash/underscore translation isn't cosmetic — it's a real, verified
    conflict between the two systems: Prefect artifact keys must be
    lowercase letters/digits/dashes (Prefect rejects underscores), while
    Dagster check names must match `^[A-Za-z0-9_]+$` (Dagster rejects
    dashes). `check_names` holds valid Dagster identifiers (underscores);
    the flow's artifact key is its dash-equivalent.
    """
    translated_key = artifact.key.replace("-", "_") if artifact.key else None
    if translated_key and translated_key in check_names and artifact.type == "table":
        row = _first_table_row(_parse_table_artifact_data(artifact.data))
        passed = bool(row.get("passed"))
        extra_metadata = {k: v for k, v in row.items() if k != "passed"}
        return dg.AssetCheckResult(
            check_name=translated_key,
            passed=passed,
            description=artifact.description,
            metadata=extra_metadata or None,
        )

    key = artifact.key or f"prefect_artifact_{artifact.id}"
    context.log_event(dg.AssetObservation(
        asset_key=asset_key,
        metadata={key: _artifact_metadata_value(artifact)},
    ))
    return None


def _poll_flow_run_until_terminal(
    context: Any,
    asset_key: Any,
    flow_run_id: Any,
    timeout_seconds: Optional[int],
    poll_interval_seconds: float,
    forward_termination: bool,
    stream_logs: bool,
    stream_artifacts: bool,
    check_names: set,
):
    """Poll a Prefect flow run (already submitted) until it reaches a terminal state.

    Polling happens in OUR loop rather than inside `run_deployment(timeout=...)`'s
    own internal wait, so a `DagsterExecutionInterruptedError` raised mid-poll (the
    Dagster run was terminated) still has `flow_run_id` in scope to forward the
    cancellation to Prefect — the same architecture dagster-prefect's Pipes client
    uses for `forward_termination`, but built on the plain Prefect SDK so it works
    in execution_mode='poll' with no dagster-prefect dependency.

    When `stream_logs`, each tick also pulls new Prefect log rows (via
    `client.read_logs`, cursor = last-seen timestamp) and forwards them into the
    Dagster run log. When `stream_artifacts`, each tick also pulls Prefect
    artifacts for this flow run (via `client.read_artifacts` — no timestamp
    filter exists server-side for artifacts, so we dedup client-side against
    already-forwarded artifact ids) and forwards each as an AssetObservation
    (immediately, via log_event) or collects it as an AssetCheckResult for the
    caller to yield — see the module docstring for why this exists instead of
    relying on dagster-prefect's Pipes message reader.

    Returns (flow_run, collected_check_results) — the caller must yield each
    collected check result itself (see `_forward_prefect_artifact`'s docstring
    for why that can't happen from in here).
    """
    import asyncio
    import time as _time
    from datetime import timedelta

    from dagster import DagsterExecutionInterruptedError
    from prefect.client.orchestration import get_client

    log_cursor: Dict[str, Any] = {"after": None}
    seen_artifact_ids: set = set()
    collected_checks: List[Any] = []

    async def _tick():
        async with get_client() as client:
            fr = await client.read_flow_run(flow_run_id)

            new_logs: List[Any] = []
            if stream_logs:
                from prefect.client.schemas.filters import (
                    LogFilter, LogFilterFlowRunId, LogFilterTimestamp,
                )
                from prefect.client.schemas.sorting import LogSort

                ts_filter = (
                    LogFilterTimestamp(after_=log_cursor["after"])
                    if log_cursor["after"] is not None else None
                )
                new_logs = await client.read_logs(
                    log_filter=LogFilter(
                        flow_run_id=LogFilterFlowRunId(any_=[flow_run_id]),
                        timestamp=ts_filter,
                    ),
                    sort=LogSort.TIMESTAMP_ASC,
                )
                if new_logs:
                    # +1us: `after_` is inclusive, so bump past the last-seen
                    # timestamp to avoid re-forwarding the same line next tick.
                    log_cursor["after"] = new_logs[-1].timestamp + timedelta(microseconds=1)

            new_artifacts: List[Any] = []
            if stream_artifacts:
                from prefect.client.schemas.filters import ArtifactFilter, ArtifactFilterFlowRunId

                all_artifacts = await client.read_artifacts(
                    artifact_filter=ArtifactFilter(
                        flow_run_id=ArtifactFilterFlowRunId(any_=[flow_run_id]),
                    ),
                )
                new_artifacts = [a for a in all_artifacts if a.id not in seen_artifact_ids]
                seen_artifact_ids.update(a.id for a in new_artifacts)

            return fr, new_logs, new_artifacts

    async def _cancel():
        from prefect.states import Cancelling

        async with get_client() as client:
            await client.set_flow_run_state(flow_run_id, Cancelling())

    start = _time.monotonic()
    try:
        while True:
            fr, new_logs, new_artifacts = asyncio.run(_tick())
            for entry in new_logs:
                _forward_prefect_log(context.log, entry)
            for artifact in new_artifacts:
                check_result = _forward_prefect_artifact(context, asset_key, artifact, check_names)
                if check_result is not None:
                    collected_checks.append(check_result)
            if fr.state is not None and fr.state.is_final():
                return fr, collected_checks
            if timeout_seconds is not None and (_time.monotonic() - start) > timeout_seconds:
                raise TimeoutError(
                    f"Timed out after {timeout_seconds}s waiting for Prefect flow "
                    f"run {flow_run_id}"
                )
            _time.sleep(poll_interval_seconds)
    except DagsterExecutionInterruptedError:
        if forward_termination:
            context.log.info(
                f"Dagster run terminated — cancelling Prefect flow run {flow_run_id}"
            )
            try:
                asyncio.run(_cancel())
            except Exception as cancel_err:
                context.log.warning(
                    f"Failed to cancel Prefect flow run {flow_run_id}: {cancel_err}"
                )
        raise


def _run_via_pipes(
    context: "dg.AssetExecutionContext",
    cfg: "PrefectFlowRunAssetComponent",
    params: Dict[str, Any],
    job_variables: Optional[Dict[str, Any]] = None,
):
    """execution_mode='pipes' path — delegates to dagster-prefect's official Pipes client.

    Requires `pip install dagster-prefect` (not a hard dependency of this component —
    imported lazily so execution_mode='poll', the default, never needs it) and the
    target flow to open a Pipes session (`open_dagster_pipes()`).

    job_variables IS supported here — PipesPrefectDeploymentClient._launch takes it
    and merges it with the Pipes env vars (`_job_variables_with_pipes_env`, confirmed
    against the installed package). idempotency_key and work_queue_name are NOT —
    `_launch`'s signature has no such parameters — so those two are ignored with a
    warning below instead of silently dropped.
    """
    try:
        from dagster_prefect import PipesPrefectDeploymentClient
        from dagster_prefect import PrefectResource as DagsterPrefectResource
    except ImportError as e:
        raise dg.Failure(
            description=(
                "execution_mode='pipes' requires the official `dagster-prefect` "
                "package (`pip install dagster-prefect`), and the target flow must "
                "open a Pipes session (`from dagster_pipes import open_dagster_pipes`) "
                "to report results back. Use execution_mode='poll' (the default) if "
                "you don't want to modify the flow's code."
            )
        ) from e

    if cfg.timeout_seconds is not None:
        context.log.warning(
            "execution_mode='pipes' polls until the flow run reaches a terminal "
            "state and does not support timeout_seconds; ignoring."
        )
    if not cfg.fail_on_flow_run_failure:
        context.log.warning(
            "execution_mode='pipes' always raises on a non-successful flow run; "
            "fail_on_flow_run_failure=False has no effect in this mode."
        )
    if not cfg.wait_for_result:
        context.log.warning(
            "execution_mode='pipes' always waits for a terminal state; "
            "wait_for_result=False has no effect in this mode."
        )
    if cfg.stream_logs:
        context.log.warning(
            "stream_logs is only used in execution_mode='poll'; Pipes streams "
            "logs/metadata through its own message reader instead. Ignoring."
        )
    if cfg.stream_artifacts:
        context.log.warning(
            "stream_artifacts is only used in execution_mode='poll'; Pipes "
            "reports metadata/checks through its own message reader instead. "
            "Ignoring."
        )
    if cfg.idempotency_key:
        context.log.warning(
            "execution_mode='pipes' does not support idempotency_key -- "
            "dagster-prefect's PipesPrefectDeploymentClient._launch has no such "
            "parameter (confirmed against the installed dagster-prefect package). "
            "Ignoring."
        )
    if cfg.work_queue_name:
        context.log.warning(
            "execution_mode='pipes' does not support work_queue_name -- "
            "dagster-prefect's PipesPrefectDeploymentClient._launch has no such "
            "parameter (confirmed against the installed dagster-prefect package). "
            "Ignoring."
        )

    api_key = os.environ.get(cfg.api_key_env_var) if cfg.api_key_env_var else None
    prefect_resource = DagsterPrefectResource(
        api_url=cfg.api_url, api_key=api_key, ui_url=cfg.ui_url,
    )
    client = PipesPrefectDeploymentClient(
        prefect=prefect_resource,
        poll_interval_seconds=cfg.poll_interval_seconds,
        forward_termination=cfg.forward_termination,
    )
    return client.run(
        context=context,
        deployment=cfg.deployment_name,
        parameters=params or None,
        tags=list(cfg.tags or []),
        job_variables=job_variables or None,
    ).get_materialize_result()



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


class PrefectFlowRunAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Prefect deployment and materialize the flow run as a Dagster asset.

    Example — local Prefect server, unpartitioned:

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: nightly_report
          deployment_name: "reporting/nightly"      # flow_name/deployment_name
          parameters:
            region: us-east-1
            date: "2026-07-31"
          wait_for_result: true
          api_url: http://127.0.0.1:4200/api
        ```

    Example — Prefect Cloud, dynamic-partitioned per file:

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: parsed_document
          deployment_name: "document-parser/main"
          # {partition_key} substitutes into any string parameter value.
          parameters:
            file_path: "{partition_key}"
          partition_type: dynamic
          dynamic_partition_name: incoming_files
          api_url: https://api.prefect.cloud/api/accounts/<acct>/workspaces/<ws>
          api_key_env_var: PREFECT_API_KEY
        ```

    Example — forward the flow's own Prefect logs into the Dagster run log
    while waiting (no shared filesystem / blob store needed, unlike Pipes):

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: nightly_report
          deployment_name: "reporting/nightly"
          stream_logs: true
          api_url: http://127.0.0.1:4200/api
        ```

    Example — forward the flow's Prefect artifacts as observation metadata,
    and turn one specific artifact into a real AssetCheckResult. The flow
    just needs `create_table_artifact(key="row-count-check", table=[{"passed":
    True, "rows": 1200}])` — a one-row table, Prefect's own artifact table
    shape — no Dagster-awareness required. Note the artifact key uses DASHES
    (Prefect's own naming rule) while check_names uses UNDERSCORES (Dagster's
    own naming rule) — this component translates between them, see the
    check_names field docs for why both rules exist:

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: nightly_report
          deployment_name: "reporting/nightly"
          stream_artifacts: true
          check_names: [row_count_check]
          wait_for_result: true
          api_url: http://127.0.0.1:4200/api
        ```

    Example — opt into the official dagster-prefect Pipes client for a flow
    that reports its own metadata (requires `pip install dagster-prefect`
    and `open_dagster_pipes()` in the flow):

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: nightly_report
          deployment_name: "reporting/nightly"
          execution_mode: pipes
          api_url: http://127.0.0.1:4200/api
        ```

    Example — per-run infra overrides and a non-default work queue (job_variables'
    `env` values are templated like `parameters`):

        ```yaml
        type: dagster_community_components.PrefectFlowRunAssetComponent
        attributes:
          asset_name: parsed_document
          deployment_name: "document-parser/main"
          parameters:
            file_path: "{partition_key}"
          job_variables:
            image: "my-registry/parser:2026.12"
            env:
              DOCUMENT_ID: "{partition_key}"
          work_queue_name: gpu-pool
          partition_type: dynamic
          dynamic_partition_name: incoming_files
        ```
    """

    asset_name: str = Field(description="Dagster asset name (or '/' path).")
    deployment_name: str = Field(
        description="Prefect deployment name in 'flow_name/deployment_name' format.",
    )
    parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Parameters passed to the flow run. String values are templated: "
            "`{partition_key}` substitutes the current partition key (rejected with a "
            "clear error for a multi-dimensional partition, whose key is a meaningless "
            "comma-joined composite string — use the per-dimension tokens below instead); "
            "`{run_id}` substitutes the Dagster run_id; `{partition_date}` substitutes "
            "YYYY-MM-DD for a time-window partition; `{partition_window_start}` / "
            "`{partition_window_end}` substitute the ISO 8601 start/end of the current "
            "time-window partition (daily/weekly/monthly/hourly only — empty string "
            "otherwise); for a multi-dimensional partition, `{partition_<dimension>}` "
            "substitutes each axis's own value. Nested dict/list values are templated "
            "too (recursively) — non-string leaves pass through."
        ),
    )
    job_variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Infrastructure overrides applied to this flow run only, passed straight "
            "to run_deployment(job_variables=...) — e.g. {'image': 'my-image:tag', "
            "'env': {'FOO': 'bar'}, 'cpu': 2}. Shape is work-pool-specific; `env` is "
            "confirmed (against the installed prefect + dagster-prefect packages) as "
            "a standard key across every work pool type — dagster-prefect's own Pipes "
            "client uses the identical mechanism internally (ENV_JOB_VARIABLE='env' "
            "in pipes_deployment.py, merged with the flow's Pipes env vars). String "
            "values are templated the same as `parameters` (including nested inside "
            "dicts/lists, e.g. `env` values) — `{partition_key}`, `{run_id}`, etc. "
            "Supported in both execution_mode='poll' and 'pipes' — "
            "PipesPrefectDeploymentClient._launch accepts the same kwarg, confirmed "
            "against the installed dagster-prefect package."
        ),
    )
    wait_for_result: bool = Field(
        default=True,
        description=(
            "Wait for the flow run to reach a terminal state before the "
            "Dagster asset finishes materializing. When False, the asset "
            "returns immediately after submitting the flow run — use this "
            "for fire-and-forget triggers and pair with `prefect_flow_run_sensor` "
            "downstream."
        ),
    )
    timeout_seconds: Optional[int] = Field(
        default=None,
        description=(
            "Only used when wait_for_result=True. Max seconds to wait for the "
            "flow run. None = wait indefinitely. If exceeded, the asset raises."
        ),
    )
    poll_interval_seconds: float = Field(
        default=5.0,
        description="Only used when wait_for_result=True. Seconds between polls.",
    )
    tags: Optional[List[str]] = Field(
        default=None, description="Tags applied to the created flow run.",
    )
    flow_run_name: Optional[str] = Field(
        default=None,
        description=(
            "Optional flow run name. Templated with `{partition_key}` and "
            "`{run_id}` like parameter values."
        ),
    )
    idempotency_key: Optional[str] = Field(
        default=None,
        description=(
            "Opt-in only — no default is ever auto-derived (e.g. from deployment_name + "
            "partition_key), unlike this repo's own precedent for sha1-hashed retry keys "
            "elsewhere, because of a real gotcha confirmed by reading Prefect's own server "
            "source (prefect.server.models.flow_runs.create_flow_run): the key is scoped "
            "to (flow_id, idempotency_key) as a permanent, state-blind uniqueness "
            "constraint (INSERT ... ON CONFLICT DO NOTHING on exactly those two columns, "
            "then a read-back of whichever row exists). The FIRST flow run ever created "
            "with a given key is returned on EVERY later call with that same key, "
            "forever — regardless of whether that run later reached a terminal FAILED / "
            "CRASHED / CANCELLED state. There is no re-trigger. Safe for deduping a "
            "submission retried while the original run is still in flight (e.g. a "
            "transient Dagster-side retry before Prefect's run reaches a terminal "
            "state); NOT a 'try again' mechanism — a retry after a genuine Prefect-side "
            "failure needs a NEW key, or you get the same stale failed run back every "
            "time. Passed to run_deployment(idempotency_key=...); templated like "
            "`parameters` if you build your own (e.g. '{deployment_name}-{partition_key}' "
            "plus your own attempt/version marker). Not supported in "
            "execution_mode='pipes' (dagster-prefect's PipesPrefectDeploymentClient has "
            "no idempotency_key parameter, confirmed against the installed package) — "
            "ignored with a warning there."
        ),
    )
    work_queue_name: Optional[str] = Field(
        default=None,
        description=(
            "Work queue to submit this flow run to, overriding the deployment's own "
            "default work queue. Passed straight through to "
            "run_deployment(work_queue_name=...) — not templated, since a static "
            "work-queue name doesn't benefit from per-partition substitution the way "
            "parameters/flow_run_name/job_variables do. Not supported in "
            "execution_mode='pipes' (dagster-prefect's PipesPrefectDeploymentClient has "
            "no work_queue_name parameter, confirmed against the installed package) — "
            "ignored with a warning there."
        ),
    )

    # Connection — inline (skip the resource for one-off usage)
    api_url: str = Field(
        default="http://127.0.0.1:4200/api",
        description="Prefect API URL. Default is local server at :4200.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Prefect connection in this project (a prefect_resource component). It fills in whichever of these are left empty: api_url, api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a Prefect Cloud API key. Leave unset for local server.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    ui_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL of the Prefect UI, used to build the 'Prefect Run URL' "
            "materialization metadata link. Defaults to api_url with its trailing "
            "'/api' stripped, which is correct for a local/self-hosted server. "
            "Prefect Cloud serves its UI from a different host — set this explicitly "
            "there, e.g. https://app.prefect.cloud/account/<acct>/workspace/<ws>."
        ),
    )

    # Failure semantics
    fail_on_flow_run_failure: bool = Field(
        default=True,
        description=(
            "When True and wait_for_result=True, the Dagster asset fails if "
            "the Prefect flow run ends in a non-COMPLETED state (FAILED, "
            "CRASHED, CANCELLED). When False, the asset always materializes "
            "successfully — inspect the state in the metadata. Ignored when "
            "execution_mode='pipes', which always raises on a non-successful run."
        ),
    )
    forward_termination: bool = Field(
        default=True,
        description=(
            "When wait_for_result=True, cancel the Prefect flow run if the Dagster "
            "run is terminated/interrupted while waiting. Uses the plain Prefect SDK "
            "(no dagster-prefect dependency) — same behavior dagster-prefect's Pipes "
            "client calls 'forward_termination'. Applies to both execution modes."
        ),
    )
    stream_logs: bool = Field(
        default=False,
        description=(
            "Only in execution_mode='poll'. Forward the flow's own Prefect logs into "
            "the Dagster run log while waiting, via Prefect's read_logs API — no "
            "shared filesystem or blob store required (unlike dagster-prefect's Pipes "
            "message reader, which silently drops metadata/logs/checks when the "
            "Dagster step and Prefect worker don't share a filesystem). Costs one "
            "extra API call per poll tick; off by default."
        ),
    )
    stream_artifacts: bool = Field(
        default=False,
        description=(
            "Only in execution_mode='poll'. Forward Prefect artifacts the flow "
            "creates (create_markdown_artifact, create_table_artifact, "
            "create_progress_artifact, create_link_artifact, create_image_artifact — "
            "calls the flow may already be making, no Dagster-awareness required) as "
            "AssetObservation events with the matching MetadataValue type. Combine "
            "with check_names to turn specific artifacts into AssetCheckResults "
            "instead. Costs one extra API call per poll tick; off by default."
        ),
    )
    check_names: Optional[List[str]] = Field(
        default=None,
        description=(
            "Requires stream_artifacts=True, wait_for_result=True, and "
            "execution_mode='poll' (validated at build time). Declares these as "
            "AssetCheckSpecs on the asset. Convention: the flow writes a table "
            "artifact (create_table_artifact) whose KEY, READ WITH DASHES AS "
            "UNDERSCORES, matches one of these names — e.g. check_names: "
            "[row_count_check] matches an artifact key of 'row-count-check'. "
            "This translation is required, not cosmetic: Prefect artifact keys "
            "must be lowercase letters/digits/dashes (no underscores allowed), "
            "while Dagster check names must match ^[A-Za-z0-9_]+$ (no dashes "
            "allowed) — the two systems' naming rules directly conflict. Pass "
            "table=[{'passed': bool, ...}] — a one-row table, Prefect's own "
            "artifact shape (create_table_artifact rejects a bare dict); other "
            "keys in that row become check metadata. A declared check that gets no matching "
            "artifact on a given run is reported as passed=False with an "
            "explanatory description, not silently skipped — Dagster requires "
            "every declared check to get a result every run, or the whole step "
            "fails with a confusing engine error instead. This is a convention "
            "this component defines on top of Prefect's artifacts, not a native "
            "Prefect concept (Prefect has no pass/fail check primitive)."
        ),
    )

    # Execution
    execution_mode: str = Field(
        default="poll",
        description=(
            "'poll' (default) — trigger + poll via the plain Prefect SDK, zero flow "
            "code changes required. 'pipes' — delegate to dagster-prefect's "
            "PipesPrefectDeploymentClient for in-flight metadata/log streaming; "
            "requires `pip install dagster-prefect` and the flow to call "
            "open_dagster_pipes(). See the class docstring for an example of each."
        ),
    )

    # Standard catalog metadata
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Defaults to ['prefect'].",
    )
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)

    # Partitions
    partition_type: Optional[str] = Field(
        default=None,
        description="'daily'|'weekly'|'monthly'|'hourly'|'static'|'dynamic'|'multi'|None",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Union[str, List[str]]] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)

    # Deps (lineage-only)
    deps: Optional[List[str]] = Field(default=None)

    # Retry
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires ONE Prefect deployment run covering the whole backfill range -- "
            "the {partition_key}/{partition_window_start}/{partition_window_end} "
            "tokens this component already supports are comma-joined/range-spanning "
            "rather than a single key -- instead of one deployment run per "
            "partition. 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when "
            "partition_type is not set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Prefect Flow Run Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_url": "api_url", "api_key_env_var": "api_key_env_var"})
        _self = self

        if self.execution_mode not in ("poll", "pipes"):
            raise ValueError(
                f"PrefectFlowRunAssetComponent: execution_mode must be 'poll' or "
                f"'pipes', got {self.execution_mode!r}."
            )
        if self.check_names:
            # A declared AssetCheckSpec that never gets a result yielded for it
            # doesn't skip quietly — Dagster hard-fails the whole run
            # (DagsterStepOutputNotFoundError), verified directly. Every
            # combination below guarantees collected_checks would be empty
            # (or, in pipes mode, always ignored), so refuse them up front
            # with a clear message instead of letting every run fail on a
            # confusing engine error.
            if not self.stream_artifacts:
                raise ValueError(
                    "PrefectFlowRunAssetComponent: check_names requires "
                    "stream_artifacts=True — that's the only way a check result "
                    "is ever collected."
                )
            if not self.wait_for_result:
                raise ValueError(
                    "PrefectFlowRunAssetComponent: check_names requires "
                    "wait_for_result=True — checks are collected while polling."
                )
            if self.execution_mode == "pipes":
                raise ValueError(
                    "PrefectFlowRunAssetComponent: check_names is not supported "
                    "with execution_mode='pipes' — report checks through Pipes' "
                    "own report_asset_check() instead."
                )

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        kinds = self.kinds or ["prefect"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        freshness = None
        if self.freshness_max_lag_minutes is not None:
            freshness = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        check_names_set = set(self.check_names or [])
        check_specs = (
            [dg.AssetCheckSpec(name=n, asset=asset_key) for n in self.check_names]
            if self.check_names else None
        )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        def _apply_env():
            os.environ["PREFECT_API_URL"] = _self.api_url
            if _self.api_key_env_var:
                key = os.environ.get(_self.api_key_env_var)
                if key:
                    os.environ["PREFECT_API_KEY"] = key

        def _template(value: Any, tokens: Dict[str, str], run_id: str) -> Any:
            """Substitutes {run_id} and every {partition_*} token _partition_vars computed --
            {partition_key}, {partition_start}/{partition_end}, {partition_date}, and (for a
            multi-dimensional partition) {partition_<dimension>} per axis. {partition_window_start}/
            {partition_window_end} are kept as aliases for {partition_start}/{partition_end} since
            they were this field's original documented names. Recurses through dicts/lists (e.g. a
            job_variables={'env': {'FOO': '{partition_key}'}} nested value) -- non-string, non-dict,
            non-list leaves pass through unchanged."""
            if isinstance(value, dict):
                return {k: _template(v, tokens, run_id) for k, v in value.items()}
            if isinstance(value, (list, tuple)):
                return type(value)(_template(v, tokens, run_id) for v in value)
            if not isinstance(value, str):
                return value
            value = value.replace("{run_id}", run_id)
            value = value.replace("{partition_window_start}", tokens.get("partition_start", ""))
            value = value.replace("{partition_window_end}", tokens.get("partition_end", ""))
            for key, val in tokens.items():
                value = value.replace("{" + key + "}", val)
            return value

        def _collect_template_strings(value):
            """All string leaves inside value, recursing through dicts/lists -- used only to
            check for a bare {partition_key} token before templating (see
            _reject_composite_partition_key_token below). Needed because _template now recurses
            into nested structures (job_variables), so the composite-partition-key guard has to
            look at the same depth or it would miss a {partition_key} buried inside, say,
            job_variables={'env': {'FOO': '{partition_key}'}}."""
            if isinstance(value, str):
                return [value]
            if isinstance(value, dict):
                return [s for v in value.values() for s in _collect_template_strings(v)]
            if isinstance(value, (list, tuple)):
                return [s for v in value for s in _collect_template_strings(v)]
            return []

        def _reject_composite_partition_key_token(context, templated_values):
            """{partition_key} on a multi-dimensional partition is a meaningless
            comma-joined composite string ("a,b") once substituted into a flow
            parameter -- reject it with a clear error pointing at the per-dimension
            {partition_<dimension>} tokens instead. Matches dagster-prefect's own
            PipesPrefectDeploymentClient, which rejects a MultiPartitionKey passed as
            partition_parameter for the identical reason."""
            if not context.has_partition_key:
                return
            pk = context.partition_key
            if not hasattr(pk, "keys_by_dimension"):
                return
            if any(isinstance(v, str) and "{partition_key}" in v for v in templated_values):
                dims = ", ".join(f"{{partition_{d}}}" for d in pk.keys_by_dimension)
                raise dg.Failure(
                    f"{{partition_key}} does not support multi-dimensional partitions, "
                    f"whose keys are composite ({pk!r}). Reference the dimensions you "
                    f"want instead: {dims}."
                )

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(
            key=asset_key,
            description=self.description or f"Trigger Prefect deployment {self.deployment_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tags,
            partitions_def=partitions_def,
            freshness_policy=freshness,
            retry_policy=retry_policy,
            backfill_policy=backfill_policy,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            check_specs=check_specs,
        )
        def _flow_run_asset(context: dg.AssetExecutionContext):
            # No return-type annotation, and this is a generator (has yield
            # below) rather than a plain `return` function: when check_specs
            # is set, Dagster's op layer (a) statically rejects a non-Tuple
            # return annotation for a multi-output op, and (b) at runtime
            # requires each declared check to be produced via `yield
            # AssetCheckResult(...)` — log_event alone doesn't satisfy the
            # output-arity bookkeeping. Both verified directly against a
            # running materialize() call. Yielding is harmless when
            # check_specs is None too (the common case), so this shape is
            # unconditional rather than branching on whether checks are set.
            _apply_env()
            from prefect.deployments import run_deployment

            _tokens = _partition_vars(context)
            run_id = str(getattr(context, "run_id", "") or "")

            _reject_composite_partition_key_token(
                context,
                _collect_template_strings(_self.parameters)
                + ([_self.flow_run_name] if _self.flow_run_name else [])
                + _collect_template_strings(_self.job_variables)
                + ([_self.idempotency_key] if _self.idempotency_key else []),
            )

            params = {}
            for k, v in (_self.parameters or {}).items():
                params[k] = _template(v, _tokens, run_id)

            flow_run_name = (
                _template(_self.flow_run_name, _tokens, run_id)
                if _self.flow_run_name else None
            )
            job_variables = (
                _template(_self.job_variables, _tokens, run_id)
                if _self.job_variables else None
            )
            idempotency_key = (
                _template(_self.idempotency_key, _tokens, run_id)
                if _self.idempotency_key else None
            )

            context.log.info(
                f"Triggering Prefect deployment {_self.deployment_name!r} "
                f"with params={params} (wait_for_result={_self.wait_for_result}, "
                f"execution_mode={_self.execution_mode!r})"
            )

            if _self.execution_mode == "pipes":
                yield _run_via_pipes(context, _self, params, job_variables=job_variables)
                return

            # execution_mode == "poll": submit without waiting (timeout=0), then
            # poll ourselves so forward_termination can reach the flow_run_id even
            # if we're interrupted mid-wait — see _poll_flow_run_until_terminal.
            flow_run = run_deployment(
                name=_self.deployment_name,
                parameters=params or None,
                flow_run_name=flow_run_name,
                tags=list(_self.tags or []),
                timeout=0,
                poll_interval=_self.poll_interval_seconds,
                job_variables=job_variables,
                idempotency_key=idempotency_key,
                work_queue_name=_self.work_queue_name,
            )

            collected_checks: List[Any] = []
            if _self.wait_for_result:
                flow_run, collected_checks = _poll_flow_run_until_terminal(
                    context=context,
                    asset_key=asset_key,
                    flow_run_id=flow_run.id,
                    timeout_seconds=_self.timeout_seconds,
                    poll_interval_seconds=_self.poll_interval_seconds,
                    forward_termination=_self.forward_termination,
                    stream_logs=_self.stream_logs,
                    stream_artifacts=_self.stream_artifacts,
                    check_names=check_names_set,
                )
            reported_names = {c.check_name for c in collected_checks}
            for missing_name in check_names_set - reported_names:
                # A declared check MUST get a result every run or Dagster
                # hard-fails the whole step (DagsterStepOutputNotFoundError,
                # a confusing engine error) — report an honest, attributable
                # failure instead of letting that happen.
                collected_checks.append(dg.AssetCheckResult(
                    check_name=missing_name,
                    passed=False,
                    description=(
                        f"No Prefect table artifact with key={missing_name!r} and "
                        f"data containing 'passed' was reported for this flow run."
                    ),
                ))
            yield from collected_checks

            state = flow_run.state
            state_name = getattr(state, "name", "unknown") if state else "unknown"
            state_type = getattr(getattr(state, "type", None), "value", "unknown")
            state_message = getattr(state, "message", "") if state else ""

            result_meta: Dict[str, Any] = {
                "flow_run_id": dg.MetadataValue.text(str(flow_run.id)),
                "flow_name": dg.MetadataValue.text(str(getattr(flow_run, "name", ""))),
                "deployment_name": dg.MetadataValue.text(_self.deployment_name),
                "state_name": dg.MetadataValue.text(state_name),
                "state_type": dg.MetadataValue.text(state_type),
                "state_message": dg.MetadataValue.text(state_message[:500] if state_message else ""),
                "prefect_url": dg.MetadataValue.text(_self.api_url),
                "prefect_run_url": dg.MetadataValue.url(
                    _prefect_run_url(_self.api_url, _self.ui_url, flow_run.id)
                ),
                "parameters": dg.MetadataValue.json(params),
                "wait_for_result": dg.MetadataValue.bool(_self.wait_for_result),
            }
            # output_name is required once check_specs adds extra Out()s to the
            # op (ambiguous without it) — "result" is @dg.asset's default
            # primary-output name either way, so this is correct whether or
            # not check_names is set.
            context.add_output_metadata(result_meta, output_name="result")

            terminal_success = (state_type == "COMPLETED")
            terminal_failure = (state_type in {"FAILED", "CRASHED", "CANCELLED"})

            context.log.info(
                f"Prefect flow run {flow_run.id} state={state_name} ({state_type})"
            )

            # Note: we deliberately do NOT try to fetch state.result(). Fetching
            # the flow's return value requires Prefect result persistence to be
            # configured, which is Prefect-specific plumbing users shouldn't have
            # to worry about here. Downstream Dagster assets read the artifacts
            # the flow WROTE (to S3/GCS/local disk) — the standard Prefect-owns-
            # execution pattern. This asset's return dict is intentionally small
            # (flow_run_id + state + parameters), enough for lineage + to derive
            # where the flow's artifacts landed if the output path was passed as
            # a parameter.

            if _self.wait_for_result and _self.fail_on_flow_run_failure and terminal_failure:
                raise dg.Failure(
                    description=f"Prefect flow run ended in {state_name} state: {state_message}",
                    metadata=result_meta,
                )

            yield dg.Output({
                "flow_run_id": str(flow_run.id),
                "state_name": state_name,
                "state_type": state_type,
                "parameters": params,
                "terminal_success": terminal_success,
            })

        return dg.Definitions(assets=[_flow_run_asset])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper
