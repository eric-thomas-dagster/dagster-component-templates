"""Temporal Signal Asset — send a Signal to a running Temporal workflow.

Materializes an asset by sending a Signal (Temporal's inbound event API) to a
long-lived running Workflow. Signals are the canonical way to push state INTO
a running workflow — think "flush the current batch", "add this order", "kick
off next iteration", "graceful shutdown".

Common shape:
  - A Temporal workflow runs indefinitely (batch aggregator, approval router,
    long-lived agent, streaming pipeline).
  - Dagster fires an asset on some cadence (schedule, sensor, upstream ready).
  - That materialization sends a Signal into the workflow, causing it to act.

Signals are fire-and-forget from the SDK's perspective. This component
captures the signal timestamp + name + arg preview in materialization
metadata for lineage.

Docs: https://docs.temporal.io/develop/python/message-passing#signals
"""
from typing import Any, Dict, List, Optional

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


class TemporalSignalAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Send a Temporal Signal to a running workflow as a Dagster asset.

    Example — nightly Dagster schedule fires "flush batch" signal into a
    long-lived Temporal batch aggregator:

        ```yaml
        type: dagster_community_components.TemporalSignalAssetComponent
        attributes:
          asset_key: temporal/batch/flush_signal
          workflow_id: order-aggregator-v2
          signal_name: flush_batch
          signal_arg:
            reason: nightly
            requested_at: "{run_id}"
          target_host: localhost:7233
          namespace: default
        ```

    On Temporal Cloud, add ``api_key_env_var`` or ``tls_cert_env_var`` +
    ``tls_key_env_var`` like the trigger / sensor components.
    """

    asset_key: str = Field(description="Dagster asset key, '/'-separated.")
    workflow_id: str = Field(
        description=(
            "Target workflow ID. Signals are addressed by workflow_id, not by run — "
            "if there's a currently running run of this id, it receives the signal."
        ),
    )
    signal_name: str = Field(description="Signal handler name defined on the workflow.")
    signal_args: Optional[List[Any]] = Field(
        default=None,
        description="Positional args for the signal. If both `signal_args` and `signal_arg` are set, `signal_arg` is appended.",
    )
    signal_arg: Optional[Any] = Field(
        default=None,
        description="Convenience: single arg (dict/str/int) when the signal handler takes exactly one input.",
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Temporal login in this project (a service_login_resource component). It fills in whichever of these are left empty: target_host, api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    target_host: str = Field(default="localhost:7233", description="Temporal frontend host:port.")
    namespace: str = Field(default="default", description="Temporal namespace.")
    api_key_env_var: Optional[str] = Field(default=None, description="Temporal Cloud API key env var.", json_schema_extra={"ui:widget": "env_var"})
    tls_cert_env_var: Optional[str] = Field(default=None, description="mTLS client cert env var.", json_schema_extra={"ui:widget": "env_var"})
    tls_key_env_var: Optional[str] = Field(default=None, description="mTLS private key env var.", json_schema_extra={"ui:widget": "env_var"})
    tls_server_root_ca_env_var: Optional[str] = Field(default=None, description="Custom root CA env var.", json_schema_extra={"ui:widget": "env_var"})

    group_name: Optional[str] = Field(default="temporal", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in workflow_id, signal_arg and signal_args.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds (auto-includes 'temporal', 'signal').",
    )
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Temporal Signal Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"target_host": "base_url", "api_key_env_var": "secret_env_var"}, service="Temporal")
        _self = self
        _kinds = set(self.kinds or [])
        _kinds.update({"temporal", "signal"})

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=dg.AssetKey(_self.asset_key.split("/")),
            group_name=_self.group_name,
            kinds=_kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Send Temporal signal {_self.signal_name!r} to workflow "
                f"{_self.workflow_id!r} on {_self.target_host}."
            ),
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = _self.model_copy(update=_substitute_partition(
                {f: getattr(_self, f) for f in ('workflow_id', 'signal_arg', 'signal_args')}, _partition_vars(context)))
            import asyncio
            import os
            from datetime import datetime, timezone

            try:
                from temporalio.client import Client
                from temporalio.service import TLSConfig
            except ImportError:
                raise ImportError("pip install 'temporalio>=1.7.0'")

            _validate_temporal_config(
                target_host=run_config.target_host,
                namespace=run_config.namespace,
                api_key_env_var=run_config.api_key_env_var,
                log=context.log,
            )

            # {run_id} etc. substitution — applied to string-shaped args.
            subs = {"run_id": context.run_id}
            if context.has_partition_key:
                pk = context.partition_key
                if hasattr(pk, "keys_by_dimension"):
                    subs["partition_key"] = str(pk)
                    subs["partition_keys"] = dict(pk.keys_by_dimension)
                else:
                    subs["partition_key"] = str(pk)
                    subs["partition_keys"] = {}

            args = _substitute_args(list(run_config.signal_args or []), subs)
            if run_config.signal_arg is not None:
                args.append(_substitute_value(run_config.signal_arg, subs))

            async def _send() -> str:
                tls_cfg: Any = None
                if run_config.tls_cert_env_var and run_config.tls_key_env_var:
                    cert = os.environ.get(run_config.tls_cert_env_var, "").encode()
                    key = os.environ.get(run_config.tls_key_env_var, "").encode()
                    root = None
                    if run_config.tls_server_root_ca_env_var:
                        root = os.environ.get(run_config.tls_server_root_ca_env_var, "").encode() or None
                    tls_cfg = TLSConfig(
                        client_cert=cert or None,
                        client_private_key=key or None,
                        server_root_ca_cert=root,
                    )
                elif run_config.api_key_env_var:
                    tls_cfg = True

                client_kwargs: Dict[str, Any] = {
                    "target_host": run_config.target_host,
                    "namespace": run_config.namespace,
                }
                if tls_cfg is not None:
                    client_kwargs["tls"] = tls_cfg
                if run_config.api_key_env_var:
                    ak = os.environ.get(run_config.api_key_env_var)
                    if not ak:
                        raise RuntimeError(f"api_key_env_var {run_config.api_key_env_var!r} not set.")
                    client_kwargs["api_key"] = ak

                client = await Client.connect(**client_kwargs)
                handle = client.get_workflow_handle(run_config.workflow_id)
                context.log.info(
                    f"[temporal] sending signal={run_config.signal_name!r} "
                    f"to workflow_id={run_config.workflow_id!r} args_count={len(args)}"
                )
                await handle.signal(run_config.signal_name, *args) if args else await handle.signal(run_config.signal_name)
                return datetime.now(timezone.utc).isoformat()

            sent_at = asyncio.run(_send())
            context.log.info(f"[temporal] signal delivered at {sent_at}")

            md: Dict[str, Any] = {
                "temporal_workflow_id": run_config.workflow_id,
                "temporal_signal_name": run_config.signal_name,
                "temporal_namespace": run_config.namespace,
                "temporal_target_host": run_config.target_host,
                "signal_sent_at": sent_at,
                "signal_args_count": len(args),
            }
            if args:
                preview = args[0] if len(args) == 1 else args
                if isinstance(preview, (dict, list)):
                    md["signal_args_preview"] = dg.MetadataValue.json(preview)
                else:
                    md["signal_args_preview"] = dg.MetadataValue.text(str(preview)[:1000])
            return dg.MaterializeResult(metadata=md)

        return dg.Definitions(assets=[_asset])


def _validate_temporal_config(
    target_host: str,
    namespace: str,
    api_key_env_var: Optional[str],
    log,
    minimum_interval_seconds: Optional[int] = None,
) -> Optional[int]:
    """Preflight validation for Temporal Cloud / API-key auth. See trigger docs."""
    is_cloud = ".tmprl.cloud" in (target_host or "").lower()
    if is_cloud and "." not in (namespace or ""):
        log.warning(
            f"[temporal] namespace={namespace!r} looks incomplete for Temporal Cloud — "
            f"Cloud namespaces are '<name>.<account_id>' (e.g. 'myns.abcde')."
        )
    if api_key_env_var:
        try:
            import temporalio
            ver = getattr(temporalio, "__version__", "0")
            major, minor, *_ = (int(x) for x in ver.split(".")[:2])
            if (major, minor) < (1, 8):
                raise RuntimeError(
                    f"api_key_env_var is set but temporalio=={ver} doesn't support API-key auth. "
                    f"Upgrade: pip install 'temporalio>=1.8.0'."
                )
        except (AttributeError, ValueError):
            pass
    if minimum_interval_seconds is not None and is_cloud and minimum_interval_seconds < 60:
        log.warning(
            f"[temporal] minimum_interval_seconds={minimum_interval_seconds} is aggressive for "
            f"Temporal Cloud — clamping to 60."
        )
        return 60
    return minimum_interval_seconds


def _substitute_value(v: Any, subs: Dict[str, Any]) -> Any:
    """Substitute template tokens inside strings; recurse into dicts/lists."""
    if isinstance(v, str):
        if "{" not in v:
            return v
        out = v
        out = out.replace("{run_id}", str(subs.get("run_id", "")))
        out = out.replace("{partition_key}", str(subs.get("partition_key", "")))
        for dim, val in (subs.get("partition_keys") or {}).items():
            out = out.replace("{partition_keys." + dim + "}", str(val))
        return out
    if isinstance(v, dict):
        return {k: _substitute_value(val, subs) for k, val in v.items()}
    if isinstance(v, list):
        return [_substitute_value(x, subs) for x in v]
    return v


def _substitute_args(args: List[Any], subs: Dict[str, Any]) -> List[Any]:
    return [_substitute_value(a, subs) for a in args]
