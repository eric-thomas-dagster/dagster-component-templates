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
        found, others = None, []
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
                others.append(str(name))
                if name == chosen:
                    found = attributes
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
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('tags',))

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
            import asyncio
            import os
            from datetime import datetime, timezone

            try:
                from temporalio.client import Client
                from temporalio.service import TLSConfig
            except ImportError:
                raise ImportError("pip install 'temporalio>=1.7.0'")

            _validate_temporal_config(
                target_host=_self.target_host,
                namespace=_self.namespace,
                api_key_env_var=_self.api_key_env_var,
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

            args = _substitute_args(list(_self.signal_args or []), subs)
            if _self.signal_arg is not None:
                args.append(_substitute_value(_self.signal_arg, subs))

            async def _send() -> str:
                tls_cfg: Any = None
                if _self.tls_cert_env_var and _self.tls_key_env_var:
                    cert = os.environ.get(_self.tls_cert_env_var, "").encode()
                    key = os.environ.get(_self.tls_key_env_var, "").encode()
                    root = None
                    if _self.tls_server_root_ca_env_var:
                        root = os.environ.get(_self.tls_server_root_ca_env_var, "").encode() or None
                    tls_cfg = TLSConfig(
                        client_cert=cert or None,
                        client_private_key=key or None,
                        server_root_ca_cert=root,
                    )
                elif _self.api_key_env_var:
                    tls_cfg = True

                client_kwargs: Dict[str, Any] = {
                    "target_host": _self.target_host,
                    "namespace": _self.namespace,
                }
                if tls_cfg is not None:
                    client_kwargs["tls"] = tls_cfg
                if _self.api_key_env_var:
                    ak = os.environ.get(_self.api_key_env_var)
                    if not ak:
                        raise RuntimeError(f"api_key_env_var {_self.api_key_env_var!r} not set.")
                    client_kwargs["api_key"] = ak

                client = await Client.connect(**client_kwargs)
                handle = client.get_workflow_handle(_self.workflow_id)
                context.log.info(
                    f"[temporal] sending signal={_self.signal_name!r} "
                    f"to workflow_id={_self.workflow_id!r} args_count={len(args)}"
                )
                await handle.signal(_self.signal_name, *args) if args else await handle.signal(_self.signal_name)
                return datetime.now(timezone.utc).isoformat()

            sent_at = asyncio.run(_send())
            context.log.info(f"[temporal] signal delivered at {sent_at}")

            md: Dict[str, Any] = {
                "temporal_workflow_id": _self.workflow_id,
                "temporal_signal_name": _self.signal_name,
                "temporal_namespace": _self.namespace,
                "temporal_target_host": _self.target_host,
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
