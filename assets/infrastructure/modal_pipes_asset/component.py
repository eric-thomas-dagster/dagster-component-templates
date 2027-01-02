"""ModalPipesAssetComponent — Pipes-based Modal integration.

Sibling of `ModalAssetComponent` (trigger-and-track). Uses **Dagster
Pipes** to launch a Modal function and stream structured metadata +
logs back into the Dagster event log during the run — richer
observability than the fire-and-track pattern.

## When to use which

| Need | Component |
|---|---|
| Kick off a Modal job and mark the asset materialized when it finishes | `ModalAssetComponent` (trigger-and-track) |
| Stream logs + structured metadata + AssetMaterialization back from inside the Modal function | `ModalPipesAssetComponent` (this) |
| Multiple assets emitted from one Modal function via `context.report_asset_materialization()` | This — Pipes handles multi-output naturally |

## How it works

Under the hood, `PipesSubprocessClient` launches `modal run
<app_file>::<function_name> [args]` as a subprocess. Inside the Modal
function, the user code opens a Pipes context via
`open_dagster_pipes()` and reports back via
`context.log`, `context.report_asset_materialization()`, etc.

The Dagster side captures those messages (over a temp filesystem or
S3 message reader) and materializes the resulting asset(s) with the
reported metadata.

## Required in the Modal function

The user's Modal function must:

1. Import `dagster_pipes` inside the container:

   ```python
   from dagster_pipes import open_dagster_pipes, PipesContext
   ```

2. Open a Pipes context and report results:

   ```python
   @app.function()
   def train(learning_rate: float):
       with open_dagster_pipes() as ctx:
           ctx.log.info(f"training with lr={learning_rate}")
           # ... do the work ...
           ctx.report_asset_materialization(
               metadata={"accuracy": 0.87, "duration_s": 42.0}
           )
   ```

3. `dagster-pipes` must be installed in the Modal image (add it to your
   Modal `Image.debian_slim(...).pip_install('dagster-pipes')`).

## Pairs with

- `ModalAssetComponent` — the trigger-and-track sibling (no Pipes deps,
  no metadata streaming, simpler when observability isn't needed).
"""

import os
import shlex
from typing import Any, Dict, List, Literal, Optional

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


class ModalPipesAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Launch a Modal function via Dagster Pipes and materialize the emitted asset(s).

    Requires the user's Modal function to open a `dagster_pipes.open_dagster_pipes()`
    context and report materializations via `ctx.report_asset_materialization()`.
    Everything the function reports lands in the Dagster event log AND the
    materialization metadata.

    Example:
        ```yaml
        type: dagster_community_components.ModalPipesAssetComponent
        attributes:
          asset_name: model_training
          app_file: ml/training_app.py
          function_name: train
          function_args: {learning_rate: 0.001, epochs: 10}
          modal_token_id_env_var: MODAL_TOKEN_ID
          modal_token_secret_env_var: MODAL_TOKEN_SECRET
          group_name: ml
          kinds: [python, ml, modal, pipes]
        ```
    """

    asset_name: str = Field(
        description="Dagster asset key emitted by this component. The Modal function may also emit additional asset materializations via ctx.report_asset_materialization()."
    )

    app_file: str = Field(
        description=(
            "Path (relative to the Dagster process working directory) to the "
            "Python file defining the Modal app + function. Required for the "
            "`modal run` invocation."
        )
    )
    function_name: str = Field(
        description=(
            "Name of the decorated `@app.function()` inside `app_file`. Used "
            "in the CLI invocation: `modal run app_file::function_name`."
        )
    )

    function_args: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Keyword args forwarded to the Modal function via CLI flags "
            "(`modal run app::fn --key=value`). Values are stringified; "
            "for complex args pass a JSON string and parse inside the function."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Modal login in this project (a service_login_resource component). It fills in whichever of these are left empty: modal_token_id_env_var, modal_token_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    modal_token_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var containing the Modal token ID. Overrides `MODAL_TOKEN_ID` "
            "for the subprocess. Omit if the process env already has valid "
            "Modal credentials (Modal CLI stores them in ~/.modal after `modal setup`)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    modal_token_secret_env_var: Optional[str] = Field(
        default=None,
        description="Env var containing the Modal token secret. Overrides `MODAL_TOKEN_SECRET` for the subprocess.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    modal_env: Optional[str] = Field(
        default=None,
        description="Modal environment name (`modal run --env=<value>`). Optional.",
    )
    modal_extra_flags: Optional[List[str]] = Field(
        default=None,
        description=(
            "Extra flags forwarded to `modal run` (e.g. `--detach`, `--tag=x`). "
            "Passed after `run` and before `app_file::function_name`."
        ),
    )

    message_reader_kind: Literal["temp_file", "s3"] = Field(
        default="temp_file",
        description=(
            "How Pipes messages/stdio are read back from the Modal function. 'temp_file' (default): "
            "PipesSubprocessClient's own PipesTempFileMessageReader -- relies on the Modal function "
            "sharing a filesystem with this process, which is only true when `modal run` executes "
            "the function locally (`.local()`) or Modal's own log/stdio forwarding otherwise carries "
            "the Pipes protocol through; for a genuinely remote Modal container this can silently fail "
            "to pick up structured messages at all, and even when it does, individual messages/log "
            "events have a size limit. 's3': the real dagster_aws.pipes.PipesS3MessageReader, reading "
            "from message_reader_s3_bucket -- works for a truly remote Modal container (no shared "
            "filesystem needed) and has no small per-message size limit. Requires message_reader_s3_bucket "
            "and the Modal function to write Pipes messages there (open_dagster_pipes() picks this up "
            "automatically from the env Pipes bootstrap payload this component injects -- no change needed "
            "in the Modal function's own code)."
        ),
    )
    message_reader_s3_bucket: Optional[str] = Field(
        default=None,
        description="S3 bucket PipesS3MessageReader polls for messages. Required when message_reader_kind='s3'.",
    )
    message_reader_aws_access_key_id_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding an AWS access key id for the S3 message reader (message_reader_kind='s3'). Omit to use the default boto3 credential chain.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    message_reader_aws_secret_access_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding an AWS secret access key for the S3 message reader (message_reader_kind='s3').",
        json_schema_extra={"ui:widget": "env_var"},
    )
    message_reader_aws_region: Optional[str] = Field(
        default=None,
        description="AWS region for the S3 message reader's client (message_reader_kind='s3'). Omit to use boto3's own region resolution.",
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['modal', 'pipes', 'external'].",
    )

    # Partitioning
    partition_type: Optional[str] = Field(default=None)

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
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one Dagster run, launching "
            "the Modal function once per partition in the range (metadata the "
            "function reports is folded into one result keyed '<partition>/<name>'). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when no "
            "partitioning is configured. This asset returns a MaterializeResult "
            "(no IO manager), so single_run needs no range-aware IO manager."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="after")
    def _validate_message_reader(self):
        if self.message_reader_kind == "s3" and not self.message_reader_s3_bucket:
            raise ValueError("message_reader_s3_bucket is required when message_reader_kind='s3'.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Modal Pipes Asset", editable=True)

    def _get_s3_client(self):
        """Real boto3 s3 client for message_reader_kind='s3'. Override point for a subclass or test."""
        import boto3
        session_kwargs: Dict[str, Any] = {}
        if self.message_reader_aws_region:
            session_kwargs["region_name"] = self.message_reader_aws_region
        if self.message_reader_aws_access_key_id_env_var and self.message_reader_aws_secret_access_key_env_var:
            session_kwargs["aws_access_key_id"] = dg.EnvVar(self.message_reader_aws_access_key_id_env_var).get_value()
            session_kwargs["aws_secret_access_key"] = dg.EnvVar(self.message_reader_aws_secret_access_key_env_var).get_value()
        return boto3.Session(**session_kwargs).client("s3")

    def _build_message_reader(self):
        """None (PipesSubprocessClient's own default PipesTempFileMessageReader) or the real
        dagster_aws.pipes.PipesS3MessageReader (message_reader_kind='s3') -- see
        message_reader_kind's own Field description for why the temp-file default can silently
        miss messages from a genuinely remote Modal container."""
        if self.message_reader_kind == "s3":
            from dagster_aws.pipes import PipesS3MessageReader
            return PipesS3MessageReader(bucket=self.message_reader_s3_bucket, client=self._get_s3_client())
        return None

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"modal_token_id_env_var": "client_id_env_var", "modal_token_secret_env_var": "secret_env_var"}, service="Modal")
        asset_name = self.asset_name
        app_file = self.app_file
        function_name = self.function_name
        function_args = dict(self.function_args or {})
        modal_env = self.modal_env
        modal_extra_flags = list(self.modal_extra_flags or [])

        modal_token_id_env_var = self.modal_token_id_env_var
        modal_token_secret_env_var = self.modal_token_secret_env_var

        kinds_set = set(self.kinds or []) | {"modal", "pipes", "external"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_name),
            backfill_policy=_backfill_policy_obj,
            description=self.description or f"Modal function {function_name} via Dagster Pipes",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            partitions_def=partitions_def,
        )
        def _modal_pipes_asset(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient):
            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range, and the
            # Modal function is launched once per partition in it.
            is_range = (not context.has_partition_key) and context.has_partition_key_range
            if context.has_partition_key or is_range:
                partition_keys: List[Optional[str]] = [str(k) for k in context.partition_keys]
            else:
                partition_keys = [None]

            def _run_one(partition_key: Optional[str]):
                # Build the `modal run` command.
                cmd: List[str] = ["modal", "run"]
                if modal_env:
                    cmd.extend(["--env", modal_env])
                cmd.extend(modal_extra_flags)
                cmd.append(f"{app_file}::{function_name}")

                # Partition-aware: expose partition_key as CLI arg + env so the
                # user's Modal function can read it via os.environ or --partition_key.
                effective_args = dict(function_args)
                if partition_key and "partition_key" not in effective_args:
                    effective_args["partition_key"] = partition_key

                for key, value in effective_args.items():
                    cmd.append(f"--{key}")
                    cmd.append(str(value))

                # Env overrides for token creds.
                env_overrides = {}
                if modal_token_id_env_var:
                    tok = os.environ.get(modal_token_id_env_var)
                    if tok:
                        env_overrides["MODAL_TOKEN_ID"] = tok
                if modal_token_secret_env_var:
                    sec = os.environ.get(modal_token_secret_env_var)
                    if sec:
                        env_overrides["MODAL_TOKEN_SECRET"] = sec
                if partition_key:
                    env_overrides["DAGSTER_PARTITION_KEY"] = partition_key

                context.log.info(f"[modal_pipes] launching: {' '.join(shlex.quote(c) for c in cmd)}")

                # Launch via PipesSubprocessClient. Materializations reported by the
                # Modal function via `ctx.report_asset_materialization()` land in the
                # Dagster event log automatically.
                return pipes_subprocess_client.run(
                    command=cmd,
                    context=context,
                    env=env_overrides or None,
                )

            if not is_range:
                return _run_one(partition_keys[0]).get_materialize_result()

            # Range: one Modal invocation per partition. The Modal function's own
            # per-invocation materialization reports can't be attributed to a
            # single partition inside one multi-partition step, so fold each
            # invocation's reported metadata into one MaterializeResult keyed
            # by partition.
            merged_metadata: Dict[str, Any] = {"partition_keys": dg.MetadataValue.json(partition_keys)}
            for pk in partition_keys:
                invocation = _run_one(pk)
                for res in invocation.get_results():
                    for mk, mv in (getattr(res, "metadata", None) or {}).items():
                        merged_metadata[f"{pk}/{mk}"] = mv
            return dg.MaterializeResult(metadata=merged_metadata)

        # Wire the built-in PipesSubprocessClient resource. message_reader_kind='s3' swaps in the
        # real PipesS3MessageReader (see _build_message_reader); otherwise PipesSubprocessClient's
        # own default PipesTempFileMessageReader is used, unchanged from before this field existed.
        return dg.Definitions(
            assets=[_modal_pipes_asset],
            resources={"pipes_subprocess_client": dg.PipesSubprocessClient(message_reader=self._build_message_reader())},
        )


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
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
            if not vals:
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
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
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")
