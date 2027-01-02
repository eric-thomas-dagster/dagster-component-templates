"""Dremio Ingestion Component.

Run a SQL query against a Dremio cluster (OSS or Cloud) via the REST API and
materialize the result as a Dagster asset (pandas DataFrame).

Dremio is SAP's lakehouse query engine (acquired 2024-25). It speaks both ANSI
SQL and Apache Arrow over Flight; this component uses the simpler REST API
which is sufficient for ingestion-sized result sets.

Auth:
- **PAT (recommended, Dremio 24.0+)**: set `auth_token_env_var` → sends
  `Authorization: Bearer <token>`.
- **Username + password (legacy)**: set `auth_username_env_var` +
  `auth_password_env_var` — the component POSTs to `/apiv2/login` to mint a
  session token, then uses `Authorization: _dremio<token>`.

For larger result sets, Apache Arrow Flight SQL (port 32010) is dramatically
faster but adds a `pyarrow>=10` runtime dep. Set `transport: flight` to use
it; default is `rest`.
"""

import os
from typing import Any, Dict, List, Literal, Optional

import pandas as pd
import requests
from dagster import (
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition,
        WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition,
        StaticPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if not partition_type:
        return None
    _values = (
        [str(v).strip() for v in partition_values if str(v).strip()]
        if isinstance(partition_values, (list, tuple))
        else [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    )
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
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
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")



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


class DremioIngestionComponent(Component, Model, Resolvable):
    """Query Dremio and materialize the result as a Dagster asset.

    Example — PAT auth (Dremio 24.0+):

        ```yaml
        type: dagster_community_components.DremioIngestionComponent
        attributes:
          asset_name: customer_revenue
          host: https://dremio.example.com
          auth_type: pat
          auth_token_env_var: DREMIO_PAT
          query: |
            SELECT customer_id, SUM(revenue) AS total
            FROM "@my-space"."customers"
            WHERE business_date = DATE '{partition_key}'
            GROUP BY customer_id
          partition_type: daily
          partition_start: '2024-01-01'
        ```
    """

    asset_name: str = Field(description="Dagster asset name")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Dremio login in this project (a service_login_resource component). It fills in whichever of these are left empty: host, auth_token_env_var, auth_username_env_var, auth_password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    host: Optional[str] = Field(default=None, 
        description=(
            "Dremio coordinator URL incl. scheme and port if needed, "
            "e.g. 'http://localhost:9047' or 'https://dremio.example.com'."
        )
    )

    query: str = Field(
        description="SQL to execute. Supports `{partition_key}` substitution.",
    )

    # --- Auth ---------------------------------------------------------------

    auth_type: str = Field(
        default="pat",
        description="'pat' (Bearer token, Dremio 24.0+) or 'password' (legacy login flow).",
    )
    auth_token_env_var: Optional[str] = Field(
        default=None, description="Env var with the PAT (auth_type=pat).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    auth_username_env_var: Optional[str] = Field(
        default=None, description="Env var with username (auth_type=password).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    auth_password_env_var: Optional[str] = Field(
        default=None, description="Env var with password (auth_type=password).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    # --- Transport ----------------------------------------------------------

    transport: str = Field(
        default="rest",
        description=(
            "'rest' (default — uses /api/v3/sql) or 'flight' (Apache Arrow Flight SQL, port 32010 by "
            "default; needs pyarrow>=10 + adbc-driver-flightsql or pyarrow.flight). Flight is much "
            "faster for large result sets."
        ),
    )
    flight_port: int = Field(
        default=32010,
        description="Flight SQL port (only used when transport='flight').",
    )

    # --- Result fetching ----------------------------------------------------

    page_size: int = Field(
        default=500,
        description="Rows per page when paging REST `/job/<id>/results` (Dremio max 500).",
    )
    poll_interval_seconds: float = Field(
        default=1.0, description="Seconds between job-status polls."
    )
    poll_timeout_seconds: int = Field(
        default=600, description="Hard cap on job-completion wait."
    )
    verify_ssl: bool = Field(default=True)

    # --- Standard fields ----------------------------------------------------

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default="dremio")
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(
        default=None, description="Defaults to ['dremio', 'sql']."
    )
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)
    include_preview_metadata: bool = Field(default=True)
    preview_rows: int = Field(default=25, ge=1, le=500)
    deps: Optional[List[str]] = Field(default=None)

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
    partition_values: Optional[Union[str, List[str]]] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (one query per "
            "partition in the range, each with its own {partition_key} "
            "substitution, concatenated together). 'multi_run' launches one "
            "run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager "
            "with partition_expr set) -- a generic filesystem/default IO "
            "manager cannot persist a single_run output spanning multiple "
            "partitions and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    # -----------------------------------------------------------------------

    def _resolve_token(self) -> str:
        if self.auth_type == "pat":
            if not self.auth_token_env_var:
                raise ValueError("auth_type='pat' requires auth_token_env_var.")
            tok = os.environ.get(self.auth_token_env_var)
            if not tok:
                raise ValueError(f"{self.auth_token_env_var!r} is set but empty.")
            return f"Bearer {tok}"
        if self.auth_type == "password":
            if not (self.auth_username_env_var and self.auth_password_env_var):
                raise ValueError(
                    "auth_type='password' requires auth_username_env_var + auth_password_env_var."
                )
            user = os.environ.get(self.auth_username_env_var)
            pwd = os.environ.get(self.auth_password_env_var)
            if not (user and pwd):
                raise ValueError("password env vars are set but empty.")
            r = requests.post(
                f"{self.host.rstrip('/')}/apiv2/login",
                json={"userName": user, "password": pwd},
                timeout=30,
                verify=self.verify_ssl,
            )
            r.raise_for_status()
            return f"_dremio{r.json()['token']}"
        raise ValueError(f"unknown auth_type: {self.auth_type!r}")

    def _resolve_query(self, partition_key: Optional[str]) -> str:
        q = self.query
        if partition_key is not None and "{partition_key}" in q:
            q = q.replace("{partition_key}", partition_key)
        return q

    def _run_rest(self, context: AssetExecutionContext, sql: str) -> pd.DataFrame:
        import time

        host = self.host.rstrip("/")
        headers = {"Authorization": self._resolve_token(), "Content-Type": "application/json"}

        r = requests.post(
            f"{host}/api/v3/sql",
            json={"sql": sql},
            headers=headers,
            timeout=60,
            verify=self.verify_ssl,
        )
        r.raise_for_status()
        job_id = r.json()["id"]
        context.log.info(f"Dremio job submitted: {job_id}")

        # Poll for completion
        deadline = time.time() + self.poll_timeout_seconds
        state = "RUNNING"
        while time.time() < deadline:
            r = requests.get(
                f"{host}/api/v3/job/{job_id}",
                headers=headers,
                timeout=30,
                verify=self.verify_ssl,
            )
            r.raise_for_status()
            state = r.json().get("jobState")
            if state in ("COMPLETED", "CANCELED", "FAILED"):
                break
            time.sleep(self.poll_interval_seconds)
        if state != "COMPLETED":
            raise RuntimeError(f"Dremio job ended in state={state!r} (job_id={job_id})")

        rows: list = []
        columns: Optional[list] = None
        offset = 0
        while True:
            r = requests.get(
                f"{host}/api/v3/job/{job_id}/results",
                params={"offset": offset, "limit": self.page_size},
                headers=headers,
                timeout=60,
                verify=self.verify_ssl,
            )
            r.raise_for_status()
            body = r.json()
            if columns is None:
                columns = [s["name"] for s in body.get("schema", [])]
            batch = body.get("rows", [])
            rows.extend(batch)
            row_count = body.get("rowCount", 0)
            if offset + len(batch) >= row_count or not batch:
                break
            offset += len(batch)

        return pd.DataFrame(rows, columns=columns)

    def _run_flight(self, context: AssetExecutionContext, sql: str) -> pd.DataFrame:
        from urllib.parse import urlparse

        try:
            from pyarrow import flight
        except ImportError as e:
            raise ImportError(
                "transport='flight' requires `pyarrow>=10`. Install with: `pip install pyarrow`."
            ) from e

        parsed = urlparse(self.host)
        flight_host = parsed.hostname or self.host
        scheme = "grpc+tls" if parsed.scheme == "https" else "grpc+tcp"
        client = flight.FlightClient(f"{scheme}://{flight_host}:{self.flight_port}")

        token = self._resolve_token()
        if token.startswith("Bearer "):
            options = flight.FlightCallOptions(
                headers=[(b"authorization", token.encode())]
            )
        else:
            options = flight.FlightCallOptions(
                headers=[(b"authorization", token.encode())]
            )

        info = client.get_flight_info(flight.FlightDescriptor.for_command(sql), options)
        reader = client.do_get(info.endpoints[0].ticket, options)
        table = reader.read_all()
        context.log.info(f"Dremio Flight returned {table.num_rows} rows")
        return table.to_pandas()

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dremio Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "base_url", "auth_token_env_var": "secret_env_var", "auth_username_env_var": "username_env_var", "auth_password_env_var": "password_env_var"}, required=["host"], service="Dremio")
        asset_name = self.asset_name
        description = self.description or f"Dremio ingestion ({asset_name})"
        component = self

        kinds = list(self.kinds or []) or ["dremio", "sql"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        backfill_policy_obj = None
        if partitions_def is not None and component.backfill_policy == "single_run":
            backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and component.backfill_policy == "multi_run":
            backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=description,
            owners=self.owners or [],
            tags=all_tags,
            freshness_policy=freshness_policy,
            group_name=self.group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            partitions_def=partitions_def,
            backfill_policy=backfill_policy_obj,
            retry_policy=retry_policy,
        )
        def dremio_ingestion_asset(context: AssetExecutionContext):
            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range.
            partition_keys: List[Optional[str]] = [None]
            if context.has_partition_key or context.has_partition_key_range:
                partition_keys = list(context.partition_keys)

            def _run_one(partition_key: Optional[str]) -> pd.DataFrame:
                sql = component._resolve_query(partition_key)
                context.log.info(f"Dremio SQL: {sql[:200]}{'...' if len(sql) > 200 else ''}")
                if component.transport == "flight":
                    return component._run_flight(context, sql)
                return component._run_rest(context, sql)

            dfs = [_run_one(pk) for pk in partition_keys]
            df = pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]

            context.log.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")

            last_sql = component._resolve_query(partition_keys[-1])
            metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "row_count": MetadataValue.int(len(df)),
                "column_count": MetadataValue.int(len(df.columns)),
                "columns": MetadataValue.json(list(df.columns)),
                "query": MetadataValue.md(f"```sql\n{last_sql}\n```"),
                "transport": MetadataValue.text(component.transport),
            }
            if partition_keys != [None]:
                metadata["partition_keys"] = MetadataValue.json(partition_keys)
            if component.include_preview_metadata and len(df) > 0:
                try:
                    sample = (
                        df.sample(min(component.preview_rows, len(df)))
                        if len(df) > component.preview_rows * 10
                        else df.head(component.preview_rows)
                    )
                    metadata["preview"] = MetadataValue.md(sample.to_markdown(index=False))
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=df, metadata=metadata)

        return Definitions(assets=[dremio_ingestion_asset])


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
