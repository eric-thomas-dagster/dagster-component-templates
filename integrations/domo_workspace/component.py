"""Domo Workspace Component.

Domo is simultaneously an ingestion tool, a proprietary dataset store, and a
BI layer. Its own ~1,000 built-in connectors land data INSIDE Domo (not in
your warehouse) -- so getting warehouse-computed data INTO a Domo dataset so
Domo's dashboards can show it is a genuinely separate data-movement problem
from either ingestion or reverse-ETL as this registry otherwise defines them.

This component pushes a SQL query's result (run against your own warehouse)
into a Domo dataset via the Stream API:

    POST /v1/streams/{id}/executions                     -- start an upload
    PUT  /v1/streams/{id}/executions/{execId}/part/{n}    -- upload CSV parts, sequential
    PUT  /v1/streams/{id}/executions/{execId}/commit      -- commit (not atomic --
                                                              a failed part leaves an
                                                              uncommitted execution Domo
                                                              will eventually discard)

A dataset/stream is created on first push (POST /v1/streams, which creates
both together) if it doesn't already exist, and the resulting ids are cached
via StateBackedComponent so subsequent code-location loads skip the lookup.

Auth is Domo's standard OAuth2 client-credentials grant
(https://www.domo.com/docs/portal/1845fc11bbe5d-api-authentication):
HTTP Basic auth with client id/secret, `grant_type=client_credentials&scope=data`.

Example:
    ```yaml
    type: dagster_community_components.DomoWorkspaceComponent
    attributes:
      domo_instance: mycompany
      client_id_env_var: DOMO_CLIENT_ID
      client_secret_env_var: DOMO_CLIENT_SECRET
      source:
        sqlalchemy_url_env_var: WAREHOUSE_URL
      datasets_by_name:
        site_kpis:
          dataset_name: "Site KPIs"
          deps: [marts/site_kpis]
          columns:
            - {name: business_date, type: DATE}
            - {name: site_id, type: STRING}
            - {name: revenue, type: DECIMAL}
          source_sql: >
            SELECT business_date, site_id, revenue FROM marts.site_kpis
            WHERE business_date = '{partition_key}'
      partition_type: daily
      partition_start: "2024-01-01"
      polling_sensor: true
    ```
"""
import csv
import io
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = dg.Component
    _HAS_STATE_BACKED = False


DOMO_API_BASE = "https://api.domo.com"
_VALID_DOMO_TYPES = {"STRING", "DECIMAL", "LONG", "DOUBLE", "DATE", "DATETIME"}
_VALID_UPDATE_METHODS = {"APPEND", "REPLACE", "UPSERT"}


class DomoSourceConfig(dg.Model):
    """Where `source_sql` is read from. Supply EITHER `sqlalchemy_url_env_var`
    OR the `redshift_*` fields -- not both, not neither. Generalizes beyond a
    single warehouse family: a SQLAlchemy URL covers Postgres/Snowflake/
    BigQuery/etc. with a persistent connection, Redshift's own Data API
    covers clusters/workgroups with no persistent connection at all (same
    client `aws_redshift` already uses)."""

    sqlalchemy_url_env_var: Optional[str] = Field(
        default=None, description="Env var holding a SQLAlchemy connection URL.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    redshift_cluster_identifier: Optional[str] = Field(
        default=None, description="Provisioned Redshift cluster identifier. Set this OR redshift_workgroup_name."
    )
    redshift_workgroup_name: Optional[str] = Field(
        default=None, description="Redshift Serverless workgroup name. Set this OR redshift_cluster_identifier."
    )
    redshift_database: Optional[str] = Field(default=None, description="Database name. Required for the Redshift Data API path.")
    redshift_db_user: Optional[str] = Field(
        default=None, description="Database user for temporary IAM credentials. Supply this OR redshift_secret_arn_env_var."
    )
    redshift_secret_arn_env_var: Optional[str] = Field(
        default=None, description="Env var holding a Secrets Manager secret ARN with DB credentials.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    redshift_region: Optional[str] = Field(default=None, description="AWS region for the Redshift Data API client.")

    @model_validator(mode="after")
    def _check_exactly_one_source(self):
        uses_sqlalchemy = bool(self.sqlalchemy_url_env_var)
        uses_redshift = bool(self.redshift_cluster_identifier or self.redshift_workgroup_name)
        if uses_sqlalchemy == uses_redshift:
            raise ValueError(
                "source: set sqlalchemy_url_env_var OR redshift_cluster_identifier/redshift_workgroup_name -- "
                "not both, not neither."
            )
        if uses_redshift and not self.redshift_database:
            raise ValueError("source.redshift_database is required when using the Redshift Data API.")
        if uses_redshift and not (self.redshift_db_user or self.redshift_secret_arn_env_var):
            raise ValueError(
                "source: using the Redshift Data API requires redshift_db_user OR redshift_secret_arn_env_var."
            )
        return self


def _run_source_sql(source: "DomoSourceConfig", sql: str, context) -> tuple:
    """Execute `sql` against `source` and return (column_names, rows) where
    each row is a plain tuple of Python values. Two source kinds -- one
    persistent-connection path (any SQLAlchemy URL), one Redshift-Data-API
    path (no persistent connection, polled to completion) -- same shape
    `aws_redshift`'s own `_execute_sql_with_params` already uses."""
    if source.sqlalchemy_url_env_var:
        from sqlalchemy import create_engine, text

        url = os.environ.get(source.sqlalchemy_url_env_var, "")
        if not url:
            raise ValueError(f"env var {source.sqlalchemy_url_env_var!r} is empty or unset")
        engine = create_engine(url)
        try:
            with engine.connect() as conn:
                result = conn.execute(text(sql))
                columns = list(result.keys())
                rows = [tuple(r) for r in result.fetchall()]
        finally:
            engine.dispose()
        return columns, rows

    import boto3

    region_kwargs = {"region_name": source.redshift_region} if source.redshift_region else {}
    client = boto3.client("redshift-data", **region_kwargs)
    exec_params: Dict[str, Any] = {"Database": source.redshift_database, "Sql": sql}
    if source.redshift_cluster_identifier:
        exec_params["ClusterIdentifier"] = source.redshift_cluster_identifier
    else:
        exec_params["WorkgroupName"] = source.redshift_workgroup_name
    if source.redshift_secret_arn_env_var:
        secret_arn = os.environ.get(source.redshift_secret_arn_env_var, "")
        if not secret_arn:
            raise ValueError(f"env var {source.redshift_secret_arn_env_var!r} is empty or unset")
        exec_params["SecretArn"] = secret_arn
    elif source.redshift_db_user:
        exec_params["DbUser"] = source.redshift_db_user

    response = client.execute_statement(**exec_params)
    statement_id = response["Id"]
    context.log.info(f"domo_workspace: Redshift Data API statement started: {statement_id}")
    max_wait, poll_interval, elapsed = 600, 2, 0
    while elapsed < max_wait:
        describe = client.describe_statement(Id=statement_id)
        status = describe["Status"]
        if status == "FINISHED":
            context.log.info(f"domo_workspace: Redshift Data API statement {statement_id} finished")
            break
        if status in ("FAILED", "ABORTED"):
            raise Exception(f"Redshift Data API statement {status.lower()}: {describe.get('Error', 'unknown error')}")
        time.sleep(poll_interval)
        elapsed += poll_interval
    else:
        raise Exception(f"Redshift Data API statement timed out after {max_wait}s")

    columns: List[str] = []
    rows: List[tuple] = []
    next_token = None
    while True:
        kwargs = {"Id": statement_id}
        if next_token:
            kwargs["NextToken"] = next_token
        page = client.get_statement_result(**kwargs)
        if not columns:
            columns = [c.get("name", "") for c in page.get("ColumnMetadata", [])]
        for record in page.get("Records", []):
            rows.append(tuple(_redshift_field_value(f) for f in record))
        next_token = page.get("NextToken")
        if not next_token:
            break
    return columns, rows


def _redshift_field_value(field: Dict[str, Any]):
    if field.get("isNull"):
        return None
    for key in ("stringValue", "longValue", "doubleValue", "booleanValue"):
        if key in field:
            return field[key]
    return None


def _csv_part(columns: List[str], column_types: Dict[str, str], rows: List[tuple]) -> str:
    """Render `rows` as headerless CSV in `columns` order -- the Stream API's
    part-upload body. Column order must match the stream's own schema."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    for row in rows:
        writer.writerow(row)
    return buf.getvalue()


def _build_domo_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name, cron_schedule, cron_fmt):
    """Identical logic to sql_server_stored_procedure_workspace's own
    `_build_sql_server_partitions_def` -- duplicated, not imported (components
    in this registry are self-contained, see tests/test_self_contained.py)."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start)
    if partition_type == "cron":
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


class DomoWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Push warehouse-computed data into Domo datasets via the Stream API, and
    optionally observe uploads made outside Dagster (Workbench, manual).

    See the module docstring for the full example.
    """

    domo_instance: str = Field(description="Domo instance subdomain (e.g. 'mycompany' for mycompany.domo.com). Used only for building clickable dashboard links -- all API calls go to api.domo.com.")
    client_id_env_var: str = Field(description="Env var holding the Domo OAuth2 client ID (from developer.domo.com).", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var holding the Domo OAuth2 client secret.", json_schema_extra={"ui:widget": "env_var"})
    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip real Domo API calls entirely. Dataset/stream lookup returns synthetic ids, "
            "push logs a simulated upload lifecycle, the polling sensor simulates an occasional "
            "externally-made execution. Use to smoke-test the whole shape with no Domo account."
        ),
    )
    source: Optional[DomoSourceConfig] = Field(
        default=None,
        description="Where source_sql is read from. Required unless every dataset in datasets_by_name has action='noop' (observe-only, no push).",
    )
    datasets_by_name: Dict[str, Dict[str, Any]] = Field(
        description=(
            "One entry per Domo dataset, keyed by a short name used for the Dagster asset key "
            "(and as the Domo dataset name if dataset_name is omitted). Per-entry keys: "
            "dataset_name (Domo display name, default: the mapping key), dataset_id (skip "
            "name-based lookup if already known), key/group_name/description/deps/metadata/"
            "tags/kinds/owners (asset-spec overrides), columns (required for push -- "
            "list of {name, type}, type one of STRING/DECIMAL/LONG/DOUBLE/DATE/DATETIME), "
            "source_sql (required for push -- `{partition_key}` is substituted at execute "
            "time), update_method (APPEND/REPLACE/UPSERT, default REPLACE), "
            "upsert_key_columns (required when update_method=UPSERT), action (push/noop, "
            "default push), csv_chunk_rows (part-upload chunk size, default 200000)."
        )
    )
    group_name: Optional[str] = Field(default="domo", description="Dagster asset group.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds badge. Default: ['domo', 'bi'].")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional asset tags.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team names / email addresses).")
    asset_key_prefix: Optional[List[str]] = Field(default=None, description="Prefix for every emitted asset key. Default: ['domo'].")

    polling_sensor: bool = Field(
        default=False,
        description=(
            "If true, adds ONE sensor polling GET /v1/streams/{id}/executions for each dataset "
            "and emitting AssetObservation for successful executions Dagster itself did not "
            "create (Domo Workbench, manual upload, another tool) -- detected by cross-"
            "referencing each execution id against this asset's own materialization metadata "
            "(domo/execution_id), same dedup idiom as this registry's other run-id-based sensors."
        ),
    )
    observation_interval_seconds: int = Field(default=300, description="Seconds between sensor polls. Only used when polling_sensor=True.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every dataset.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")

    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @property
    def defs_state_config(self) -> "DefsStateConfig":
        return DefsStateConfig.from_args(self.defs_state, default_key=f"DomoWorkspaceComponent[{self.domo_instance}]")

    # ─── Auth ──────────────────────────────────────────────────────────────

    def _get_bearer_token(self) -> str:
        import requests

        client_id = os.environ.get(self.client_id_env_var, "")
        client_secret = os.environ.get(self.client_secret_env_var, "")
        if not client_id or not client_secret:
            raise ValueError(
                f"domo_workspace: {self.client_id_env_var} and {self.client_secret_env_var} must "
                "both be set (Domo OAuth2 client credentials from developer.domo.com) before this "
                "component can call the Domo API. If templated from environment variables, make "
                "sure both have values before this asset runs."
            )
        resp = requests.post(
            f"{DOMO_API_BASE}/oauth/token",
            params={"grant_type": "client_credentials", "scope": "data"},
            auth=(client_id, client_secret),
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()["access_token"]

    def _headers(self, token: str) -> dict:
        return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    # ─── Discovery / state ───────────────────────────────────────────────────

    def _list_all(self, token: str, path: str) -> List[dict]:
        import requests

        out: List[dict] = []
        limit, offset = 50, 0
        while True:
            resp = requests.get(
                f"{DOMO_API_BASE}{path}",
                headers=self._headers(token),
                params={"limit": limit, "offset": offset},
                timeout=30,
            )
            resp.raise_for_status()
            page = resp.json()
            out.extend(page)
            if len(page) < limit:
                break
            offset += limit
        return out

    def write_state_to_path(self, state_path: Path) -> None:
        """Resolve each configured dataset's Domo dataset_id/stream_id by name
        and cache them -- so code-location reloads skip the lookup. A missing
        env var or unreachable Domo instance must not crash the whole code
        location load -- fall back to empty state, same as
        `warehouse_schema_assets`."""
        resolved: Dict[str, Dict[str, Optional[str]]] = {}
        try:
            if self.demo_mode:
                for name in self.datasets_by_name or {}:
                    resolved[name] = {"dataset_id": f"demo-dataset-{name}", "stream_id": f"demo-stream-{name}"}
            else:
                token = self._get_bearer_token()
                datasets = self._list_all(token, "/v1/datasets")
                datasets_by_display_name = {d.get("name"): d.get("id") for d in datasets}
                streams = self._list_all(token, "/v1/streams")
                streams_by_dataset_id = {s.get("dataSet", {}).get("id"): s.get("id") for s in streams}
                for name, cfg in (self.datasets_by_name or {}).items():
                    dataset_id = cfg.get("dataset_id") or datasets_by_display_name.get(cfg.get("dataset_name", name))
                    stream_id = streams_by_dataset_id.get(dataset_id) if dataset_id else None
                    resolved[name] = {"dataset_id": dataset_id, "stream_id": stream_id}
        except Exception:  # noqa: BLE001
            resolved = {}
        state_path.write_text(json.dumps(resolved), encoding="utf-8")

    # ─── Stream API push ─────────────────────────────────────────────────────

    def _ensure_stream(self, token: str, name: str, cfg: Dict[str, Any], cached: Dict[str, Any]) -> tuple:
        """Return (dataset_id, stream_id), creating both via POST /v1/streams
        (which creates the dataset too) if they don't already exist. Cached
        ids from the last code-location load are used when present; a live
        check-by-name is done otherwise so re-running without reloading
        defs can't create duplicate streams."""
        import requests

        dataset_id, stream_id = cached.get("dataset_id"), cached.get("stream_id")
        if dataset_id and stream_id:
            return dataset_id, stream_id

        dataset_name = cfg.get("dataset_name", name)
        datasets = self._list_all(token, "/v1/datasets")
        existing_id = next((d.get("id") for d in datasets if d.get("name") == dataset_name), None)
        if existing_id:
            streams = self._list_all(token, "/v1/streams")
            existing_stream = next((s.get("id") for s in streams if s.get("dataSet", {}).get("id") == existing_id), None)
            if existing_stream:
                return existing_id, existing_stream

        columns = cfg.get("columns") or []
        if not columns:
            raise ValueError(f"domo_workspace.datasets_by_name[{name!r}]: columns is required to create a new Domo dataset/stream.")
        for col in columns:
            if col.get("type") not in _VALID_DOMO_TYPES:
                raise ValueError(f"domo_workspace.datasets_by_name[{name!r}]: column {col.get('name')!r} has invalid type {col.get('type')!r}; must be one of {sorted(_VALID_DOMO_TYPES)}.")
        update_method = cfg.get("update_method", "REPLACE")
        if update_method not in _VALID_UPDATE_METHODS:
            raise ValueError(f"domo_workspace.datasets_by_name[{name!r}]: update_method {update_method!r} must be one of {sorted(_VALID_UPDATE_METHODS)}.")
        body: Dict[str, Any] = {
            "dataSet": {
                "name": dataset_name,
                "description": cfg.get("description", ""),
                "schema": {"columns": columns},
            },
            "updateMethod": update_method,
        }
        if update_method == "UPSERT":
            if not cfg.get("upsert_key_columns"):
                raise ValueError(f"domo_workspace.datasets_by_name[{name!r}]: update_method=UPSERT requires upsert_key_columns.")
            body["keyColumnNames"] = cfg["upsert_key_columns"]

        resp = requests.post(f"{DOMO_API_BASE}/v1/streams", headers=self._headers(token), json=body, timeout=30)
        resp.raise_for_status()
        stream = resp.json()
        return stream["dataSet"]["id"], stream["id"]

    def _push_dataset(self, token: str, name: str, cfg: Dict[str, Any], cached: Dict[str, Any], context) -> Dict[str, Any]:
        import requests

        sql = cfg["source_sql"]
        partition_key = str(context.partition_key) if context.has_partition_key else ""
        sql = sql.replace("{partition_key}", partition_key)
        columns, rows = _run_source_sql(self.source, sql, context)

        dataset_id, stream_id = self._ensure_stream(token, name, cfg, cached)

        resp = requests.post(
            f"{DOMO_API_BASE}/v1/streams/{stream_id}/executions", headers=self._headers(token), timeout=30,
        )
        resp.raise_for_status()
        execution_id = resp.json()["id"]

        chunk_rows = cfg.get("csv_chunk_rows", 200_000)
        schema_columns = [c["name"] for c in cfg.get("columns") or []] or columns
        column_types = {c["name"]: c["type"] for c in cfg.get("columns") or []}

        try:
            part_num = 1
            for start in range(0, max(len(rows), 1), chunk_rows) if rows else []:
                chunk = rows[start:start + chunk_rows]
                csv_body = _csv_part(schema_columns, column_types, chunk)
                part_resp = requests.put(
                    f"{DOMO_API_BASE}/v1/streams/{stream_id}/executions/{execution_id}/part/{part_num}",
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "text/csv"},
                    data=csv_body.encode("utf-8"),
                    timeout=120,
                )
                part_resp.raise_for_status()
                part_num += 1
        except Exception:
            context.log.error(
                f"domo_workspace: part upload failed for dataset {name!r}, execution {execution_id} -- "
                "leaving it uncommitted (Domo discards uncommitted executions; this upload did not land)."
            )
            raise

        commit_resp = requests.put(
            f"{DOMO_API_BASE}/v1/streams/{stream_id}/executions/{execution_id}/commit",
            headers=self._headers(token), timeout=60,
        )
        commit_resp.raise_for_status()
        return {"dataset_id": dataset_id, "stream_id": stream_id, "execution_id": execution_id, "rows_uploaded": len(rows)}

    def _push_dataset_demo(self, name: str, context) -> Dict[str, Any]:
        import random

        rng = random.Random(name)
        context.log.info(f"[DOMO DEMO] push {name} -> committed")
        return {"dataset_id": f"demo-dataset-{name}", "stream_id": f"demo-stream-{name}", "execution_id": rng.randint(1, 100000), "rows_uploaded": rng.randint(10, 5000)}

    # ─── Asset specs ─────────────────────────────────────────────────────────

    def _get_asset_spec(self, name: str, cfg: Dict[str, Any], partitions_def) -> dg.AssetSpec:
        prefix = self.asset_key_prefix or ["domo"]
        _kinds = set(cfg.get("kinds") or self.kinds or []) or {"domo", "bi"}
        tags = dict(self.tags or {}) if isinstance(self.tags, dict) else {}
        tags.update(cfg.get("tags") or {})
        deps = [dg.AssetKey.from_user_string(d) for d in (cfg.get("deps") or [])]
        kwargs: Dict[str, Any] = dict(
            key=dg.AssetKey.from_user_string(cfg["key"]) if "key" in cfg else dg.AssetKey([*prefix, name]),
            group_name=cfg.get("group_name", self.group_name),
            description=cfg.get("description") or f"Domo dataset {cfg.get('dataset_name', name)!r}",
            deps=deps,
            metadata={"domo/dataset_name": cfg.get("dataset_name", name), **(cfg.get("metadata") or {})},
            tags=tags,
            owners=cfg.get("owners") or self.owners,
            kinds=_kinds,
            partitions_def=partitions_def,
        )
        return dg.AssetSpec(**kwargs)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Domo Workspace", editable=True)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        cached_state: Dict[str, Dict[str, Any]] = {}
        if state_path is not None and state_path.exists():
            try:
                cached_state = json.loads(state_path.read_text(encoding="utf-8"))
            except Exception:
                cached_state = {}

        if not self.datasets_by_name:
            return dg.Definitions()

        partitions_def = _build_domo_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
        )
        specs_by_name = {name: self._get_asset_spec(name, cfg, partitions_def) for name, cfg in self.datasets_by_name.items()}
        specs = list(specs_by_name.values())
        pushable = {name: cfg for name, cfg in self.datasets_by_name.items() if cfg.get("action", "push") == "push"}
        if pushable and not self.source and not self.demo_mode:
            raise ValueError(
                "domo_workspace: `source` is required when any dataset has action='push' (the "
                f"default) -- datasets requiring it: {sorted(pushable)}."
            )

        _self = self

        @dg.multi_asset(specs=specs, can_subset=True, name="domo_datasets")
        def _push_assets(context: dg.AssetExecutionContext):
            token = None if _self.demo_mode else _self._get_bearer_token()
            selected = context.selected_asset_keys
            for name, spec in specs_by_name.items():
                if spec.key not in selected:
                    continue
                cfg = _self.datasets_by_name[name]
                if cfg.get("action", "push") != "push":
                    yield dg.MaterializeResult(asset_key=spec.key, metadata={"domo/action": "noop"})
                    continue
                cached = cached_state.get(name, {})
                if _self.demo_mode:
                    result = _self._push_dataset_demo(name, context)
                else:
                    result = _self._push_dataset(token, name, cfg, cached, context)
                yield dg.MaterializeResult(
                    asset_key=spec.key,
                    metadata={
                        "domo/dataset_id": result["dataset_id"],
                        "domo/execution_id": result["execution_id"],
                        "domo/rows_uploaded": result["rows_uploaded"],
                    },
                )

        sensors: List[Any] = []
        if self.polling_sensor:
            sensors.append(self._build_observation_sensor(specs_by_name, cached_state))

        return dg.Definitions(assets=[_push_assets], sensors=sensors)

    # ─── Observation sensor ──────────────────────────────────────────────────

    def _materialized_execution_ids(self, instance, asset_key: dg.AssetKey) -> set:
        """Execution ids this component's OWN push already recorded (via the
        `domo/execution_id` MaterializeResult metadata), so the sensor below
        never re-reports a Dagster-made upload as an externally-made one.
        Same idiom as this registry's other run-id-based sensors (e.g. the
        aws_glue observation sensor's run_id-metadata dedup)."""
        from dagster._core.events import DagsterEventType

        ids: set = set()
        try:
            records = instance.event_log_storage.get_event_records(
                event_records_filter=dg.EventRecordsFilter(event_type=DagsterEventType.ASSET_MATERIALIZATION),
                limit=200,
                ascending=False,
            )
        except Exception:
            return ids
        for rec in records:
            entry = getattr(rec, "event_log_entry", None) or rec
            evt = getattr(entry, "dagster_event", None)
            if evt is None:
                continue
            data = evt.event_specific_data
            if getattr(data, "asset_key", None) != asset_key:
                continue
            mat = getattr(data, "materialization", None) or data
            meta = getattr(mat, "metadata", None) or {}
            mval = meta.get("domo/execution_id")
            if mval is None:
                continue
            for attr in ("value", "text", "int_value", "float_value"):
                if hasattr(mval, attr) and getattr(mval, attr) is not None:
                    try:
                        ids.add(int(getattr(mval, attr)))
                    except (TypeError, ValueError):
                        pass
                    break
        return ids

    def _build_observation_sensor(self, specs_by_name: Dict[str, dg.AssetSpec], cached_state: Dict[str, Dict[str, Any]]):
        _self = self
        asset_keys = [spec.key for spec in specs_by_name.values()]

        @dg.sensor(
            name="domo_workspace_upload_observer",
            minimum_interval_seconds=self.observation_interval_seconds,
            asset_selection=dg.AssetSelection.assets(*asset_keys) if asset_keys else dg.AssetSelection.assets(),
        )
        def _sensor(context: dg.SensorEvaluationContext):
            last_seen: Dict[str, int] = json.loads(context.cursor) if context.cursor else {}
            new_seen = dict(last_seen)
            events = []

            if _self.demo_mode:
                import random

                tick = int(last_seen.get("__tick", 0)) + 1
                for name, spec in specs_by_name.items():
                    exec_id = tick * 1000 + abs(hash(name)) % 1000
                    if last_seen.get(name) == exec_id:
                        continue
                    new_seen[name] = exec_id
                    events.append(dg.AssetObservation(asset_key=spec.key, metadata={"domo/execution_id": exec_id, "domo/rows_uploaded": random.randint(10, 5000)}))
                new_seen["__tick"] = tick
                cursor = json.dumps(new_seen)
                return dg.SensorResult(asset_events=events, cursor=cursor) if events else dg.SensorResult(cursor=cursor, skip_reason="no new demo upload")

            import requests

            token = _self._get_bearer_token()
            for name, spec in specs_by_name.items():
                stream_id = cached_state.get(name, {}).get("stream_id")
                if not stream_id:
                    continue
                known_ids = _self._materialized_execution_ids(context.instance, spec.key)
                last_id = last_seen.get(name, 0)
                try:
                    resp = requests.get(
                        f"{DOMO_API_BASE}/v1/streams/{stream_id}/executions",
                        headers=_self._headers(token), params={"limit": 50}, timeout=30,
                    )
                    resp.raise_for_status()
                    executions = resp.json()
                except Exception as e:
                    context.log.error(f"domo_workspace: listing executions failed for stream {stream_id}: {e}")
                    continue
                new_max = last_id
                for execn in executions:
                    exec_id = execn.get("id", 0)
                    if exec_id <= last_id:
                        continue
                    new_max = max(new_max, exec_id)
                    if exec_id in known_ids or execn.get("currentState") != "SUCCESS":
                        continue
                    events.append(dg.AssetObservation(
                        asset_key=spec.key,
                        metadata={"domo/execution_id": exec_id, "domo/rows_uploaded": execn.get("rowsUploaded")},
                    ))
                new_seen[name] = new_max

            cursor = json.dumps(new_seen)
            if events:
                return dg.SensorResult(asset_events=events, cursor=cursor)
            return dg.SensorResult(cursor=cursor, skip_reason="no new externally-made uploads since last tick")

        return _sensor
