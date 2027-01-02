"""SeedDataAssetComponent -- deterministic, idempotent seed/fixture data for demos and tests.

Generalizes a hand-rolled pattern several demo pipelines independently reinvent: a small,
deterministic dataset (fixed seed) built ONCE, lazily, at a stable destination path/table, so
that any number of separate processes/pods querying that destination before it exists all get
byte-identical data rather than racing to generate their own copies or finding nothing there at
all. Confirmed against a real hand-rolled reference (a customer's `hooli_context_analyst`
`orders.duckdb` builder): a tool-server process reads a DuckDB table that may not exist yet;
whichever process/pod notices it's missing builds it with `random.Random(<fixed seed>)`, so every
pod ends up with the identical data with no shared build step and no live data source at all.

This is a plain `@asset`, not a `StateBackedComponent`. StateBackedComponent exists to cache state
consulted at component-LOAD time to construct the Definitions themselves (e.g. "which workspaces
exist, so one asset per workspace can be built" -- see TerraformCloudAssetComponent). Here there is
exactly ONE asset regardless of what the destination currently holds; the "build if missing" check
and the build itself both belong inside the asset's own RUN body (same as the hand-rolled
reference's own `ensure_orders_db()`), not at code-location-load time -- the idempotency check is a
cheap existence probe against the destination itself (file-exists, `SELECT ... LIMIT 0`, or an S3
HEAD), not state worth caching separately on disk.

Data spec -- EITHER:
  rows:    a literal list of row dicts (simplest case: you already have the data).
  OR
  columns: a generator spec -- list of {name, rule, ...}. row_count + seed required.
    rule: "sequence" -- start + i*step (default start=1, step=1; NOT seed-dependent -- an
                        auto-incrementing id/primary-key column, same role as the hand-rolled
                        reference's own `order_id` loop index).
    rule: "literal"  -- cycles through `values` (values[i % len(values)]).
    rule: "range"    -- a seeded numeric draw from [min, max] (value_type: int|float, default
                        int). Optional `round_digits` (float only) and `format` (a Python format
                        string applied as `format.format(value=...)`, e.g. "C{value:03d}" to
                        reproduce the hand-rolled reference's own `f"C{rng.randint(1,40):03d}"`
                        customer-id shape).
    rule: "faker"    -- dispatches to a Faker instance's provider method (`provider`, optional
                        `locale`, `provider_kwargs`). Lazy-imported -- same opt-in pattern as this
                        repo's own `parametric_data_generator` (`pip install faker`; NOT a hard
                        dependency of this component).
  extra_rows: optional literal rows appended verbatim after the generated ones -- reproduces the
    hand-rolled reference's own 3 hardcoded planted outliers (useful for any demo that wants a few
    guaranteed/known edge-case rows on top of otherwise-random data, e.g. anomaly-detection demos).

Destination -- exactly one of:
  duckdb_path                   -- a local DuckDB file + `table_name` (default "seed_data").
  sql_resource_key + table_name -- an existing SQL resource (DuckDB-like .register()/.execute()
                                    fast path, or a plain SQLAlchemy-style connection via
                                    .to_sql() -- mirrors `cloud_storage_copy_asset`'s own
                                    warehouse-table sink dispatch).
  s3_path                       -- s3://bucket/prefix/table.parquet. Optional `s3_resource_key`
                                    (a resource exposing `.get_client()` -- mirrors
                                    `s3_ingestion`'s own resource_key convention) for custom
                                    credentials/endpoint; falls back to ambient boto3/fsspec
                                    credential discovery otherwise, same as
                                    `cloud_storage_copy_asset`'s own S3 handling.

`force_rebuild: bool = False` -- set True to always rebuild even if the destination already holds
data (e.g. refreshing a stale demo dataset); default behavior is the hand-rolled reference's own
"build lazily only if missing."
"""

import os
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


def _s3_client_of(connection):
    """The boto3 client of an S3 connection. For dagster-aws's S3Resource, Dagster hands a step the client itself."""
    return connection.get_client() if hasattr(connection, "get_client") else connection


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


def _get_faker_instance(locale: Optional[str], seed: int):
    """Lazy-imported, seeded Faker instance. Same opt-in pattern as this repo's own
    parametric_data_generator: Faker is NOT a hard dependency (most users of this component
    never need realistic-looking names/addresses), so it's imported only when a 'faker' rule
    column is actually configured, with an actionable error if it's missing."""
    try:
        from faker import Faker
    except ImportError as e:
        raise ImportError(
            "rule='faker' requires the Faker library. Install with `pip install faker` "
            "and add it to your project requirements."
        ) from e
    fk = Faker(locale or "en_US")
    fk.seed_instance(seed)
    return fk


def _generate_rows_from_columns(columns: List[Dict[str, Any]], row_count: int, seed: int) -> List[Dict[str, Any]]:
    """Deterministic row generation: a LOCAL random.Random(seed) instance (not the global
    `random` module), so repeated calls within the same process never carry over state between
    each other -- confirmed against the hand-rolled reference, which does the same
    (`rng = random.Random(7)`, a local instance, not a global `random.seed()` call)."""
    import random as _random

    rng = _random.Random(seed)
    faker_cache: Dict[str, Any] = {}
    rows: List[Dict[str, Any]] = []
    for i in range(row_count):
        row: Dict[str, Any] = {}
        for col in columns:
            name = col["name"]
            rule = col["rule"]
            if rule == "sequence":
                start = col.get("start", 1)
                step = col.get("step", 1)
                value = start + i * step
                fmt = col.get("format")
                row[name] = fmt.format(value=value) if fmt else value
            elif rule == "literal":
                values = col["values"]
                row[name] = values[i % len(values)]
            elif rule == "range":
                lo, hi = col["min"], col["max"]
                value_type = col.get("value_type", "int")
                if value_type == "float":
                    value = rng.uniform(lo, hi)
                    digits = col.get("round_digits")
                    if digits is not None:
                        value = round(value, digits)
                else:
                    value = rng.randint(int(lo), int(hi))
                fmt = col.get("format")
                row[name] = fmt.format(value=value) if fmt else value
            elif rule == "faker":
                locale = col.get("locale")
                cache_key = locale or "en_US"
                if cache_key not in faker_cache:
                    faker_cache[cache_key] = _get_faker_instance(locale, seed)
                fk = faker_cache[cache_key]
                provider_kwargs = col.get("provider_kwargs") or {}
                row[name] = getattr(fk, col["provider"])(**provider_kwargs)
            else:
                raise ValueError(f"column {name!r}: unknown rule {rule!r}")
        rows.append(row)
    return rows


def _build_dataframe(component: "SeedDataAssetComponent"):
    import pandas as pd

    if component.rows is not None:
        base_rows = list(component.rows)
    else:
        base_rows = _generate_rows_from_columns(component.columns, component.row_count, component.seed)
    if component.extra_rows:
        base_rows = base_rows + list(component.extra_rows)
    return pd.DataFrame(base_rows)


# ── DuckDB-file destination ──────────────────────────────────────────────────────────────────
def _duckdb_table_exists(path: str, table_name: str) -> bool:
    if not os.path.exists(path):
        return False
    import duckdb

    conn = duckdb.connect(path)
    try:
        conn.execute(f"SELECT 1 FROM {table_name} LIMIT 0")
        return True
    except Exception:  # noqa: BLE001
        return False
    finally:
        conn.close()


def _write_duckdb(path: str, table_name: str, df) -> None:
    import duckdb

    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = duckdb.connect(path)
    try:
        conn.register("_seed_data_df", df)
        try:
            conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _seed_data_df")
        finally:
            conn.unregister("_seed_data_df")
    finally:
        conn.close()


# ── Existing-SQL-resource destination (mirrors cloud_storage_copy_asset's own warehouse-table
#    sink dispatch: DuckDB-like .register()/.execute()/.unregister() fast path, or a plain
#    SQLAlchemy-style .to_sql() fallback) ───────────────────────────────────────────────────────
def _acquire_sql_connection(resource):
    from contextlib import nullcontext

    if hasattr(resource, "get_connection"):
        gc = resource.get_connection()
        return gc if hasattr(gc, "__enter__") else nullcontext(gc)
    if hasattr(resource, "get_engine"):
        eng = resource.get_engine()
        return eng if hasattr(eng, "__enter__") else nullcontext(eng)
    raise ValueError("sql_resource_key resource must expose .get_connection() or .get_engine()")


def _sql_table_exists(resource, table_name: str) -> bool:
    try:
        with _acquire_sql_connection(resource) as conn:
            if hasattr(conn, "register") and hasattr(conn, "execute"):
                conn.execute(f"SELECT 1 FROM {table_name} LIMIT 0")
            else:
                from sqlalchemy import text as _sa_text

                conn.execute(_sa_text(f"SELECT 1 FROM {table_name} LIMIT 1"))
        return True
    except Exception:  # noqa: BLE001
        return False


def _write_sql(resource, table_name: str, df) -> None:
    with _acquire_sql_connection(resource) as conn:
        if hasattr(conn, "register") and hasattr(conn, "execute") and hasattr(conn, "unregister"):
            conn.register("_seed_data_df", df)
            try:
                conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _seed_data_df")
            finally:
                conn.unregister("_seed_data_df")
        else:
            df.to_sql(table_name, conn, if_exists="replace", index=False)


# ── S3 parquet destination (mirrors s3_ingestion's own region_name/resource_key convention: an
#    optional registered resource exposing .get_client() for custom credentials/endpoint, falling
#    back to ambient boto3/fsspec credential discovery otherwise -- same as
#    cloud_storage_copy_asset's own S3 handling) ────────────────────────────────────────────────
def _parse_s3_path(path: str):
    without_scheme = path[len("s3://"):]
    bucket, _, key = without_scheme.partition("/")
    return bucket, key


def _s3_object_exists(path: str, resource, region_name: Optional[str]) -> bool:
    bucket, key = _parse_s3_path(path)
    if resource is not None:
        client = _s3_client_of(resource)
        try:
            client.head_object(Bucket=bucket, Key=key)
            return True
        except Exception:  # noqa: BLE001
            return False
    import fsspec

    fs, root = fsspec.core.url_to_fs(path)
    return fs.exists(root)


def _write_s3(path: str, df, resource, region_name: Optional[str]) -> None:
    import io

    buf = io.BytesIO()
    df.to_parquet(buf)
    buf.seek(0)
    if resource is not None:
        bucket, key = _parse_s3_path(path)
        client = _s3_client_of(resource)
        client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
        return
    storage_options = {"client_kwargs": {"region_name": region_name}} if region_name else None
    kwargs = {"storage_options": storage_options} if storage_options else {}
    df.to_parquet(path, **kwargs)


class SeedDataAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deterministic, idempotent seed/fixture data: built once, lazily, at a stable destination.

    ```yaml
    type: dagster_community_components.SeedDataAssetComponent
    attributes:
      asset_name: seed/orders
      duckdb_path: /tmp/demo/orders.duckdb
      table_name: orders
      row_count: 200
      seed: 7
      columns:
        - { name: order_id, rule: sequence }
        - { name: customer_id, rule: range, min: 1, max: 40, format: "C{value:03d}" }
        - { name: total, rule: range, min: 8, max: 480, value_type: float, round_digits: 2 }
      extra_rows:
        - { order_id: 201, customer_id: "C017", total: 9800.0 }
        - { order_id: 202, customer_id: "C031", total: 15250.5 }
        - { order_id: 203, customer_id: "C004", total: -42.0 }
    ```
    """

    asset_name: str = Field(description="Dagster asset name.")

    rows: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Literal row dicts (simplest case). Set exactly one of rows / columns.",
    )
    columns: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Generator spec: list of {name, rule, ...}. rule='sequence' (start=1, step=1, "
            "optional format) for an auto-incrementing id; rule='literal' needs 'values' "
            "(cycles values[i % len(values)]); rule='range' needs 'min'/'max' (optional "
            "value_type: int|float, round_digits, format e.g. \"C{value:03d}\"); rule='faker' "
            "needs 'provider' (optional locale, provider_kwargs) -- requires `pip install "
            "faker`. Requires row_count. Set exactly one of rows / columns."
        ),
    )
    row_count: Optional[int] = Field(default=None, description="Required when 'columns' is set.")
    seed: int = Field(
        default=7,
        description="Fixed seed for deterministic generation (matches the hand-rolled reference this component generalizes).",
    )
    extra_rows: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Literal rows appended verbatim after the generated ones (e.g. planted known outliers/edge cases).",
    )

    duckdb_path: Optional[str] = Field(
        default=None,
        description="DuckDB file destination. Exactly one of duckdb_path / sql_resource_key / s3_path must be set.",
    )
    sql_resource_key: Optional[str] = Field(
        default=None,
        description="An existing SQL resource (DuckDB-like .register()/.execute(), or a plain SQLAlchemy connection). Requires table_name.",
    )
    table_name: str = Field(default="seed_data", description="Table name for duckdb_path or sql_resource_key destinations.")
    s3_path: Optional[str] = Field(default=None, description="S3 parquet destination, e.g. 's3://bucket/prefix/table.parquet'.")
    s3_resource_key: Optional[str] = Field(
        default=None,
        description="Optional resource exposing .get_client() (a boto3 S3 client) for custom credentials/endpoint. Falls back to ambient boto3/fsspec credential discovery when unset.",
    )
    s3_region_name: Optional[str] = Field(default=None, description="AWS region for the ambient-credentials path. Ignored when s3_resource_key is set.")

    force_rebuild: bool = Field(
        default=False,
        description="Always rebuild even if the destination already holds data. Default: build lazily only if missing (the hand-rolled reference's own semantic).",
    )

    description: Optional[str] = Field(default=None, description="Asset description.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'python' if empty.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default), 'linear', or 'exponential'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate(self):
        if bool(self.rows) == bool(self.columns):
            raise ValueError("SeedDataAssetComponent: set exactly one of 'rows' or 'columns'.")
        if self.columns and not self.row_count:
            raise ValueError("SeedDataAssetComponent: 'columns' requires 'row_count'.")
        if self.columns:
            for col in self.columns:
                name = col.get("name")
                rule = col.get("rule")
                if not name or not rule:
                    raise ValueError("SeedDataAssetComponent: each column requires 'name' and 'rule'.")
                if rule == "literal" and not col.get("values"):
                    raise ValueError(f"SeedDataAssetComponent: column {name!r} rule='literal' requires 'values'.")
                elif rule == "range" and (col.get("min") is None or col.get("max") is None):
                    raise ValueError(f"SeedDataAssetComponent: column {name!r} rule='range' requires 'min' and 'max'.")
                elif rule == "faker" and not col.get("provider"):
                    raise ValueError(f"SeedDataAssetComponent: column {name!r} rule='faker' requires 'provider'.")
                elif rule not in ("sequence", "literal", "range", "faker"):
                    raise ValueError(f"SeedDataAssetComponent: column {name!r} has unknown rule {rule!r}.")
        dest_count = sum([bool(self.duckdb_path), bool(self.sql_resource_key), bool(self.s3_path)])
        if dest_count != 1:
            raise ValueError(
                "SeedDataAssetComponent: set exactly one destination -- duckdb_path, sql_resource_key (+table_name), or s3_path."
            )
        if self.sql_resource_key and not self.table_name:
            raise ValueError("SeedDataAssetComponent: sql_resource_key requires table_name.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig

        return ComponentFormConfig(label="Seed Data Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        kinds = set(component.kinds) if component.kinds else {"python"}
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all (confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay every attempt --
            # no LINEAR/EXPONENTIAL member maps to "fixed").
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        required_resource_keys = set()
        if component.sql_resource_key:
            required_resource_keys.add(component.sql_resource_key)
        if component.s3_resource_key:
            required_resource_keys.add(component.s3_resource_key)

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or "Deterministic seed/fixture data, built once lazily at a stable destination.",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=kinds,
            required_resource_keys=required_resource_keys or None,
            retry_policy=_retry_policy,
        )
        def _seed_data_asset(context: dg.AssetExecutionContext):
            sql_resource = getattr(context.resources, component.sql_resource_key) if component.sql_resource_key else None
            s3_resource = getattr(context.resources, component.s3_resource_key) if component.s3_resource_key else None

            if component.duckdb_path:
                destination_desc = f"{component.duckdb_path}::{component.table_name}"
                already_exists = _duckdb_table_exists(component.duckdb_path, component.table_name)
            elif component.sql_resource_key:
                destination_desc = f"{component.sql_resource_key}::{component.table_name}"
                already_exists = _sql_table_exists(sql_resource, component.table_name)
            else:
                destination_desc = component.s3_path
                already_exists = _s3_object_exists(component.s3_path, s3_resource, component.s3_region_name)

            if already_exists and not component.force_rebuild:
                context.log.info(
                    f"SeedDataAssetComponent: destination already exists ({destination_desc}); "
                    "skipping rebuild (force_rebuild=False)."
                )
                return dg.MaterializeResult(metadata={
                    "built": dg.MetadataValue.bool(False),
                    "destination": dg.MetadataValue.text(destination_desc),
                    "force_rebuild": dg.MetadataValue.bool(component.force_rebuild),
                })

            df = _build_dataframe(component)
            if component.duckdb_path:
                _write_duckdb(component.duckdb_path, component.table_name, df)
            elif component.sql_resource_key:
                _write_sql(sql_resource, component.table_name, df)
            else:
                _write_s3(component.s3_path, df, s3_resource, component.s3_region_name)

            context.log.info(f"SeedDataAssetComponent: built {len(df)} row(s) -> {destination_desc}")
            return dg.MaterializeResult(metadata={
                "built": dg.MetadataValue.bool(True),
                "rows_written": dg.MetadataValue.int(len(df)),
                "destination": dg.MetadataValue.text(destination_desc),
                "force_rebuild": dg.MetadataValue.bool(component.force_rebuild),
            })

        return dg.Definitions(assets=[_seed_data_asset])
