"""Dataframe To Snowflake (Bulk).

Memory-efficient bulk load of a pandas DataFrame into a Snowflake table via
chunked parquet → PUT to internal stage → COPY INTO. Designed for medium-large
DataFrames (~1M–50M rows) where pd.to_sql would be slow and a `df.copy()`
inside write_pandas would double memory.
"""
import os
import tempfile
import time
import uuid
from typing import Any, Dict, List, Optional

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field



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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


class DataframeToSnowflakeBulkComponent(Component, Model, Resolvable):
    """Bulk-load a DataFrame into a Snowflake table via internal stage + COPY INTO.

    Streams the DataFrame to local parquet chunks, PUTs each chunk to a
    transient Snowflake internal stage, then COPY INTO the target table.
    10-100x faster than pd.to_sql for medium-large tables, and uses far less
    memory than write_pandas (which calls df.copy() internally).
    """

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    table: str = Field(description="Destination Snowflake table name")
    database: Optional[str] = Field(default=None, description="Snowflake database (overrides connection default)")
    schema_: Optional[str] = Field(default=None, alias="schema", description="Snowflake schema")
    warehouse: Optional[str] = Field(default=None, description="Snowflake warehouse to use")
    role: Optional[str] = Field(default=None, description="Snowflake role")
    account_env_var: str = Field(default="SNOWFLAKE_ACCOUNT", description="Env var containing Snowflake account identifier", json_schema_extra={"ui:widget": "env_var"})
    user_env_var: str = Field(default="SNOWFLAKE_USER", description="Env var containing Snowflake user", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(default="SNOWFLAKE_PASSWORD", description="Env var containing Snowflake password", json_schema_extra={"ui:widget": "env_var"})

    mode: str = Field(
        default="replace",
        description="Load mode: 'replace' (drop+recreate), 'append' (insert into existing), 'merge' (upsert via primary_key)",
    )
    primary_key: Optional[List[str]] = Field(
        default=None,
        description="Column(s) used for upsert when mode='merge'. Required for merge mode.",
    )
    chunk_rows: int = Field(
        default=500_000,
        ge=10_000,
        description="Rows per parquet chunk streamed to stage. Larger = fewer files but more memory per chunk.",
    )
    on_error: str = Field(
        default="ABORT_STATEMENT",
        description="Snowflake COPY ON_ERROR option: ABORT_STATEMENT, CONTINUE, SKIP_FILE, SKIP_FILE_<num>, SKIP_FILE_<num>%",
    )
    purge_stage: bool = Field(
        default=True,
        description="Delete staged files after successful COPY (recommended).",
    )

    partition_column: Optional[str] = Field(
        default=None,
        description=(
            "When set AND the asset is partitioned, appends this column to every "
            "row with the current partition key as its value. Enables the "
            "single-table + partition_column analytics pattern "
            "(WHERE partition_date = '2025-01-15') without needing per-partition "
            "tables. Prefer this over `{partition_key}` templating in the `table:` "
            "field for warehouse sinks — analytics queries stay clean. "
            "See docs/partition_patterns.md."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered SnowflakeResourceComponent (resources/snowflake_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "account_env_var/user_env_var/password_env_var fields -- lets one credential serve this sink and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional asset tags")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default: ['snowflake', 'python'])")
    description: Optional[str] = Field(default=None, description="Asset description")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_description(cls) -> str:
        return "Bulk-load a DataFrame to Snowflake via internal stage + COPY INTO (memory-efficient, chunked parquet)."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe To Snowflake Bulk', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        table = self.table.upper()
        database = self.database
        schema = self.schema_
        warehouse = self.warehouse
        role = self.role
        account_env_var = self.account_env_var
        user_env_var = self.user_env_var
        password_env_var = self.password_env_var
        mode = self.mode.lower()
        primary_key = [c.upper() for c in (self.primary_key or [])]
        chunk_rows = self.chunk_rows
        on_error = self.on_error
        purge_stage = self.purge_stage
        group_name = self.group_name

        if mode == "merge" and not primary_key:
            raise ValueError("mode='merge' requires primary_key (list of column names)")
        if mode not in {"replace", "append", "merge"}:
            raise ValueError(f"unknown mode={mode!r}; must be replace, append, or merge")

        kinds = self.kinds or ["snowflake", "python"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""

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

        @asset(
            required_resource_keys=({self.resource_key} if self.resource_key else None),
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            owners=self.owners or [],
            tags=all_tags,
            group_name=group_name,
            description=self.description or self.get_description(),
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            retry_policy=retry_policy,
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> MaterializeResult:
            # Partition awareness — two patterns supported:
            #   1. `table: "orders_{partition_key}"` → per-partition table (Pattern A).
            #   2. `partition_column: partition_date` → append the column with the
            #      partition key on every row, single table shared across partitions
            #      (Pattern B — recommended default for warehouses).
            # Neither set → straight append (Pattern C — pre-sweep behavior).
            # See docs/partition_patterns.md for the design rationale.
            # A single_run backfill hands us a whole partition RANGE (has_partition_key is False,
            # has_partition_key_range is True) -- fall back to a comma-joined key so {partition_key}
            # still resolves to something real instead of silently dropping the table-name template.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            if partition_key and "{partition_key}" in table:
                resolved_table = table.replace("{partition_key}", str(partition_key)).upper()
                context.log.info(f"partition-aware write (Pattern A): partition_key={partition_key!r} → table={resolved_table}")
            else:
                resolved_table = table

            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            try:
                import snowflake.connector
            except ImportError as e:
                raise ImportError(
                    "snowflake-connector-python required: pip install snowflake-connector-python[pandas]"
                ) from e

            conn_kwargs = {} if self.resource_key else {
                "account": _require_env(account_env_var),
                "user": _require_env(user_env_var),
                "password": _require_env(password_env_var),
            }
            if database:
                conn_kwargs["database"] = database
            if schema:
                conn_kwargs["schema"] = schema
            if warehouse:
                conn_kwargs["warehouse"] = warehouse
            if role:
                conn_kwargs["role"] = role

            # Pattern B — append partition_column with the partition key value.
            # Applied AFTER dict-concat above so a single column lands even when
            # upstream comes through as a dict from a partitioned parent.
            if partition_key and self.partition_column:
                pcol = self.partition_column
                if pcol in upstream.columns:
                    context.log.warning(
                        f"partition_column={pcol!r} already exists in upstream — overwriting with partition_key={partition_key!r}"
                    )
                upstream = upstream.assign(**{pcol: str(partition_key)})
                context.log.info(f"partition-aware write (Pattern B): added column {pcol!r}={partition_key!r} to {len(upstream)} rows")

            n_rows = len(upstream)
            n_cols = len(upstream.columns)
            if n_rows == 0:
                context.log.warning("Upstream DataFrame is empty; nothing to load.")
                return MaterializeResult(metadata={
                    "row_count": MetadataValue.int(0),
                    "dagster/row_count": MetadataValue.int(0),
                    "table": MetadataValue.text(resolved_table),
                })

            qualified_table = ".".join(
                p for p in (database, schema, resolved_table) if p
            )
            stage_name = f"@~/{resolved_table.lower()}_{uuid.uuid4().hex[:12]}"

            import contextlib

            _snow_stack = contextlib.ExitStack()
            if self.resource_key:
                # Credentials/account/warehouse come from the registered dagster-snowflake
                # SnowflakeResource; its get_connection() context manager yields the connection.
                conn = _snow_stack.enter_context(getattr(context.resources, self.resource_key).get_connection())
            else:
                conn = snowflake.connector.connect(**conn_kwargs)
            cur = conn.cursor()

            t0 = time.time()
            stage_files: List[str] = []
            stage_seconds = 0.0
            copy_seconds = 0.0

            try:
                with tempfile.TemporaryDirectory() as tmpdir:
                    n_chunks = (n_rows + chunk_rows - 1) // chunk_rows
                    for i in range(n_chunks):
                        lo = i * chunk_rows
                        hi = min(lo + chunk_rows, n_rows)
                        chunk = upstream.iloc[lo:hi]
                        chunk.columns = [c.upper() for c in chunk.columns]
                        path = os.path.join(tmpdir, f"chunk_{i:05d}.parquet")
                        chunk.to_parquet(path, compression="snappy", index=False)
                        ts = time.time()
                        cur.execute(
                            f"PUT file://{path} {stage_name} "
                            f"AUTO_COMPRESS=FALSE OVERWRITE=TRUE PARALLEL=4"
                        )
                        stage_seconds += time.time() - ts
                        stage_files.append(os.path.basename(path))
                        context.log.info(
                            f"Staged chunk {i + 1}/{n_chunks} ({hi - lo} rows) → {stage_name}"
                        )

                    if mode == "replace":
                        cur.execute(f"DROP TABLE IF EXISTS {qualified_table}")

                    if mode in ("replace", "append"):
                        cur.execute(
                            f"CREATE TABLE IF NOT EXISTS {qualified_table} "
                            f"USING TEMPLATE ("
                            f"  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE("
                            f"    INFER_SCHEMA("
                            f"      LOCATION => '{stage_name}', "
                            f"      FILE_FORMAT => '(TYPE => PARQUET, USE_LOGICAL_TYPE => TRUE)'"
                            f"    )"
                            f"  )"
                            f")"
                        )
                        tc = time.time()
                        cur.execute(
                            f"COPY INTO {qualified_table} FROM {stage_name} "
                            f"FILE_FORMAT = (TYPE = PARQUET, USE_LOGICAL_TYPE = TRUE) "
                            f"MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
                            f"ON_ERROR = {on_error} "
                            f"PURGE = {'TRUE' if purge_stage else 'FALSE'}"
                        )
                        copy_seconds = time.time() - tc

                    elif mode == "merge":
                        staging = f"{resolved_table}_STG_{uuid.uuid4().hex[:8].upper()}"
                        qualified_staging = ".".join(
                            p for p in (database, schema, staging) if p
                        )
                        cur.execute(
                            f"CREATE TRANSIENT TABLE {qualified_staging} "
                            f"USING TEMPLATE ("
                            f"  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE("
                            f"    INFER_SCHEMA("
                            f"      LOCATION => '{stage_name}', "
                            f"      FILE_FORMAT => '(TYPE => PARQUET, USE_LOGICAL_TYPE => TRUE)'"
                            f"    )"
                            f"  )"
                            f")"
                        )
                        cur.execute(
                            f"COPY INTO {qualified_staging} FROM {stage_name} "
                            f"FILE_FORMAT = (TYPE = PARQUET, USE_LOGICAL_TYPE = TRUE) "
                            f"MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
                            f"ON_ERROR = {on_error}"
                        )
                        cur.execute(f"DESC TABLE {qualified_staging}")
                        cols = [row[0].upper() for row in cur.fetchall()]
                        non_pk = [c for c in cols if c not in primary_key]
                        on_clause = " AND ".join(f"t.{c} = s.{c}" for c in primary_key)
                        set_clause = ", ".join(f"t.{c} = s.{c}" for c in non_pk)
                        insert_cols = ", ".join(cols)
                        insert_vals = ", ".join(f"s.{c}" for c in cols)
                        tc = time.time()
                        cur.execute(
                            f"MERGE INTO {qualified_table} t USING {qualified_staging} s "
                            f"ON {on_clause} "
                            + (f"WHEN MATCHED THEN UPDATE SET {set_clause} " if non_pk else "")
                            + f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
                        )
                        copy_seconds = time.time() - tc
                        cur.execute(f"DROP TABLE IF EXISTS {qualified_staging}")
                        if purge_stage:
                            cur.execute(f"REMOVE {stage_name}")

                total_seconds = time.time() - t0
                context.log.info(
                    f"Bulk-loaded {n_rows} rows into {qualified_table} "
                    f"(mode={mode}, stage={stage_seconds:.1f}s, copy={copy_seconds:.1f}s, total={total_seconds:.1f}s)"
                )
            finally:
                try:
                    if not purge_stage:
                        cur.execute(f"REMOVE {stage_name}")
                except Exception:
                    pass
                cur.close()
                conn.close()
                _snow_stack.close()

            return MaterializeResult(
                metadata={
                    "row_count": MetadataValue.int(n_rows),
                    "dagster/row_count": MetadataValue.int(n_rows),
                    "column_count": MetadataValue.int(n_cols),
                    "table": MetadataValue.text(qualified_table),
                    "mode": MetadataValue.text(mode),
                    "chunks": MetadataValue.int(len(stage_files)),
                    "stage_seconds": MetadataValue.float(round(stage_seconds, 2)),
                    "copy_seconds": MetadataValue.float(round(copy_seconds, 2)),
                    "total_seconds": MetadataValue.float(round(total_seconds, 2)),
                    "rows_per_second": MetadataValue.int(int(n_rows / total_seconds) if total_seconds > 0 else 0),
                }
            )

        return Definitions(assets=[_asset])
