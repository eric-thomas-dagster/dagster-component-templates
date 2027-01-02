"""DataFrame -> Microsoft Dynamics 365 (Dataverse) record upsert (native
alternate-key upsert).

Mirrors an upstream DataFrame into a Dataverse entity set using Dataverse's
native alternate-key upsert endpoint --
`PATCH {org_url}/api/data/{api_version}/{entity_set}({key}='{value}')`.

Dataverse handles create-or-update atomically in a single request: if no
row matches the alternate key, one is created (with that key value set);
if a row matches, it's updated. No search-then-write, no race conditions.

Entity SET names are the plural, lowercase form of the table's logical
name (`accounts`, `contacts`, `leads`, `opportunities`, or a custom
table's plural name e.g. `new_customthings`) -- NOT the singular
display-name-cased form shown in the maker portal UI.

Requires the target field (`alternate_key_field`) to be a pre-defined
**Alternate Key** on the Dataverse table (maker portal -> table -> Keys).
Composite (multi-column) alternate keys: `alternate_key_fields: [a, b]`
(PATCH entity(a='1',b='2')), or `alternate_key_name` to look the key's
columns up from Dataverse metadata.

Dataverse has no single-call bulk/composite upsert the way Salesforce
does. An OData `$batch` endpoint exists (multipart/mixed changesets) but
requires hand-building/parsing raw MIME bodies -- real complexity for a
win that's about round-trip count, not server-side parallelism. This
sink issues one PATCH per row; `$batch` is a documented, not-yet-
implemented future optimization (see README), not a fake "composite
mode."

Pairs with:
  - ``dynamics_crm_resource`` -- connection + Azure AD auth + workhorse HTTP (required)
"""
from typing import Any, Dict, List, Optional

import dagster as dg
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


def _web_api_value(v):
    """A value as the Dataverse Web API takes it in JSON: datetimes, dates and times as ISO 8601
    (pandas Timestamp included), Decimal as a number, UUID as text, bytes as base64. Anything else
    is returned unchanged. Applied recursively to dicts and lists."""
    import base64
    import datetime as _dt
    import decimal
    import uuid

    if isinstance(v, dict):
        return {k: _web_api_value(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_web_api_value(x) for x in v]
    if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(v)).decode("ascii")
    return v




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


def _is_plain_int(v) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return True
    try:
        import numpy as np
        return isinstance(v, np.integer)
    except ImportError:  # pragma: no cover
        return False


def _frame_with_nullable_ints(rows, columns):
    """DataFrame from DB rows, as pd.read_sql builds it, except that a column whose non-null values
    are all integers and that holds a NULL becomes pandas' nullable Int64 (5 stays 5, NULL stays
    null) instead of float64 (5.0 / NaN)."""
    import pandas as pd

    rows = [tuple(r) for r in rows]
    df = pd.DataFrame.from_records(rows, columns=columns, coerce_float=True)
    for i in range(len(columns)):
        values = [r[i] for r in rows]
        non_null = [v for v in values if v is not None]
        if non_null and len(non_null) < len(values) and all(_is_plain_int(v) for v in non_null):
            try:
                df.isetitem(i, pd.array([None if v is None else int(v) for v in values], dtype="Int64"))
            except (OverflowError, TypeError, ValueError):
                pass  # beyond int64: leave pandas' own inference
    return df


def _read_sql_nullable_ints(query: str, con, params: Optional[Dict[str, Any]] = None):
    """Run query on a SQLAlchemy engine or a DBAPI connection and build the frame with
    _frame_with_nullable_ints. Same statement handling as pd.read_sql: with params on an engine,
    SQLAlchemy text() binds (':name'); without, the SQL goes to the driver as-is."""
    if hasattr(con, "connect") and hasattr(con, "dialect"):  # SQLAlchemy engine
        with con.connect() as conn:
            if params:
                from sqlalchemy import text
                result = conn.execute(text(query), dict(params))
            else:
                result = conn.exec_driver_sql(query)
            columns = list(result.keys())
            return _frame_with_nullable_ints(result.fetchall(), columns)
    cur = con.cursor()
    try:
        if params:
            cur.execute(query, dict(params))
        else:
            cur.execute(query)
        columns = [d[0] for d in (cur.description or [])]
        return _frame_with_nullable_ints(cur.fetchall(), columns)
    finally:
        try:
            cur.close()
        except Exception:  # noqa: BLE001
            pass


class DynamicsCrmRecordUpsertComponent(dg.Component, dg.Model, dg.Resolvable):
    """Batch-upsert rows from an upstream DataFrame into a Dynamics 365
    (Dataverse) entity set via its native alternate-key upsert.

    Example:
        ```yaml
        type: dagster_community_components.DynamicsCrmRecordUpsertComponent
        attributes:
          asset_name: dynamics_crm_accounts_mirror
          upstream_asset_key: dbt_marts_accounts
          resource_key: dynamics_crm
          entity_set_name: accounts
          alternate_key_field: cr_external_account_id
          fields_map:
            account_id: cr_external_account_id
            name: name
            industry: industrycode
            annual_revenue: revenue
          batch_size: 5000
        ```

    For every upstream row:
      - `PATCH {entity_set}({alternate_key_field}='{value}')` -- atomic
        create-or-update keyed on a pre-defined Dataverse Alternate Key.
      - Uses `Prefer: return=representation` so the response status code
        (201 vs 200) tells us created vs. updated, and the response body
        carries the row's real GUID primary key back in the same round
        trip (without this header Dataverse always returns 204 for both
        outcomes -- genuinely indistinguishable).
    """

    asset_name: str = Field(description="Output Dagster asset name.")

    # Two source shapes -- supply exactly one.
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Upstream Dagster asset providing the DataFrame. Mutually exclusive "
            "with `source:`."
        ),
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Inline source config. Mutually exclusive with `upstream_asset_key`. "
            "Shapes: {kind: sql, resource_key/database_url_env_var, query} (an integer column holding "
            "NULLs stays integer: 5 is sent as 5, not 5.0), "
            "{kind: csv, path, read_csv_kwargs}, {kind: inline, rows}. A csv path may be an "
            "fsspec URI (abfss://, s3://, ...); for abfs/abfss/az add any of azure_account_name_env_var, "
            "azure_account_key_env_var, azure_connection_string_env_var, azure_sas_token_env_var, "
            "azure_tenant_id_env_var + azure_client_id_env_var + azure_client_secret_env_var (env var "
            "names, read at run time)."
        ),
    )

    resource_key: str = Field(
        default="dynamics_crm",
        description="Resource key registered by DynamicsCrmResourceComponent.",
    )

    entity_set_name: Optional[str] = Field(
        default=None,
        description=(
            "Target Dataverse entity SET name -- plural, lowercase logical "
            "name (e.g. 'accounts', 'contacts', 'leads', 'opportunities', or "
            "a custom table's plural logical name like 'new_customthings'). "
            "NOT the singular display name shown in the maker portal UI. "
            "Set this OR entity_logical_name."
        ),
    )
    entity_logical_name: Optional[str] = Field(
        default=None,
        description=(
            "Table logical name (singular, e.g. 'account'). When entity_set_name is unset, the "
            "entity set name is looked up from Dataverse metadata at run time "
            "(EntityDefinitions(LogicalName=...)). Also required by alternate_key_name."
        ),
    )
    alternate_key_field: Optional[str] = Field(
        default=None,
        description=(
            "Dataverse field logical name used as the upsert match key -- "
            "MUST be a pre-defined Alternate Key on the table (maker portal "
            "-> table -> Keys). MUST be present in fields_map values. Set "
            "exactly one of alternate_key_field, alternate_key_fields or alternate_key_name."
        ),
    )
    alternate_key_fields: Optional[List[str]] = Field(
        default=None,
        description=(
            "Composite alternate key: the key's column logical names, e.g. [a, b] -> "
            "PATCH entity(a='1',b='2'). Each must be a fields_map value (or an upstream column "
            "when fields_map is unset)."
        ),
    )
    alternate_key_name: Optional[str] = Field(
        default=None,
        description=(
            "Name (LogicalName or SchemaName, matched case-insensitively as ADF does) of the table's "
            "alternate key; its columns are looked up from Dataverse metadata at run time. Requires "
            "entity_logical_name."
        ),
    )
    fields_map: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Upstream column -> Dataverse field logical name. Unset: identity mapping -- every "
            "upstream column is sent under its own name."
        ),
    )
    batch_size: int = Field(
        default=5000,
        description=(
            "Max upstream rows per run (safety cap; extra rows are dropped with a warning). One "
            "PATCH per row. With page_batches: the page size instead -- every row is sent."
        ),
    )
    page_batches: bool = Field(
        default=False,
        description=(
            "Send every upstream row, in pages of batch_size (12,000 rows with batch_size 5000 = 3 "
            "batches), instead of capping the run at batch_size rows. Default False (cap, as before)."
        ),
    )
    fail_on_row_error: bool = Field(
        default=False,
        description=(
            "Fail the run at the first row the Dataverse API rejects, or the first row whose "
            "alternate key is null (as an ADF copy fails); rows before it stay written and no "
            "further rows are sent. Also applies in dry_run. Default False: row errors are logged and "
            "counted in rows_errored, null-key rows are skipped and counted in rows_skipped_no_key."
        ),
    )
    send_nulls: bool = Field(
        default=False,
        description=(
            "Send null/NaN values as JSON null (clearing the Dataverse field). Default False: null "
            "values are left out of the body, so the existing field value is kept "
            "(ignore_null_values)."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Build every row's request (key + body) and report counts plus a sample in metadata, "
            "without contacting Dataverse at all: the Dynamics resource isn't required or opened, and "
            "nothing is looked up. A sql or csv source isn't read either (nor its database resource "
            "required): the run reports the entity, key, columns and query or path it would use and "
            "succeeds with no database reachable. When the entity set (entity_logical_name without entity_set_name) or "
            "the key columns (alternate_key_name) would need a metadata lookup, they're logged and "
            "reported as unresolved, and the null-key check is skipped for a looked-up key."
        ),
    )
    prefer_representation: bool = Field(
        default=True,
        description=(
            "Send `Prefer: return=representation` on every PATCH so the "
            "response status code (201/200) distinguishes created vs. "
            "updated and the row's GUID comes back in the same round trip. "
            "Set false to skip the extra server-side retrieve (faster, but "
            "every row's action is reported as 'unknown' -- Dataverse "
            "always returns 204 for both outcomes without this header)."
        ),
    )

    group_name: Optional[str] = Field(
        default="dynamics_crm", description="Dagster asset group name."
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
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
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows to send to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows to send to the current static/dynamic partition key.",
    )
    description: Optional[str] = Field(
        default=None, description="Asset description."
    )
    owners: Optional[List[str]] = Field(
        default=None, description="Asset owners."
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds (auto-includes 'dynamics_crm').",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'alternate_key_fields'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dynamics Crm Record Upsert', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("dynamics_crm")

        # Validate: exactly one of upstream_asset_key OR source: must be set.
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError(
                "DynamicsCrmRecordUpsertComponent: supply exactly one of "
                "`upstream_asset_key` OR `source:` (got both or neither)."
            )

        if not (self.entity_set_name or self.entity_logical_name):
            raise ValueError(
                "DynamicsCrmRecordUpsertComponent: set entity_set_name or entity_logical_name."
            )
        key_specs = [x for x in (self.alternate_key_field, self.alternate_key_fields, self.alternate_key_name) if x]
        if len(key_specs) != 1:
            raise ValueError(
                "DynamicsCrmRecordUpsertComponent: set exactly one of alternate_key_field, "
                "alternate_key_fields or alternate_key_name."
            )
        if self.alternate_key_name and not self.entity_logical_name:
            raise ValueError("DynamicsCrmRecordUpsertComponent: alternate_key_name requires entity_logical_name.")
        if self.batch_size < 1:
            raise ValueError("DynamicsCrmRecordUpsertComponent: batch_size must be >= 1.")
        # Validate the alternate key field(s) are in fields_map values (when the key is known
        # statically and fields_map is set; an identity mapping is checked at run time).
        static_keys = [self.alternate_key_field] if self.alternate_key_field else list(self.alternate_key_fields or [])
        if self.fields_map is not None and static_keys:
            mapped_fields = set(self.fields_map.values())
            for kf in static_keys:
                if kf not in mapped_fields:
                    raise ValueError(
                        f"DynamicsCrmRecordUpsertComponent: alternate_key_field="
                        f"{kf!r} not in fields_map values. "
                        f"alternate_key_field must be a Dataverse field you're "
                        f"upserting. fields_map values: {sorted(mapped_fields)}"
                    )

        use_source = self.source is not None
        extra_rks: set = set()
        source_kind = (self.source.get("kind") or "").lower() if use_source else ""
        # dry_run reads nothing: a sql/csv source is described, not read, so its database
        # resource isn't required either (an inline source's rows are config, built as usual).
        skip_source_read = self.dry_run and source_kind in ("sql", "csv")
        if source_kind == "sql" and not skip_source_read:
            _rk = self.source.get("resource_key")
            if _rk:
                extra_rks.add(_rk)

        # ── Source resolver (self-contained per no-shared-code rule) ──────
        def _resolve_source_df(exec_ctx):
            import pandas as pd
            src = _self.source or {}
            kind = (src.get("kind") or "").lower()
            if kind == "sql":
                query = src.get("query")
                if not query:
                    raise ValueError("source kind=sql requires 'query'")
                rk = src.get("resource_key")
                if rk:
                    resource = getattr(exec_ctx.resources, rk)
                    # Rows are read as the driver returns them, so an integer column holding NULLs
                    # stays integer (Int64) rather than pandas.read_sql's float64 (5 -> 5.0).
                    if hasattr(resource, "get_engine"):
                        return _read_sql_nullable_ints(query, resource.get_engine())
                    if hasattr(resource, "get_connection"):
                        with resource.get_connection() as conn:
                            return _read_sql_nullable_ints(query, conn)
                    raise ValueError(f"source kind=sql: resource {rk!r} must expose .get_engine() or .get_connection()")
                env = src.get("database_url_env_var")
                if env:
                    import os
                    from sqlalchemy import create_engine
                    url = os.environ.get(env, "")
                    if not url:
                        raise ValueError(f"database_url_env_var {env!r} is unset")
                    return _read_sql_nullable_ints(query, create_engine(url))
                raise ValueError("source kind=sql requires 'resource_key' OR 'database_url_env_var'")
            if kind == "csv":
                path = src.get("path")
                if not path:
                    raise ValueError("source kind=csv requires 'path'")
                csv_kwargs = dict(src.get("read_csv_kwargs") or {})
                storage_options = _source_azure_storage_options(path, src)
                if storage_options and "storage_options" not in csv_kwargs:
                    csv_kwargs["storage_options"] = storage_options
                return pd.read_csv(path, **csv_kwargs)
            if kind == "inline":
                return pd.DataFrame(src.get("rows") or [])
            raise ValueError(f"DynamicsCrmRecordUpsertComponent source kind={kind!r} not supported (sql / csv / inline)")

        def _dry_run_unread_source(context):
            """dry_run with a sql/csv source: report the plan without reading the source."""
            src = _self.source or {}
            if _self.alternate_key_field:
                key_label = _self.alternate_key_field
            elif _self.alternate_key_fields:
                key_label = ",".join(_self.alternate_key_fields)
            else:
                key_label = f"<alternate key {_self.alternate_key_name!r}, unresolved in dry_run>"
            entity_set = _self.entity_set_name or f"<entity set of {_self.entity_logical_name!r}, unresolved in dry_run>"
            if source_kind == "sql":
                source_desc = {
                    "kind": "sql",
                    "query": src.get("query"),
                    "resource_key": src.get("resource_key"),
                    "database_url_env_var": src.get("database_url_env_var"),
                }
            else:
                source_desc = {"kind": "csv", "path": src.get("path")}
            source_desc = {k: v for k, v in source_desc.items() if v is not None}
            columns = sorted(set(_self.fields_map.values())) if _self.fields_map is not None else None
            what = f"query {src.get('query')!r}" if source_kind == "sql" else f"csv {src.get('path')!r}"
            context.log.info(
                f"[dry_run] source not read (offline): would upsert the rows of {what} into {entity_set}, "
                f"matched on {key_label}; columns: "
                f"{', '.join(columns) if columns is not None else 'every source column (identity mapping)'}."
            )
            key_known = bool(_self.alternate_key_field or _self.alternate_key_fields)
            return dg.MaterializeResult(metadata={
                "dry_run": dg.MetadataValue.bool(True),
                "dry_run_source_read": dg.MetadataValue.bool(False),
                "dry_run_unresolved": dg.MetadataValue.json({
                    "entity_set": None if _self.entity_set_name else _self.entity_logical_name,
                    "alternate_key_name": None if key_known else _self.alternate_key_name,
                }),
                "source": dg.MetadataValue.json(source_desc),
                "dynamics_entity_set": dg.MetadataValue.text(entity_set),
                "alternate_key_field": dg.MetadataValue.text(key_label),
                "fields_map": dg.MetadataValue.json(dict(_self.fields_map) if _self.fields_map is not None else None),
                "columns": dg.MetadataValue.json(columns),
            })

        def _run_upsert(context, upstream):
            # dry_run is fully offline: the Dynamics resource is neither required nor touched.
            dyn = None if _self.dry_run else getattr(context.resources, _self.resource_key)

            import pandas as pd
            if not isinstance(upstream, pd.DataFrame):
                df = pd.DataFrame([upstream]) if isinstance(upstream, dict) else pd.DataFrame(upstream)
            else:
                df = upstream

            if len(df) == 0:
                context.log.warning("Upstream DataFrame is empty — nothing to upsert.")
                return dg.MaterializeResult(metadata={"rows_upserted": dg.MetadataValue.int(0)})

            if _self.page_batches:
                batches = [df.iloc[i:i + _self.batch_size] for i in range(0, len(df), _self.batch_size)]
            else:
                if len(df) > _self.batch_size:
                    context.log.warning(
                        f"Upstream has {len(df)} rows; capped at batch_size={_self.batch_size}."
                    )
                    df = df.head(_self.batch_size)
                batches = [df]

            key_unresolved = False
            if _self.entity_set_name:
                entity_set = _self.entity_set_name
            elif dyn is None:
                entity_set = f"<entity set of {_self.entity_logical_name!r}, unresolved in dry_run>"
                context.log.info(
                    f"[dry_run] entity set not looked up (offline): entity_logical_name={_self.entity_logical_name!r}"
                )
            else:
                entity_set = dyn.get_entity_set_name(_self.entity_logical_name)
            if _self.alternate_key_field:
                key_fields = [_self.alternate_key_field]
            elif _self.alternate_key_fields:
                key_fields = list(_self.alternate_key_fields)
            elif dyn is None:
                key_fields = []
                key_unresolved = True
                context.log.info(
                    f"[dry_run] alternate key columns not looked up (offline): alternate_key_name="
                    f"{_self.alternate_key_name!r} on entity {_self.entity_logical_name!r}"
                )
            else:
                key_fields = list(dyn.get_alternate_key_attributes(_self.entity_logical_name, _self.alternate_key_name))
            key_label = (
                f"<alternate key {_self.alternate_key_name!r}, unresolved in dry_run>" if key_unresolved
                else ",".join(key_fields)
            )
            fields_map = dict(_self.fields_map) if _self.fields_map is not None else {c: c for c in df.columns}

            required_cols = set(fields_map.keys())
            missing_cols = [c for c in required_cols if c not in df.columns]
            if missing_cols:
                raise dg.Failure(
                    f"Columns not in upstream: {missing_cols}. Available: {list(df.columns)}"
                )

            # Upstream column mapped to each alternate-key field.
            key_cols = []
            for kf in key_fields:
                col = next((c for c, dv_field in fields_map.items() if dv_field == kf), None)
                if col is None:
                    raise dg.Failure(
                        f"fields_map has no column mapping to alternate_key_field="
                        f"{kf!r}. fields_map: {fields_map}"
                    )
                key_cols.append(col)

            def _row_value(v):
                if v is None or (isinstance(v, float) and pd.isna(v)):
                    return None
                try:
                    if pd.isna(v) is True:
                        return None
                except (TypeError, ValueError):
                    pass
                if hasattr(v, "item") and type(v).__module__ == "numpy":
                    v = v.item()  # numpy scalar -> plain Python (JSON-serializable, OData literal)
                # Timestamp / date -> ISO 8601, Decimal -> number, UUID -> text, bytes -> base64,
                # as the Web API takes them (requests' json= can't serialize these).
                return _web_api_value(v)

            created = 0
            updated = 0
            unknown = 0
            skipped_no_key = 0
            would_upsert = 0
            dry_run_sample: List[Dict[str, Any]] = []
            errors: List[str] = []

            for batch_no, batch in enumerate(batches, start=1):
                if len(batches) > 1:
                    context.log.info(f"Batch {batch_no}/{len(batches)}: {len(batch)} rows")
                for idx, row in batch.iterrows():
                    key_values = [_row_value(row[c]) for c in key_cols]
                    if any(v is None for v in key_values):
                        if _self.fail_on_row_error:
                            null_cols = [c for c, v in zip(key_cols, key_values) if v is None]
                            raise dg.Failure(
                                f"Dynamics CRM upsert into {entity_set}: row {idx} has a null alternate key "
                                f"({', '.join(null_cols)} -> {key_label}) (fail_on_row_error; "
                                f"{created + updated + unknown + would_upsert} rows "
                                f"{'would be written' if _self.dry_run else 'written'} before it).",
                                metadata={
                                    "rows_written_before_failure": dg.MetadataValue.int(created + updated + unknown),
                                },
                            )
                        skipped_no_key += 1
                        continue
                    body: dict = {}
                    for col, dv_field in fields_map.items():
                        if dv_field in key_fields:
                            # Don't send the alternate key value in the body --
                            # Dataverse ignores it on update and sets it from the
                            # URL on create, so including it is redundant at
                            # best and rejected at worst.
                            continue
                        v = _row_value(row[col])
                        if v is not None or _self.send_nulls:
                            body[dv_field] = v
                    key_arg = key_fields[0] if len(key_fields) == 1 else key_fields
                    value_arg = key_values[0] if len(key_fields) == 1 else key_values
                    if _self.dry_run:
                        would_upsert += 1
                        if len(dry_run_sample) < 5:
                            sample_key = (
                                {"alternate_key_name": _self.alternate_key_name, "resolved": False} if key_unresolved
                                else dict(zip(key_fields, key_values))
                            )
                            dry_run_sample.append({"key": sample_key, "body": body})
                        continue
                    try:
                        result = dyn.upsert_by_key(
                            entity_set,
                            key_arg,
                            value_arg,
                            body,
                            prefer_representation=_self.prefer_representation,
                        )
                        action = result.get("action")
                        if action == "created":
                            created += 1
                        elif action == "updated":
                            updated += 1
                        else:
                            unknown += 1
                    except Exception as e:  # noqa: BLE001
                        key_desc = ",".join(f"{k}={v}" for k, v in zip(key_fields, key_values))
                        msg = f"row {idx} ({key_desc}): {type(e).__name__}: {e}"
                        if _self.fail_on_row_error:
                            raise dg.Failure(
                                f"Dynamics CRM upsert into {entity_set} failed on {msg} "
                                f"(fail_on_row_error; {created + updated + unknown} rows written before it).",
                                metadata={
                                    "rows_written_before_failure": dg.MetadataValue.int(created + updated + unknown),
                                },
                            ) from e
                        errors.append(msg)

            if _self.dry_run:
                context.log.info(
                    f"[dry_run] would upsert {would_upsert} rows into {entity_set} "
                    f"({skipped_no_key} skipped, missing alternate key) -- matched on {key_label}."
                )
                return dg.MaterializeResult(metadata={
                    "dry_run": dg.MetadataValue.bool(True),
                    "dry_run_unresolved": dg.MetadataValue.json({
                        "entity_set": None if _self.entity_set_name else _self.entity_logical_name,
                        "alternate_key_name": _self.alternate_key_name if key_unresolved else None,
                    }),
                    "dynamics_entity_set": dg.MetadataValue.text(entity_set),
                    "alternate_key_field": dg.MetadataValue.text(key_label),
                    "rows_would_upsert": dg.MetadataValue.int(would_upsert),
                    "rows_skipped_no_key": dg.MetadataValue.int(skipped_no_key),
                    "batches": dg.MetadataValue.int(len(batches)),
                    "sample_requests": dg.MetadataValue.json(dry_run_sample),
                })

            context.log.info(
                f"Dynamics CRM upsert into {entity_set}: {created} created, "
                f"{updated} updated, {unknown} unknown (no Prefer header), "
                f"{len(errors)} errors, {skipped_no_key} skipped "
                f"(missing alternate key) — matched on {key_label}."
            )
            if errors:
                context.log.error(
                    "First few errors:\n" + "\n".join(errors[:5])
                )

            metadata = {
                "dynamics_entity_set": dg.MetadataValue.text(entity_set),
                "alternate_key_field": dg.MetadataValue.text(key_label),
                "rows_created": dg.MetadataValue.int(created),
                "rows_updated": dg.MetadataValue.int(updated),
                "rows_unknown_action": dg.MetadataValue.int(unknown),
                "rows_upserted": dg.MetadataValue.int(created + updated + unknown),
                "rows_errored": dg.MetadataValue.int(len(errors)),
                "rows_skipped_no_key": dg.MetadataValue.int(skipped_no_key),
                "batches": dg.MetadataValue.int(len(batches)),
            }
            if errors:
                metadata["first_errors"] = dg.MetadataValue.json(errors[:5])

            return dg.MaterializeResult(metadata=metadata)

        common_kwargs = dict(
            key=dg.AssetKey.from_user_string(_self.asset_name),
            partitions_def=partitions_def,
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Upsert DataFrame rows into Dynamics 365 {_self.entity_set_name or _self.entity_logical_name} "
                f"(match on alternate key {_self.alternate_key_field or ','.join(_self.alternate_key_fields or []) or _self.alternate_key_name})."
            ),
        )

        if use_source:
            required_rks = ({_self.resource_key} if not _self.dry_run else set()) | extra_rks

            @dg.asset(required_resource_keys=required_rks, **common_kwargs)
            def _asset(context: dg.AssetExecutionContext):
                if skip_source_read:
                    return _dry_run_unread_source(context)
                df = _resolve_source_df(context)
                df = _filter_df_to_partition(df, context, _self.partition_date_column, _self.partition_static_column)
                return _run_upsert(context, df)
        else:
            @dg.asset(
                ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
                required_resource_keys={_self.resource_key} if not _self.dry_run else None,
                **common_kwargs,
            )
            def _asset(context: dg.AssetExecutionContext, upstream):
                return _run_upsert(context, _filter_df_to_partition(upstream, context, _self.partition_date_column, _self.partition_static_column))

        return dg.Definitions(assets=[_asset])


# BEGIN reverse-etl partition helpers (inlined per component; keep copies identical, see tests/test_partition_port_reverse_etl.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run or a non-DataFrame input.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the input is returned unchanged."""
    import pandas as pd

    if not hasattr(df, "columns") or not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition: no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        return df[(dates >= pd.Timestamp(window.start)) & (dates < pd.Timestamp(window.end))]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df
# END reverse-etl partition helpers


def _source_azure_storage_options(path: str, src: Dict[str, Any]) -> Optional[Dict[str, str]]:
    """fsspec storage_options for a csv source on abfs://.../abfss://.../az://..., built from the
    azure_*_env_var keys of the `source:` dict. None when the path isn't Azure or no key is set
    (fsspec's ambient credential discovery applies then)."""
    import os
    if not str(path).lower().startswith(("abfs://", "abfss://", "az://")):
        return None
    mapping = {
        "azure_account_name_env_var": "account_name",
        "azure_account_key_env_var": "account_key",
        "azure_connection_string_env_var": "connection_string",
        "azure_sas_token_env_var": "sas_token",
        "azure_tenant_id_env_var": "tenant_id",
        "azure_client_id_env_var": "client_id",
        "azure_client_secret_env_var": "client_secret",
    }
    opts: Dict[str, str] = {}
    for key, opt in mapping.items():
        env = src.get(key)
        if not env:
            continue
        value = os.environ.get(env)
        if value is None:
            raise KeyError(f"source.{key}: environment variable {env!r} is not set")
        opts[opt] = value.lstrip("?") if opt == "sas_token" else value
    return opts or None
