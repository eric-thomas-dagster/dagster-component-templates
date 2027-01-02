"""DataFrame → Salesforce SObject upsert (native External-ID).

Mirrors an upstream DataFrame into a Salesforce SObject using Salesforce's
native External-ID upsert endpoint —
`PATCH /services/data/vXX.0/sobjects/{Object}/{ExtIdField}/{ExtIdValue}`.

Salesforce handles create-or-update atomically in a single request: if a
record with the matching external Id exists it's updated, otherwise a new
one is created. No search-then-write, no race conditions, no eventual
consistency window.

Requires the target External-ID field on the SObject to be marked as
`External ID` in the Salesforce schema (Setup → Object Manager → Fields).

Composite mode (`use_composite: true`, default) batches records at up to
200 per request via `/composite/sobjects/{Object}/{ExtIdField}` — the
fastest write path Salesforce offers short of the Bulk 2.0 API.

Pairs with:
  - ``salesforce_resource`` — connection + auth + workhorse HTTP (required)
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


class SalesforceRecordUpsertComponent(dg.Component, dg.Model, dg.Resolvable):
    """Batch-upsert rows from an upstream DataFrame into a Salesforce SObject.

    Example:
        ```yaml
        type: dagster_community_components.SalesforceRecordUpsertComponent
        attributes:
          asset_name: salesforce_accounts_mirror
          upstream_asset_key: dbt_marts_accounts
          resource_key: salesforce
          sobject: Account
          external_id_field: External_Account_Id__c
          fields_map:
            account_id: External_Account_Id__c
            name: Name
            industry: Industry
            annual_revenue: AnnualRevenue
          batch_size: 5000
          use_composite: true          # 200-record batches (default true)
          composite_all_or_none: false # partial-success semantics
        ```

    For every upstream row:
      - `use_composite: true` (default) — batches 200 records per call to
        `PATCH /composite/sobjects/{Object}/{ExternalIdField}` with atomic
        create-or-update semantics per record.
      - `use_composite: false` — one HTTP call per row via
        `PATCH /sobjects/{Object}/{ExternalIdField}/{value}` (slower, but
        needed when payloads are large or you want per-row error isolation).
    """

    asset_name: str = Field(description="Output Dagster asset name.")

    # Two source shapes — supply exactly one.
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
            "Shapes: {kind: sql, resource_key/database_url_env_var, query}, "
            "{kind: csv, path, read_csv_kwargs}, {kind: inline, rows}."
        ),
    )

    resource_key: str = Field(
        default="salesforce",
        description="Resource key registered by SalesforceResourceComponent.",
    )

    sobject: str = Field(
        description=(
            "Target Salesforce SObject API name (e.g. 'Account', 'Contact', "
            "'Opportunity', 'CustomThing__c')."
        ),
    )
    external_id_field: str = Field(
        description=(
            "SObject field marked as 'External ID' — used as the upsert match "
            "key. MUST be present in fields_map values. Custom External Ids "
            "end in `__c`."
        ),
    )
    fields_map: Dict[str, str] = Field(
        description="Upstream column → Salesforce field API name.",
    )
    batch_size: int = Field(
        default=5000,
        description=(
            "Max upstream rows per run (safety cap). Composite mode chunks at "
            "200 per HTTP call automatically."
        ),
    )
    use_composite: bool = Field(
        default=True,
        description=(
            "Use `/composite/sobjects/{Object}/{ExtIdField}` for 200-record "
            "batching. Set false for per-row PATCHes (slower, but per-row "
            "error isolation). Ignored when `use_bulk: true`."
        ),
    )
    composite_all_or_none: bool = Field(
        default=False,
        description=(
            "Only used when `use_composite: true`. If true, Salesforce rolls "
            "back the entire 200-record batch on any error. Default false "
            "(partial success — each row succeeds or fails independently)."
        ),
    )

    use_bulk: bool = Field(
        default=False,
        description=(
            "Use the Bulk 2.0 async ingest API instead of composite/per-row. "
            "10-100x faster for >200-row loads — Salesforce chunks + "
            "parallelizes server-side. Trade-off: async (submit + poll to "
            "completion), and per-row error detail comes back as a separate "
            "'Failed Results' CSV rather than inline (this component reports "
            "aggregate counts; use the SF Setup → Bulk Data Load Jobs UI to "
            "inspect failed rows). Recommended for loads >1,000 rows."
        ),
    )
    bulk_poll_interval_seconds: float = Field(
        default=5.0,
        description="How often to poll the Bulk 2.0 job for completion (Bulk mode only).",
    )
    bulk_poll_timeout_seconds: int = Field(
        default=900,
        description=(
            "Max wall-time to wait for Bulk 2.0 job completion (default 15 min). "
            "Raises on exceed. Bulk mode only."
        ),
    )

    group_name: Optional[str] = Field(
        default="salesforce", description="Dagster asset group name."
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
        description="Asset kinds (auto-includes 'salesforce').",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Salesforce Record Upsert', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("salesforce")

        # Validate: exactly one of upstream_asset_key OR source: must be set.
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError(
                "SalesforceRecordUpsertComponent: supply exactly one of "
                "`upstream_asset_key` OR `source:` (got both or neither)."
            )

        # Validate external_id_field is in fields_map values.
        mapped_fields = set(self.fields_map.values())
        if self.external_id_field not in mapped_fields:
            raise ValueError(
                f"SalesforceRecordUpsertComponent: external_id_field="
                f"{self.external_id_field!r} not in fields_map values. "
                f"external_id_field must be a Salesforce field you're "
                f"upserting. fields_map values: {sorted(mapped_fields)}"
            )

        use_source = self.source is not None
        extra_rks: set = set()
        if use_source and (self.source.get("kind") or "").lower() == "sql":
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
                    if hasattr(resource, "get_engine"):
                        return pd.read_sql(query, resource.get_engine())
                    if hasattr(resource, "get_connection"):
                        with resource.get_connection() as conn:
                            if hasattr(conn, "execute") and hasattr(conn, "df"):
                                return conn.execute(query).df()
                            return pd.read_sql(query, conn)
                    raise ValueError(f"source kind=sql: resource {rk!r} must expose .get_engine() or .get_connection()")
                env = src.get("database_url_env_var")
                if env:
                    import os
                    from sqlalchemy import create_engine
                    url = os.environ.get(env, "")
                    if not url:
                        raise ValueError(f"database_url_env_var {env!r} is unset")
                    return pd.read_sql(query, create_engine(url))
                raise ValueError("source kind=sql requires 'resource_key' OR 'database_url_env_var'")
            if kind == "csv":
                path = src.get("path")
                if not path:
                    raise ValueError("source kind=csv requires 'path'")
                return pd.read_csv(path, **(src.get("read_csv_kwargs") or {}))
            if kind == "inline":
                return pd.DataFrame(src.get("rows") or [])
            raise ValueError(f"SalesforceRecordUpsertComponent source kind={kind!r} not supported (sql / csv / inline)")

        def _run_upsert(context, upstream):
            sf = getattr(context.resources, _self.resource_key)

            import pandas as pd
            if not isinstance(upstream, pd.DataFrame):
                df = pd.DataFrame([upstream]) if isinstance(upstream, dict) else pd.DataFrame(upstream)
            else:
                df = upstream

            if len(df) == 0:
                context.log.warning("Upstream DataFrame is empty — nothing to upsert.")
                return dg.MaterializeResult(metadata={"rows_upserted": dg.MetadataValue.int(0)})

            if len(df) > _self.batch_size:
                context.log.warning(
                    f"Upstream has {len(df)} rows; capped at batch_size={_self.batch_size}."
                )
                df = df.head(_self.batch_size)

            required_cols = set(_self.fields_map.keys())
            missing_cols = [c for c in required_cols if c not in df.columns]
            if missing_cols:
                raise dg.Failure(
                    f"Columns not in upstream: {missing_cols}. Available: {list(df.columns)}"
                )

            # Upstream column mapped to external_id_field.
            ext_id_col = next(
                (col for col, sf_field in _self.fields_map.items()
                 if sf_field == _self.external_id_field),
                None,
            )
            if ext_id_col is None:
                raise dg.Failure(
                    f"fields_map has no column mapping to external_id_field="
                    f"{_self.external_id_field!r}. fields_map: {_self.fields_map}"
                )

            def _row_value(v):
                if v is None or (isinstance(v, float) and pd.isna(v)):
                    return None
                return v

            # Build the records list.
            records: List[dict] = []
            skipped_no_key = 0
            for _, row in df.iterrows():
                ext_id_value = _row_value(row[ext_id_col])
                if ext_id_value is None:
                    skipped_no_key += 1
                    continue
                rec: dict = {}
                for col, sf_field in _self.fields_map.items():
                    v = _row_value(row[col])
                    if v is not None:
                        rec[sf_field] = v
                if not rec:
                    continue
                records.append(rec)

            if not records:
                context.log.warning("No records with valid external Id values — nothing to upsert.")
                return dg.MaterializeResult(metadata={"rows_upserted": dg.MetadataValue.int(0)})

            created = 0
            updated = 0
            errors: List[str] = []

            if _self.use_bulk:
                try:
                    result = sf.bulk_upsert(
                        _self.sobject,
                        _self.external_id_field,
                        records,
                        poll_interval_seconds=_self.bulk_poll_interval_seconds,
                        poll_timeout_seconds=_self.bulk_poll_timeout_seconds,
                    )
                except Exception as e:  # noqa: BLE001
                    raise dg.Failure(
                        f"Bulk 2.0 upsert failed: {type(e).__name__}: {e}"
                    ) from e
                # Bulk 2.0 returns aggregate counts; no created/updated split.
                processed = int(result.get("records_processed") or 0)
                failed = int(result.get("records_failed") or 0)
                success = max(0, processed - failed)
                context.log.info(
                    f"Salesforce Bulk 2.0 upsert into {_self.sobject}: "
                    f"job_id={result.get('job_id')} state={result.get('state')} "
                    f"processed={processed} failed={failed} "
                    f"poll_seconds={result.get('poll_seconds'):.1f}"
                )
                if failed:
                    context.log.warning(
                        f"{failed} row(s) failed in Bulk 2.0 job — inspect via "
                        f"SF Setup → Bulk Data Load Jobs → {result.get('job_id')}"
                    )
                metadata = {
                    "salesforce_sobject": dg.MetadataValue.text(_self.sobject),
                    "external_id_field": dg.MetadataValue.text(_self.external_id_field),
                    "bulk_job_id": dg.MetadataValue.text(str(result.get("job_id"))),
                    "bulk_state": dg.MetadataValue.text(str(result.get("state"))),
                    # For Bulk 2.0 we can't distinguish created vs updated;
                    # report success under both counts consistently:
                    "rows_upserted": dg.MetadataValue.int(success),
                    "rows_errored": dg.MetadataValue.int(failed),
                    "rows_skipped_no_key": dg.MetadataValue.int(skipped_no_key),
                    "bulk_apex_time_ms": dg.MetadataValue.int(
                        int(result.get("apex_processing_time_ms") or 0)
                    ),
                    "bulk_total_time_ms": dg.MetadataValue.int(
                        int(result.get("total_processing_time_ms") or 0)
                    ),
                    "bulk_poll_seconds": dg.MetadataValue.float(
                        float(result.get("poll_seconds") or 0.0)
                    ),
                    "write_mode": dg.MetadataValue.text("bulk_2.0"),
                }
                return dg.MaterializeResult(metadata=metadata)

            if _self.use_composite:
                # Chunk at 200 per Salesforce composite limits.
                for chunk_start in range(0, len(records), 200):
                    chunk = records[chunk_start:chunk_start + 200]
                    try:
                        result = sf.composite_upsert(
                            _self.sobject,
                            _self.external_id_field,
                            chunk,
                            all_or_none=_self.composite_all_or_none,
                        )
                    except Exception as e:  # noqa: BLE001
                        errors.append(
                            f"composite chunk {chunk_start}-{chunk_start + len(chunk) - 1}: "
                            f"{type(e).__name__}: {e}"
                        )
                        continue
                    # Composite response: [{'id', 'success', 'created', 'errors'}].
                    for i, r in enumerate(result):
                        if not r.get("success"):
                            errors.append(
                                f"row {chunk_start + i}: "
                                f"{r.get('errors') or 'unknown error'}"
                            )
                            continue
                        if r.get("created"):
                            created += 1
                        else:
                            updated += 1
            else:
                for i, rec in enumerate(records):
                    ext_id_value = rec.get(_self.external_id_field)
                    body = {k: v for k, v in rec.items() if k != _self.external_id_field}
                    try:
                        result = sf.upsert_record(
                            _self.sobject,
                            _self.external_id_field,
                            ext_id_value,
                            body,
                        )
                        if result.get("action") == "created":
                            created += 1
                        else:
                            updated += 1
                    except Exception as e:  # noqa: BLE001
                        errors.append(
                            f"row {i} ({_self.external_id_field}={ext_id_value}): "
                            f"{type(e).__name__}: {e}"
                        )

            context.log.info(
                f"Salesforce upsert into {_self.sobject}: {created} created, "
                f"{updated} updated, {len(errors)} errors, {skipped_no_key} skipped "
                f"(missing external Id) — matched on {_self.external_id_field}."
            )
            if errors:
                context.log.error(
                    "First few errors:\n" + "\n".join(errors[:5])
                )

            metadata = {
                "salesforce_sobject": dg.MetadataValue.text(_self.sobject),
                "external_id_field": dg.MetadataValue.text(_self.external_id_field),
                "rows_created": dg.MetadataValue.int(created),
                "rows_updated": dg.MetadataValue.int(updated),
                "rows_upserted": dg.MetadataValue.int(created + updated),
                "rows_errored": dg.MetadataValue.int(len(errors)),
                "rows_skipped_no_key": dg.MetadataValue.int(skipped_no_key),
                "composite_batching": dg.MetadataValue.bool(_self.use_composite),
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
                f"Upsert DataFrame rows into Salesforce {_self.sobject} "
                f"(match on external Id {_self.external_id_field})."
            ),
        )

        if use_source:
            required_rks = {_self.resource_key} | extra_rks

            @dg.asset(required_resource_keys=required_rks, **common_kwargs)
            def _asset(context: dg.AssetExecutionContext):
                df = _resolve_source_df(context)
                df = _filter_df_to_partition(df, context, _self.partition_date_column, _self.partition_static_column)
                return _run_upsert(context, df)
        else:
            @dg.asset(
                ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
                required_resource_keys={_self.resource_key},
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
