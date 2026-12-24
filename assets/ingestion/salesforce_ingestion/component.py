"""Salesforce Ingestion Component.

Ingest Salesforce CRM objects using dlt's verified `salesforce` source.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame.
Set `destination` to persist directly to any dlt-supported destination
(snowflake, bigquery, postgres, filesystem, etc.). See
`assets/ingestion/DESTINATIONS.md` for the full configuration reference.
"""

import os
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
import dlt
from dagster import (
    EnvVar,
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field, field_validator


# BEGIN Salesforce api_version normalization
def _normalize_sf_api_version(value):
    """Accept any Salesforce API version string ('43.0', '62.0', also 'v43.0'); a bare
    number (43.0 / 43) passed from Python is turned into its 'NN.0' string form."""
    import re as _re

    if value is None:
        return None
    original = value
    if isinstance(value, bool):
        raise ValueError(f"api_version must be a Salesforce API version like '43.0' or '62.0', got {original!r}")
    if isinstance(value, int):
        value = f"{value}.0"
    elif isinstance(value, float):
        value = repr(value)
    value = str(value).strip()
    if value[:1] in ("v", "V"):
        value = value[1:]
    if not _re.fullmatch(r"\d+\.\d+", value):
        raise ValueError(f"api_version must be a Salesforce API version like '43.0' or '62.0', got {original!r}")
    return value
# END Salesforce api_version normalization


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper


# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


def _filter_df_to_partition(df: pd.DataFrame, context, partition_date_column, partition_static_column) -> pd.DataFrame:
    """Filter a fully-fetched DataFrame down to the current partition's rows.

    This is the ONE piece of the partitioning puzzle these dlt-source-based
    components were missing: partition_type/partition_date_column/
    partition_static_column were declared and documented ("Column used to
    filter the upstream DataFrame to the current date/static partition
    value") but nothing ever actually filtered anything -- every partition
    silently returned the identical full dataset. Time-based partitions use
    context.partition_time_window, which dagster itself already keeps
    correctly range-aware for a single tick AND a single_run/multi_run
    backfill range alike -- no per-key looping needed. Static/dynamic/multi
    partitions have no natural time window, so rows are matched against the
    set of context.partition_keys instead (1 key normally, the whole range
    for a backfill).
    """
    if not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition -- no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        start = pd.Timestamp(window.start)
        end = pd.Timestamp(window.end)
        return df[(dates >= start) & (dates < end)]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df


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
    static_dim=None,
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
            (static_dim or "static_dim"): StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")



# BEGIN inline Salesforce dlt source (inlined per component; NOT a vendored copy of dlt's
# verified `salesforce` source -- that source lives outside the pip-installed `dlt` package
# (normally pulled into a CONSUMING project via `dlt init salesforce <dest>`, which vendors
# its files there, not here) and this repo's house convention is no vendored copies of
# someone else's source (see docs/postgres-cdc-design.md). Built directly against
# simple_salesforce (already a direct dependency) using the same technique the verified
# source itself uses internally -- describe() for the field list, Bulk API query_all with a
# standard-SOQL fallback on "Async API not enabled", WHERE <field> > <last_value> for
# incremental loads -- so this works with a plain `pip install simple-salesforce`, no extra
# vendoring step, and natively supports a custom WHERE fragment, a custom incremental field
# (including a string/Id-typed one, correctly quoted), and arbitrary custom (__c) objects --
# none of which the fixed, hardcoded verified-source functions exposed. Also fixes a real
# pre-existing bug: the previous code called the verified source's `salesforce_source()` as
# `salesforce_source(user_name=..., password=..., security_token=...)`, but that function's
# actual signature only accepts `credentials=`/`session=` (confirmed against the real
# vendored source) -- every real run would have raised TypeError immediately, never caught
# because this component's own tests fake the whole boundary away.
_SF_UNQUOTED_SOQL_TYPES = {
    "int", "double", "currency", "percent", "boolean", "date", "datetime", "long", "time",
}


def _quote_soql_value(value, field_type):
    """SOQL string literals use single quotes with backslash-escaping; numeric/date/boolean
    literals are bare. `field_type` is a Salesforce describe() field type (e.g. 'id', 'string',
    'datetime') -- unknown/other types are treated as quoted, the safer default for SOQL."""
    if field_type in _SF_UNQUOTED_SOQL_TYPES:
        return str(value)
    return "'" + str(value).replace("'", "\\'") + "'"


def _sf_describe_fields_and_types(sf_client, sobject):
    """Mirrors the verified source's own describe()-based field selection (drop compound
    fields, which Salesforce also returns split into their component fields) -- returns
    (field_names, {field_name: type}) so callers can both build a SELECT list and decide
    SOQL quoting for an incremental/where field."""
    desc = getattr(sf_client, sobject).describe()
    compound_fields = {
        f["compoundFieldName"] for f in desc["fields"] if f.get("compoundFieldName")
    } - {"Name"}
    fields = [f["name"] for f in desc["fields"] if f["name"] not in compound_fields]
    field_types = {f["name"]: f["type"] for f in desc["fields"]}
    return fields, field_types


def _sf_query_records(sf_client, sobject, soql):
    """Bulk API first (handles large objects + polling transparently), falling back to
    standard SOQL + query_more pagination when Bulk/Async API isn't enabled on the org --
    same fallback the verified source itself uses."""
    from simple_salesforce.exceptions import SalesforceMalformedRequest

    try:
        for page in getattr(sf_client.bulk, sobject).query_all(soql, lazy_operation=True):
            for record in page:
                record.pop("attributes", None)
                yield record
    except SalesforceMalformedRequest as e:
        if "Async API not enabled" not in str(e):
            raise
        result = sf_client.query(soql)
        while True:
            for record in result["records"]:
                record.pop("attributes", None)
                yield record
            if result["done"]:
                break
            result = sf_client.query_more(result["nextRecordsUrl"])


def _build_salesforce_resource(sf_client, sobject, resource_name, incremental_field, where_clause):
    """One @dlt.resource per Salesforce object (standard or custom __c) -- incremental
    (merge, primary_key='Id', every Salesforce object has one) when incremental_field is
    set; full reload (replace) otherwise. `where_clause` is an optional raw SOQL fragment
    ANDed onto the incremental predicate (or used alone when incremental_field is unset) --
    this is static, deploy-time YAML config, not untrusted user input, consistent with how
    this repo's other components (e.g. warehouse_query sources) already embed raw SQL."""
    from dlt.sources import incremental as dlt_incremental

    fields, field_types = _sf_describe_fields_and_types(sf_client, sobject)
    select_clause = f"SELECT {', '.join(fields)} FROM {sobject}"

    if incremental_field:
        field_type = field_types.get(incremental_field)

        @dlt.resource(name=resource_name, write_disposition="merge", primary_key="Id")
        def _resource(
            last_value: dlt_incremental[str] = dlt_incremental(incremental_field, initial_value=None),
        ):
            clauses = []
            if last_value.last_value is not None:
                clauses.append(
                    f"{incremental_field} > {_quote_soql_value(last_value.last_value, field_type)}"
                )
            if where_clause:
                clauses.append(f"({where_clause})")
            predicate = f" WHERE {' AND '.join(clauses)}" if clauses else ""
            soql = f"{select_clause}{predicate} ORDER BY {incremental_field} ASC"
            yield from _sf_query_records(sf_client, sobject, soql)

        return _resource

    @dlt.resource(name=resource_name, write_disposition="replace")
    def _resource():
        predicate = f" WHERE {where_clause}" if where_clause else ""
        soql = f"{select_clause}{predicate}"
        yield from _sf_query_records(sf_client, sobject, soql)

    return _resource


def _build_salesforce_soql_resource(sf_client, soql_query, soql_object, resource_name, incremental_field, initial_offset):
    """Alternative to `_build_salesforce_resource` for migrating a StreamSets Salesforce
    origin's LITERAL query text as-is (e.g. `SELECT Id, Name, Amount FROM Opportunity WHERE
    Id > '${OFFSET}' ORDER BY Id`) instead of composing a query from sf_objects/where_clause/
    incremental_field. `${OFFSET}` is a NAIVE TEXT substitution -- not the type-aware quoting
    `_quote_soql_value` applies to where_clause's incremental predicate -- because the
    customer's own query text already contains whatever quote characters it needs around the
    placeholder (exactly how StreamSets' own origin does the same literal substitution; adding
    quotes here would double-quote a query that already has them).

    incremental_field still uses dlt's own declarative incremental cursor (dlt.sources.
    incremental) to track the new high-water mark -- it reads that field's value from each
    yielded row, the same mechanism the composed-query path uses, just pointed at a column in
    this raw query's SELECT list instead of one this function derived itself."""
    from dlt.sources import incremental as dlt_incremental

    @dlt.resource(name=resource_name, write_disposition="merge", primary_key="Id")
    def _resource(
        last_value: dlt_incremental[str] = dlt_incremental(incremental_field, initial_value=initial_offset),
    ):
        offset = last_value.last_value if last_value.last_value is not None else ""
        soql = soql_query.replace("${OFFSET}", str(offset))
        yield from _sf_query_records(sf_client, soql_object, soql)

    return _resource
# END inline Salesforce dlt source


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


def _resolve_secret(value, env_var, field):
    """A credential's literal `value` if set, else the value of the env var its `<field>_env_var` sibling names.

    Only ever called inside the asset body, so the env var is read at run time, never at load time."""
    if value:
        return value
    if env_var:
        resolved = os.environ.get(env_var)
        if not resolved:
            raise ValueError(
                f"{field}_env_var={env_var!r} names an environment variable that is unset or empty "
                f"(set it, or set {field} directly)."
            )
        return resolved
    return value


class SalesforceIngestionComponent(Component, Model, Resolvable):
    """Component for ingesting Salesforce CRM data using dlt.

    Extracts standard or custom objects (Account, Opportunity, Contact, Lead,
    Campaign, Task, Event, etc.) via the Salesforce API. Authenticates with
    username + password + security token.

    By default (`asset_shape='single'`), every object lands under ONE asset
    keyed `asset_name`, unioned into one DataFrame tagged by a `_resource_type`
    column. Set `asset_shape='multi_asset'` to instead give each object its
    own independently-materializable asset, keyed `{asset_name}_{object}`
    (lowercased) -- materializing one object then does not fetch or persist
    the others. `table_name_map` renames an object's destination table
    independent of asset_shape, e.g. `{Account: raw_accounts}`.

    Example:

        ```yaml
        type: dagster_community_components.SalesforceIngestionComponent
        attributes:
          asset_name: salesforce_data
          username: "{{ env('SALESFORCE_USERNAME') }}"
          password: "{{ env('SALESFORCE_PASSWORD') }}"
          security_token: "{{ env('SALESFORCE_TOKEN') }}"
          sf_objects: [Account, Opportunity, Contact]
        ```

    To persist into a destination instead of returning a DataFrame, set
    `destination` and (optionally) `dataset_name` / `persist_only` /
    `destination_credentials_url`. See `../DESTINATIONS.md`.
    """

    # --- Source-specific fields ------------------------------------------------

    asset_name: str = Field(description="Name of the asset to create")

    username: Optional[str] = Field(default=None, description="Salesforce username. Required unless resource_key is set.")

    password: Optional[str] = Field(default=None, description="Salesforce password. Required unless resource_key is set.")
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Salesforce password; read at run time. Alternative to password, so the secret never appears in YAML.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    security_token: Optional[str] = Field(default=None, description="Salesforce security token (from Settings > Personal Setup > Reset My Security Token). Required unless resource_key is set.")
    security_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Salesforce security token; read at run time. Alternative to security_token, so the secret never appears in YAML.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by a SalesforceResourceComponent. When set, "
            "credentials are read from that resource at run time instead of username/"
            "password/security_token above -- lets one Salesforce credential serve both this "
            "ingestion connector and the salesforce_record_upsert reverse-ETL sink without "
            "configuring it twice. Only meaningful when that resource is configured with "
            "auth_mode='password' (the ingestion side only supports the password grant, not "
            "JWT Bearer)."
        ),
    )

    api_version: Optional[str] = Field(
        default=None,
        description=(
            "Salesforce API version to call, as a quoted string like '43.0' or '62.0' (a "
            "leading 'v' is accepted) -- set it when a migrated pipeline (e.g. a StreamSets "
            "Salesforce origin) pinned a specific version. Unset (default): "
            "simple_salesforce's own default version, as before."
        ),
    )

    sf_objects: List[str] = Field(default=["Account", "Opportunity", "Contact", "Lead"], description="Salesforce objects to extract -- any standard object (Account, Opportunity, Contact, Lead, Campaign, Task, Event, etc.) or custom object (append __c, e.g. MyObject__c). Fields are discovered per-object via Salesforce's describe() API, so any object name Salesforce itself recognizes works here.")

    where_clause: Optional[str] = Field(
        default=None,
        description=(
            "Optional raw SOQL WHERE fragment (without the leading 'WHERE'), ANDed onto "
            "incremental_field's generated predicate when both are set, or used alone "
            "otherwise -- e.g. \"Type = 'Customer'\". Applied identically to every object in "
            "sf_objects; for a different fragment per object, use one component instance per "
            "object. This is static, deploy-time YAML config, not untrusted input."
        ),
    )
    incremental_field: Optional[str] = Field(
        default=None,
        description=(
            "Salesforce field name to load incrementally on (e.g. 'SystemModstamp', "
            "'LastModifiedDate', or 'Id') -- the direct equivalent of a StreamSets Salesforce "
            "origin's stored-offset SOQL (`WHERE Id > '${OFFSET}' ORDER BY Id`), expressed as "
            "dlt's own declarative resumable cursor (dlt.sources.incremental) instead of a "
            "literal SOQL string with an embedded offset variable -- functionally equivalent "
            "(both produce a resumable 'give me everything since X' read), structurally "
            "different: a migration translating a literal StreamSets SOQL string should map "
            "its replication column onto this field, not copy the SOQL text verbatim. SOQL "
            "quoting (quoted for id/string-like fields, bare for date/datetime/numeric) is "
            "inferred automatically from the field's Salesforce type. Unset (default): every "
            "object does a full reload each run, matching this component's prior behavior. "
            "Set: every object in sf_objects loads via merge (primary_key='Id') instead, "
            "keeping only rows newer than the last run's highest value for this field. "
            "Applied identically to every object in sf_objects; for a different incremental "
            "field per object, use one component instance per object."
        ),
    )

    soql_query: Optional[str] = Field(
        default=None,
        description=(
            "Raw, arbitrary SOQL query text containing a literal `${OFFSET}` placeholder token "
            "(e.g. \"SELECT Id, Name, Amount FROM Opportunity WHERE Id > '${OFFSET}' ORDER BY "
            "Id\") -- an ALTERNATIVE to sf_objects + where_clause + incremental_field, for "
            "migrating a StreamSets Salesforce origin's query text as-is instead of "
            "re-deriving it into this component's field-list/WHERE-fragment/incremental-field "
            "decomposition. Mutually exclusive with where_clause (your query already has its "
            "own complete WHERE). Requires soql_object and incremental_field also be set. "
            "${OFFSET} is a NAIVE TEXT substitution, not type-aware quoted -- your query text "
            "already carries whatever quote characters it needs around the placeholder, same "
            "as StreamSets' own origin."
        ),
    )
    soql_object: Optional[str] = Field(
        default=None,
        description="Required with soql_query: the single Salesforce object your query's FROM targets (standard or custom __c) -- needed to route the Bulk/standard-SOQL API call, since it isn't parsed out of soql_query's text.",
    )
    initial_offset: Optional[str] = Field(
        default=None,
        description="With soql_query: the ${OFFSET} value substituted on the very first run, before any stored high-water mark exists (e.g. '0000-01-01T00:00:00.000Z' for a date/datetime cursor, or '' for an Id/string cursor matched with a '>' comparison). Unset: substitutes an empty string.",
    )

    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema (new columns, or a column's data type changing). "
            "'allow_all' (default, today's behavior): accept any change. "
            "'allow_new_columns': accept new columns, but reject (fail the run) a column "
            "whose data type would change. 'block_all': reject both new columns and data "
            "type changes. A resource's own first materialization can always create its "
            "initial schema in every mode -- 'block_all' only locks down an ALREADY-"
            "established table's columns/types. A rejected change fails the run with a "
            "clear error naming the table and column -- it is never silently dropped."
        ),
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows each resource loads. Unset (default): no cap. This still "
            "loads real rows into the real destination -- it is not a dry run or a preview "
            "-- meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )

    asset_shape: Literal["single", "multi_asset"] = Field(
        default="single",
        description=(
            "'single' (default, matches every other multi-object ingestion component in this "
            "repo): one asset, keyed `asset_name`, covering every object in `sf_objects` as a "
            "single unit -- rows from every object are unioned into one returned DataFrame "
            "tagged by a `_resource_type` column. 'multi_asset': each object in `sf_objects` is "
            "instead its own independently-materializable asset, keyed `{asset_name}_{object}` "
            "(lowercased, e.g. `{asset_name}_account`) -- select just the object(s) you want; "
            "materializing several together still batches them through one shared dlt pipeline "
            "call (one Dagster step), not parallel per-object execution. Opt into 'multi_asset' "
            "when you want to select/retry/schedule individual objects separately."
        ),
    )
    table_name_map: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Override the destination table name for specific Salesforce objects, e.g. "
            "{'Account': 'raw_accounts'}. Keys are matched case-insensitively against "
            "`sf_objects`. dlt otherwise names each destination table after its lowercased "
            "object name (e.g. 'Account' -> 'account'). Objects not listed here keep that "
            "default name. Every key must also appear (any case) in `sf_objects`."
        ),
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', "
            "'mssql', 'motherduck'). Leave empty for in-memory DuckDB → DataFrame mode."
        ),
    )

    dataset_name: Optional[str] = Field(
        default=None,
        description="Target dataset/schema in the destination. Defaults to the asset name.",
    )

    persist_only: bool = Field(
        default=False,
        description=(
            "If True with destination set: emit a MaterializeResult and skip DataFrame return. "
            "If False: query the destination back into a DataFrame (only meaningful for SQL "
            "destinations — non-SQL destinations always emit MaterializeResult)."
        ),
    )

    destination_credentials_url: Optional[str] = Field(
        default=None,
        description=(
            "Inline connection string passed to dlt's destination factory. Useful when one "
            "Dagster project ingests into multiple accounts of the same destination type. "
            "If unset, dlt resolves credentials from env vars — see ../DESTINATIONS.md."
        ),
    )

    destination_credentials_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Alternative to destination_credentials_url: name of an env var holding the "
            "connection string. Resolved at run-time."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description=(
            "Bucket/path URL for filesystem-shaped storage (e.g. 's3://my-bucket/path', "
            "'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). "
            "Required when destination='filesystem' (the final write target). Also used "
            "as the staging area when destination='databricks' or 'athena', both of which "
            "require an intermediate filesystem stage before the warehouse-side load -- "
            "dlt resolves the bucket's credentials from the destination-appropriate "
            "standard environment variables (e.g. AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) "
            "unless destination_credentials_url/destination_credentials_env_var is set."
        ),
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None,
        description=(
            "Optional S3 path where Athena writes query results (e.g. "
            "'s3://my-bucket/results/'). Only used when destination='athena'. May be "
            "omitted to use Athena-managed query results instead."
        ),
    )

    # --- Standard asset metadata -----------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")

    group_name: Optional[str] = Field(
        default="salesforce", description="Asset group for organization"
    )

    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )

    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )

    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )

    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    include_preview_metadata: bool = Field(
        default=True, description="Include sample data preview in metadata"
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @field_validator("api_version", mode="before")
    @classmethod
    def _normalize_api_version(cls, v):
        return _normalize_sf_api_version(v)

    # --------------------------------------------------------------------------

    def _resolve_destination(self):
        """Build the dlt `destination` argument.

        Returns a `dlt.destinations.<name>(credentials=...)` factory call when
        inline credentials are provided; otherwise returns the bare destination
        string and lets dlt's config layer resolve credentials from env vars.
        """
        if not self.destination:
            return "duckdb"

        creds: Optional[str] = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = EnvVar(self.destination_credentials_env_var).get_value()

        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
            # Long-tail destination not exposed as a factory — fall back to
            # the bare string and let dlt resolve credentials from env vars.
        return self.destination

    def _resolve_destination_with_bucket(self):
        """Wraps _resolve_destination() to inject `bucket_url` (filesystem)
        or `query_result_bucket` (athena) -- dlt needs these to know where
        to write/query, separately from the staging area wired by
        _resolve_staging() for destinations that go through one."""
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
                )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        """Build the dlt `staging` argument. Databricks and Athena both load
        via an intermediate filesystem stage (files copied to a bucket, then
        loaded into the warehouse from there) -- dlt requires this staging
        destination to be activated explicitly, it is never auto-enabled.
        Unconditionally activates staging for these two (there's no direct-load
        mode for them in dlt); if `bucket_url` is set inline, build the
        filesystem destination with it explicitly, otherwise fall back to the
        bare 'filesystem' string so dlt resolves bucket_url/credentials from
        DESTINATION__FILESYSTEM__* env vars, consistent with how every other
        destination in this component resolves credentials by default."""
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    partition_type: Optional[str] = Field(

        default=None,

        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', or None for unpartitioned. With a partition type set, the partition key is exposed via context.partition_key for use in filtering / templating.",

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

        description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is set.",

    )


    retry_policy_max_retries: Optional[int] = Field(


        default=None,


        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",


    )


    retry_policy_delay_seconds: Optional[int] = Field(


        default=None,


        description="Seconds between retries (default 1).",


    )


    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )




    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis when partition_type='multi' (the other axis is 'date'), e.g. 'customer'. Default: 'static_dim'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current static partition value.",
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run: the full "
            "dataset is fetched once (as always) and then filtered down to "
            "the whole range via partition_date_column/partition_static_column "
            "(same mechanism as a normal tick, just spanning more rows). "
            "'multi_run' launches one run per partition (optionally capped "
            "via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. Requires a partition-range-aware "
            "IO manager (e.g. a DB-table IO manager with partition_expr set) "
            "-- a generic filesystem/default IO manager cannot persist a "
            "single_run output spanning multiple partitions and will raise a "
            "clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.",
    )
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(
        default=None,
        description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it. 'merge' needs a primary key on the resource.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Salesforce Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        sf_objects = self.sf_objects
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        description = self.description or f"Salesforce data ({', '.join(sf_objects)})"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        component = self
        soql_query = self.soql_query
        soql_object = self.soql_object
        initial_offset = self.initial_offset
        if soql_query:
            if self.where_clause:
                raise ValueError(
                    "SalesforceIngestionComponent: soql_query and where_clause are mutually "
                    "exclusive -- a raw soql_query already contains its own complete WHERE."
                )
            if not soql_object:
                raise ValueError("SalesforceIngestionComponent: soql_query requires soql_object.")
            if not self.incremental_field:
                raise ValueError("SalesforceIngestionComponent: soql_query requires incremental_field.")
            if "${OFFSET}" not in soql_query:
                raise ValueError(
                    "SalesforceIngestionComponent: soql_query must contain a literal '${OFFSET}' "
                    "placeholder token for the stored high-water mark to substitute into."
                )
            # soql_query acts as a single synthetic "object" so every downstream lookup
            # (table_name_map, output asset-key suffix, with_resources subsetting, kind
            # inference, description) keeps working unchanged -- only the two resource-building
            # call sites below branch on soql_query to build via _build_salesforce_soql_resource
            # instead of composing a query from sf_objects/where_clause/incremental_field.
            sf_objects = [soql_object]

        # dlt's salesforce_source exposes resources by lowercased object name (e.g. "Account" ->
        # .account), and that lowercased name is also the default destination table name -- the
        # existing code already relies on this (`resource_keys = [o.lower() for o in sf_objects]`).
        # Every lookup below (asset-key suffix, table_name_map, with_resources subsetting) is
        # anchored on this lowercased resource_keys list, not the as-typed sf_objects casing.
        resource_keys = [o.lower() for o in sf_objects]
        output_names = {rk: f"{asset_name}_{rk}" for rk in resource_keys}
        _table_name_map = {k.lower(): v for k, v in (self.table_name_map or {}).items()}
        _unknown_overrides = set(_table_name_map) - set(resource_keys)
        if _unknown_overrides:
            raise ValueError(
                f"SalesforceIngestionComponent: table_name_map has key(s) not in 'sf_objects': "
                f"{sorted(_unknown_overrides)}."
            )
        dest_table_names = {rk: _table_name_map.get(rk, rk) for rk in resource_keys}

        # Infer kinds from destination + asset name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "synapse": "azure", "fabric": "azure", "filesystem": "filesystem",
            "delta": "delta", "iceberg": "iceberg", "weaviate": "weaviate",
            "qdrant": "qdrant", "lancedb": "lance", "lance": "lance",
            "huggingface": "huggingface",
        }
        _inferred_kinds = list(self.kinds or [])
        if destination and destination in _kind_map:
            _inferred_kinds.append(_kind_map[destination])
        if not _inferred_kinds:
            for keyword, kind in _kind_map.items():
                if keyword in asset_name.lower():
                    _inferred_kinds.append(kind)
        if not _inferred_kinds:
            _inferred_kinds = ["python"]
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))  # de-dupe, preserve order

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []

        # Build partition definition (auto-generated; supports daily, weekly,

        # monthly, hourly partitions out of the box).
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone, static_dim=self.partition_static_dim,
)


        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )



        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column

        def _resolve_credentials(component, context):
            if component.resource_key:
                # SalesforceResourceComponent eagerly resolves env vars into the
                # runtime SalesforceResource's plain attributes at build_defs time
                # (unlike some other vendor resources, which store the env var
                # *name* and defer resolution) -- so these are already the real
                # secret values, not names to look up.
                _res = getattr(context.resources, component.resource_key)
                return _res.username, _res.password, _res.security_token
            return component.username, _resolve_secret(component.password, component.password_env_var, "password"), _resolve_secret(component.security_token, component.security_token_env_var, "security_token")

        def _apply_table_name_overrides_list(resources, keys):
            for resource, rk in zip(resources, keys):
                if rk in dest_table_names and dest_table_names[rk] != rk:
                    resource.apply_hints(table_name=dest_table_names[rk])

        where_clause = self.where_clause
        incremental_field = self.incremental_field
        # Original (as-typed) casing per lowercased resource key -- Salesforce object names
        # are generally case-insensitive at the API, but custom objects' `__c` suffix casing
        # is preserved here to match exactly what the user wrote, not a lowercased guess.
        original_name_by_key = {rk: obj for rk, obj in zip(resource_keys, sf_objects)}

        if self.asset_shape == "single":
            @asset(pool=component.pool, retry_policy=_retry_policy, partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                key=AssetKey.from_user_string(asset_name),
                description=description,
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
                group_name=group_name,
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
                required_resource_keys={component.resource_key} if component.resource_key else set(),
            )
            def salesforce_ingestion_asset(context: AssetExecutionContext):
                if not component.resource_key and not (component.username and _resolve_secret(component.password, component.password_env_var, "password") and _resolve_secret(component.security_token, component.security_token_env_var, "security_token")):
                    raise ValueError(
                        "SalesforceIngestionComponent: supply resource_key (a registered "
                        "SalesforceResourceComponent) OR all of username/password/security_token."
                    )
                if _column_lineage_md:
                    context.add_output_metadata(_column_lineage_md)
                from simple_salesforce import Salesforce

                username, password, security_token = _resolve_credentials(component, context)

                context.log.info(
                    f"Starting Salesforce ingestion: objects={sf_objects}, "
                    f"destination={destination or 'duckdb (in-memory)'}"
                )

                pipeline = dlt.pipeline(
                    pipeline_name=f"{asset_name}_pipeline",
                    destination=component._resolve_destination_with_bucket(),
                    staging=component._resolve_staging(),
                    dataset_name=dataset_name,
                )

                sf_client = Salesforce(
                    username=username, password=password, security_token=security_token,
                    **({'version': component.api_version} if component.api_version else {}),
                )
                if soql_query:
                    selected_resources = [
                        _build_salesforce_soql_resource(
                            sf_client, soql_query, soql_object, resource_keys[0], incremental_field, initial_offset,
                        )
                    ]
                else:
                    selected_resources = [
                        _build_salesforce_resource(
                            sf_client, original_name_by_key[rk], rk, incremental_field, where_clause,
                        )
                        for rk in resource_keys
                    ]
                _apply_table_name_overrides_list(selected_resources, resource_keys)

                if not selected_resources:
                    raise ValueError("No valid Salesforce objects selected.")
                if on_schema_change != "allow_all":
                    for _r in selected_resources:
                        _r.apply_hints(schema_contract=_resolve_schema_contract(on_schema_change))
                _apply_exclude_columns(selected_resources, exclude_columns)
                _apply_hash_columns(selected_resources, hash_columns, hash_salt, hash_salt_env_var)
                _apply_max_rows_per_resource(selected_resources, max_rows_per_resource)

                load_info = pipeline.run(selected_resources, **({"write_disposition": component.write_disposition} if component.write_disposition else {}))
                context.log.info(f"Salesforce data loaded: {load_info}")

                base_metadata = {
                    "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                    "dataset_name": MetadataValue.text(dataset_name),
                    "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                    "resources_extracted": MetadataValue.json(list(resource_keys)),
                    "destination_table_names": MetadataValue.json(dest_table_names),
                }

                non_sql_destinations = {
                    "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
                    "delta", "iceberg",
                }
                is_non_sql = destination in non_sql_destinations

                if persist_only or is_non_sql:
                    if is_non_sql and not persist_only:
                        context.log.warning(
                            f"destination='{destination}' is not SQL-backed; cannot return DataFrame. "
                            f"Set persist_only=true to silence this warning."
                        )
                    return MaterializeResult(metadata=base_metadata)

                all_data = []
                for resource_name in resource_keys:
                    try:
                        query = f"SELECT * FROM {dataset_name}.{dest_table_names[resource_name]}"
                        with pipeline.sql_client() as client:
                            with client.execute_query(query) as cursor:
                                columns = [d[0] for d in cursor.description]
                                rows = cursor.fetchall()
                        if rows:
                            df = pd.DataFrame(rows, columns=columns)
                            df["_resource_type"] = resource_name
                            all_data.append(df)
                            context.log.info(f"Extracted {len(df)} rows from {resource_name}")
                    except Exception as e:
                        context.log.warning(f"Could not extract {resource_name} (destination table {dest_table_names[resource_name]!r}): {e}")

                if not all_data:
                    context.log.warning("No data extracted.")
                    return Output(value=pd.DataFrame(), metadata=base_metadata)

                combined_df = pd.concat(all_data, ignore_index=True)
                combined_df = _filter_df_to_partition(
                    combined_df, context, partition_date_column, partition_static_column
                )
                context.log.info(
                    f"Ingestion complete: {len(combined_df)} total rows from {len(all_data)} resources"
                )

                metadata = {
                    **base_metadata,
                    "row_count": MetadataValue.int(len(combined_df)),
                    "resource_types": MetadataValue.json(
                        list(combined_df["_resource_type"].unique())
                        if "_resource_type" in combined_df.columns
                        else []
                    ),
                }
                if include_preview and len(combined_df) > 0:
                    try:
                        _prev = combined_df.sample(min(preview_rows, len(combined_df))) if len(combined_df) > preview_rows * 10 else combined_df.head(preview_rows)
                        metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                    except Exception as _e:
                        context.log.warning(f"preview emission failed: {_e}")
                return Output(value=combined_df, metadata=metadata)

            return Definitions(assets=[salesforce_ingestion_asset])

        from dagster import AssetOut, multi_asset

        # Each object gets its own independently-materializable asset (can_subset=True):
        # picking just "account" only fetches/loads the Account object, not the others.
        outs = {
            output_names[rk]: AssetOut(
                description=f"Salesforce object reader: {rk}",
                is_required=False,
                group_name=group_name,
                owners=owners,
                tags=_all_tags,
                freshness_policy=_freshness_policy,
            )
            for rk in resource_keys
        }

        @multi_asset(
            pool=component.pool,
            outs=outs,
            name=asset_name,
            can_subset=True,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys={component.resource_key} if component.resource_key else set(),
        )
        def salesforce_ingestion_assets(context: AssetExecutionContext):
            if not component.resource_key and not (component.username and _resolve_secret(component.password, component.password_env_var, "password") and _resolve_secret(component.security_token, component.security_token_env_var, "security_token")):
                raise ValueError(
                    "SalesforceIngestionComponent: supply resource_key (a registered "
                    "SalesforceResourceComponent) OR all of username/password/security_token."
                )

            try:
                selected_output_names = set(context.op_execution_context.selected_output_names)
            except Exception:  # noqa: BLE001
                selected_output_names = set(output_names.values())
            selected_keys = [rk for rk in resource_keys if output_names[rk] in selected_output_names]
            if not selected_keys:
                context.log.info("salesforce_ingestion: no objects selected; skipping.")
                return

            from simple_salesforce import Salesforce

            username, password, security_token = _resolve_credentials(component, context)

            context.log.info(
                f"Starting Salesforce ingestion for {selected_keys!r}, "
                f"destination={destination or 'duckdb (in-memory)'}"
            )

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )

            sf_client = Salesforce(
                username=username, password=password, security_token=security_token,
                **({'version': component.api_version} if component.api_version else {}),
            )
            if soql_query:
                selected_resources = [
                    _build_salesforce_soql_resource(
                        sf_client, soql_query, soql_object, selected_keys[0], incremental_field, initial_offset,
                    )
                ]
            else:
                selected_resources = [
                    _build_salesforce_resource(
                        sf_client, original_name_by_key[rk], rk, incremental_field, where_clause,
                    )
                    for rk in selected_keys
                ]
            _apply_table_name_overrides_list(selected_resources, selected_keys)
            if on_schema_change != "allow_all":
                for _r in selected_resources:
                    _r.apply_hints(schema_contract=_resolve_schema_contract(on_schema_change))
            if exclude_columns:
                _apply_exclude_columns(selected_resources, exclude_columns)
            if hash_columns:
                _apply_hash_columns(selected_resources, hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(selected_resources, max_rows_per_resource)

            load_info = pipeline.run(selected_resources, **({"write_disposition": component.write_disposition} if component.write_disposition else {}))
            context.log.info(f"Salesforce data loaded: {load_info}")

            non_sql_destinations = {
                "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
                "delta", "iceberg",
            }
            is_non_sql = destination in non_sql_destinations

            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(
                        f"destination='{destination}' is not SQL-backed; cannot return a DataFrame. "
                        f"Set persist_only=true to silence this warning."
                    )
                for rk in selected_keys:
                    yield MaterializeResult(
                        asset_key=AssetKey.from_user_string(output_names[rk]),
                        metadata={
                            "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                            "dataset_name": MetadataValue.text(dataset_name),
                            "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                            "resource": MetadataValue.text(rk),
                            "destination_table_name": MetadataValue.text(dest_table_names[rk]),
                        },
                    )
                return

            with pipeline.sql_client() as client:
                for rk in selected_keys:
                    try:
                        query = f"SELECT * FROM {dataset_name}.{dest_table_names[rk]}"
                        with client.execute_query(query) as cursor:
                            columns = [d[0] for d in cursor.description]
                            rows = cursor.fetchall()
                        df = pd.DataFrame(rows, columns=columns)
                    except Exception as e:
                        context.log.warning(f"Could not extract {rk} (destination table {dest_table_names[rk]!r}): {e}")
                        df = pd.DataFrame()

                    df = _filter_df_to_partition(df, context, partition_date_column, partition_static_column)

                    metadata = {
                        "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                        "dataset_name": MetadataValue.text(dataset_name),
                        "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                        "resource": MetadataValue.text(rk),
                        "destination_table_name": MetadataValue.text(dest_table_names[rk]),
                        "row_count": MetadataValue.int(len(df)),
                    }
                    if include_preview and len(df) > 0:
                        try:
                            _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                            metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                        except Exception as _e:
                            context.log.warning(f"preview emission failed: {_e}")

                    yield Output(value=df, output_name=output_names[rk], metadata=metadata)

        return Definitions(assets=[salesforce_ingestion_assets])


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

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper
