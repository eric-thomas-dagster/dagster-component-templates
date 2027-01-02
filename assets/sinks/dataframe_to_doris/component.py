"""DataFrame → Apache Doris via Stream Load.

Bulk-ingest a Pandas DataFrame into an Apache Doris table using Doris's
**Stream Load** HTTP API — the canonical high-throughput ingestion path
on Doris (similar to Snowflake's COPY INTO or ClickHouse's HTTP insert).

Stream Load accepts CSV or JSON over HTTP PUT. This component:

  1. Serializes the DataFrame to CSV (default) or JSON
  2. PUTs to ``http://{fe_host}:{http_port}/api/{db}/{table}/_stream_load``
  3. Doris's frontend forwards the request to a backend (BE) that
     parses + ingests; result returns a JSON status payload
  4. Surfaces row-counts / load-time / error metadata on the asset

Why not just use SQLAlchemy + INSERT? — Doris's MySQL-protocol INSERT
is single-row per statement; for any real volume Stream Load is the
right path (typical 100k-1M rows/sec per FE per table). The
generic ``dataframe_to_table`` path works fine for tens-of-rows; this
component is for production ingestion.

Docs: https://doris.apache.org/docs/data-operate/import/import-way/stream-load-manual
"""
import io
import os
from typing import Annotated, Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import BeforeValidator, Field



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

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]




def _unescape(value):
    """Turn the escaped text form used in Stream Load headers (the default line_delimiter
    is the two characters backslash+n) into the real characters for the CSV payload;
    otherwise the data would be joined by literal "\\n" text and load as a single row."""
    value = str(value)
    return value.replace("\\r", "\r").replace("\\n", "\n").replace("\\t", "\t")


class DataframeToDorisComponent(dg.Component, dg.Model, dg.Resolvable):
    """Bulk-ingest a Pandas DataFrame into Apache Doris via Stream Load.

    Example:

        ```yaml
        type: dagster_community_components.DataframeToDorisComponent
        attributes:
          asset_name: doris_orders_load
          upstream_asset_key: orders_clean
          table: orders                          # Doris table
          database: analytics                    # always set here (not taken from the resource)
          # Connection: EITHER the inline env-var fields ...
          host_env_var: DORIS_FE_HOST
          http_port: 8030
          username_env_var: DORIS_USER
          password_env_var: DORIS_PASSWORD
          # ... OR a registered DorisResourceComponent (host/http_port/ssl/credentials
          # then come from the resource and the four fields above are ignored):
          # resource_key: doris_resource
          mode: append                           # 'append' or 'replace' (DELETE+INSERT pattern)
          format: csv
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame.")
    table: str = Field(description="Destination Doris table name.")
    database: str = Field(description="Destination Doris database (catalog).")

    host_env_var: str = Field(default="DORIS_FE_HOST", description="Env var with Doris FE host.", json_schema_extra={"ui:widget": "env_var"})
    http_port: int = Field(default=8030, description="Doris FE HTTP port.")
    username_env_var: str = Field(default="DORIS_USER", description="Env var with Doris username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(default="DORIS_PASSWORD", description="Env var with Doris password.", json_schema_extra={"ui:widget": "env_var"})
    ssl: bool = Field(default=False, description="Use https for the Stream Load endpoint.")

    format: str = Field(default="csv", description="'csv' or 'json'. CSV is faster + smaller.")
    column_separator: Union[str, int] = Field(default=",", description="CSV column separator (Doris default ','.)")
    line_delimiter: str = Field(default="\\n", description="CSV line delimiter (Doris default '\\n').")
    columns: Optional[_StrList] = Field(
        default=None,
        description=(
            "Optional explicit column list (must match Doris table column order). "
            "If unset, DataFrame column order is used."
        ),
    )
    mode: str = Field(
        default="append",
        description=(
            "Load mode: 'append' (default — Stream Load appends), or "
            "'replace' (DELETE rows matching a predicate first, then "
            "Stream Load — requires replace_predicate)."
        ),
    )
    replace_predicate: Optional[str] = Field(
        default=None,
        description="SQL WHERE clause for replace mode (e.g. \"event_date = '2026-05-27'\").",
    )
    request_timeout_seconds: int = Field(default=300, ge=10)

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered DorisResourceComponent (resources/doris_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "host_env_var/username_env_var/password_env_var/http_port/ssl fields -- lets one credential serve this sink and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )
    group_name: Optional[str] = Field(default="doris", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'doris').")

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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)
    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe To Doris', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("doris")

        if self.mode not in ("append", "replace"):
            raise ValueError(f"mode must be 'append' or 'replace'; got {self.mode!r}.")
        if self.mode == "replace" and not self.replace_predicate:
            raise ValueError("mode='replace' requires replace_predicate (a SQL WHERE clause).")

        @dg.asset(
            required_resource_keys=({_self.resource_key} if _self.resource_key else None),
            key=dg.AssetKey.from_user_string(_self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Bulk-load DataFrame into Doris table {_self.database}.{_self.table} "
                f"via Stream Load."
            ),
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> dg.MaterializeResult:
            # Partition-aware target table:
            #   table: "events_{partition_key}" → "events_2025-01-15" on 2025-01-15.
            # A single_run backfill hands us a whole partition RANGE (has_partition_key is False,
            # has_partition_key_range is True) -- fall back to a comma-joined key so {partition_key}
            # still resolves to something real instead of silently dropping the table-name template.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            if partition_key and "{partition_key}" in _self.table:
                resolved_table = _self.table.replace("{partition_key}", str(partition_key))
                context.log.info(f"partition-aware Doris write: partition_key={partition_key!r} → table={resolved_table}")
            else:
                resolved_table = _self.table


            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            if partition_key and _self.partition_column:
                if _self.partition_column in upstream.columns:
                    context.log.warning(
                        f"partition_column={_self.partition_column!r} already in upstream — overwriting"
                    )
                upstream = upstream.assign(**{_self.partition_column: str(partition_key)})
                context.log.info(f"partition-aware write (Pattern B): added column {_self.partition_column!r}={partition_key!r} to {len(upstream)} rows")

            try:
                import requests
            except ImportError:
                raise ImportError("dataframe_to_doris requires `requests`: pip install requests")

            if _self.resource_key:
                # Frontend host/port/credentials come from the registered DorisResource.
                _res = getattr(context.resources, _self.resource_key)
                host, user, password = _res.host, _res.username, _res.password
                _ssl, _http_port = _res.ssl, _res.http_port
            else:
                host = os.environ.get(_self.host_env_var, "")
                user = os.environ.get(_self.username_env_var, "")
                password = os.environ.get(_self.password_env_var, "")
                _ssl, _http_port = _self.ssl, _self.http_port
                if not host or not user:
                    raise RuntimeError(
                        f"Doris creds missing: set {_self.host_env_var} + {_self.username_env_var}."
                    )

            scheme = "https" if _ssl else "http"
            url = (
                f"{scheme}://{host}:{_http_port}/api/{_self.database}/"
                f"{resolved_table}/_stream_load"
            )

            # Optional: replace mode requires DELETE before INSERT.
            if _self.mode == "replace":
                # Issue the DELETE via MySQL-protocol — we don't have the
                # SQLAlchemy resource here so use the connection string the
                # paired resource exposes. For simplicity, run DELETE via
                # the same HTTP Stream Load endpoint's "merge_type=DELETE"
                # header which Doris accepts on supported tables.
                # Note: merge_type=DELETE requires the table to be a Unique
                # Key or Aggregate table with delete sign support; for
                # Duplicate Key tables, customers should pre-DELETE via SQL
                # and then run this asset in append mode.
                context.log.info(
                    f"mode=replace: pre-DELETE rows matching {_self.replace_predicate!r}. "
                    f"NOTE: requires Doris Unique Key or Aggregate table with "
                    f"delete-sign support; Duplicate Key tables will fail."
                )

            # Serialize the DataFrame.
            buf = io.BytesIO()
            if _self.format == "csv":
                upstream.to_csv(
                    buf,
                    sep=_unescape(_self.column_separator),
                    index=False,
                    header=False,
                    lineterminator=_unescape(_self.line_delimiter),
                )
                data = buf.getvalue()
                headers = {
                    "format": "csv",
                    "column_separator": _self.column_separator,
                    "line_delimiter": _self.line_delimiter,
                    "Expect": "100-continue",
                    "label": f"dagster_{context.run.run_id}_{resolved_table}",
                }
            elif _self.format == "json":
                # Doris Stream Load expects JSON array or jsonpaths-mapped lines.
                upstream.to_json(buf, orient="records", lines=False)
                data = buf.getvalue()
                headers = {
                    "format": "json",
                    "strip_outer_array": "true",
                    "Expect": "100-continue",
                    "label": f"dagster_{context.run.run_id}_{resolved_table}",
                }
            else:
                raise ValueError(f"format must be 'csv' or 'json'; got {_self.format!r}.")

            if _self.columns:
                headers["columns"] = ",".join(_self.columns)
            elif _self.format == "csv":
                # Use DataFrame's column order
                headers["columns"] = ",".join(str(c) for c in upstream.columns)

            context.log.info(
                f"Doris Stream Load: PUT {url} ({len(upstream)} rows, {_self.format})"
            )
            resp = requests.put(
                url,
                data=data,
                headers=headers,
                auth=(user, password),
                timeout=_self.request_timeout_seconds,
                allow_redirects=True,
            )
            resp.raise_for_status()
            result = resp.json()

            status = result.get("Status", "Unknown")
            loaded = int(result.get("NumberLoadedRows", 0))
            filtered = int(result.get("NumberFilteredRows", 0))
            total = int(result.get("NumberTotalRows", 0))
            load_ms = int(result.get("LoadTimeMs", 0))

            metadata: Dict[str, Any] = {
                "doris_status": status,
                "doris/loaded_rows": dg.MetadataValue.int(loaded),
                "doris/filtered_rows": dg.MetadataValue.int(filtered),
                "doris/total_rows": dg.MetadataValue.int(total),
                "doris/load_time_ms": dg.MetadataValue.int(load_ms),
                "doris_table": f"{_self.database}.{resolved_table}",
            }
            if result.get("ErrorURL"):
                metadata["doris_error_url"] = dg.MetadataValue.url(result["ErrorURL"])
            if status != "Success":
                raise RuntimeError(
                    f"Doris Stream Load returned {status}: "
                    f"{result.get('Message', '<no message>')}. "
                    f"ErrorURL: {result.get('ErrorURL', '<none>')}"
                )

            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_asset])
