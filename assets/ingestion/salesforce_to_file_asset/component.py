"""Salesforce SOQL query to a file (ADF Copy activity: Salesforce / SalesforceV2 source to a
DelimitedText, JSON or Parquet sink).

Runs one SOQL query on a `salesforce_resource` (REST `/query`, or `/queryAll` with
`include_deleted`, following nextRecordsUrl; or a Bulk API 2.0 query job with `read_mode: bulk`)
and writes the rows to one file at `sink_path` -- any fsspec URL (abfs://, az://, s3://, gs://, a
local path) -- with the sink's delimiter, quote, escape, header, encoding, line terminator and null
text.

Relationship fields come out as dotted columns (`Account.Name`), as in the query; Salesforce's
`attributes` objects are dropped; a child subquery's records are written as JSON text.

`salesforce_ingestion` (dlt) loads objects into a destination with its own table and file layout;
this component writes exactly one file at a path you name.
"""
import json
from typing import Any, Dict, List, Literal, Optional, Union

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


# BEGIN azure storage options (inlined per component; keep copies identical -- see
# tests/test_azure_storage_options_drift.py. fsspec storage_options built only when explicit Azure
# credential env vars are configured for an abfs://.../abfss://.../az://... URI -- ambient fsspec
# credential discovery applies otherwise, same as every other scheme already relies on.
def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _azure_storage_options(uri: str, *, account_name_env_var=None, account_key_env_var=None, connection_string_env_var=None) -> Optional[Dict[str, str]]:
    """fsspec storage_options for an abfs://.../abfss://.../az://... URI, built only when Azure credential env
    vars are configured for it. Returns None for a non-Azure URI, or an Azure one with no explicit credentials
    configured (fsspec's ambient credential discovery applies then, same as the read side already relies on)."""
    if not uri.lower().startswith(("abfs://", "abfss://", "az://")):
        return None
    opts: Dict[str, str] = {}
    if account_name_env_var:
        opts["account_name"] = _require_env(account_name_env_var)
    if connection_string_env_var:
        opts["connection_string"] = _require_env(connection_string_env_var)
    elif account_key_env_var:
        opts["account_key"] = _require_env(account_key_env_var)
    return opts or None
# END azure storage options


def _azure_extra_storage_options(uri: str, base: Optional[Dict[str, str]], *, sas_token_env_var=None, tenant_id_env_var=None, client_id_env_var=None, client_secret_env_var=None) -> Optional[Dict[str, str]]:
    """Adds SAS-token / service-principal credentials to the fsspec storage_options for an Azure URI
    (adlfs accepts sas_token, and tenant_id + client_id + client_secret). Returns `base` unchanged when
    none of these env vars is configured or the URI isn't Azure."""
    if not uri.lower().startswith(("abfs://", "abfss://", "az://")):
        return base
    opts: Dict[str, str] = dict(base or {})
    if sas_token_env_var:
        opts["sas_token"] = _require_env(sas_token_env_var).lstrip("?")
    if tenant_id_env_var:
        opts["tenant_id"] = _require_env(tenant_id_env_var)
    if client_id_env_var:
        opts["client_id"] = _require_env(client_id_env_var)
    if client_secret_env_var:
        opts["client_secret"] = _require_env(client_secret_env_var)
    return opts or None


# Named line terminators: Dagster's YAML resolution turns a whitespace-only string ("\n", "\r\n")
# into None before the component sees it, so defs.yaml needs a name (or escape text) that survives.
_LINE_TERMINATOR_NAMES = {"lf": "\n", "crlf": "\r\n", "cr": "\r"}


def _resolve_line_terminator(value: Optional[str]) -> Optional[str]:
    """csv_line_terminator -> the characters pandas writes. Accepts 'lf' / 'crlf' / 'cr' (any case),
    the escape text '\\n' / '\\r\\n' / '\\r' (as single-quoted YAML delivers it), or the real
    characters (set from Python). None -> pandas' default (the OS line separator)."""
    if value is None:
        return None
    named = _LINE_TERMINATOR_NAMES.get(value.strip().lower()) if value.strip() else None
    if named is not None:
        return named
    if "\\" in value:
        return value.replace("\\r", "\r").replace("\\n", "\n")
    return value



def _flatten_record(rec: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
    """A SOQL REST record -> one flat row: `attributes` dropped, relationship objects flattened to
    `Parent.Field`, a child subquery result ({totalSize, done, records}) kept as JSON text."""
    out: Dict[str, Any] = {}
    for key, value in rec.items():
        if key == "attributes":
            continue
        name = f"{prefix}{key}"
        if isinstance(value, dict) and "records" in value and "totalSize" in value:
            out[name] = json.dumps(
                [_flatten_record(r) for r in value.get("records") or []], default=str, ensure_ascii=False
            )
        elif isinstance(value, dict):
            out.update(_flatten_record(value, prefix=f"{name}."))
        else:
            out[name] = value
    return out


def records_to_frame(records: List[Dict[str, Any]], columns: Optional[List[str]] = None):
    """Rows (REST records or Bulk rows) -> DataFrame, in first-seen column order (or `columns`)."""
    import pandas as pd

    rows = [_flatten_record(r) for r in records]
    order: List[str] = []
    seen = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                order.append(key)
    # A relationship that was null in one row and present in another: keep only the dotted columns.
    order = [c for c in order if not any(o.startswith(c + ".") for o in order)]
    df = pd.DataFrame(rows, columns=order)
    if columns:
        missing = [c for c in columns if c not in df.columns]
        for c in missing:
            df[c] = None
        df = df[list(columns)]
    return df


class SalesforceToFileAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a SOQL query on a salesforce_resource and write the rows to one file.

    ```yaml
    type: dagster_community_components.SalesforceToFileAssetComponent
    attributes:
      asset_key: landing/salesforce_accounts
      resource_key: salesforce
      soql_query: SELECT Id, Name, Account.Name, LastModifiedDate FROM Contact
      sink_path: abfss://landing@mystorage.dfs.core.windows.net/salesforce/contacts.csv
      sink_format: csv
      azure_account_name_env_var: LANDING_ACCOUNT
      azure_account_key_env_var: LANDING_KEY
    ```
    """

    asset_key: str = Field(description="Dagster asset key ('/' for a key path).")
    resource_key: str = Field(default="salesforce", description="Resource key of a salesforce_resource (SalesforceResource) the query runs on.")
    soql_query: str = Field(description="The SOQL query. On a partitioned run {partition_key}, {partition_start} and {partition_end} are substituted.")
    include_deleted: bool = Field(default=False, description="Also return deleted and archived records (REST /queryAll; Bulk includeDeleted). ADF: includeDeletedObjects.")
    read_mode: Literal["rest", "bulk"] = Field(default="rest", description="'rest': the REST query API (paged). 'bulk': a Bulk API 2.0 query job (large results).")
    columns: Optional[List[str]] = Field(default=None, description="Output columns in this order (missing ones written empty). Unset: every field returned, in first-seen order.")
    column_mapping: Optional[Dict[str, str]] = Field(default=None, description="Rename columns before writing: {source column: sink column}.")
    sink_path: str = Field(description="Destination file: any fsspec URL or local path (abfss://, az://, s3://, gs://, /path). {partition_key} is substituted on a partitioned run.")
    sink_format: Literal["csv", "json", "jsonl", "parquet"] = Field(default="csv", description="File format.")
    sink_compression: Optional[str] = Field(default=None, description="e.g. 'gzip' (csv / json) or 'snappy' (parquet).")
    csv_delimiter: Optional[str] = Field(default=None, description="csv: field delimiter (default ',').")
    csv_quotechar: Optional[str] = Field(default=None, description="csv: quote character (default '\"').")
    csv_escapechar: Optional[str] = Field(default=None, description="csv: escape character (default none).")
    csv_header: bool = Field(default=True, description="csv: write the header row.")
    csv_encoding: Optional[str] = Field(default=None, description="csv: file encoding, e.g. 'utf-8-sig' (default utf-8).")
    csv_line_terminator: Optional[str] = Field(default=None, description="csv: 'lf', 'crlf', 'cr' or escape text ('\\r\\n'). Default: the OS line separator.")
    csv_null_value: Optional[str] = Field(default=None, description="csv: text written for nulls (default empty).")
    azure_account_name_env_var: Optional[str] = Field(default=None, description="abfs/az sink: env var with the storage account name.", json_schema_extra={"ui:widget": "env_var"})
    azure_account_key_env_var: Optional[str] = Field(default=None, description="abfs/az sink: env var with the account key.", json_schema_extra={"ui:widget": "env_var"})
    azure_connection_string_env_var: Optional[str] = Field(default=None, description="abfs/az sink: env var with a connection string (wins over the account key).", json_schema_extra={"ui:widget": "env_var"})
    azure_sas_token_env_var: Optional[str] = Field(default=None, description="abfs/az sink: env var with a SAS token.", json_schema_extra={"ui:widget": "env_var"})
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="abfs/az sink, service principal: env var with the tenant ID.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id_env_var: Optional[str] = Field(default=None, description="abfs/az sink, service principal: env var with the client ID.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_secret_env_var: Optional[str] = Field(default=None, description="abfs/az sink, service principal: env var with the client secret.", json_schema_extra={"ui:widget": "env_var"})
    storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Other fsspec storage options from env vars: {option: env var} (e.g. {key: AWS_KEY, secret: AWS_SECRET} for s3).",
    )
    dry_run: bool = Field(default=False, description="Log the query and the destination; nothing is queried or written.")
    group_name: str = Field(default="ingestion", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default salesforce + the format).")
    partition_type: Optional[Literal["daily", "weekly", "monthly", "hourly"]] = Field(default=None, description="Partition the asset by time (substitutes {partition_*}).")
    partition_start: Optional[str] = Field(default=None, description="First partition date (YYYY-MM-DD) when partition_type is set.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("kinds", "owners", "deps", "columns"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Salesforce To File", editable=True)

    def _storage_options(self, uri: str) -> Optional[Dict[str, str]]:
        opts = _azure_storage_options(
            uri,
            account_name_env_var=self.azure_account_name_env_var,
            account_key_env_var=self.azure_account_key_env_var,
            connection_string_env_var=self.azure_connection_string_env_var,
        )
        opts = _azure_extra_storage_options(
            uri, opts,
            sas_token_env_var=self.azure_sas_token_env_var,
            tenant_id_env_var=self.azure_tenant_id_env_var,
            client_id_env_var=self.azure_client_id_env_var,
            client_secret_env_var=self.azure_client_secret_env_var,
        )
        if self.storage_options_env_vars:
            opts = dict(opts or {})
            for option, env_var in self.storage_options_env_vars.items():
                opts[option] = _require_env(env_var)
        return opts or None

    def _write(self, df, uri: str) -> None:
        storage_options = self._storage_options(uri)
        kwargs: Dict[str, Any] = {"storage_options": storage_options} if storage_options else {}
        if self.sink_format == "csv":
            csv_kwargs: Dict[str, Any] = {"index": False, "header": self.csv_header}
            if self.csv_delimiter:
                csv_kwargs["sep"] = self.csv_delimiter
            if self.csv_quotechar:
                csv_kwargs["quotechar"] = self.csv_quotechar
            if self.csv_escapechar:
                csv_kwargs["escapechar"] = self.csv_escapechar
            if self.csv_encoding:
                csv_kwargs["encoding"] = self.csv_encoding
            if self.csv_null_value is not None:
                csv_kwargs["na_rep"] = self.csv_null_value
            terminator = _resolve_line_terminator(self.csv_line_terminator)
            if terminator is not None:
                csv_kwargs["lineterminator"] = terminator
            df.to_csv(uri, compression=self.sink_compression, **csv_kwargs, **kwargs)
        elif self.sink_format == "jsonl":
            df.to_json(uri, orient="records", lines=True, date_format="iso", compression=self.sink_compression, **kwargs)
        elif self.sink_format == "json":
            df.to_json(uri, orient="records", date_format="iso", compression=self.sink_compression, **kwargs)
        else:
            df.to_parquet(uri, compression=self.sink_compression, **kwargs)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        partitions_def = None
        if self.partition_type:
            if not self.partition_start:
                raise ValueError("partition_start is required when partition_type is set.")
            partitions_def = {
                "daily": dg.DailyPartitionsDefinition,
                "weekly": dg.WeeklyPartitionsDefinition,
                "monthly": dg.MonthlyPartitionsDefinition,
                "hourly": dg.HourlyPartitionsDefinition,
            }[self.partition_type](start_date=self.partition_start)
        cfg = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_key),
            group_name=self.group_name,
            description=self.description or "Salesforce SOQL query to a file",
            owners=self.owners or [],
            kinds=set(self.kinds or ["salesforce", self.sink_format]),
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            partitions_def=partitions_def,
            required_resource_keys=set() if self.dry_run else {self.resource_key},
        )
        def salesforce_to_file(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            subs: Dict[str, str] = {}
            if context.has_partition_key:
                window = context.partition_time_window
                subs = {
                    "partition_key": context.partition_key,
                    "partition_start": window.start.isoformat(),
                    "partition_end": window.end.isoformat(),
                }
            query, uri = cfg.soql_query, cfg.sink_path
            for k, v in subs.items():
                query = query.replace("{" + k + "}", v)
                uri = uri.replace("{" + k + "}", v)
            md: Dict[str, Any] = {"sink_path": dg.MetadataValue.text(uri), "soql_query": dg.MetadataValue.text(query[:2000])}
            if cfg.dry_run:
                context.log.info(f"[DRY RUN] would run SOQL ({cfg.read_mode}) and write {cfg.sink_format} to {uri}: {query}")
                return dg.MaterializeResult(metadata={**md, "dry_run": dg.MetadataValue.bool(True)})
            sf = getattr(context.resources, cfg.resource_key)
            if cfg.read_mode == "bulk":
                records = list(sf.bulk_query(query, include_deleted=cfg.include_deleted))
            else:
                records = list(sf.soql(query, include_deleted=cfg.include_deleted))
            df = records_to_frame(records, cfg.columns)
            if cfg.column_mapping:
                df = df.rename(columns=cfg.column_mapping)
            cfg._write(df, uri)
            context.log.info(f"Wrote {len(df)} row(s) to {uri}")
            md["dagster/row_count"] = dg.MetadataValue.int(len(df))
            md["columns"] = dg.MetadataValue.json(list(df.columns))
            return dg.MaterializeResult(metadata=md)

        return dg.Definitions(assets=[salesforce_to_file])
