"""File to Database Asset Component.

Reads one flat file, or every file a glob matches, and writes the rows to a database table in
one step -- the SSIS Flat File source into an OLE DB destination. Local paths and fsspec URIs
(s3://, gs://, abfss://, sftp://, ...) both work; storage options come from env vars.
Shaped like sql_to_database_asset (same destination fields, column_mapping, if_exists, dry_run).
"""
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from dagster import AssetExecutionContext
from pydantic import Field, model_validator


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


# Windows code pages SSIS flat file connections name, mapped to Python codecs. Any other
# number n is read as codec "cp<n>".
_CODE_PAGES = {
    65001: "utf-8",
    1200: "utf-16-le",
    1201: "utf-16-be",
    12000: "utf-32-le",
    20127: "ascii",
    28591: "latin-1",
    28605: "iso8859-15",
}


def resolve_encoding(encoding: Optional[str], code_page: Optional[int]) -> str:
    """code_page (a Windows code page number, e.g. 1252 or 65001) wins over encoding."""
    if code_page is not None:
        return _CODE_PAGES.get(int(code_page), f"cp{int(code_page)}")
    return encoding or "utf-8"


def _apply_column_mapping(df, column_mapping, mode):
    """rename_and_keep_all (default): rename matching columns, pass every other column
    through unchanged. mapped_only: rename, then drop every column NOT named in
    column_mapping -- an explicit allow-list (SSIS destination column mappings)."""
    if not column_mapping:
        return df
    df = df.rename(columns=column_mapping)
    if mode == "mapped_only":
        keep = [c for c in column_mapping.values() if c in df.columns]
        df = df[keep]
    return df


def build_read_kwargs(
    *,
    delimiter: str,
    text_qualifier: Optional[str],
    encoding: str,
    header_row: bool,
    column_names: Optional[List[str]],
    header_rows_to_skip: int,
    data_rows_to_skip: int,
    dtype: Optional[Dict[str, str]],
    null_values: Optional[List[str]],
) -> Dict[str, Any]:
    """pandas.read_csv keyword arguments for the flat file settings."""
    import csv

    kw: Dict[str, Any] = {"sep": delimiter, "encoding": encoding}
    if text_qualifier:
        kw["quotechar"] = text_qualifier
        kw["quoting"] = csv.QUOTE_MINIMAL
    else:
        kw["quoting"] = csv.QUOTE_NONE
    h, d = int(header_rows_to_skip or 0), int(data_rows_to_skip or 0)
    if header_row:
        kw["header"] = 0
        skip = list(range(h)) + list(range(h + 1, h + 1 + d))
    else:
        kw["header"] = None
        skip = list(range(h + d))
    if skip:
        kw["skiprows"] = skip
    if column_names:
        kw["names"] = list(column_names)
        if header_row:
            kw["header"] = 0  # names replace the file's own header row
    if dtype:
        kw["dtype"] = dtype
    if null_values is not None:
        kw["na_values"] = list(null_values)
        kw["keep_default_na"] = False
    return kw


def list_files(file_path: str, storage_options: Dict[str, Any]) -> List[str]:
    """Every file `file_path` names (a path or a glob), sorted, as full URIs/paths."""
    import fsspec

    fs, _, paths = fsspec.get_fs_token_paths(file_path, storage_options=storage_options or None)
    paths = [p for p in paths if not fs.isdir(p)]
    protocol = fs.protocol[0] if isinstance(fs.protocol, (list, tuple)) else fs.protocol
    if "://" in file_path and protocol not in ("file", "local"):
        return sorted(f"{protocol}://{p}" if "://" not in p else p for p in paths)
    return sorted(paths)


# BEGIN nested cells (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _cells_as_text(df):
    """Nested values as JSON text: a table cell cannot hold an object or a list."""
    import json

    for i in range(len(df.columns)):
        if df.iloc[:, i].map(lambda v: isinstance(v, (dict, list))).any():
            df.isetitem(i, df.iloc[:, i].map(lambda v: json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else v))
    return df
# END nested cells


# BEGIN table-write options (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _table_write_options(engine, df, rows=1000):
    """How DataFrame.to_sql should write `df` to this database.

    Every value of a multi-row INSERT is a parameter, and databases take a limited number (SQL Server 2,100, and 1,000
    rows; SQLite and Postgres 32,766). On SQL Server pandas makes VARCHAR columns, which turn letters the server's code
    page lacks into '?', so text goes into NVARCHAR columns. ClickHouse makes no table without a table engine, and its
    columns take no empty values unless told to: a table that isn't there yet becomes a MergeTree of nullable columns."""
    mssql = engine.dialect.name == "mssql"
    if engine.dialect.name.startswith("clickhouse"):
        from sqlalchemy import DDL, event

        kinds = {"big_integer": "Int64", "integer": "Int32", "small_integer": "Int16", "float": "Float64", "boolean": "Bool",
                 "date": "Date32", "datetime": "DateTime64(6)", "TIMESTAMP": "DateTime64(6)"}

        def _clickhouse_table(conn, clause, many, one, *_):
            if getattr(clause, "__visit_name__", "") == "create_table" and getattr(clause.element, "engine", None) is None:
                names = conn.dialect.identifier_preparer
                columns = ", ".join(f"{names.quote_identifier(c.name)} Nullable({kinds.get(c.type.__visit_name__, 'String')})" for c in clause.element.columns)
                clause = DDL(f"CREATE TABLE {names.format_table(clause.element)} ({columns}) ENGINE = MergeTree ORDER BY tuple()".replace("%", "%%"))
            return clause, many, one

        event.listen(engine, "before_execute", _clickhouse_table, retval=True)
    rows = min(rows or 1000, 1000) if mssql else rows or 1000
    options = {"method": "multi", "chunksize": max(1, min(rows, (2000 if mssql else 30000) // max(1, len(df.columns))))}
    if mssql:
        from urllib.parse import unquote

        from sqlalchemy import NVARCHAR, VARCHAR
        from sqlalchemy.dialects.mssql import DATETIME2

        server = unquote(str(getattr(getattr(engine, "engine", engine), "url", ""))).lower()
        fabric = "datawarehouse.fabric.microsoft.com" in server or "datawarehouse.pbidedicated.windows.net" in server
        synapse = "sql.azuresynapse.net" in server
        text = [c for i, c in enumerate(df.columns) if df.iloc[:, i].map(lambda v: isinstance(v, str)).any()]
        # A Fabric warehouse has no NVARCHAR and no DATETIME; its VARCHAR holds every letter.
        options["dtype"] = {c: VARCHAR(None) if fabric else NVARCHAR(4000 if synapse else None) for c in text}
        if fabric:
            options["dtype"].update({c: DATETIME2(6) for i, c in enumerate(df.columns) if str(df.dtypes.iloc[i]).startswith("datetime64")})
        if synapse:  # takes one row per INSERT
            options["method"] = None
    return options
# END table-write options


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


class FileToDatabaseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Read a flat file (or a glob of them) and write the rows to a database table.

    Example:
        ```yaml
        type: dagster_community_components.FileToDatabaseAssetComponent
        attributes:
          asset_name: load_vendor_files
          file_path: /data/incoming/vendors_*.txt
          delimiter: "|"
          text_qualifier: '"'
          code_page: 1252
          destination_url_env_var: DW_URL
          destination_table: stg_vendors
          if_exists: append
        ```
    """

    asset_name: str = Field(description="Dagster asset name")
    file_path: str = Field(
        description=(
            "File path or glob (e.g. /data/in/orders_*.csv, s3://bucket/in/*.txt). Local paths and "
            "fsspec URIs both work; every matching file is read, in sorted order, and written in one load."
        )
    )
    storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "fsspec storage options read from env vars: {option: ENV_VAR_NAME}, e.g. "
            "{key: AWS_ACCESS_KEY_ID, secret: AWS_SECRET_ACCESS_KEY} for s3://, "
            "{account_name: AZ_ACCOUNT, account_key: AZ_KEY} for abfss://. Values never go in YAML."
        ),
    )
    file_format: Literal["delimited", "fixed_width"] = Field(
        default="delimited",
        description="delimited (default): delimiter-separated columns. fixed_width: columns of column_widths characters.",
    )
    delimiter: str = Field(default=",", description="Column delimiter for delimited files (e.g. ',', '|', '\\t').")
    text_qualifier: Optional[str] = Field(
        default='"',
        description="Character that quotes a value (SSIS text qualifier). Default '\"'. Set null for none.",
    )
    encoding: str = Field(default="utf-8", description="Python codec of the file (e.g. utf-8, utf-16, cp1252, latin-1).")
    code_page: Optional[int] = Field(
        default=None,
        description=(
            "Windows code page number of the file, as in an SSIS flat file connection (1252, 65001 = "
            "UTF-8, 1200 = UTF-16LE, 20127 = ASCII, 28591 = Latin-1). Overrides encoding when set."
        ),
    )
    header_row: bool = Field(
        default=True,
        description="The first row (after header_rows_to_skip) holds column names (SSIS 'Column names in the first data row').",
    )
    column_names: Optional[List[str]] = Field(
        default=None,
        description="Column names to use. Required when header_row is false; with header_row true they replace the file's names.",
    )
    header_rows_to_skip: int = Field(default=0, description="Rows to skip at the top of the file, before the header row (SSIS HeaderRowsToSkip).")
    data_rows_to_skip: int = Field(default=0, description="Data rows to skip after the header row (SSIS DataRowsToSkip).")
    column_widths: Optional[List[int]] = Field(
        default=None,
        description="file_format fixed_width only: width in characters of each column, in order.",
    )
    dtype: Optional[Dict[str, str]] = Field(
        default=None,
        description="Column types for reading, {column: pandas dtype} (e.g. {zip: str, amount: float64}).",
    )
    null_values: Optional[List[str]] = Field(
        default=None,
        description="Strings read as NULL (e.g. ['', 'NULL']). Unset: pandas' defaults.",
    )
    file_name_column: Optional[str] = Field(
        default=None,
        description="Add a column with this name holding each row's source file path (SSIS FileNameColumnName).",
    )
    if_no_files: Literal["fail", "skip"] = Field(
        default="fail",
        description="When file_path matches no file: fail (default) or skip (materialize with 0 rows, nothing written).",
    )
    destination_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var with destination SQLAlchemy database URL. Set this OR destination_resource_key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    destination_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Key of a registered SQL resource to use for the destination connection instead of "
            "destination_url_env_var. The resource must expose a connection_string property."
        ),
    )
    destination_table: str = Field(description="Destination table name")
    destination_schema: Optional[str] = Field(default=None, description="Destination schema name")
    if_exists: Literal["fail", "replace", "append"] = Field(default="append", description="fail, replace, or append")
    chunksize: int = Field(default=10000, description="Rows written per INSERT batch")
    column_mapping: Optional[Dict[str, str]] = Field(default=None, description="Rename columns: {file column: table column}")
    column_mapping_mode: Literal["rename_and_keep_all", "mapped_only"] = Field(
        default="rename_and_keep_all",
        description=(
            "rename_and_keep_all (default): column_mapping renames matching columns, every other column "
            "still passes through. mapped_only: write ONLY the columns named in column_mapping (renamed). "
            "No effect when column_mapping is unset."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the files file_path matches and the destination table, and read or write nothing "
            "(no database connection)."
        ),
    )
    group_name: Optional[str] = Field(default="ingestion", description="Asset group name")
    description: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Default ['file', 'sql'].")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null is treated as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _check(self):
        if self.file_format == "fixed_width" and not self.column_widths:
            raise ValueError("file_to_database_asset: file_format fixed_width needs column_widths.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="File To Database Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else dg.Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or f"{self.file_path} -> {self.destination_table}",
            group_name=self.group_name,
            kinds=set(self.kinds or ["file", "sql"]),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry_policy,
            required_resource_keys={self.destination_resource_key} if self.destination_resource_key else None,
        )
        def file_to_database_asset(context: AssetExecutionContext):
            import os

            qualified = f"{_self.destination_schema + '.' if _self.destination_schema else ''}{_self.destination_table}"
            storage_options = {k: _require_env(v) for k, v in (_self.storage_options_env_vars or {}).items()}
            encoding = resolve_encoding(_self.encoding, _self.code_page)

            if _self.dry_run:
                try:
                    files = list_files(_self.file_path, storage_options)
                except Exception as exc:  # listing needs credentials a dry run may not have
                    context.log.warning(f"[DRY RUN] could not list {_self.file_path!r}: {exc}")
                    files = []
                context.log.info(
                    f"[DRY RUN] would read {len(files)} file(s) matching {_self.file_path!r} "
                    f"(encoding={encoding}) and write to {qualified!r} (if_exists={_self.if_exists})"
                )
                return dg.MaterializeResult(metadata={
                    "file_path": _self.file_path,
                    "files": files,
                    "table": qualified,
                    "status": "dry_run — not executed",
                })

            import fsspec
            import pandas as pd

            files = list_files(_self.file_path, storage_options)
            if not files:
                if _self.if_no_files == "skip":
                    context.log.info(f"No file matches {_self.file_path!r}; nothing written (if_no_files=skip).")
                    return dg.MaterializeResult(metadata={"num_rows": 0, "num_files": 0, "table": qualified, "files": []})
                raise FileNotFoundError(f"file_to_database_asset: no file matches {_self.file_path!r}")

            kw = build_read_kwargs(
                delimiter=_self.delimiter, text_qualifier=_self.text_qualifier, encoding=encoding,
                header_row=_self.header_row, column_names=_self.column_names,
                header_rows_to_skip=_self.header_rows_to_skip, data_rows_to_skip=_self.data_rows_to_skip,
                dtype=_self.dtype, null_values=_self.null_values,
            )
            frames = []
            for path in files:
                with fsspec.open(path, "rb", **storage_options) as fh:
                    if _self.file_format == "fixed_width":
                        fkw = {k: v for k, v in kw.items() if k not in ("sep", "quoting", "quotechar")}
                        frame = pd.read_fwf(fh, widths=list(_self.column_widths), **fkw)
                    else:
                        frame = pd.read_csv(fh, **kw)
                if _self.file_name_column:
                    frame[_self.file_name_column] = path
                context.log.info(f"Read {len(frame)} rows from {path}")
                frames.append(frame)
            df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
            df = _apply_column_mapping(df, _self.column_mapping, _self.column_mapping_mode)

            from sqlalchemy import create_engine

            if _self.destination_resource_key:
                resource = getattr(context.resources, _self.destination_resource_key)
                url = getattr(resource, "connection_string", None)
                if not url:
                    raise ValueError(
                        f"Resource {_self.destination_resource_key!r} does not expose a 'connection_string' "
                        "property; use destination_url_env_var instead."
                    )
            elif _self.destination_url_env_var:
                url = _require_env(_self.destination_url_env_var)
            else:
                raise ValueError("file_to_database_asset: set destination_url_env_var or destination_resource_key.")
            engine = create_engine(url)
            try:
                _cells_as_text(df).to_sql(
                    _self.destination_table, con=engine, schema=_self.destination_schema,
                    if_exists=_self.if_exists, index=False, **_table_write_options(engine, df, _self.chunksize),
                )
            finally:
                engine.dispose()
            context.log.info(f"Wrote {len(df)} rows from {len(files)} file(s) to {qualified}")
            return dg.MaterializeResult(metadata={
                "num_rows": len(df),
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "num_files": len(files),
                "files": files,
                "columns": [str(c) for c in df.columns],
                "table": qualified,
                "encoding": encoding,
            })

        return dg.Definitions(assets=[file_to_database_asset])
