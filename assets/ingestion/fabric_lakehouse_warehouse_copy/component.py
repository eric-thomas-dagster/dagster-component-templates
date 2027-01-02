"""Fabric Lakehouse table <-> SQL / Warehouse table copy, as one asset.

The Fabric Copy activity's `LakehouseTableSource` -> `DataWarehouseSink` (and `SqlSource` /
`DataWarehouseSource` -> `LakehouseTableSink`): a Delta table on OneLake is read or written with
`deltalake` (delta-rs), the SQL side through SQLAlchemy (a Fabric Warehouse / SQL endpoint via
mssql+pyodbc, Azure SQL, Postgres, ...; the URL comes from an env var).

direction: lakehouse_to_sql | sql_to_lakehouse. table_option: auto_create (the Copy activity's
`tableOption: autoCreate`: create the target when it is missing) | none (the target must exist).
write_mode: append | overwrite. dry_run reads and writes nothing.
"""
import os
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator


_ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"


def _onelake_table_uri(workspace: str, lakehouse: str, table: str, schema: Optional[str] = None) -> str:
    """abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Tables/[<schema>/]<table>.
    `workspace` is the workspace id or name; `lakehouse` the lakehouse name (with or without '.Lakehouse')
    or its item id."""
    lh = lakehouse if lakehouse.endswith(".Lakehouse") or _looks_like_guid(lakehouse) else f"{lakehouse}.Lakehouse"
    sub = f"{schema}/{table}" if schema else table
    return f"abfss://{workspace}@{_ONELAKE_HOST}/{lh}/Tables/{sub}"


def _looks_like_guid(value: str) -> bool:
    import re
    return bool(re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", value or ""))


def _delta_storage_options(component, uri: str) -> Dict[str, str]:
    """delta-rs (object_store) Azure options: a service principal from env vars, else the az CLI login
    (use_azure_cli), else an azure-identity DefaultAzureCredential token (use_azure_identity), else
    object_store's own default chain (environment, managed identity). Local paths get none."""
    if "://" not in uri or uri.lower().startswith("file://"):
        return {}
    opts: Dict[str, str] = {}
    if _ONELAKE_HOST in uri:
        opts["use_fabric_endpoint"] = "true"
    tenant = os.environ.get(component.tenant_id_env_var) if component.tenant_id_env_var else None
    client = os.environ.get(component.client_id_env_var) if component.client_id_env_var else None
    secret = os.environ.get(component.client_secret_env_var) if component.client_secret_env_var else None
    if tenant and client and secret:
        opts.update({"azure_tenant_id": tenant, "azure_client_id": client, "azure_client_secret": secret})
    elif component.use_azure_cli:
        opts["use_azure_cli"] = "true"
    elif component.use_azure_identity:
        try:
            from azure.identity import DefaultAzureCredential
        except ImportError as e:  # pragma: no cover - only without the package
            raise ImportError("use_azure_identity needs azure-identity: pip install azure-identity") from e
        opts["bearer_token"] = DefaultAzureCredential().get_token("https://storage.azure.com/.default").token
    return opts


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


def _sql_engine(url_env_var: str):
    from sqlalchemy import create_engine
    url = os.environ.get(url_env_var)
    if not url:
        raise ValueError(f"database_url_env_var {url_env_var!r} is unset or empty.")
    return create_engine(url)


def _qualified(table: str, schema: Optional[str]) -> str:
    return f"{schema}.{table}" if schema else table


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


class FabricLakehouseWarehouseCopyComponent(dg.Component, dg.Model, dg.Resolvable):
    """Copy a Fabric Lakehouse (Delta) table to a SQL / Warehouse table, or back, as one asset.

    ```yaml
    type: dagster_community_components.FabricLakehouseWarehouseCopyComponent
    attributes:
      asset_key: fabric/sales_to_warehouse
      direction: lakehouse_to_sql
      workspace: 9b5c1a2e-0d4f-4c3b-8a7e-1f2d3c4b5a60
      lakehouse: SalesLakehouse
      lakehouse_table: sales
      database_url_env_var: FABRIC_WAREHOUSE_URL
      sql_schema: dbo
      sql_table: sales
      table_option: auto_create
    ```
    """

    asset_key: str = Field(description="Dagster asset key ('/' for a key path).")
    direction: Literal["lakehouse_to_sql", "sql_to_lakehouse"] = Field(
        description="lakehouse_to_sql: read the Lakehouse Delta table, write the SQL table. sql_to_lakehouse: the reverse."
    )
    lakehouse_table_path: Optional[str] = Field(
        default=None,
        description="Full URI of the Delta table (abfss://<ws>@onelake.dfs.fabric.microsoft.com/<lh>.Lakehouse/Tables/<t>, any delta-rs URI, or a local folder). Set this OR workspace + lakehouse + lakehouse_table.",
    )
    workspace: Optional[str] = Field(default=None, description="Fabric workspace id (or name), for the OneLake URI.")
    lakehouse: Optional[str] = Field(default=None, description="Lakehouse name (with or without '.Lakehouse') or item id.")
    lakehouse_table: Optional[str] = Field(default=None, description="Lakehouse table name (under Tables/).")
    lakehouse_schema: Optional[str] = Field(default=None, description="Schema of a schema-enabled Lakehouse (Tables/<schema>/<table>). Unset: no schema folder.")
    lakehouse_columns: Optional[List[str]] = Field(default=None, description="lakehouse_to_sql only: columns read from the Delta table (default all).")
    database_url_env_var: str = Field(
        description="Env var holding the SQLAlchemy URL of the SQL side (e.g. mssql+pyodbc://...Fabric Warehouse SQL endpoint..., Azure SQL, Postgres).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    sql_table: Optional[str] = Field(default=None, description="SQL table: the sink (lakehouse_to_sql) or the source (sql_to_lakehouse, unless sql_query).")
    sql_schema: Optional[str] = Field(default=None, description="SQL schema of sql_table (e.g. dbo).")
    sql_query: Optional[str] = Field(default=None, description="sql_to_lakehouse only: a query read instead of sql_table (Fabric sqlReaderQuery).")
    pre_copy_script: Optional[str] = Field(default=None, description="lakehouse_to_sql only: SQL run on the sink before the rows are written, in the same transaction (Fabric DataWarehouseSink preCopyScript).")
    table_option: Literal["auto_create", "none"] = Field(
        default="auto_create",
        description="auto_create (default; Fabric tableOption autoCreate): create the target table when it is missing, from the source's columns. none: the target must already exist (the copy fails otherwise).",
    )
    write_mode: Literal["append", "overwrite"] = Field(
        default="append",
        description="append (default): add the rows. overwrite: replace the target's rows (SQL: DELETE then INSERT in one transaction, the table and its schema are kept; Lakehouse: a Delta overwrite, the schema follows the source).",
    )
    chunk_size: Optional[int] = Field(default=None, description="lakehouse_to_sql only: rows per INSERT batch (pandas to_sql chunksize).")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Fabric Lakehouse connection in this project (a fabric_lakehouse_resource component). It fills in whichever of these are left empty: tenant_id_env_var, client_id_env_var, client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    tenant_id_env_var: Optional[str] = Field(default=None, description="Env var with the Entra ID tenant id (service principal for OneLake), with the two below.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Env var with the service principal's client id.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var with the service principal's client secret.", json_schema_extra={"ui:widget": "env_var"})
    use_azure_cli: bool = Field(default=False, description="No service principal: use the az CLI login for OneLake.")
    use_azure_identity: bool = Field(default=False, description="No service principal: take a storage token from azure-identity's DefaultAzureCredential (managed identity, workload identity, ...). With neither flag, delta-rs's own default credential chain runs.")
    dry_run: bool = Field(default=False, description="Log what would be copied and touch neither side.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys (lineage only).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default fabric, delta, sql).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'))

    @model_validator(mode="after")
    def _validate(self):
        named = [self.workspace, self.lakehouse, self.lakehouse_table]
        if bool(self.lakehouse_table_path) == any(named):
            raise ValueError("FabricLakehouseWarehouseCopyComponent: set lakehouse_table_path OR workspace + lakehouse + lakehouse_table.")
        if any(named) and not all(named):
            raise ValueError("FabricLakehouseWarehouseCopyComponent: workspace, lakehouse and lakehouse_table go together.")
        if self.direction == "lakehouse_to_sql":
            if not self.sql_table:
                raise ValueError("FabricLakehouseWarehouseCopyComponent: lakehouse_to_sql needs sql_table.")
            if self.sql_query:
                raise ValueError("FabricLakehouseWarehouseCopyComponent: sql_query is for sql_to_lakehouse.")
        else:
            if bool(self.sql_table) == bool(self.sql_query):
                raise ValueError("FabricLakehouseWarehouseCopyComponent: sql_to_lakehouse needs exactly one of sql_table or sql_query.")
            for name in ("pre_copy_script", "chunk_size", "lakehouse_columns"):
                if getattr(self, name):
                    raise ValueError(f"FabricLakehouseWarehouseCopyComponent: {name} is for lakehouse_to_sql.")
        return self

    def lakehouse_uri(self) -> str:
        if self.lakehouse_table_path:
            return self.lakehouse_table_path
        return _onelake_table_uri(self.workspace, self.lakehouse, self.lakehouse_table, self.lakehouse_schema)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Fabric Lakehouse <-> Warehouse Copy", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"tenant_id_env_var": "tenant_id_env_var", "client_id_env_var": "client_id_env_var", "client_secret_env_var": "client_secret_env_var"})
        component = self
        uri = self.lakehouse_uri()
        sql_name = _qualified(self.sql_table, self.sql_schema) if self.sql_table else "(query)"
        src, dst = (uri, sql_name) if self.direction == "lakehouse_to_sql" else (sql_name, uri)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_key),
            description=self.description or f"Copy {src} -> {dst}",
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            owners=self.owners or None,
            kinds=set(self.kinds or ["fabric", "delta", "sql"]),
        )
        def _copy(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            md: Dict[str, Any] = {
                "direction": dg.MetadataValue.text(component.direction),
                "lakehouse_table": dg.MetadataValue.text(uri),
                "sql_table": dg.MetadataValue.text(sql_name),
                "write_mode": dg.MetadataValue.text(component.write_mode),
            }
            if component.dry_run:
                context.log.info(f"[dry_run] would copy {src} -> {dst} ({component.write_mode}, table_option={component.table_option})")
                return dg.MaterializeResult(metadata={**md, "dry_run": dg.MetadataValue.bool(True)})
            if component.direction == "lakehouse_to_sql":
                result = _lakehouse_to_sql(context, component, uri)
            else:
                result = _sql_to_lakehouse(context, component, uri)
            md.update({k: (dg.MetadataValue.int(v) if isinstance(v, int) and not isinstance(v, bool) else dg.MetadataValue.bool(v) if isinstance(v, bool) else dg.MetadataValue.text(str(v))) for k, v in result.items()})
            md["dry_run"] = dg.MetadataValue.bool(False)
            return dg.MaterializeResult(metadata=md)

        return dg.Definitions(assets=[_copy])


def _lakehouse_to_sql(context, component, uri: str) -> Dict[str, Any]:
    try:
        from deltalake import DeltaTable
    except ImportError as e:
        raise ImportError("deltalake required: pip install deltalake") from e
    from sqlalchemy import inspect, text

    df = DeltaTable(uri, storage_options=_delta_storage_options(component, uri) or None).to_pandas(
        columns=component.lakehouse_columns or None
    )
    context.log.info(f"Read {len(df)} rows from {uri}")
    engine = _sql_engine(component.database_url_env_var)
    existed = inspect(engine).has_table(component.sql_table, schema=component.sql_schema)
    if not existed and component.table_option == "none":
        raise ValueError(f"table_option='none': SQL table {_qualified(component.sql_table, component.sql_schema)} does not exist.")
    with engine.begin() as conn:
        if component.pre_copy_script:
            conn.execute(text(component.pre_copy_script))
        deleted = 0
        if existed and component.write_mode == "overwrite":
            quote = engine.dialect.identifier_preparer.quote
            name = quote(component.sql_table) if not component.sql_schema else f"{quote(component.sql_schema)}.{quote(component.sql_table)}"
            deleted = conn.execute(text(f"DELETE FROM {name}")).rowcount or 0
        df.to_sql(component.sql_table, conn, schema=component.sql_schema, if_exists="append", index=False,
                  **_table_write_options(engine, df, component.chunk_size))
    context.log.info(f"Wrote {len(df)} rows to {_qualified(component.sql_table, component.sql_schema)}")
    return {"rows_copied": len(df), "table_created": not existed, "rows_deleted": deleted}


def _sql_to_lakehouse(context, component, uri: str) -> Dict[str, Any]:
    import pandas as pd
    try:
        from deltalake import DeltaTable, write_deltalake
    except ImportError as e:
        raise ImportError("deltalake required: pip install deltalake") from e

    engine = _sql_engine(component.database_url_env_var)
    if component.sql_query:
        sql = component.sql_query
    else:
        quote = engine.dialect.identifier_preparer.quote
        sql = f"SELECT * FROM {quote(component.sql_schema) + '.' if component.sql_schema else ''}{quote(component.sql_table)}"
    from sqlalchemy import text
    with engine.connect() as conn:
        df = pd.read_sql(text(sql), conn)
    context.log.info(f"Read {len(df)} rows from SQL")
    so = _delta_storage_options(component, uri) or None
    existed = DeltaTable.is_deltatable(uri, storage_options=so)
    if not existed and component.table_option == "none":
        raise ValueError(f"table_option='none': Lakehouse table {uri} does not exist.")
    if df.empty and not existed:
        context.log.info("No rows and no target table: nothing to create.")
        return {"rows_copied": 0, "table_created": False}
    if not existed and "://" not in uri:
        os.makedirs(uri, exist_ok=True)
    kwargs: Dict[str, Any] = {"mode": component.write_mode, "storage_options": so}
    if component.write_mode == "overwrite":
        kwargs["schema_mode"] = "overwrite"
    write_deltalake(uri, df, **kwargs)
    context.log.info(f"Wrote {len(df)} rows to {uri}")
    return {"rows_copied": len(df), "table_created": not existed}
