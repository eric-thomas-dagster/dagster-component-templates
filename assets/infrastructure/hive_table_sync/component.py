"""HiveTableSyncComponent.

Keeps a Hive external table in step with the DataFrame written under it -- what StreamSets' Hive
Metadata processor and Hive Metastore destination do together. Given the upstream DataFrame, a
database and table, its partition columns, storage format and location, it connects to HiveServer2
(PyHive or impyla, the same connection fields as hive_query_asset) and:

1. creates the table (`CREATE EXTERNAL TABLE`) when it does not exist;
2. compares `DESCRIBE` with the frame and adds the frame's new columns
   (`ALTER TABLE ... ADD COLUMNS`, Hive types mapped from the dtypes);
3. registers each partition value in the frame that the table does not have yet
   (`ALTER TABLE ... ADD IF NOT EXISTS PARTITION (...) LOCATION '...'`).

`dry_run` reads the table's state but only logs the DDL. The asset returns the upstream DataFrame
unchanged, so it can sit before the write (the sink reads this asset) or after it (`deps` on the sink).
"""
import datetime as _dt
import decimal as _decimal
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import unquote

import dagster as dg
from pydantic import Field

_AUTH_MODES = ("NONE", "NOSASL", "LDAP", "KERBEROS", "CUSTOM")
# impyla's auth_mechanism names for HiveServer2's modes (NONE = SASL PLAIN, HiveServer2's default).
_IMPYLA_AUTH = {"NONE": "PLAIN", "NOSASL": "NOSASL", "LDAP": "LDAP", "KERBEROS": "GSSAPI", "CUSTOM": "PLAIN"}
_STORAGE_FORMATS = ("PARQUET", "AVRO", "ORC", "TEXTFILE", "SEQUENCEFILE", "RCFILE", "JSONFILE")
_INT_TYPES = ("TINYINT", "SMALLINT", "INT", "BIGINT")


def _connect(component, password: Optional[str]):
    """Same connection as hive_query_asset: PyHive (default) or impyla, imported lazily."""
    username = component.username
    if component.driver == "impyla":
        from impala.dbapi import connect

        kwargs: Dict[str, Any] = {
            "host": component.host,
            "port": component.port,
            "database": component.database,
            "auth_mechanism": _IMPYLA_AUTH[component.auth],
            "use_ssl": component.use_ssl,
        }
        if username:
            kwargs["user"] = username
        if password:
            kwargs["password"] = password
        if component.auth == "KERBEROS":
            kwargs["kerberos_service_name"] = component.kerberos_service_name
        return connect(**kwargs)

    from pyhive import hive

    kwargs = {"host": component.host, "port": component.port, "database": component.database, "auth": component.auth}
    if username:
        kwargs["username"] = username
    if password and component.auth in ("LDAP", "CUSTOM"):
        kwargs["password"] = password
    if component.auth == "KERBEROS":
        kwargs["kerberos_service_name"] = component.kerberos_service_name
    return hive.Connection(**kwargs)


def _ident(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


def _literal(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _decimal_type(values) -> str:
    precision, scale = 1, 0
    for v in values:
        if not isinstance(v, _decimal.Decimal) or not v.is_finite():
            continue
        sign, digits, exp = v.as_tuple()
        s = max(0, -exp)
        int_digits = max(len(digits) + exp, 1) if exp < 0 else len(digits) + exp
        scale = max(scale, s)
        precision = max(precision, int_digits + scale, s)
    precision = min(max(precision, scale, 1), 38)
    return f"DECIMAL({precision},{min(scale, precision)})"


def hive_type(series) -> str:
    """pandas dtype (and, for object columns, the values) -> Hive column type."""
    import pandas as pd
    from pandas.api import types as pt

    dtype = series.dtype
    if pt.is_bool_dtype(dtype):
        return "BOOLEAN"
    if pt.is_integer_dtype(dtype):
        name = str(dtype).lower()
        return {
            "int8": "TINYINT", "int16": "SMALLINT", "int32": "INT", "int64": "BIGINT",
            "uint8": "SMALLINT", "uint16": "INT", "uint32": "BIGINT", "uint64": "DECIMAL(20,0)",
        }.get(name, "BIGINT")
    if pt.is_float_dtype(dtype):
        return "FLOAT" if str(dtype).lower() in ("float32", "float16") else "DOUBLE"
    if pt.is_datetime64_any_dtype(dtype):
        return "TIMESTAMP"
    non_null = series.dropna()
    if len(non_null) == 0:
        return "STRING"
    sample = non_null.iloc[0]
    if isinstance(sample, _decimal.Decimal):
        return _decimal_type(non_null)
    if isinstance(sample, pd.Timestamp) or isinstance(sample, _dt.datetime):
        return "TIMESTAMP"
    if isinstance(sample, _dt.date):
        return "DATE"
    if isinstance(sample, (bytes, bytearray)):
        return "BINARY"
    if isinstance(sample, bool):
        return "BOOLEAN"
    return "STRING"


def _partition_value(v) -> str:
    """The text a partition value is registered under: str(value), as dataframe_to_parquet's
    `{row.<column>}` directories use, so the two line up."""
    return str(v)


def _parse_describe(rows) -> List[str]:
    """DESCRIBE rows -> data column names (lowercase). Stops at the '# Partition Information'
    section, so partition columns (listed again there) are not counted as data columns."""
    cols = []
    for r in rows:
        name = (str(r[0]) if r and r[0] is not None else "").strip()
        if not name or name.startswith("#"):
            break
        cols.append(name.lower())
    return cols


def _parse_show_partitions(rows) -> List[Tuple[str, ...]]:
    """SHOW PARTITIONS rows ('dt=2026-12-14/region=us', Hive's escaping) -> value tuples."""
    out = []
    for r in rows:
        spec = str(r[0])
        out.append(tuple(unquote(part.split("=", 1)[1]) if "=" in part else unquote(part) for part in spec.split("/")))
    return out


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


class HiveTableSyncComponent(dg.Component, dg.Model, dg.Resolvable):
    """Create a Hive external table, add the frame's new columns and register its new partitions.

    ```yaml
    type: dagster_community_components.HiveTableSyncComponent
    attributes:
      asset_name: orders_hive_sync
      upstream_asset_key: orders_clean
      host: hive.internal
      database: sales
      table: orders
      partition_columns: [dt]
      storage_format: PARQUET
      location: hdfs://namenode:8020/warehouse/sales.db/orders
    ```
    """

    asset_name: str = Field(description="Dagster asset key. The asset returns the upstream DataFrame unchanged.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame whose columns and partition values the table must hold.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Apache Hive login in this project (a service_login_resource component). It fills in whichever of these are left empty: host, username, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    host: Optional[str] = Field(default=None, description="HiveServer2 host name.")
    port: int = Field(default=10000, description="HiveServer2 Thrift port.")
    database: str = Field(default="default", description="Database of the table (also the session's database).")
    table: str = Field(description="Table name.")
    partition_columns: List[str] = Field(
        default_factory=list,
        description=(
            "Frame columns the table is partitioned by, in order (Hive's PARTITIONED BY). They are not "
            "data columns of the table. Each distinct combination in the frame is registered as a "
            "partition. Default: unpartitioned."
        ),
    )
    storage_format: str = Field(
        default="PARQUET",
        description="STORED AS for a created table: PARQUET (default), AVRO, ORC, TEXTFILE, SEQUENCEFILE, RCFILE or JSONFILE.",
    )
    location: str = Field(
        description=(
            "Table root directory, e.g. hdfs://namenode:8020/warehouse/sales.db/orders: the created table's "
            "LOCATION and the base of each partition's default location."
        ),
    )
    partition_location: Optional[str] = Field(
        default=None,
        description=(
            "Where each partition's files are, with `{row.<column>}` for its values, e.g. "
            "'hdfs://nn:8020/warehouse/orders/{row.dt}' -- write the same path dataframe_to_parquet's "
            "file_path directory uses. Default: Hive's layout under location, "
            "'<location>/<col>=<value>/...'."
        ),
    )
    column_types: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Hive types for named columns, overriding the dtype mapping (e.g. {amount: 'DECIMAL(18,2)', "
            "dt: DATE}). Mapping: int8/16/32/64 -> TINYINT/SMALLINT/INT/BIGINT, float32 -> FLOAT, float64 -> "
            "DOUBLE, bool -> BOOLEAN, datetime -> TIMESTAMP, Decimal -> DECIMAL(p,s), date -> DATE, bytes -> "
            "BINARY, else STRING; partition columns are integer types or STRING."
        ),
    )
    table_properties: Optional[Dict[str, str]] = Field(
        default=None,
        description="TBLPROPERTIES for a created table, e.g. {'parquet.compression': 'SNAPPY'}.",
    )
    create_table: bool = Field(default=True, description="Create the table when it is missing. False fails the run instead.")
    add_columns: bool = Field(default=True, description="Add the frame's columns the table lacks. False logs them as a warning and adds nothing.")
    add_partitions: bool = Field(default=True, description="Register the frame's partition values the table lacks.")
    dry_run: bool = Field(
        default=False,
        description=(
            "Read the table's state (SHOW TABLES / DESCRIBE / SHOW PARTITIONS) but only log the DDL it would "
            "run, and record it in the metadata. Default false runs it."
        ),
    )

    auth: str = Field(default="NONE", description="HiveServer2 authentication: NONE (SASL plain, the default), NOSASL, LDAP, KERBEROS or CUSTOM.")
    username: Optional[str] = Field(default=None, description="User name (LDAP/CUSTOM login, or the user the session runs as).")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the password (LDAP/CUSTOM auth).", json_schema_extra={"ui:widget": "env_var"})
    kerberos_service_name: str = Field(default="hive", description="Kerberos service name of HiveServer2 (auth KERBEROS; needs a valid ticket in the environment).")
    driver: str = Field(default="pyhive", description="Client library: 'pyhive' (pip install 'pyhive[hive]') or 'impyla' (pip install impyla).")
    use_ssl: bool = Field(default=False, description="Connect over TLS (impyla driver).")

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys, e.g. the sink that writes the files when this runs after it.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Hive Table Sync", editable=True)

    def plan(self, df, table_exists: bool, existing_columns: List[str], existing_partitions: List[Tuple[str, ...]], log=None) -> Dict[str, Any]:
        """The DDL needed to bring the table in line with `df`, given its current state."""
        overrides = {str(k).lower(): v for k, v in (self.column_types or {}).items()}
        partition_cols = list(self.partition_columns or [])
        missing_parts = [c for c in partition_cols if c not in df.columns]
        if missing_parts:
            raise dg.Failure(description=f"hive_table_sync: partition_columns {missing_parts} are not columns of the DataFrame.")
        part_lower = {c.lower() for c in partition_cols}
        data_cols = [c for c in df.columns if str(c).lower() not in part_lower]

        def _type(col, partition=False):
            if str(col).lower() in overrides:
                return overrides[str(col).lower()]
            t = hive_type(df[col])
            if partition and t not in _INT_TYPES:
                return "STRING"
            return t

        fqtn = f"{_ident(self.database)}.{_ident(self.table)}"
        statements: List[str] = []
        added_columns: List[str] = []
        created = False
        if not table_exists:
            if not self.create_table:
                raise dg.Failure(description=f"hive_table_sync: table {self.database}.{self.table} does not exist and create_table is false.")
            cols_sql = ", ".join(f"{_ident(c)} {_type(c)}" for c in data_cols)
            sql = f"CREATE EXTERNAL TABLE IF NOT EXISTS {fqtn} ({cols_sql})"
            if partition_cols:
                sql += " PARTITIONED BY (" + ", ".join(f"{_ident(c)} {_type(c, True)}" for c in partition_cols) + ")"
            sql += f" STORED AS {self.storage_format.upper()} LOCATION {_literal(self.location)}"
            if self.table_properties:
                sql += " TBLPROPERTIES (" + ", ".join(f"{_literal(k)}={_literal(v)}" for k, v in self.table_properties.items()) + ")"
            statements.append(sql)
            created = True
        else:
            have = {c.lower() for c in existing_columns}
            new_cols = [c for c in data_cols if str(c).lower() not in have]
            if new_cols and self.add_columns:
                statements.append(
                    f"ALTER TABLE {fqtn} ADD COLUMNS (" + ", ".join(f"{_ident(c)} {_type(c)}" for c in new_cols) + ")"
                )
                added_columns = [str(c) for c in new_cols]
            elif new_cols and log is not None:
                log.warning(f"hive_table_sync: columns {new_cols} are not in {self.database}.{self.table}; add_columns is false, so they were not added.")

        added_partitions: List[Dict[str, str]] = []
        if partition_cols and self.add_partitions:
            have_parts = {tuple(p) for p in existing_partitions}
            combos = df[partition_cols].drop_duplicates()
            null_rows = combos.isna().any(axis=1)
            if null_rows.any() and log is not None:
                log.warning("hive_table_sync: rows with a null partition value are not registered (Hive puts them in __HIVE_DEFAULT_PARTITION__).")
            seen = set()
            for _, row in combos[~null_rows].iterrows():
                values = tuple(_partition_value(row[c]) for c in partition_cols)
                if values in have_parts or values in seen:
                    continue
                seen.add(values)
                if self.partition_location:
                    loc = self.partition_location
                    for c, v in zip(partition_cols, values):
                        loc = loc.replace("{row." + c + "}", v)
                    leftover = re.findall(r"\{row\.([^}]+)\}", loc)
                    if leftover:
                        raise dg.Failure(description=f"hive_table_sync: partition_location names {leftover}, which are not partition_columns.")
                else:
                    loc = self.location.rstrip("/") + "/" + "/".join(f"{c}={v}" for c, v in zip(partition_cols, values))
                spec = ", ".join(f"{_ident(c)}={_literal(v)}" for c, v in zip(partition_cols, values))
                statements.append(f"ALTER TABLE {fqtn} ADD IF NOT EXISTS PARTITION ({spec}) LOCATION {_literal(loc)}")
                added_partitions.append({**dict(zip(partition_cols, values)), "location": loc})
        return {"statements": statements, "created": created, "added_columns": added_columns, "added_partitions": added_partitions}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"host": "base_url", "username": "$username_env_var", "password_env_var": "password_env_var"}, required=["host"], service="Apache Hive")
        component = self
        if component.auth not in _AUTH_MODES:
            raise ValueError(f"hive_table_sync: auth must be one of {_AUTH_MODES}, got {component.auth!r}")
        if component.driver not in ("pyhive", "impyla"):
            raise ValueError(f"hive_table_sync: driver must be 'pyhive' or 'impyla', got {component.driver!r}")
        if component.storage_format.upper() not in _STORAGE_FORMATS:
            raise ValueError(f"hive_table_sync: storage_format must be one of {_STORAGE_FORMATS}, got {component.storage_format!r}")

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(component.upstream_asset_key))},
            group_name=component.group_name,
            description=component.description or f"Keeps Hive table {component.database}.{component.table} in step with the upstream DataFrame.",
            deps=[dg.AssetKey.from_user_string(d) for d in (component.deps or [])],
            kinds={"hive"},
        )
        def _hive_table_sync(context: dg.AssetExecutionContext, upstream):
            import os

            import pandas as pd

            df = upstream
            if isinstance(df, dict):
                frames = [v for v in df.values() if isinstance(v, pd.DataFrame)]
                df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

            password = None
            if component.password_env_var:
                password = os.environ.get(component.password_env_var)
                if password is None:
                    raise dg.Failure(description=f"Env var {component.password_env_var!r} (password_env_var) is not set.")

            conn = _connect(component, password)
            try:
                cursor = conn.cursor()

                def _query(sql):
                    context.log.info(sql)
                    cursor.execute(sql)
                    return list(cursor.fetchall() or [])

                tables = _query(f"SHOW TABLES IN {_ident(component.database)} LIKE {_literal(component.table)}")
                exists = any(str(r[-1]).lower() == component.table.lower() for r in tables)
                existing_columns: List[str] = []
                existing_partitions: List[Tuple[str, ...]] = []
                fqtn = f"{_ident(component.database)}.{_ident(component.table)}"
                if exists:
                    existing_columns = _parse_describe(_query(f"DESCRIBE {fqtn}"))
                    if component.partition_columns and component.add_partitions:
                        existing_partitions = _parse_show_partitions(_query(f"SHOW PARTITIONS {fqtn}"))

                plan = component.plan(df, exists, existing_columns, existing_partitions, log=context.log)
                for i, sql in enumerate(plan["statements"], 1):
                    if component.dry_run:
                        context.log.info(f"[dry_run] would run: {sql}")
                        continue
                    context.log.info(f"[{i}/{len(plan['statements'])}] {sql}")
                    try:
                        cursor.execute(sql)
                    except Exception as exc:  # noqa: BLE001 -- surface which statement failed
                        raise dg.Failure(description=f"Hive statement {i} of {len(plan['statements'])} failed: {exc}\n{sql[:2000]}") from exc
                try:
                    cursor.close()
                except Exception:  # noqa: BLE001
                    pass
            finally:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass

            metadata = {
                "table": dg.MetadataValue.text(f"{component.database}.{component.table}"),
                "created": dg.MetadataValue.bool(plan["created"]),
                "columns_added": dg.MetadataValue.json(plan["added_columns"]),
                "partitions_added": dg.MetadataValue.int(len(plan["added_partitions"])),
                "statements": dg.MetadataValue.md("\n\n".join(f"```sql\n{s}\n```" for s in plan["statements"])[:20000] or "(none)"),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
                "dagster/row_count": dg.MetadataValue.int(len(df)),
            }
            return dg.Output(df, metadata=metadata)

        return dg.Definitions(assets=[_hive_table_sync])
