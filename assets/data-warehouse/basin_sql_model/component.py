"""Basin SQL Model Component.

Runs a query on Cloudflare Basin's Iceberg tables. The rows go to the next step as a table, and can also be saved as a
Basin table of their own: replaced each time, added to, or replaced one partition at a time.

Basin SQL itself only reads. Saving goes through Basin's Iceberg catalog with PyIceberg, which commits the whole
result at once, so people querying the table never see half of it.

Two limits this takes care of: a query without a LIMIT gives only 500 rows, and no query gives more than 10,000.
This asks for 10,000, and either reads on page by page (order_by) or stops with an error. It never passes on a cut-off result.

API: https://developers.cloudflare.com/basin-sql/ and https://developers.cloudflare.com/basin-catalog/config-examples/pyiceberg/
"""
import json
import os
import re
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


# BEGIN Basin helper (inlined per component; keep copies identical, see tests/test_basin_helper.py)
class _NoBasinLogin(ValueError):
    """No token to use."""


class _BasinError(RuntimeError):
    """Cloudflare refused a call. `code` is Cloudflare's own number for the reason."""

    def __init__(self, message, code=None, status=None):
        super().__init__(message)
        self.code, self.status = code, status


class _Basin:
    """Calls to Cloudflare Basin: the catalog, pipelines, metrics and SQL."""

    API = "https://api.cloudflare.com/client/v4"
    SQL = "https://api.sql.cloudflarestorage.com/api/v1"

    def __init__(self, component):
        import requests

        self.token = os.environ.get(component.api_token_env_var) if component.api_token_env_var else None
        if not self.token:
            raise _NoBasinLogin(f"{component.api_token_env_var} isn't set." if component.api_token_env_var else "Set api_token_env_var, or resource_key to a Cloudflare login that has it.")
        self.account = component.account_id
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {self.token}"

    def request(self, method, url, attempts=5, **kwargs):
        """The `result` of a call. Tries again when Cloudflare is busy."""
        kwargs.setdefault("timeout", 180)
        for attempt in range(attempts):
            response = self.session.request(method, url, **kwargs)
            try:
                body = response.json()
            except ValueError:
                body = {}
            errors = (body.get("errors") if isinstance(body, dict) else None) or []
            code = errors[0].get("code") if errors else None
            if response.status_code < 300 and body.get("success", True) and not errors:
                return body.get("result", body)
            # 80001 is Basin SQL asking to try again; 409 and 42901 (a daily limit) won't change by waiting a moment.
            busy = code == 80001 or response.status_code in (502, 503, 504) or (response.status_code == 429 and code != 42901)
            if not busy or attempt == attempts - 1:
                why = "; ".join(f"{e.get('message')} ({e.get('code')})" for e in errors) or (response.text or "")[:300]
                raise _BasinError(f"{method} {url.split('?')[0]} answered {response.status_code}: {why}", code, response.status_code)
            try:
                wait = float(response.headers.get("Retry-After", ""))
            except ValueError:
                wait = 2.0 ** attempt
            time.sleep(min(wait, 60))

    def call(self, method, path, **kwargs):
        return self.request(method, f"{self.API}/accounts/{self.account}/{path}", **kwargs)

    def numbered(self, path, **params):
        """Everything in a list that comes in numbered pages."""
        out, page = [], 1
        while True:
            got = self.call("GET", path, params={**params, "page": page, "per_page": 50})
            out.extend(got)
            if len(got) < 50:
                return out
            page += 1

    def query(self, bucket, sql):
        """Run one Basin SQL query: {schema, rows, metrics}."""
        return self.request("POST", f"{self.SQL}/accounts/{self.account}/basin-sql/query/{bucket}", json={"warehouse": f"{self.account}_{bucket}", "query": sql}) or {}
# END Basin helper


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name, cron_schedule, cron_fmt, end_offset=0, timezone=None):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


_MOST_ROWS = 10000  # the most Basin SQL gives for one query


def _type_of(column) -> Any:
    """A column's type as Basin SQL names it. Newer answers nest it under `descriptor`."""
    return (column.get("descriptor") or {}).get("type") or column.get("type") or "string"


def _arrow_type(kind):
    """The Arrow type for a Basin SQL type. Basin names some types in more than one way (float64, f64, Float64)."""
    import pyarrow as pa

    if isinstance(kind, dict):
        name = str(kind.get("name") or "").lower()
        if name == "list" and kind.get("item"):
            return pa.list_(_arrow_type(kind["item"].get("type")))
        if name == "struct" and kind.get("fields"):
            return pa.struct([pa.field(f["name"], _arrow_type(f.get("type"))) for f in kind["fields"]])
        kind = name
    kind = str(kind or "").lower()
    if kind in ("bool", "boolean"):
        return pa.bool_()
    if kind in ("int8", "int16", "int32", "uint8", "uint16", "i32", "int"):
        return pa.int32()
    if kind in ("int64", "uint32", "uint64", "i64", "long", "bigint"):
        return pa.int64()
    if kind in ("float32", "f32", "float"):
        return pa.float32()
    if kind in ("float64", "f64", "double"):
        return pa.float64()
    if kind.startswith("date"):
        return pa.date32()
    if kind.startswith("timestamp"):
        return pa.timestamp("us", tz="UTC") if any(z in kind for z in ("tz", "utc", "some(", "+00")) else pa.timestamp("us")
    size = re.match(r"decimal\w*\((\d+),\s*(\d+)\)", kind)
    if size:
        return pa.decimal128(int(size.group(1)), int(size.group(2)))
    return pa.string()


def _frame(columns, rows):
    """The rows as a DataFrame with real types: whole numbers stay whole next to empty values, and dates are dates."""
    import pandas as pd

    data = {}
    for column in columns:
        name, kind = column["name"], _type_of(column)
        values = [row.get(name) for row in rows]
        kind = str((kind.get("name") if isinstance(kind, dict) else kind) or "").lower()
        if re.match(r"u?int|i32|i64|long|bigint", kind):
            data[name] = pd.array(values, dtype="Int64")
        elif re.match(r"float|f32|f64|double", kind):
            data[name] = pd.array(values, dtype="float64") if None not in values else pd.Series(values, dtype="float64")
        elif kind.startswith("bool"):
            data[name] = pd.array(values, dtype="boolean")
        elif kind.startswith("timestamp") and not any(isinstance(v, (int, float)) for v in values):
            zoned = any(re.search(r"(Z|[+-]\d\d:?\d\d)$", v) for v in values if v)
            data[name] = pd.to_datetime(pd.Series(values, dtype="object"), format="ISO8601", utc=zoned)
        elif kind.startswith("date") and not any(isinstance(v, (int, float)) for v in values):
            data[name] = pd.Series([pd.Timestamp(v).date() if v else None for v in values], dtype="object")
        else:
            data[name] = pd.Series(values, dtype="object")
    return pd.DataFrame(data, columns=[c["name"] for c in columns])


class BasinSqlModelComponent(dg.Component, dg.Model, dg.Resolvable):
    """A query on Cloudflare Basin, as a table for the next step and, if you like, as a Basin table.

    Example:
        ```yaml
        type: dagster_community_components.BasinSqlModelComponent
        attributes:
          asset_name: basin/default/daily_revenue
          account_id: "{{ env.CLOUDFLARE_ACCOUNT_ID }}"
          api_token_env_var: CLOUDFLARE_API_TOKEN
          bucket: shop
          query: |
            SELECT CAST(ts AS DATE) AS day, SUM(amount) AS revenue
            FROM default.purchases
            WHERE CAST(ts AS DATE) = '{partition_key}'
            GROUP BY 1
          save_as: default.daily_revenue
          write_mode: replace_partition
          partition_column: day
          partition_type: daily
          partition_start: "2026-01-01"
        ```
    """

    asset_name: str = Field(description="Asset key, with / between its parts.")
    query: str = Field(description="The SELECT to run. {partition_key}, {partition_start} and {partition_end} are filled in when the asset has partitions.")
    bucket: str = Field(description="R2 bucket the tables are in.")
    account_id: Optional[str] = Field(default=None, description="Cloudflare account id.")
    api_token_env_var: Optional[str] = Field(
        default=None, json_schema_extra={"ui:widget": "env_var"},
        description="Env var with a Cloudflare API token that can use Basin SQL, and read Basin Catalog and R2 storage. Saving needs write on the last two.",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Cloudflare login in this project (a service_login_resource component). It fills in whichever of these are left empty: account_id, api_token_env_var.")
    order_by: Optional[str] = Field(default=None, description="Column (or columns) that puts the result in one fixed order, such as an id. Set it to read results of more than 10,000 rows, a page at a time. Each page is a query of its own and is billed as one.")
    max_rows: int = Field(default=1000000, description="Stop with an error when the result has more rows than this.")
    save_as: Optional[str] = Field(default=None, description="Also save the result as this Basin table, written as namespace.table. It's made if it doesn't exist.")
    write_mode: str = Field(default="replace", description="How to save: 'replace' the whole table, 'append' the rows, or 'replace_partition' for only the rows of this run's partition. The first and last are safe to run again.")
    partition_column: Optional[str] = Field(default=None, description="For replace_partition: the column of the result that holds the partition's key.")

    group_name: Optional[str] = Field(default="basin", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Asset keys this reads. Empty works them out from the query, to match the keys of cloudflare_basin_workspace: basin/namespace/table.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Empty gives cloudflare and sql, and iceberg when the result is saved.")
    include_preview_metadata: bool = Field(default=True, description="Show the first rows on the asset's page.")
    preview_rows: int = Field(default=10, description="How many rows to show.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="How many times to try again when the step fails.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds to wait before trying again.")
    retry_policy_backoff: str = Field(default="fixed", description="How the wait grows between tries: 'fixed' (the same each time), 'linear' or 'exponential'.")
    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying time-based partitions definition. 0 (default) excludes the current, still-in-progress window; 1 includes it.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying time-based partitions definition (defaults to UTC).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps"), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Basin SQL Model", editable=True)

    def _upstream(self) -> List[dg.AssetKey]:
        if self.deps is not None:
            return [dg.AssetKey.from_user_string(d) for d in self.deps]
        try:
            import sqlglot
            from sqlglot import exp
            from sqlglot.optimizer.scope import traverse_scope

            plain = re.sub(r"\{(partition_key|partition_start|partition_end)\}", "0", self.query)
            found = {s for scope in traverse_scope(sqlglot.parse_one(plain)) for s in scope.sources.values() if isinstance(s, exp.Table) and s.name}
        except Exception:  # noqa: BLE001 - sqlglot is not installed, or can't read this query
            return []
        own = dg.AssetKey.from_user_string(self.asset_name)
        # A namespace of several levels is written a.b.table: sqlglot calls its first level the catalog.
        keys = {dg.AssetKey(["basin", *(p.name for p in t.parts)]) for t in found}
        return sorted(keys - {own})

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"account_id": "account", "api_token_env_var": "secret_env_var"}, required=["account_id"], service="Cloudflare")
        if self.write_mode not in ("replace", "append", "replace_partition"):
            raise ValueError(f"write_mode is 'replace', 'append' or 'replace_partition', not {self.write_mode!r}.")
        if self.save_as and "." not in self.save_as:
            raise ValueError(f"save_as is written as namespace.table, not {self.save_as!r}.")
        if self.write_mode == "replace_partition" and not (self.save_as and self.partition_column and self.partition_type):
            raise ValueError("write_mode replace_partition needs save_as, partition_column and partition_type.")
        if self.save_as and self.write_mode == "replace" and self.partition_type:
            raise ValueError("With partitions, write_mode replace would leave only the last partition in the table. Use replace_partition.")
        if self.retry_policy_backoff not in ("fixed", "linear", "exponential"):
            raise ValueError(f"retry_policy_backoff is 'fixed', 'linear' or 'exponential', not {self.retry_policy_backoff!r}.")
        backoff = None if self.retry_policy_backoff == "fixed" else dg.Backoff[self.retry_policy_backoff.upper()]
        partitions = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), deps=self._upstream(), group_name=self.group_name, partitions_def=partitions, owners=self.owners, tags=self.asset_tags,
            description=self.description or (f"The Basin table {self.save_as}, made with SQL." if self.save_as else "The result of a query on Cloudflare Basin."),
            kinds=set(self.kinds or ["cloudflare", "sql", *(["iceberg"] if self.save_as else [])]), metadata={"basin/query": dg.MetadataValue.md(f"```sql\n{self.query}\n```"), "basin/bucket": self.bucket},
            retry_policy=dg.RetryPolicy(max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds, backoff=backoff) if self.retry_policy_max_retries else None,
        )
        def _model(context: dg.AssetExecutionContext):
            basin = _Basin(self)
            columns, rows, used = self._read(context, basin)
            frame = _frame(columns, rows)
            made: Dict[str, Any] = {"dagster/row_count": len(frame), **{f"basin/{k}": v for k, v in used.items()}}
            if self.save_as:
                made.update(self._save(context, basin, columns, frame))
            if self.include_preview_metadata and len(frame.columns):
                lines = [list(frame.columns), ["---"] * len(frame.columns), *frame.head(self.preview_rows).itertuples(index=False)]
                made["preview"] = dg.MetadataValue.md("\n".join("| " + " | ".join(str(c).replace("|", "/").replace("\n", " ") for c in line) + " |" for line in lines))
            context.add_output_metadata(made)
            return frame

        return dg.Definitions(assets=[_model])

    def _read(self, context, basin):
        """(columns, rows, what it took). Every row of the result, or an error."""
        query = self.query.strip().rstrip(";")
        if context.has_partition_key:
            query = query.replace("{partition_key}", str(context.partition_key).replace("'", "''"))
            if "{partition_start}" in query or "{partition_end}" in query:
                window = context.partition_time_window
                query = query.replace("{partition_start}", window.start.isoformat()).replace("{partition_end}", window.end.isoformat())
        columns: List[Dict[str, Any]] = []
        rows: List[Dict[str, Any]] = []
        used = {"queries": 0, "bytes_scanned": 0, "files_scanned": 0}
        own_limit = re.search(r"\blimit\s+\d+(\s+offset\s+\d+)?\s*$", query, re.I)
        while True:
            if own_limit:
                sql = query
            elif self.order_by:
                sql = f"SELECT * FROM (\n{query}\n) AS result ORDER BY {self.order_by} LIMIT {_MOST_ROWS} OFFSET {len(rows)}"
            else:
                sql = f"{query}\nLIMIT {_MOST_ROWS}"
            context.log.info(f"Basin SQL:\n{sql}")
            got = basin.query(self.bucket, sql)
            page, metrics = got.get("rows") or [], got.get("metrics") or {}
            columns = columns or got.get("schema") or []
            rows.extend(page)
            used["queries"] += 1
            used["bytes_scanned"] += metrics.get("bytes_scanned") or 0
            used["files_scanned"] += metrics.get("files_scanned") or 0
            if len(rows) > self.max_rows:
                raise dg.Failure(f"The result has more than {self.max_rows} rows. Raise max_rows, or have the query add rows up.")
            if own_limit or len(page) < _MOST_ROWS:
                return columns, rows, used
            if not self.order_by:
                raise dg.Failure(f"Basin SQL gives at most {_MOST_ROWS} rows per query and this result has at least that many. Set order_by to read it in pages, have the query add rows up, or use partitions.")

    def _catalog(self, basin):
        """Basin's Iceberg catalog. Its address comes from Cloudflare."""
        from pyiceberg.catalog.rest import RestCatalog

        details = basin.call("GET", f"basin-catalog/{self.bucket}")
        return RestCatalog(name="basin", warehouse=details["name"], uri=details["catalog_uri"], token=basin.token)

    def _save(self, context, basin, columns, frame) -> Dict[str, Any]:
        import pyarrow as pa
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.expressions import EqualTo

        if not columns:
            raise dg.Failure("Basin SQL gave no columns, so there is nothing to save.")
        catalog = self._catalog(basin)
        name = tuple(self.save_as.split("."))
        try:
            table = catalog.load_table(name)
            there = {f.name: f.type for f in table.schema().as_arrow()}
        except NoSuchTableError:
            table, there = None, {}
        # A table that exists keeps its types; new columns get the ones Basin SQL names.
        schema = pa.schema([pa.field(c["name"], there.get(c["name"]) or _arrow_type(_type_of(c))) for c in columns])
        data = pa.table({f.name: self._column(frame[f.name], f.type) for f in schema}, schema=schema)
        if self.write_mode == "replace_partition" and self.partition_column not in schema.names:
            raise dg.Failure(f"The result has no column {self.partition_column!r}. It has: {', '.join(schema.names)}.")
        if table is None:
            catalog.create_namespace_if_not_exists(name[:-1])
            table = catalog.create_table(name, schema=schema)
        with table.transaction() as change:
            if set(schema.names) - set(there) and there:
                with change.update_schema() as update:
                    update.union_by_name(schema)
            if self.write_mode == "append":
                change.append(data)
            elif self.write_mode == "replace":
                change.overwrite(data)
            else:
                import pyarrow.compute as pc

                key = str(context.partition_key)
                others = [v for v in pc.unique(data[self.partition_column]).to_pylist() if str(v) != key]
                if others:
                    raise dg.Failure(f"This run is for {key}, but the result also has {self.partition_column} = {', '.join(map(str, others[:5]))}. Saving it would add those rows again on every run. Filter the query on {{partition_key}}.")
                change.overwrite(data, overwrite_filter=EqualTo(self.partition_column, key))
        snapshot = table.refresh().current_snapshot()
        made = {"dagster/table_name": self.save_as, "basin/write_mode": self.write_mode}
        if snapshot:
            made["basin/snapshot_id"] = str(snapshot.snapshot_id)
        return made

    @staticmethod
    def _column(series, kind):
        import pyarrow as pa

        if pa.types.is_string(kind) or pa.types.is_large_string(kind):
            return pa.array([None if _is_empty(v) else v if isinstance(v, str) else json.dumps(v) if isinstance(v, (dict, list)) else str(v) for v in series], type=kind)
        if pa.types.is_decimal(kind):
            from decimal import Decimal

            return pa.array([None if _is_empty(v) else Decimal(str(v)) for v in series], type=kind)
        if pa.types.is_nested(kind):
            return pa.array([None if _is_empty(v) else v for v in series], type=kind)
        return pa.Array.from_pandas(series, type=kind)


def _is_empty(value) -> bool:
    import pandas as pd

    return value is None or (not isinstance(value, (dict, list)) and bool(pd.isna(value)))
