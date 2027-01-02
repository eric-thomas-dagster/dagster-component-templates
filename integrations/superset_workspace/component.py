"""Superset / Preset Workspace Component.

Puts an Apache Superset workspace, or a Preset one (hosted Superset, same API), on the asset graph:
warehouse table -> dataset -> dashboard, with charts in between if you want them.

Running a dataset asset does what someone would otherwise do by hand after a load: Superset reads the
table's columns again and reloads its charts, so dashboards open on new data. Each dataset also gets a
check that fails when one of its charts can't load.

API: https://superset.apache.org/developer-docs/api and, for Preset sign-in, https://docs.preset.io/docs/the-preset-api
"""
import fnmatch
import json
import os
import re
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import dagster as dg
from dagster.components.component.state_backed_component import StateBackedComponent
from dagster.components.utils.defs_state import DefsStateConfig, DefsStateConfigArgs, ResolvedDefsStateConfig
from pydantic import Field, PrivateAttr, model_validator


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


# BEGIN BI workspace helper (inlined per component; keep copies identical, see tests/test_bi_workspace_helper.py)
def _bi_slug(text: Any) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(text)).strip("_").lower() or "unnamed"


def _bi_selected(name: str, include, exclude) -> bool:
    """Whether a name passes the include and exclude patterns (`Sales*`, any case). No include patterns means everything."""
    name = str(name).lower()
    if include and not any(fnmatch.fnmatchcase(name, p.lower()) for p in include):
        return False
    return not any(fnmatch.fnmatchcase(name, p.lower()) for p in exclude or [])


def _bi_slugs(items: List[Dict[str, Any]]) -> Dict[str, str]:
    """{id: name for its asset key}. Things that share a name get their id added, so no two share a key."""
    slugs = {str(i["id"]): _bi_slug(i["name"]) for i in items}
    counts: Dict[str, int] = {}
    for slug in slugs.values():
        counts[slug] = counts.get(slug, 0) + 1
    return {i: slug if counts[slug] == 1 else f"{slug}_{_bi_slug(i)}" for i, slug in slugs.items()}


def _bi_find(items: List[Dict[str, Any]], wanted: Any, what: str) -> Dict[str, Any]:
    """The one item with this id or exact name."""
    hits = [i for i in items if str(i["id"]) == str(wanted)] or [i for i in items if i["name"] == str(wanted)]
    if len(hits) == 1:
        return hits[0]
    if hits:
        raise ValueError(f"{len(hits)} {what}s are named {wanted!r}. Use an id instead: {', '.join(str(i['id']) for i in hits)}.")
    known = ", ".join(sorted(repr(i["name"]) for i in items)[:20]) or "none"
    raise ValueError(f"No {what} has the id or name {wanted!r}. Found: {known}.")


def _bi_table_key(component, table: Dict[str, Any]) -> dg.AssetKey:
    """The asset key of the warehouse table behind a dataset: the one in `table_keys`, or what `table_key_template` makes."""
    parts = {k: str(table.get(k) or "") for k in ("database", "schema", "table")}
    names = [".".join(p for p in (parts["database"], parts["schema"], parts["table"]) if p),
             ".".join(p for p in (parts["schema"], parts["table"]) if p), parts["table"]]
    chosen = {str(k).lower(): v for k, v in (component.table_keys or {}).items()}
    for name in names:
        if name.lower() in chosen:
            return dg.AssetKey.from_user_string(chosen[name.lower()])
    path = [p for p in component.table_key_template.format(**parts).split("/") if p]
    return dg.AssetKey([p.lower() for p in path] if component.lowercase_table_keys else path)


def _bi_sql_tables(sql: Optional[str]) -> List[Dict[str, Any]]:
    """The tables a query reads. Empty when the query can't be read: missing lineage is better than wrong lineage."""
    if not sql:
        return []
    try:
        import sqlglot
        from sqlglot import exp
        from sqlglot.optimizer.scope import traverse_scope

        plain = re.sub(r"\{%.*?%\}", " ", re.sub(r"\{\{.*?\}\}", "NULL", sql, flags=re.S), flags=re.S)
        found: Dict[tuple, Dict[str, Any]] = {}
        for scope in traverse_scope(sqlglot.parse_one(plain)):
            for source in scope.sources.values():  # a CTE or subquery is a Scope, a real table an exp.Table
                if isinstance(source, exp.Table) and source.name:
                    found[(source.catalog, source.db, source.name)] = {"database": source.catalog, "schema": source.db, "table": source.name}
        return list(found.values())
    except Exception:  # noqa: BLE001 - sqlglot is not installed, or this dialect is beyond it
        return []


def _bi_spec(component, kind: str, item: Dict[str, Any], slug: str, *, deps=(), metadata=None, description=None, kinds=()) -> dg.AssetSpec:
    """The asset for one thing in the BI tool, with this component's settings and its `assets_by_name` entry applied."""
    mine = (component.assets_by_name or {}).get(item["name"]) or (component.assets_by_name or {}).get(str(item["id"])) or {}
    unknown = set(mine) - {"key", "group_name", "description", "deps", "metadata", "tags", "kinds", "owners"}
    if unknown:
        raise ValueError(f"assets_by_name[{item['name']!r}] has settings that don't exist: {', '.join(sorted(unknown))}.")
    keys = {dg.AssetKey.from_user_string(d) if isinstance(d, str) else d for d in (*deps, *(mine.get("deps") or []))}
    return dg.AssetSpec(
        key=dg.AssetKey.from_user_string(str(mine["key"])) if mine.get("key") else dg.AssetKey([*component.asset_key_prefix, kind, slug]),
        group_name=mine.get("group_name", component.group_name),
        description=mine.get("description") or description or None,
        deps=sorted(keys),
        metadata={**{k: v for k, v in (metadata or {}).items() if v not in (None, "")}, **(mine.get("metadata") or {})},
        tags={**(component.asset_tags or {}), **{str(k): str(v) for k, v in (mine.get("tags") or {}).items()}},
        kinds=set(mine.get("kinds") or kinds),
        owners=mine.get("owners") or component.owners,
    )


def _bi_request(session, method: str, url: str, ok=(200,), attempts: int = 4, **kwargs):
    """One API call. Tries again when the service is busy, and says what the service said when it refuses."""
    kwargs.setdefault("timeout", 120)
    for attempt in range(attempts):
        response = session.request(method, url, **kwargs)
        if response.status_code in ok:
            return response
        if response.status_code not in (429, 502, 503, 504) or attempt == attempts - 1:
            break
        try:
            wait = float(response.headers.get("Retry-After", ""))
        except ValueError:
            wait = 2.0 ** attempt
        time.sleep(min(wait, 60))
    raise RuntimeError(f"{method} {url.split('?')[0]} answered {response.status_code}: {(response.text or '')[:500]}")


def _bi_save(folder: str, name: str, content: bytes) -> str:
    """Write a file to a local folder or a cloud one (s3://, gs://, abfs://). Returns where it went."""
    path = f"{folder.rstrip('/')}/{name}"
    if "://" in folder:
        import fsspec

        with fsspec.open(path, "wb") as f:
            f.write(content)
    else:
        Path(folder).mkdir(parents=True, exist_ok=True)
        Path(path).write_bytes(content)
    return path


def _bi_file_name(template: str, name: str, extension: str, context) -> str:
    """A file name from a template that can hold {name}, {date}, {partition_key} and {run_id}."""
    partition = str(context.partition_key) if context.has_partition_key else ""
    made = template.format(name=_bi_slug(name), date=time.strftime("%Y-%m-%d", time.gmtime()), partition_key=partition, run_id=context.run_id)
    return f"{re.sub(r'[^A-Za-z0-9_.=/-]+', '_', made)}.{extension}"


def _bi_table_asset(spec: dg.AssetSpec):
    """`@dg.asset` for a step that gives a table, with everything the spec says."""
    return dg.asset(
        key=spec.key, deps=[d.asset_key for d in spec.deps], group_name=spec.group_name, description=spec.description,
        metadata=spec.metadata, tags={k: v for k, v in spec.tags.items() if not k.startswith("dagster/kind/")}, kinds=set(spec.kinds), owners=spec.owners,
    )


def _bi_preview(frame) -> Dict[str, Any]:
    """Row count and the first rows, for the asset's page."""
    def row(cells):
        return "| " + " | ".join(str(c).replace("|", "/").replace("\n", " ") for c in cells) + " |"

    lines = [row(frame.columns), row(["---"] * len(frame.columns)), *(row(r) for r in frame.head(10).itertuples(index=False))]
    return {"dagster/row_count": len(frame), "preview": dg.MetadataValue.md("\n".join(lines))}


def _bi_change_sensor(name: str, interval: int, keys: Dict[str, dg.AssetKey], look):
    """A sensor that records an observation on each asset whose "last changed" stamp moved. `look()` gives {id: (stamp, metadata)}.
    The first look only remembers where things stand."""

    @dg.sensor(name=name, minimum_interval_seconds=interval, description="Notes when someone changes something in the BI tool.")
    def _changed(context: dg.SensorEvaluationContext):
        now = look()
        before = json.loads(context.cursor) if context.cursor else None
        events = [
            dg.AssetObservation(asset_key=keys[i], metadata=metadata, description="Changed in the BI tool")
            for i, (stamp, metadata) in now.items()
            if before is not None and i in keys and stamp != before.get(i)
        ]
        cursor = json.dumps({i: stamp for i, (stamp, _) in now.items()})
        if events:
            return dg.SensorResult(asset_events=events, cursor=cursor)
        return dg.SensorResult(skip_reason="First look: remembering how things stand" if before is None else "Nothing changed", cursor=cursor)

    return _changed
# END BI workspace helper


_PRESET_LOGIN = "https://api.app.preset.io/v1/auth/"


class _Superset:
    """The few Superset calls this component makes. Superset wants a CSRF token next to the login for anything that writes."""

    def __init__(self, component):
        import requests

        self.base = component.base_url.rstrip("/")
        self.session = requests.Session()
        if component.preset_token_env_var:
            body = {"name": _read_env(component, "preset_token_env_var"), "secret": _read_env(component, "preset_secret_env_var")}
            token = _bi_request(self.session, "POST", _PRESET_LOGIN, json=body).json()["payload"]["access_token"]
        else:
            body = {"username": _read_env(component, "username_env_var"), "password": _read_env(component, "password_env_var"), "provider": component.auth_provider, "refresh": False}
            token = _bi_request(self.session, "POST", f"{self.base}/api/v1/security/login", json=body).json()["access_token"]
        self.session.headers["Authorization"] = f"Bearer {token}"
        self._can_write = False

    def get(self, path, **params):
        return _bi_request(self.session, "GET", f"{self.base}/api/v1/{path}", params=params).json()

    def put(self, path, body=None):
        if not self._can_write:
            self.session.headers.update({"X-CSRFToken": self.get("security/csrf_token/")["result"], "Referer": self.base})
            self._can_write = True
        return _bi_request(self.session, "PUT", f"{self.base}/api/v1/{path}", json=body).json()

    def rows(self, what):
        page, out = 0, []
        while True:
            got = self.get(f"{what}/", q=f"(order_column:changed_on_delta_humanized,order_direction:desc,page:{page},page_size:100)")
            out.extend(got["result"])
            page += 1
            if not got["result"] or len(out) >= got.get("count", 0):
                return list({row["id"]: row for row in out}.values())  # a page can repeat a row that changed meanwhile


def _read_env(component, field: str) -> str:
    name = getattr(component, field)
    value = os.environ.get(name) if name else None
    if not value:
        raise _NotSignedIn(f"superset_workspace: {name} isn't set." if name else f"superset_workspace: set {field}, or resource_key to a login that has it.")
    return value


class _NotSignedIn(ValueError):
    """No login to use. Definitions still load without one."""


def _read_workspace(superset) -> Dict[str, Any]:
    datasets = [
        {
            "id": d["id"], "name": d["table_name"], "schema": d.get("schema"), "database": d.get("catalog"), "connection": (d.get("database") or {}).get("database_name"),
            "sql": d.get("sql") or None, "description": d.get("description"), "url": d.get("explore_url"), "changed": d.get("changed_on_utc"),
        }
        for d in superset.rows("dataset")
    ]
    charts = [
        {
            "id": c["id"], "name": c["slice_name"], "dataset": c.get("datasource_id") if c.get("datasource_type") == "table" else None, "type": c.get("viz_type"),
            "dashboards": [d["id"] for d in c.get("dashboards") or []], "url": c.get("url") or c.get("slice_url"), "description": c.get("description"), "changed": c.get("changed_on_utc"),
        }
        for c in superset.rows("chart")
    ]
    dashboards = [
        {"id": d["id"], "name": d["dashboard_title"], "url": d.get("url"), "published": d.get("published"), "changed": d.get("changed_on_utc")}
        for d in superset.rows("dashboard")
    ]
    return {"datasets": datasets, "charts": charts, "dashboards": dashboards}


_DEMO = {
    "datasets": [
        {"id": 1, "name": "orders", "schema": "marts", "database": None, "connection": "warehouse", "sql": None, "changed": "2026-01-01T00:00:00"},
        {"id": 2, "name": "revenue by region", "schema": None, "database": None, "connection": "warehouse", "changed": "2026-01-01T00:00:00",
         "sql": "SELECT c.region, SUM(o.amount) AS revenue FROM marts.orders o JOIN marts.customers c ON c.id = o.customer_id GROUP BY 1"},
    ],
    "charts": [
        {"id": 11, "name": "Orders per day", "dataset": 1, "type": "line", "dashboards": [21], "changed": "2026-01-01T00:00:00"},
        {"id": 12, "name": "Revenue by region", "dataset": 2, "type": "bar", "dashboards": [21], "changed": "2026-01-01T00:00:00"},
    ],
    "dashboards": [{"id": 21, "name": "Sales overview", "published": True, "changed": "2026-01-01T00:00:00"}],
}


class SupersetWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Superset or Preset datasets, charts and dashboards as assets, with charts reloaded after the data changes.

    Example:
        ```yaml
        type: dagster_community_components.SupersetWorkspaceComponent
        attributes:
          base_url: https://superset.acme.com
          username_env_var: SUPERSET_USERNAME
          password_env_var: SUPERSET_PASSWORD
          include_dashboards: ["Sales*"]
        ```
    """

    base_url: Optional[str] = Field(default=None, description="Address of the workspace, such as https://superset.acme.com or https://abc123.us1a.app.preset.io.")
    username_env_var: Optional[str] = Field(default=None, description="Env var with the Superset user name. Leave empty for Preset.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with the Superset password. Leave empty for Preset.", json_schema_extra={"ui:widget": "env_var"})
    auth_provider: str = Field(default="db", description="How Superset checks the password: 'db' for its own users, 'ldap' for LDAP users.")
    preset_token_env_var: Optional[str] = Field(default=None, description="Preset only: env var with the API token's name part.", json_schema_extra={"ui:widget": "env_var"})
    preset_secret_env_var: Optional[str] = Field(default=None, description="Preset only: env var with the API token's secret part.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Superset / Preset login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url, username_env_var, password_env_var, preset_token_env_var, preset_secret_env_var.")
    include_datasets: Optional[List[str]] = Field(default=None, description="Only datasets whose name matches one of these patterns, such as 'sales_*'. Empty means all.")
    exclude_datasets: Optional[List[str]] = Field(default=None, description="Leave out datasets whose name matches one of these patterns.")
    include_dashboards: Optional[List[str]] = Field(default=None, description="Only dashboards whose title matches one of these patterns. Datasets no chosen dashboard uses are then left out too.")
    exclude_dashboards: Optional[List[str]] = Field(default=None, description="Leave out dashboards whose title matches one of these patterns.")
    include_charts: bool = Field(default=False, description="Also show each chart, between its dataset and its dashboards.")
    sync_columns: bool = Field(default=True, description="When a dataset runs, have Superset read the table's columns again. The login needs to be allowed to edit the dataset.")
    warm_charts: bool = Field(default=True, description="When a dataset runs, reload its charts so dashboards open on the new data. Also adds the check that every chart loads.")
    chart_data: Optional[List[str]] = Field(default=None, description="Charts (name or id) whose numbers other steps need. Each becomes an asset that gives the chart's rows as a table.")
    change_sensor: bool = Field(default=False, description="Add a sensor that notes when someone edits a dataset, chart or dashboard in Superset.")
    change_sensor_interval_seconds: int = Field(default=300, description="Seconds between looks for changes.")
    table_key_template: str = Field(
        default="{schema}/{table}",
        description="How a warehouse table's name becomes the asset key of the step that builds it. Can use {database}, {schema} and {table}, with / between the parts.",
    )
    lowercase_table_keys: bool = Field(default=True, description="Write the keys made by table_key_template in lower case, the way dbt names its models.")
    table_keys: Optional[Dict[str, str]] = Field(
        default=None,
        description="Asset keys for tables that don't follow the template: {'ANALYTICS.ORDERS': 'marts/orders'}. The table can be written as table, schema.table or database.schema.table.",
    )
    assets_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Changes for single assets, by their exact name (or id) in Superset. Each entry can set key, group_name, description, kinds and owners, and add deps, metadata and tags.",
    )
    asset_key_prefix: List[str] = Field(default=["superset"], description="First part of every asset key this makes. Give each workspace its own when you connect several.")
    group_name: Optional[str] = Field(default="superset", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags for every asset.")
    demo_mode: bool = Field(default=False, description="Use a small made-up workspace instead of calling Superset. Shows what you get without an account.")
    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    _loaded_from: Any = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "asset_key_prefix", "include_datasets", "exclude_datasets", "include_dashboards", "exclude_dashboards", "chart_data"), csv=(), tags=("asset_tags", "table_keys"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Superset / Preset Workspace", editable=True)

    @classmethod
    def load(cls, attributes, context):
        component = super().load(attributes, context)
        component._loaded_from = context.path  # `dg utils refresh-defs-state` asks for the state without a context
        return component

    def _connected(self):
        """This component with its connection's settings, for when there is no build context."""
        if not self.resource_key or self._loaded_from is None:
            return self
        return _use_connection(self, SimpleNamespace(path=self._loaded_from), {"base_url": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var", "preset_token_env_var": "client_id_env_var", "preset_secret_env_var": "secret_env_var"}, service="Superset / Preset")
    @property
    def defs_state_config(self) -> DefsStateConfig:
        return DefsStateConfig.from_args(self.defs_state, default_key=f"SupersetWorkspaceComponent[{self.resource_key or self.base_url}]")

    def write_state_to_path(self, state_path: Path) -> None:
        self = self._connected()
        state: Dict[str, Any] = {}
        if self.demo_mode:
            state = _DEMO
        else:
            try:
                state = _read_workspace(_Superset(self))
            except _NotSignedIn as e:  # no login here (a build, say): load without assets instead of failing the project
                dg.get_dagster_logger().warning(f"{e} No Superset assets until it is and the state is refreshed.")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"base_url": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var", "preset_token_env_var": "client_id_env_var", "preset_secret_env_var": "secret_env_var"}, required=["base_url"], service="Superset / Preset")
        return StateBackedComponent.build_defs(self, context)

    def _chosen(self, state):
        """The datasets, charts and dashboards the include and exclude settings leave."""
        dashboards = [d for d in state["dashboards"] if _bi_selected(d["name"], self.include_dashboards, self.exclude_dashboards)]
        shown = {d["id"] for d in dashboards}
        used = {c["dataset"] for c in state["charts"] if shown & set(c["dashboards"])}
        datasets = [d for d in state["datasets"] if _bi_selected(d["name"], self.include_datasets, self.exclude_datasets) and (not self.include_dashboards or d["id"] in used)]
        kept = {d["id"] for d in datasets}
        charts = [c for c in state["charts"] if c["dataset"] in kept and (not self.include_dashboards or shown & set(c["dashboards"]))]
        return datasets, charts, dashboards

    def _link(self, path):
        return dg.MetadataValue.url(path if str(path).startswith("http") else f"{self.base_url.rstrip('/')}{path}") if path else None

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path and state_path.exists() else {}
        if not state:
            return dg.Definitions()
        datasets, charts, dashboards = self._chosen(state)
        prefix = _bi_slug("_".join(self.asset_key_prefix))
        slugs = {what: _bi_slugs(items) for what, items in (("dataset", datasets), ("chart", state["charts"]), ("dashboard", dashboards))}

        dataset_specs = {}
        for d in datasets:
            tables = _bi_sql_tables(d["sql"]) if d["sql"] else [{"database": d["database"], "schema": d["schema"], "table": d["name"]}]
            dataset_specs[d["id"]] = _bi_spec(
                self, "dataset", d, slugs["dataset"][str(d["id"])], deps=[_bi_table_key(self, t) for t in tables], kinds={"superset", "dataset"}, description=d.get("description"),
                metadata={"superset/id": d["id"], "superset/connection": d["connection"], "superset/url": self._link(d.get("url")), "superset/sql": dg.MetadataValue.md(f"```sql\n{d['sql']}\n```") if d["sql"] else None},
            )
        chart_specs = {}
        if self.include_charts:
            for c in charts:
                chart_specs[c["id"]] = _bi_spec(
                    self, "chart", c, slugs["chart"][str(c["id"])], deps=[dataset_specs[c["dataset"]].key], kinds={"superset", "chart"}, description=c.get("description"),
                    metadata={"superset/id": c["id"], "superset/chart_type": c.get("type"), "superset/url": self._link(c.get("url"))},
                )
        dashboard_specs = {}
        for d in dashboards:
            on_it = [c for c in charts if d["id"] in c["dashboards"]]
            deps = {chart_specs[c["id"]].key if self.include_charts else dataset_specs[c["dataset"]].key for c in on_it}
            dashboard_specs[d["id"]] = _bi_spec(
                self, "dashboard", d, slugs["dashboard"][str(d["id"])], deps=deps, kinds={"superset", "dashboard"},
                metadata={"superset/id": d["id"], "superset/charts": len(on_it), "superset/published": d.get("published"), "superset/url": self._link(d.get("url"))},
            )

        assets: List[Any] = [*chart_specs.values(), *dashboard_specs.values()]
        if dataset_specs and (self.sync_columns or self.warm_charts):
            assets.append(self._dataset_assets(f"{prefix}_datasets", datasets, charts, dataset_specs, set(dashboard_specs)))
        else:
            assets.extend(dataset_specs.values())
        for wanted in self.chart_data or []:
            chart = _bi_find(state["charts"], wanted, "chart")
            upstream = dataset_specs.get(chart["dataset"])
            assets.append(self._chart_data_asset(chart, slugs["chart"][str(chart["id"])], [upstream.key] if upstream else []))

        sensors = []
        if self.change_sensor:
            keys = {f"{what}:{i}": spec.key for what, specs in (("datasets", dataset_specs), ("charts", chart_specs), ("dashboards", dashboard_specs)) for i, spec in specs.items()}

            def look():
                now = _DEMO if self.demo_mode else _read_workspace(_Superset(self))
                return {f"{what}:{i['id']}": (i.get("changed"), {"superset/changed_at": i.get("changed") or "unknown"}) for what in now for i in now[what]}

            sensors.append(_bi_change_sensor(f"{prefix}_changes", self.change_sensor_interval_seconds, keys, look))
        return dg.Definitions(assets=assets, sensors=sensors)

    def _dataset_assets(self, name, datasets, charts, specs, dashboards_shown):
        checks = [dg.AssetCheckSpec("charts_load", asset=s.key, description="Every chart on this dataset loads.") for s in specs.values()] if self.warm_charts else []

        @dg.multi_asset(name=name, specs=list(specs.values()), check_specs=checks, can_subset=True)
        def _refresh(context: dg.AssetExecutionContext):
            superset = None if self.demo_mode else _Superset(self)
            for d in datasets:
                key = specs[d["id"]].key
                if key not in context.selected_asset_keys:
                    continue
                if superset and self.sync_columns:
                    superset.put(f"dataset/{d['id']}/refresh")
                mine = [c for c in charts if c["dataset"] == d["id"]] if self.warm_charts else []
                broken, loaded = [], 0
                for c in mine:
                    # A dashboard's filters are part of what Superset stores, so a chart is loaded once per dashboard it is on.
                    for dashboard in [i for i in c["dashboards"] if i in dashboards_shown] or [None]:
                        body = {"chart_id": c["id"], **({"dashboard_id": dashboard} if dashboard is not None else {})}
                        for r in superset.put("chart/warm_up_cache", body)["result"] if superset else [{"viz_error": None}]:
                            if r.get("viz_error") or r.get("errors"):
                                broken.append({"chart": c["name"], "dashboard": dashboard or "", "error": str(r.get("viz_error") or r["errors"])[:500]})
                                context.log.warning(f"Chart {c['name']!r} doesn't load: {broken[-1]['error']}")
                            else:
                                loaded += 1
                context.log.info(f"{d['name']}: {loaded} chart loads, {len(broken)} failed")
                yield dg.MaterializeResult(asset_key=key, metadata={"superset/columns_synced": self.sync_columns, "superset/charts": len(mine), "superset/chart_loads": loaded})
                if self.warm_charts and dg.AssetCheckKey(key, "charts_load") in context.selected_asset_check_keys:
                    table = "\n".join(["| Chart | Dashboard | Error |", "| --- | --- | --- |", *(f"| {b['chart']} | {b['dashboard']} | {b['error'].replace('|', '/').replace(chr(10), ' ')} |" for b in broken)])
                    yield dg.AssetCheckResult(
                        asset_key=key, check_name="charts_load", passed=not broken, severity=dg.AssetCheckSeverity.WARN,
                        metadata={"failed": len(broken), **({"charts": dg.MetadataValue.md(table)} if broken else {})},
                    )

        return _refresh

    def _chart_data_asset(self, chart, slug, deps):
        spec = _bi_spec(self, "chart_data", chart, slug, deps=deps, kinds={"superset", "pandas"}, description=f"The rows behind the Superset chart {chart['name']!r}.", metadata={"superset/id": chart["id"]})

        @_bi_table_asset(spec)
        def _rows(context: dg.AssetExecutionContext):
            import pandas as pd

            if self.demo_mode:
                frame = pd.DataFrame({"region": ["north", "south"], "revenue": [120.0, 80.0]})
            else:
                got = _Superset(self).get(f"chart/{chart['id']}/data/", format="json", force="true")["result"][0]
                if got.get("error"):
                    raise dg.Failure(f"Superset couldn't run the chart {chart['name']!r}: {got['error']}")
                frame = pd.DataFrame(got["data"], columns=got.get("colnames") or None)
            context.add_output_metadata(_bi_preview(frame))
            return frame

        return _rows
