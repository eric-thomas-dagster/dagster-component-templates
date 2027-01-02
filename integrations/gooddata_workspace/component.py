"""GoodData Workspace Component.

Puts a GoodData workspace on the asset graph: warehouse table -> dataset -> dashboard, worked out from the
workspace's own model, metrics and dashboards.

GoodData keeps query results and doesn't know when your tables change. Running a dataset asset tells it that new
data has arrived, so the next person to open a dashboard sees it. It can then start GoodData's scheduled emails and
alerts, and save dashboards and charts as files.

API: https://www.gooddata.ai/docs/cloud/connect-data/cache-management/ and https://www.gooddata.ai/docs/cloud/api-and-sdk/api/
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


_REFERENCE = re.compile(r"\{(metric|fact|attribute|label|dataset)/([^}]+)\}")  # how a metric's formula names what it uses


class _NotSignedIn(ValueError):
    """No login to use. Definitions still load without one."""


class _GoodData:
    def __init__(self, component):
        import requests

        token = os.environ.get(component.api_token_env_var) if component.api_token_env_var else None
        if not token:
            raise _NotSignedIn(f"gooddata_workspace: {component.api_token_env_var} isn't set." if component.api_token_env_var else "gooddata_workspace: set api_token_env_var, or resource_key to a login that has it.")
        self.base, self.workspace = component.base_url.rstrip("/"), component.workspace_id
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token}"

    def call(self, method, path, ok=(200,), **kwargs):
        return _bi_request(self.session, method, f"{self.base}/api/v1/{path.replace('{ws}', self.workspace)}", ok=ok, **kwargs)

    def export(self, kind, body, timeout, interval) -> bytes:
        """Ask for a file, then fetch it once it's ready: 202 means GoodData is still making it."""
        made = self.call("POST", f"actions/workspaces/{{ws}}/export/{kind}", ok=(201,), json=body).json()["exportResult"]
        end = time.monotonic() + timeout
        while True:
            got = self.call("GET", f"actions/workspaces/{{ws}}/export/{kind}/{made}", ok=(200, 202))
            if got.status_code == 200:
                return got.content
            if time.monotonic() > end:
                raise dg.Failure(f"GoodData didn't finish the export within {timeout:g} seconds")
            time.sleep(interval)


def _references(content) -> set:
    """Every (type, id) a metric, chart or dashboard points to, wherever it is in its definition."""
    found, waiting = set(), [content]
    while waiting:
        one = waiting.pop()
        if isinstance(one, dict):
            if isinstance(one.get("type"), str) and isinstance(one.get("id"), str):
                found.add((one["type"], one["id"]))
            waiting.extend(v for k, v in one.items() if k != "drills")  # a drill leads to another dashboard, it isn't on this one
        elif isinstance(one, list):
            waiting.extend(one)
        elif isinstance(one, str):
            found.update(_REFERENCE.findall(one))
    return found


def _read_workspace(gooddata) -> Dict[str, Any]:
    """The workspace's datasets, charts and dashboards, with what each one is made from."""
    model = gooddata.call("GET", "layout/workspaces/{ws}/logicalModel", params={"includeParents": "true"}).json()["ldm"]
    analytics = gooddata.call("GET", "layout/workspaces/{ws}/analyticsModel").json()["analytics"]
    owner: Dict[tuple, str] = {}  # which dataset a fact, attribute or label belongs to
    datasets = []
    for d in model.get("datasets") or []:
        if d.get("type") == "AUXILIARY":
            continue
        owner[("dataset", d["id"])] = d["id"]
        for fact in d.get("facts") or []:
            owner[("fact", fact["id"])] = d["id"]
        for fact in d.get("aggregatedFacts") or []:
            owner[("fact", fact["id"])] = d["id"]
        for attribute in d.get("attributes") or []:
            owner[("attribute", attribute["id"])] = d["id"]
            for label in attribute.get("labels") or []:
                owner[("label", label["id"])] = d["id"]
        table, sql = d.get("dataSourceTableId") or {}, d.get("sql") or {}
        path = table.get("path") or ([table["id"]] if table.get("id") else [])
        datasets.append({
            "id": d["id"], "name": d.get("title") or d["id"], "description": d.get("description"), "source": table.get("dataSourceId") or sql.get("dataSourceId"), "sql": sql.get("statement"),
            "table": {"table": path[-1], "schema": path[-2] if len(path) > 1 else None, "database": path[-3] if len(path) > 2 else None} if path else None,
        })

    things = {}
    for what, group in (("metric", "metrics"), ("visualizationObject", "visualizationObjects"), ("analyticalDashboard", "analyticalDashboards"), ("filterContext", "filterContexts")):
        for thing in analytics.get(group) or []:
            things[(what, thing["id"])] = thing
    uses = {key: _references(thing.get("content")) for key, thing in things.items()}

    def datasets_of(key):
        found, seen, waiting = set(), {key}, [key]
        while waiting:
            for reference in uses.get(waiting.pop(), ()):
                if reference in owner:
                    found.add(owner[reference])
                elif reference in uses and reference not in seen and reference[0] != "analyticalDashboard":
                    seen.add(reference)
                    waiting.append(reference)
        return sorted(found)

    def listed(what):
        return [
            {"id": i, "name": thing.get("title") or i, "description": thing.get("description"), "datasets": datasets_of((kind, i)), "charts": sorted(r[1] for r in uses[(kind, i)] if r[0] == "visualizationObject")}
            for (kind, i), thing in things.items() if kind == what
        ]

    automations = gooddata.call("GET", "layout/workspaces/{ws}/automations").json()
    return {"datasets": datasets, "charts": listed("visualizationObject"), "dashboards": listed("analyticalDashboard"),
            "automations": [{"id": a["id"], "name": a.get("title") or a["id"]} for a in automations]}


_DEMO = {
    "datasets": [
        {"id": "orders", "name": "Orders", "source": "warehouse", "sql": None, "table": {"database": None, "schema": "marts", "table": "orders"}},
        {"id": "customers", "name": "Customers", "source": "warehouse", "sql": "SELECT * FROM marts.customers WHERE active", "table": None},
    ],
    "charts": [{"id": "revenue_trend", "name": "Revenue trend", "datasets": ["orders"], "charts": []}],
    "dashboards": [{"id": "sales", "name": "Sales overview", "datasets": ["customers", "orders"], "charts": ["revenue_trend"]}],
    "automations": [{"id": "monday-email", "name": "Monday email"}],
}


class GoodDataWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """GoodData datasets and dashboards as assets, with GoodData told when new data has arrived.

    Example:
        ```yaml
        type: dagster_community_components.GoodDataWorkspaceComponent
        attributes:
          base_url: https://acme.cloud.gooddata.com
          workspace_id: sales
          api_token_env_var: GOODDATA_API_TOKEN
          automations: ["Monday email"]
          exports:
            - dashboard: Sales overview
          export_folder: s3://acme-reports/gooddata
        ```
    """

    base_url: Optional[str] = Field(default=None, description="Address of your GoodData, such as https://acme.cloud.gooddata.com.")
    workspace_id: str = Field(description="Id of the workspace. It's in the address bar when the workspace is open.")
    api_token_env_var: Optional[str] = Field(default=None, description="Env var with a GoodData API token.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a GoodData login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url, api_token_env_var.")
    include_datasets: Optional[List[str]] = Field(default=None, description="Only datasets whose name matches one of these patterns, such as 'Sales*'. Empty means all.")
    exclude_datasets: Optional[List[str]] = Field(default=None, description="Leave out datasets whose name matches one of these patterns.")
    include_dashboards: Optional[List[str]] = Field(default=None, description="Only dashboards whose name matches one of these patterns. Datasets no chosen dashboard uses are then left out too.")
    exclude_dashboards: Optional[List[str]] = Field(default=None, description="Leave out dashboards whose name matches one of these patterns.")
    include_charts: bool = Field(default=False, description="Also show each chart, between its datasets and its dashboards.")
    clear_scope: str = Field(
        default="data_source",
        description="What GoodData reloads when a dataset runs. 'data_source' is everything on the dataset's data source, in every workspace. 'workspace' is this workspace only; GoodData has to have turned that on for your account.",
    )
    automations: Optional[List[str]] = Field(default=None, description="GoodData automations (scheduled emails and alerts, by name or id) to start once the datasets have run, instead of at a guessed time.")
    exports: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Files to save, each its own asset. An entry names a dashboard (saved as PDF) or a chart (format CSV, XLSX, HTML or PDF; CSV when left out): {'chart': 'Revenue trend', 'format': 'XLSX'}.",
    )
    export_folder: str = Field(default="exports/gooddata", description="Where the files go: a local folder, or a cloud one such as s3://bucket/reports.")
    export_file_name: str = Field(default="{name}_{date}", description="File name without its ending. Can use {name}, {date}, {partition_key} and {run_id}.")
    export_timeout_seconds: float = Field(default=600, description="How long to wait for GoodData to make a file.")
    poll_interval_seconds: float = Field(default=3, description="Seconds between looks at a file that is being made.")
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
        description="Changes for single assets, by their exact name (or id) in GoodData. Each entry can set key, group_name, description, kinds and owners, and add deps, metadata and tags.",
    )
    asset_key_prefix: List[str] = Field(default=["gooddata"], description="First part of every asset key this makes. Give each workspace its own when you connect several.")
    group_name: Optional[str] = Field(default="gooddata", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags for every asset.")
    demo_mode: bool = Field(default=False, description="Use a small made-up workspace instead of calling GoodData. Shows what you get without an account.")
    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    _loaded_from: Any = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "asset_key_prefix", "include_datasets", "exclude_datasets", "include_dashboards", "exclude_dashboards", "automations"), csv=(), tags=("asset_tags", "table_keys"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="GoodData Workspace", editable=True)

    @classmethod
    def load(cls, attributes, context):
        component = super().load(attributes, context)
        component._loaded_from = context.path  # `dg utils refresh-defs-state` asks for the state without a context
        return component

    def _connected(self):
        """This component with its connection's settings, for when there is no build context."""
        if not self.resource_key or self._loaded_from is None:
            return self
        return _use_connection(self, SimpleNamespace(path=self._loaded_from), {"base_url": "base_url", "api_token_env_var": "secret_env_var"}, service="GoodData")
    @property
    def defs_state_config(self) -> DefsStateConfig:
        return DefsStateConfig.from_args(self.defs_state, default_key=f"GoodDataWorkspaceComponent[{self.resource_key or self.base_url}/{self.workspace_id}]")

    def write_state_to_path(self, state_path: Path) -> None:
        self = self._connected()
        state: Dict[str, Any] = {}
        if self.demo_mode:
            state = _DEMO
        else:
            try:
                state = _read_workspace(_GoodData(self))
            except _NotSignedIn as e:  # no login here (a build, say): load without assets instead of failing the project
                dg.get_dagster_logger().warning(f"{e} No GoodData assets until it is and the state is refreshed.")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"base_url": "base_url", "api_token_env_var": "secret_env_var"}, required=["base_url"], service="GoodData")
        return StateBackedComponent.build_defs(self, context)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        if self.clear_scope not in ("data_source", "workspace"):
            raise ValueError(f"clear_scope is 'data_source' or 'workspace', not {self.clear_scope!r}.")
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path and state_path.exists() else {}
        if not state:
            return dg.Definitions()
        prefix = _bi_slug("_".join(self.asset_key_prefix))
        dashboards = [d for d in state["dashboards"] if _bi_selected(d["name"], self.include_dashboards, self.exclude_dashboards)]
        used = {i for d in dashboards for i in d["datasets"]}
        datasets = [d for d in state["datasets"] if _bi_selected(d["name"], self.include_datasets, self.exclude_datasets) and (not self.include_dashboards or d["id"] in used)]
        on_dashboards = {i for d in dashboards for i in d["charts"]}
        charts = [c for c in state["charts"] if self.include_charts and (not self.include_dashboards or c["id"] in on_dashboards)]

        slugs = {what: _bi_slugs(items) for what, items in (("dataset", datasets), ("chart", state["charts"]), ("dashboard", state["dashboards"]))}
        specs = {}
        for d in datasets:
            tables = [d["table"]] if d["table"] else _bi_sql_tables(d["sql"])
            specs[d["id"]] = _bi_spec(
                self, "dataset", d, slugs["dataset"][d["id"]], deps=[_bi_table_key(self, t) for t in tables], kinds={"gooddata", "dataset"}, description=d.get("description"),
                metadata={"gooddata/id": d["id"], "gooddata/data_source": d["source"], "gooddata/sql": dg.MetadataValue.md(f"```sql\n{d['sql']}\n```") if d["sql"] else None},
            )

        def upstream(thing):
            return {specs[i].key for i in thing["datasets"] if i in specs}

        chart_specs = {c["id"]: _bi_spec(self, "chart", c, slugs["chart"][c["id"]], deps=upstream(c), kinds={"gooddata", "chart"}, description=c.get("description"), metadata={"gooddata/id": c["id"]}) for c in charts}
        dashboard_specs = []
        for d in dashboards:
            shown = [i for i in d["charts"] if i in chart_specs]
            covered = {i for c in charts if c["id"] in shown for i in c["datasets"]}
            deps = {chart_specs[i].key for i in shown} | {specs[i].key for i in d["datasets"] if i in specs and i not in covered}
            url = f"{self.base_url.rstrip('/')}/dashboards/#/workspace/{self.workspace_id}/dashboard/{d['id']}"
            dashboard_specs.append(_bi_spec(self, "dashboard", d, slugs["dashboard"][d["id"]], deps=deps, kinds={"gooddata", "dashboard"}, description=d.get("description"),
                                            metadata={"gooddata/id": d["id"], "gooddata/url": dg.MetadataValue.url(url)}))

        assets: List[Any] = [*chart_specs.values(), *dashboard_specs]
        if specs:
            automations = [_bi_find(state["automations"], a, "automation") for a in self.automations or []]
            assets.append(self._dataset_assets(f"{prefix}_datasets", datasets, specs, automations))
        for export in self.exports or []:
            assets.append(self._export_asset(export, state, slugs, upstream))
        return dg.Definitions(assets=assets)

    def _dataset_assets(self, name, datasets, specs, automations):
        @dg.multi_asset(name=name, specs=list(specs.values()), can_subset=True)
        def _new_data(context: dg.AssetExecutionContext):
            chosen = [d for d in datasets if specs[d["id"]].key in context.selected_asset_keys]
            sources = sorted({d["source"] for d in chosen if d["source"]})
            gooddata = None if self.demo_mode else _GoodData(self)
            if gooddata and sources:
                if self.clear_scope == "workspace":
                    got = gooddata.call("POST", "actions/workspaces/{ws}/uploadNotification", ok=(200, 204, 404), json={"dataSourceIds": sources})
                    if got.status_code == 404:
                        raise dg.Failure("GoodData can't reload a single workspace on this account. Set clear_scope to data_source, or ask GoodData to turn on workspace cache invalidation.")
                else:
                    for source in sources:
                        gooddata.call("POST", f"actions/dataSources/{source}/uploadNotification", ok=(200, 204))
            context.log.info(f"Told GoodData about new data in {', '.join(sources) or 'nothing'}")
            for a in automations:
                if gooddata:
                    gooddata.call("POST", f"actions/workspaces/{{ws}}/automations/{a['id']}/trigger", ok=(200, 204))
                context.log.info(f"Started the automation {a['name']!r}")
            for d in chosen:
                yield dg.MaterializeResult(asset_key=specs[d["id"]].key, metadata={"gooddata/data_source": d["source"] or "none", "gooddata/automations": ", ".join(a["name"] for a in automations) or "none"})

        return _new_data

    def _export_asset(self, export, state, slugs, upstream):
        unknown = set(export) - {"dashboard", "chart", "format"}
        if unknown or ("dashboard" in export) == ("chart" in export):
            raise ValueError(f"An export names either a dashboard or a chart, and maybe a format. Got: {export}.")
        what = "dashboard" if "dashboard" in export else "chart"
        thing = _bi_find(state[f"{what}s"], export[what], what)
        kind = str(export.get("format") or ("PDF" if what == "dashboard" else "CSV")).upper()
        if kind not in (("PDF",) if what == "dashboard" else ("CSV", "XLSX", "HTML", "PDF")):
            raise ValueError(f"GoodData can't save a {what} as {kind}.")
        slug = f"{slugs[what][thing['id']]}_{kind.lower()}"
        spec = _bi_spec(self, "export", {"id": f"export:{thing['id']}", "name": f"{thing['name']} ({kind})"}, slug, deps=upstream(thing), kinds={"gooddata", "file"},
                        description=f"The GoodData {what} {thing['name']!r}, saved as {kind}.", metadata={"gooddata/id": thing["id"]})

        @dg.multi_asset(name=spec.key.to_python_identifier(), specs=[spec])
        def _export(context: dg.AssetExecutionContext):
            file_name = _bi_file_name(self.export_file_name, thing["name"], kind.lower(), context)
            if self.demo_mode:
                content = b"demo"
            else:
                body = {"fileName": file_name.rsplit(".", 1)[0].rsplit("/", 1)[-1]}
                body.update({"dashboardId": thing["id"]} if what == "dashboard" else {"visualizationObject": thing["id"], "format": kind})
                content = _GoodData(self).export("visual" if what == "dashboard" else "tabular", body, self.export_timeout_seconds, self.poll_interval_seconds)
            path = _bi_save(self.export_folder, file_name, content)
            return dg.MaterializeResult(metadata={"path": dg.MetadataValue.path(path), "size_bytes": len(content)})

        return _export
