"""Cloudflare Basin Workspace Component.

Basin is Cloudflare's data platform: streams take in events, pipelines shape them with SQL, and the results land in
Apache Iceberg tables in your own R2 storage, which Basin SQL and other engines can query.

Data arrives in Basin by itself, so nothing in Dagster would know. This component puts the whole path on the asset graph
(stream -> pipeline -> table) and watches it:

- a sensor records every new version of a table with the rows it added, so steps after it can run when data has landed
- checks fail when a pipeline has stopped, when events were dropped for not matching the schema, and when table upkeep failed
- a job runs table upkeep now (merging small files, removing old versions), after a big load for example

API: https://developers.cloudflare.com/basin/ and https://developers.cloudflare.com/api/
"""
import fnmatch
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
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


def _matches(name: str, patterns) -> bool:
    return any(fnmatch.fnmatchcase(name.lower(), p.lower()) for p in patterns or [])


def _slug(text) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(text)).strip("_") or "unnamed"


def _table_path(table) -> str:
    """Where a table sits in the catalog API. Levels of a nested namespace are joined by the unit separator."""
    from urllib.parse import quote

    return f"basin-catalog/{table['bucket']}/namespaces/{quote(chr(31).join(table['namespace']), safe='')}/tables/{quote(table['name'], safe='')}"


def _full_name(table) -> str:
    return ".".join([*table["namespace"], table["name"]])


def _tokened(basin, path, key, **params):
    """Everything in a list that comes with a next_page_token."""
    while True:
        got = basin.call("GET", path, params={**params, "page_size": 100})
        yield from got.get(key) or []
        if not got.get("next_page_token"):
            return
        params["page_token"] = got["next_page_token"]


def _namespaces(basin, bucket, parent=()):
    """Every namespace of a catalog, nested ones too."""
    params = {"parent": chr(31).join(parent)} if parent else {}
    for namespace in _tokened(basin, f"basin-catalog/{bucket}/namespaces", "namespaces", **params):
        if len(namespace) > len(parent):
            yield namespace
            yield from _namespaces(basin, bucket, namespace)


def _columns(metadata) -> List[Dict[str, str]]:
    schemas = metadata.get("schemas") or []
    now = next((s for s in schemas if s.get("schema-id") == metadata.get("current-schema-id")), schemas[-1] if schemas else {})
    return [{"name": f["name"], "type": f["type"] if isinstance(f["type"], str) else str(f["type"].get("type")), "description": f.get("doc")} for f in now.get("fields") or []]


def _read_basin(basin, buckets) -> Dict[str, Any]:
    streams = [{"id": s["id"], "name": s["name"], "endpoint": s.get("endpoint"), "fields": [{"name": f.get("name"), "type": f.get("type") or "json"} for f in (s.get("schema") or {}).get("fields") or []]}
               for s in basin.numbered("pipelines/v1/streams")]
    sinks = []
    for s in basin.numbered("pipelines/v1/sinks"):
        config = s.get("config") or {}
        sinks.append({"id": s["id"], "name": s["name"], "bucket": config.get("bucket"), "path": config.get("path"), "table": config.get("table_name"), "namespace": (config.get("namespace") or "default").split(".") if config.get("table_name") else None})
    pipelines = []
    for p in basin.numbered("pipelines/v1/pipelines"):
        full = basin.call("GET", f"pipelines/v1/pipelines/{p['id']}")
        ends = full.get("tables") or []
        pipelines.append({"id": p["id"], "name": p["name"], "sql": full.get("sql"), "streams": [t["id"] for t in ends if t["type"] == "stream"], "sinks": [t["id"] for t in ends if t["type"] == "sink"]})
    catalogs = [{"bucket": c["bucket"], "warehouse": c["name"], "uri": c["catalog_uri"]}
                for c in basin.call("GET", "basin-catalog").get("warehouses") or [] if c.get("status") == "active" and (not buckets or c["bucket"] in buckets)]
    missing = set(buckets or []) - {c["bucket"] for c in catalogs}
    if missing:
        raise ValueError(f"No active Basin catalog on: {', '.join(sorted(missing))}. Turn it on in the bucket's settings, or check the name.")
    tables = []
    for c in catalogs:
        for namespace in _namespaces(basin, c["bucket"]):
            path = _table_path({"bucket": c["bucket"], "namespace": namespace, "name": ""})[:-1]
            for t in _tokened(basin, path, "identifiers"):
                table = {"bucket": c["bucket"], "namespace": namespace, "name": t["name"]}
                tables.append({**table, "columns": _columns(basin.call("GET", _table_path(table)).get("metadata") or {})})
    return {"streams": streams, "sinks": sinks, "pipelines": pipelines, "catalogs": catalogs, "tables": tables}


_DEMO = {
    "streams": [{"id": "s1", "name": "shop_events", "endpoint": "https://s1.ingest.cloudflare.com", "fields": [{"name": "user_id", "type": "string"}, {"name": "amount", "type": "float64"}]}],
    "sinks": [{"id": "k1", "name": "purchases_sink", "bucket": "shop", "path": None, "namespace": ["default"], "table": "purchases"}],
    "pipelines": [{"id": "p1", "name": "purchases", "sql": "INSERT INTO purchases_sink SELECT * FROM shop_events WHERE amount > 0", "streams": ["s1"], "sinks": ["k1"]}],
    "catalogs": [{"bucket": "shop", "warehouse": "demo_shop", "uri": "https://catalog.cloudflarestorage.com/demo/shop"}],
    "tables": [{"bucket": "shop", "namespace": ["default"], "name": "purchases", "columns": [{"name": "user_id", "type": "string", "description": None}, {"name": "amount", "type": "double", "description": None}]}],
}

_DROPPED = """
query Dropped($account: String!, $start: Time!, $end: Time!) {
  viewer { accounts(filter: {accountTag: $account}) {
    pipelinesUserErrorsAdaptiveGroups(limit: 10000, filter: {datetime_geq: $start, datetime_leq: $end}, orderBy: [count_DESC]) {
      count
      dimensions { pipelineId errorFamily errorType }
    }
  } }
}
"""
_UPKEEP = ("compaction", "snapshot_expiration")


class CloudflareBasinWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Cloudflare Basin streams, pipelines and tables as assets, watched for new data, stopped pipelines and dropped events.

    Example:
        ```yaml
        type: dagster_community_components.CloudflareBasinWorkspaceComponent
        attributes:
          account_id: "{{ env.CLOUDFLARE_ACCOUNT_ID }}"
          api_token_env_var: CLOUDFLARE_API_TOKEN
          buckets: [shop]
          table_sensor: true
          check_cron: "*/30 * * * *"
        ```
    """

    account_id: Optional[str] = Field(default=None, description="Cloudflare account id.")
    api_token_env_var: Optional[str] = Field(
        default=None, json_schema_extra={"ui:widget": "env_var"},
        description="Env var with a Cloudflare API token that can read Basin Pipelines, Basin Catalog and Account Analytics. Upkeep needs write on Basin Catalog.",
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Cloudflare login in this project (a service_login_resource component). It fills in whichever of these are left empty: account_id, api_token_env_var.")
    buckets: Optional[List[str]] = Field(default=None, description="R2 buckets whose tables to show. Empty means every bucket with a Basin catalog.")
    include_tables: Optional[List[str]] = Field(default=None, description="Only tables whose namespace.table matches one of these patterns, such as 'default.*'. Empty means all.")
    exclude_tables: Optional[List[str]] = Field(default=None, description="Leave out tables whose namespace.table matches one of these patterns. Leave out tables another step in this project writes under the same asset key.")
    include_pipelines: Optional[List[str]] = Field(default=None, description="Only pipelines whose name matches one of these patterns, with their streams. Empty means all.")
    table_key_template: str = Field(default="basin/{namespace}/{table}", description="Asset key of a table. Can use {bucket}, {namespace} and {table}, with / between the parts.")
    assets_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Changes for single assets, by stream or pipeline name, or a table's namespace.table. Each entry can set key, group_name, description, kinds and owners, and add deps, metadata and tags. Use deps on a stream to say what sends to it.",
    )
    table_sensor: bool = Field(default=False, description="Add a sensor that records each new version of a table, with its row counts, so later steps can run when data has landed.")
    table_sensor_interval_seconds: int = Field(default=60, description="Seconds between looks. Each look is one API call per table.")
    pipeline_checks: bool = Field(default=True, description="Add checks that each pipeline is running and hasn't dropped events that don't match its stream's schema.")
    dropped_events_hours: float = Field(default=24, description="How far back the dropped events check looks.")
    dropped_events_allowed: int = Field(default=0, description="How many dropped events in that time are fine.")
    maintenance_checks: bool = Field(default=True, description="Add a check on each table that Basin's own upkeep (merging small files, removing old versions) is working.")
    check_cron: Optional[str] = Field(default=None, description="When to run the checks, as a cron schedule. Empty leaves them to be run by hand or by your own schedule.")
    maintenance: Optional[List[str]] = Field(default=None, description="Add a job that runs upkeep on the tables now instead of waiting for Basin: 'compaction' merges small files, 'snapshot_expiration' removes old versions.")
    maintenance_tables: Optional[List[str]] = Field(default=None, description="Only run upkeep on tables whose namespace.table matches one of these patterns. Empty means all shown tables.")
    maintenance_cron: Optional[str] = Field(default=None, description="When to run the upkeep job, as a cron schedule. Basin already does its own upkeep, so most projects don't need this.")
    maintenance_timeout_minutes: float = Field(default=60, description="How long to wait for upkeep to finish.")
    poll_interval_seconds: float = Field(default=15, description="Seconds between looks at upkeep that is running.")
    asset_key_prefix: List[str] = Field(default=["basin"], description="First part of the asset keys of streams and pipelines, and of the names of the sensor and jobs.")
    group_name: Optional[str] = Field(default="basin", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags for every asset.")
    demo_mode: bool = Field(default=False, description="Use a small made-up account instead of calling Cloudflare. Shows what you get without an account.")
    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    _loaded_from: Any = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "asset_key_prefix", "buckets", "include_tables", "exclude_tables", "include_pipelines", "maintenance", "maintenance_tables"), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Cloudflare Basin Workspace", editable=True)

    @classmethod
    def load(cls, attributes, context):
        component = super().load(attributes, context)
        component._loaded_from = context.path  # `dg utils refresh-defs-state` asks for the state without a context
        return component

    def _connected(self):
        """This component with its connection's settings, for when there is no build context."""
        if not self.resource_key or self._loaded_from is None:
            return self
        return _use_connection(self, SimpleNamespace(path=self._loaded_from), {"account_id": "account", "api_token_env_var": "secret_env_var"}, service="Cloudflare")

    @property
    def defs_state_config(self) -> DefsStateConfig:
        where = "/".join([str(self.resource_key or self.account_id), *sorted(self.buckets or [])])
        return DefsStateConfig.from_args(self.defs_state, default_key=f"CloudflareBasinWorkspaceComponent[{where}]")

    def write_state_to_path(self, state_path: Path) -> None:
        self = self._connected()
        state: Dict[str, Any] = {}
        if self.demo_mode:
            state = _DEMO
        else:
            try:
                state = _read_basin(_Basin(self), self.buckets)
            except _NoBasinLogin as e:  # no login here (a build, say): load without assets instead of failing the project
                dg.get_dagster_logger().warning(f"cloudflare_basin_workspace: {e} No Basin assets until it is and the state is refreshed.")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"account_id": "account", "api_token_env_var": "secret_env_var"}, required=["account_id"], service="Cloudflare")
        return StateBackedComponent.build_defs(self, context)

    def _spec(self, name, key, *, deps=(), kinds=(), metadata=None, description=None) -> dg.AssetSpec:
        mine = (self.assets_by_name or {}).get(name) or {}
        unknown = set(mine) - {"key", "group_name", "description", "deps", "metadata", "tags", "kinds", "owners"}
        if unknown:
            raise ValueError(f"assets_by_name[{name!r}] has settings that don't exist: {', '.join(sorted(unknown))}.")
        return dg.AssetSpec(
            key=dg.AssetKey.from_user_string(str(mine["key"])) if mine.get("key") else key,
            group_name=mine.get("group_name", self.group_name),
            description=mine.get("description") or description,
            deps=sorted({*deps, *(dg.AssetKey.from_user_string(d) for d in mine.get("deps") or [])}),
            metadata={**{k: v for k, v in (metadata or {}).items() if v not in (None, "")}, **(mine.get("metadata") or {})},
            tags={**(self.asset_tags or {}), **{str(k): str(v) for k, v in (mine.get("tags") or {}).items()}},
            kinds=set(mine.get("kinds") or {"cloudflare", *kinds}),
            owners=mine.get("owners") or self.owners,
        )

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        unknown = set(self.maintenance or []) - set(_UPKEEP)
        if unknown:
            raise ValueError(f"maintenance can hold {' and '.join(_UPKEEP)}, not {', '.join(sorted(unknown))}.")
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path and state_path.exists() else {}
        if not state:
            return dg.Definitions()
        prefix = _slug("_".join(self.asset_key_prefix))
        pipelines = [p for p in state["pipelines"] if not self.include_pipelines or _matches(p["name"], self.include_pipelines)]
        fed = {i for p in pipelines for i in p["streams"]}
        streams = [s for s in state["streams"] if not self.include_pipelines or s["id"] in fed]
        tables = [t for t in state["tables"] if (not self.include_tables or _matches(_full_name(t), self.include_tables)) and not _matches(_full_name(t), self.exclude_tables)]
        sinks = {s["id"]: s for s in state["sinks"]}
        catalogs = {c["bucket"]: c for c in state["catalogs"]}
        console = f"https://dash.cloudflare.com/{self.account_id}"

        def columns(fields):
            return dg.TableSchema(columns=[dg.TableColumn(name=f["name"], type=f["type"], description=f.get("description")) for f in fields]) if fields else None

        stream_specs = {
            s["id"]: self._spec(s["name"], dg.AssetKey([*self.asset_key_prefix, "stream", _slug(s["name"])]), kinds={"stream"}, description=f"Events sent to the Basin stream {s['name']}.",
                                metadata={"basin/stream_id": s["id"], "basin/endpoint": s["endpoint"], "dagster/column_schema": columns(s["fields"])})
            for s in streams
        }
        pipeline_specs = {
            p["id"]: self._spec(p["name"], dg.AssetKey([*self.asset_key_prefix, "pipeline", _slug(p["name"])]), kinds={"sql"}, deps=[stream_specs[i].key for i in p["streams"] if i in stream_specs],
                                description=f"The Basin pipeline {p['name']}, which runs all the time.", metadata={"basin/pipeline_id": p["id"], "basin/sql": dg.MetadataValue.md(f"```sql\n{p['sql']}\n```") if p["sql"] else None})
            for p in pipelines
        }
        writers: Dict[tuple, set] = {}
        file_specs = []
        for p in pipelines:
            for sink in (sinks[i] for i in p["sinks"] if i in sinks):
                if sink["table"]:
                    writers.setdefault((sink["bucket"], *sink["namespace"], sink["table"]), set()).add(pipeline_specs[p["id"]].key)
                else:
                    where = f"r2://{sink['bucket']}/{sink['path'] or ''}"
                    file_specs.append(self._spec(sink["name"], dg.AssetKey([*self.asset_key_prefix, "files", _slug(sink["name"])]), kinds={"file"}, deps=[pipeline_specs[p["id"]].key], description=f"Files a Basin pipeline writes to {where}.", metadata={"basin/location": where}))
        table_specs: Dict[str, dg.AssetSpec] = {}
        for t in tables:
            path = self.table_key_template.format(bucket=_slug(t["bucket"]), namespace="/".join(_slug(n) for n in t["namespace"]), table=_slug(t["name"]))
            spec = self._spec(
                _full_name(t), dg.AssetKey([p for p in path.split("/") if p]), kinds={"iceberg", "table"}, deps=writers.get((t["bucket"], *t["namespace"], t["name"]), ()),
                description=f"The Iceberg table {_full_name(t)} in the R2 bucket {t['bucket']}.",
                metadata={"dagster/table_name": _full_name(t), "basin/bucket": t["bucket"], "basin/warehouse": catalogs[t["bucket"]]["warehouse"], "basin/catalog_uri": catalogs[t["bucket"]]["uri"],
                          "dagster/column_schema": columns(t["columns"]), "basin/url": dg.MetadataValue.url(f"{console}/r2/overview")},
            )
            table_specs[_table_path(t)] = spec
        keys = [s.key for s in table_specs.values()]
        if len(keys) != len(set(keys)):
            raise ValueError("Two Basin tables have the same asset key. Put {bucket} in table_key_template, or give one a key in assets_by_name.")

        by_path = {_table_path(t): t for t in tables}
        checks, jobs, schedules, sensors = [], [], [], []
        if self.pipeline_checks and pipelines:
            checks.append(self._pipeline_checks(f"{prefix}_pipeline_checks", pipelines, pipeline_specs))
        if self.maintenance_checks and tables:
            checks.append(self._table_checks(f"{prefix}_table_checks", table_specs))
        if checks and self.check_cron:
            job = dg.define_asset_job(f"{prefix}_checks", selection=dg.AssetSelection.checks(*checks))
            jobs.append(job)
            schedules.append(dg.ScheduleDefinition(name=f"{prefix}_checks_schedule", job=job, cron_schedule=self.check_cron))
        if self.maintenance and tables:
            job = self._maintenance_job(f"{prefix}_maintenance", [p for p, t in by_path.items() if not self.maintenance_tables or _matches(_full_name(t), self.maintenance_tables)], by_path)
            jobs.append(job)
            if self.maintenance_cron:
                schedules.append(dg.ScheduleDefinition(name=f"{prefix}_maintenance_schedule", job=job, cron_schedule=self.maintenance_cron))
        if self.table_sensor and tables:
            sensors.append(self._table_sensor(f"{prefix}_new_data", table_specs))
        return dg.Definitions(assets=[*stream_specs.values(), *pipeline_specs.values(), *file_specs, *table_specs.values()], asset_checks=checks, jobs=jobs, schedules=schedules, sensors=sensors)

    # --- new data ------------------------------------------------------------

    def _table_sensor(self, name, specs):
        @dg.sensor(name=name, minimum_interval_seconds=self.table_sensor_interval_seconds, description="Records new data in Basin's tables.")
        def _new_data(context: dg.SensorEvaluationContext):
            if self.demo_mode:
                return dg.SkipReason("Demo mode has no new data")
            basin = _Basin(self)
            seen = json.loads(context.cursor) if context.cursor else {}
            events, problems = [], []
            for path, spec in specs.items():
                try:
                    metadata = basin.call("GET", path).get("metadata") or {}
                except _BasinError as e:  # one table that was just removed shouldn't hide the others
                    if e.status != 404:
                        raise
                    problems.append(f"{spec.key.to_user_string()} is gone")
                    continue
                before = seen.get(path)
                fresh = sorted((s for s in metadata.get("snapshots") or [] if before is None or s["timestamp-ms"] > before), key=lambda s: s["timestamp-ms"])
                if not fresh:
                    seen.setdefault(path, 0)
                    continue
                seen[path] = fresh[-1]["timestamp-ms"]
                # Merging small files makes a version too, but the rows in it are the same.
                data = [s for s in fresh if (s.get("summary") or {}).get("operation") != "replace"]
                if data:
                    events.append(dg.AssetMaterialization(asset_key=spec.key, metadata=self._snapshot_metadata(data, metadata, before), description="New data in Basin"))
            cursor = json.dumps(seen)
            if events:
                return dg.SensorResult(asset_events=events, cursor=cursor)
            return dg.SensorResult(skip_reason="; ".join(problems) or "No new data", cursor=cursor)

        return _new_data

    @staticmethod
    def _snapshot_metadata(data, metadata, before):
        last = data[-1]
        summary = last.get("summary") or {}

        def total(key):
            return sum(int((s.get("summary") or {}).get(key) or 0) for s in data)

        made: Dict[str, Any] = {
            "basin/snapshot_id": str(last["snapshot-id"]), "basin/operation": summary.get("operation") or "unknown", "basin/committed_at": dg.MetadataValue.timestamp(last["timestamp-ms"] / 1000),
        }
        if summary.get("total-records") is not None:
            made["dagster/row_count"] = int(summary["total-records"])
        if summary.get("total-data-files") is not None:
            made["basin/files"] = int(summary["total-data-files"])
        # Cloudflare gives only the 10 newest versions. When all of them are new there may be more, so a sum would be too low.
        shown = metadata.get("snapshots") or []
        if before is not None and (len(shown) < 10 or any(s["timestamp-ms"] <= before for s in shown)):
            made.update({"basin/new_versions": len(data), "basin/rows_added": total("added-records"), "basin/rows_deleted": total("deleted-records")})
        return made

    # --- checks --------------------------------------------------------------

    def _pipeline_checks(self, name, pipelines, specs):
        wanted = [c for p in pipelines for c in (
            dg.AssetCheckSpec("is_running", asset=specs[p["id"]].key, description="The pipeline hasn't failed."),
            dg.AssetCheckSpec("no_events_dropped", asset=specs[p["id"]].key, description=f"No events dropped for not matching the stream's schema in the last {self.dropped_events_hours:g} hours. Basin accepts such events and then leaves them out without an error."),
        )]

        @dg.multi_asset_check(name=name, specs=wanted, can_subset=True)
        def _check(context: dg.AssetCheckExecutionContext):
            chosen = context.selected_asset_check_keys
            basin = None if self.demo_mode else _Basin(self)
            dropped: Dict[str, List[tuple]] = {}
            if basin and any(k.name == "no_events_dropped" for k in chosen):
                end = datetime.now(timezone.utc)
                start = end - timedelta(hours=self.dropped_events_hours)
                times = {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}
                got = basin.request("POST", f"{basin.API}/graphql", json={"query": _DROPPED, "variables": {"account": self.account_id, **times}})
                for account in got["data"]["viewer"]["accounts"]:
                    for group in account["pipelinesUserErrorsAdaptiveGroups"]:
                        of = group["dimensions"]
                        dropped.setdefault(of["pipelineId"].replace("-", ""), []).append((of["errorType"], group["count"]))
            for p in pipelines:
                key = specs[p["id"]].key
                if dg.AssetCheckKey(key, "is_running") in chosen:
                    now = basin.call("GET", f"pipelines/v1/pipelines/{p['id']}") if basin else {"status": "running"}
                    status, why = str(now.get("status") or "unknown"), now.get("failure_reason")
                    context.log.info(f"{p['name']} is {status}")
                    yield dg.AssetCheckResult(
                        asset_key=key, check_name="is_running", passed=not why and "fail" not in status.lower(),
                        # An outdated pipeline still runs, on the stream's or sink's earlier settings.
                        metadata={"status": status, "uses_old_stream_or_sink_settings": bool(now.get("outdated")), **({"reason": why} if why else {})},
                    )
                if dg.AssetCheckKey(key, "no_events_dropped") in chosen:
                    mine = dropped.get(p["id"].replace("-", ""), [])
                    count = sum(n for _, n in mine)
                    yield dg.AssetCheckResult(asset_key=key, check_name="no_events_dropped", passed=count <= self.dropped_events_allowed, metadata={"dropped": count, **{f"dropped/{kind}": n for kind, n in mine}})

        return _check

    def _table_checks(self, name, specs):
        wanted = {path: dg.AssetCheckSpec("upkeep_is_working", asset=spec.key, description="Basin's latest merge of small files and removal of old versions didn't fail.") for path, spec in specs.items()}

        @dg.multi_asset_check(name=name, specs=list(wanted.values()), can_subset=True)
        def _check(context: dg.AssetCheckExecutionContext):
            basin = None if self.demo_mode else _Basin(self)
            for path, check in wanted.items():
                if check.key not in context.selected_asset_check_keys:
                    continue
                problems, metadata = [], {}
                config = basin.call("GET", f"{path}/maintenance-configs")["maintenance_config"] if basin else {}
                for kind in _UPKEEP:
                    one = config.get(kind) or {}
                    metadata[kind] = one.get("state") or "unknown"
                    if one.get("next_eligible_reason") in ("held_after_user_error", "no_credential"):
                        problems.append(f"{kind} is on hold: {one['next_eligible_reason'].replace('_', ' ')}")
                latest: Dict[str, Dict[str, Any]] = {}
                for run in (basin.call("GET", f"{path}/maintenance-runs", params={"page_size": 50}).get("runs") or []) if basin else []:
                    if run["status"] != "running" and str(run.get("started_at") or "") >= str((latest.get(run["configuration_type"]) or {}).get("started_at") or ""):
                        latest[run["configuration_type"]] = run
                for kind, run in latest.items():
                    if run["status"] in ("failed", "timed_out"):
                        problems.append(f"{kind} {run['status'].replace('_', ' ')}: {run.get('customer_message') or run.get('primary_error_code') or 'no reason given'}")
                yield dg.AssetCheckResult(asset_key=check.asset_key, check_name=check.name, passed=not problems, severity=dg.AssetCheckSeverity.WARN, metadata={**metadata, **({"problems": "; ".join(problems)} if problems else {})})

        return _check

    # --- upkeep --------------------------------------------------------------

    def _maintenance_job(self, name, paths, tables):
        kinds = [k for k in _UPKEEP if k in self.maintenance]

        @dg.op(name=f"{name}_op", description="Starts upkeep on Basin's tables and waits for it.")
        def _maintain(context: dg.OpExecutionContext):
            if self.demo_mode:
                context.log.info(f"Demo: would run {', '.join(kinds)} on {len(paths)} table(s)")
                return
            basin = _Basin(self)
            waiting: Dict[str, tuple] = {}
            failed: Dict[str, str] = {}
            skipped = 0
            for path in paths:
                for kind in kinds:
                    what, request = f"{_full_name(tables[path])} {kind}", str(uuid.uuid4())
                    try:
                        basin.call("POST", f"{path}/maintenance-configs/{kind}/queue", json={"request_id": request})
                        waiting[request] = (path, what)
                    except _BasinError as e:
                        if e.status not in (409, 429):
                            failed[what] = str(e)
                            continue
                        skipped += 1  # Basin is already on it, or the table had its daily share
                        context.log.warning(f"Skipped {what}: {e}")
            end = time.monotonic() + self.maintenance_timeout_minutes * 60
            done = 0
            while waiting:
                for path in {p for p, _ in waiting.values()}:
                    for run in basin.call("GET", f"{path}/maintenance-runs", params={"page_size": 50}).get("runs") or []:
                        if run.get("request_id") not in waiting or run["status"] == "running":
                            continue
                        _, what = waiting.pop(run["request_id"])
                        if run["status"] == "succeeded":
                            done += 1
                            context.log.info(f"{what} done: {json.dumps([{o['operation']: o.get('metrics')} for o in run.get('operation_results') or []])}")
                        else:
                            failed[what] = f"{run['status']}: {run.get('customer_message') or run.get('primary_error_code') or 'no reason given'}"
                if waiting and time.monotonic() > end:
                    failed.update({what: f"not finished after {self.maintenance_timeout_minutes:g} minutes; Basin carries on with it" for _, what in waiting.values()})
                    break
                if waiting:
                    time.sleep(self.poll_interval_seconds)
            if failed:
                raise dg.Failure(f"Upkeep failed on {len(failed)} of {len(paths) * len(kinds)}", metadata=failed)
            context.add_output_metadata({"done": done, "skipped": skipped})

        @dg.job(name=name, description="Runs upkeep on Basin's tables now.")
        def _job():
            _maintain()

        return _job
