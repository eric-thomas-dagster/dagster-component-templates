"""ThoughtSpot Workspace Component.

Puts a ThoughtSpot workspace on the asset graph: warehouse table -> ThoughtSpot table -> model -> Liveboard and
saved answer.

ThoughtSpot asks the warehouse each time someone looks, so there is no refresh to run and these assets are for
lineage only. What Dagster can do is use the results: give a saved answer's rows to other steps, and save a
Liveboard as a file once the tables behind it are up to date.

API: https://developers.thoughtspot.com/docs/rest-apiv2-reference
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


class _NotSignedIn(ValueError):
    """No login to use. Definitions still load without one."""


class _ThoughtSpot:
    def __init__(self, component):
        import requests

        def read(field):
            name = getattr(component, field)
            value = os.environ.get(name) if name else None
            if not value:
                raise _NotSignedIn(f"thoughtspot_workspace: {name} isn't set." if name else f"thoughtspot_workspace: set {field}, or resource_key to a login that has it.")
            return value

        self.base = component.base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Accept"] = "application/json"
        login = {"username": read("username_env_var"), "validity_time_in_sec": 3600}
        login.update({"secret_key": read("secret_key_env_var")} if component.secret_key_env_var else {"password": read("password_env_var")})
        if component.org:
            login["org_identifier"] = str(component.org)
        self.session.headers["Authorization"] = f"Bearer {self.post('auth/token/full', login).json()['token']}"

    def post(self, path, body, **kwargs):
        return _bi_request(self.session, "POST", f"{self.base}/api/rest/2.0/{path}", json=body, **kwargs)

    def search(self, kind, size=100, **extra):
        out, start = [], 0
        while True:
            got = self.post("metadata/search", {"metadata": [{"type": kind}], "record_offset": start, "record_size": size, **extra}).json()
            out.extend(got)
            if len(got) < size:
                return out
            start += size


def _dependents(found) -> Dict[str, set]:
    """{kind: ids} of what is built on a table. ThoughtSpot files them under the table's own id or one of its columns', and calls
    a Liveboard a PINBOARD and a saved answer a QUESTION."""
    out: Dict[str, set] = {"LOGICAL_TABLE": set(), "PINBOARD_ANSWER_BOOK": set(), "QUESTION_ANSWER_BOOK": set()}
    for groups in (found or {}).values():
        for kind, headers in (groups or {}).items():
            if kind in out:
                out[kind].update(h["id"] for h in headers or [] if not h.get("isDeleted"))
    return out


def _read_workspace(ts) -> Dict[str, Any]:
    tables, parents = {}, {}
    # What is built on a table comes with the search, so lineage doesn't cost a call per table.
    for t in ts.search("LOGICAL_TABLE", size=50, include_details=True, include_dependent_objects=True, dependent_objects_record_size=10_000, dependent_object_version="V1"):
        header = t.get("metadata_header") or {}
        if t.get("dependent_objects_is_last_batch") is False:
            dg.get_dagster_logger().warning(f"ThoughtSpot didn't list everything built on {t.get('metadata_name')}, so some of its links may be missing.")
        content = (t.get("metadata_detail") or {}).get("logicalTableContent") or {}
        mapping = content.get("tableMappingInfo") or {}
        tables[t["metadata_id"]] = {
            "id": t["metadata_id"], "name": t["metadata_name"], "type": header.get("type"), "description": header.get("description"), "changed": header.get("modified"),
            "table": {"database": mapping.get("databaseName") or header.get("databaseStripe"), "schema": mapping.get("schemaName") or header.get("schemaStripe"), "table": mapping.get("tableName") or content.get("physicalTableName")},
        }
        for kind, ids in _dependents(t.get("dependent_objects")).items():
            for i in ids - {t["metadata_id"]}:
                parents.setdefault(i, set()).add(t["metadata_id"])

    def above(i, seen):
        for p in parents.get(i, ()):
            if p not in seen:
                seen.add(p)
                above(p, seen)
        return seen

    def closest(i):
        """What something is built on directly: leave out tables that are already behind one of its other parents."""
        mine = parents.get(i, set())
        return sorted(p for p in mine if not any(p in above(other, set()) for other in mine if other != p))

    def listed(kind):
        return [
            {"id": o["metadata_id"], "name": o["metadata_name"], "description": (o.get("metadata_header") or {}).get("description"),
             "changed": (o.get("metadata_header") or {}).get("modified"), "parents": closest(o["metadata_id"])}
            for o in ts.search(kind)
        ]

    return {"models": [{**t, "parents": closest(i)} for i, t in tables.items()], "liveboards": listed("LIVEBOARD"), "answers": listed("ANSWER")}


_DEMO = {
    "models": [
        {"id": "t1", "name": "ORDERS", "type": "ONE_TO_ONE_LOGICAL", "table": {"database": "PROD", "schema": "MARTS", "table": "ORDERS"}, "parents": [], "changed": 1},
        {"id": "m1", "name": "Sales model", "type": "WORKSHEET", "table": {}, "parents": ["t1"], "changed": 1},
    ],
    "liveboards": [{"id": "l1", "name": "Sales overview", "parents": ["m1"], "changed": 1}],
    "answers": [{"id": "a1", "name": "Revenue by region", "parents": ["m1"], "changed": 1}],
}


class ThoughtSpotWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """ThoughtSpot models, Liveboards and answers as assets, with answers as tables and Liveboards as files.

    Example:
        ```yaml
        type: dagster_community_components.ThoughtSpotWorkspaceComponent
        attributes:
          base_url: https://acme.thoughtspot.cloud
          username_env_var: THOUGHTSPOT_USERNAME
          secret_key_env_var: THOUGHTSPOT_SECRET_KEY
          answers: ["Revenue by region"]
          exports:
            - liveboard: Sales overview
        ```
    """

    base_url: Optional[str] = Field(default=None, description="Address of your ThoughtSpot, such as https://acme.thoughtspot.cloud.")
    username_env_var: Optional[str] = Field(default=None, description="Env var with the user name.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with the user's password. Not needed with a secret key.", json_schema_extra={"ui:widget": "env_var"})
    secret_key_env_var: Optional[str] = Field(default=None, description="Env var with the secret key from trusted authentication, for a login without a password.", json_schema_extra={"ui:widget": "env_var"})
    org: Optional[str] = Field(default=None, description="Org to work in, by name or id. Empty uses the user's own.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a ThoughtSpot login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url, username_env_var, password_env_var, secret_key_env_var, org.")
    include_liveboards: Optional[List[str]] = Field(default=None, description="Only Liveboards whose name matches one of these patterns, such as 'Sales*'. Empty means all.")
    exclude_liveboards: Optional[List[str]] = Field(default=None, description="Leave out Liveboards whose name matches one of these patterns.")
    include_models: Optional[List[str]] = Field(default=None, description="Only models and tables whose name matches one of these patterns. Empty means all.")
    exclude_models: Optional[List[str]] = Field(default=None, description="Leave out models and tables whose name matches one of these patterns.")
    include_answers: bool = Field(default=False, description="Also show every saved answer.")
    include_tables: bool = Field(default=False, description="Also show ThoughtSpot's own entry for each warehouse table. Left out, models link straight to the warehouse tables.")
    answers: Optional[List[str]] = Field(default=None, description="Saved answers (name or id) whose numbers other steps need. Each becomes an asset that gives the answer's rows as a table.")
    answer_row_limit: int = Field(default=1000000, description="Stop with an error when an answer has more rows than this.")
    exports: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Liveboards to save as files, each its own asset. An entry names a liveboard and maybe a format (PDF, PNG, CSV or XLSX; PDF when left out) and visualizations (names or ids): {'liveboard': 'Sales overview', 'format': 'PDF'}.",
    )
    export_folder: str = Field(default="exports/thoughtspot", description="Where the files go: a local folder, or a cloud one such as s3://bucket/reports.")
    export_file_name: str = Field(default="{name}_{date}", description="File name without its ending. Can use {name}, {date}, {partition_key} and {run_id}.")
    change_sensor: bool = Field(default=False, description="Add a sensor that notes when someone edits a model, Liveboard or answer in ThoughtSpot.")
    change_sensor_interval_seconds: int = Field(default=600, description="Seconds between looks for changes.")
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
        description="Changes for single assets, by their exact name (or id) in ThoughtSpot. Each entry can set key, group_name, description, kinds and owners, and add deps, metadata and tags.",
    )
    asset_key_prefix: List[str] = Field(default=["thoughtspot"], description="First part of every asset key this makes. Give each workspace its own when you connect several.")
    group_name: Optional[str] = Field(default="thoughtspot", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags for every asset.")
    demo_mode: bool = Field(default=False, description="Use a small made-up workspace instead of calling ThoughtSpot. Shows what you get without an account.")
    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    _loaded_from: Any = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "asset_key_prefix", "include_liveboards", "exclude_liveboards", "include_models", "exclude_models", "answers"), csv=(), tags=("asset_tags", "table_keys"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="ThoughtSpot Workspace", editable=True)

    @classmethod
    def load(cls, attributes, context):
        component = super().load(attributes, context)
        component._loaded_from = context.path  # `dg utils refresh-defs-state` asks for the state without a context
        return component

    def _connected(self):
        """This component with its connection's settings, for when there is no build context."""
        if not self.resource_key or self._loaded_from is None:
            return self
        return _use_connection(self, SimpleNamespace(path=self._loaded_from), {"base_url": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var", "secret_key_env_var": "secret_env_var", "org": "account"}, service="ThoughtSpot")
    @property
    def defs_state_config(self) -> DefsStateConfig:
        where = self.resource_key or "/".join(v for v in (self.base_url, self.org) if v)
        return DefsStateConfig.from_args(self.defs_state, default_key=f"ThoughtSpotWorkspaceComponent[{where}]")

    def write_state_to_path(self, state_path: Path) -> None:
        self = self._connected()
        state: Dict[str, Any] = {}
        if self.demo_mode:
            state = _DEMO
        else:
            try:
                state = _read_workspace(_ThoughtSpot(self))
            except _NotSignedIn as e:  # no login here (a build, say): load without assets instead of failing the project
                dg.get_dagster_logger().warning(f"{e} No ThoughtSpot assets until it is and the state is refreshed.")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"base_url": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var", "secret_key_env_var": "secret_env_var", "org": "account"}, required=["base_url"], service="ThoughtSpot")
        return StateBackedComponent.build_defs(self, context)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path and state_path.exists() else {}
        if not state:
            return dg.Definitions()
        prefix = _bi_slug("_".join(self.asset_key_prefix))
        by_id = {m["id"]: m for m in state["models"]}
        slugs = {what: _bi_slugs(state[what]) for what in ("models", "liveboards", "answers")}

        def is_table(m):
            return m["type"] == "ONE_TO_ONE_LOGICAL"

        def shown(m):
            return (self.include_tables or not is_table(m)) and _bi_selected(m["name"], self.include_models, self.exclude_models)

        def spec_of(m):
            deps = {_bi_table_key(self, m["table"])} if is_table(m) and m["table"].get("table") else upstream(m)
            kind = "table" if is_table(m) else "model"
            return _bi_spec(self, kind, m, slugs["models"][m["id"]], deps=deps, kinds={"thoughtspot", kind}, description=m.get("description"),
                            metadata={"thoughtspot/id": m["id"], "thoughtspot/type": m["type"], "thoughtspot/url": self._link(f"data/tables/{m['id']}")})

        def upstream(thing, seen=()):
            """Keys of what something is built on, looking past the models and tables that aren't shown."""
            keys = set()
            for i in thing["parents"]:
                m = by_id.get(i)
                if m is None or i in seen:
                    continue
                if shown(m):
                    keys.add(model_keys[i])
                elif is_table(m):
                    keys.update({_bi_table_key(self, m["table"])} if m["table"].get("table") else ())
                else:
                    keys |= upstream(m, (*seen, i))
            return keys

        model_keys = {m["id"]: _bi_spec(self, "table" if is_table(m) else "model", m, slugs["models"][m["id"]]).key for m in state["models"] if shown(m)}
        specs = {f"models:{m['id']}": spec_of(m) for m in state["models"] if shown(m)}
        for what, kind, path, wanted in (
            ("liveboards", "liveboard", "pinboard", lambda o: _bi_selected(o["name"], self.include_liveboards, self.exclude_liveboards)),
            ("answers", "answer", "saved-answer", lambda o: self.include_answers),
        ):
            for o in state[what]:
                if wanted(o):
                    specs[f"{what}:{o['id']}"] = _bi_spec(self, kind, o, slugs[what][o["id"]], deps=upstream(o), kinds={"thoughtspot", kind}, description=o.get("description"),
                                                          metadata={"thoughtspot/id": o["id"], "thoughtspot/url": self._link(f"{path}/{o['id']}")})
        assets: List[Any] = list(specs.values())
        for wanted in self.answers or []:
            answer = _bi_find(state["answers"], wanted, "answer")
            assets.append(self._answer_asset(answer, slugs["answers"][answer["id"]], upstream(answer)))
        for export in self.exports or []:
            assets.append(self._export_asset(export, state["liveboards"], slugs["liveboards"], upstream))

        sensors = []
        if self.change_sensor:
            def look():
                now = _DEMO if self.demo_mode else _read_workspace(_ThoughtSpot(self))
                return {f"{what}:{o['id']}": (o.get("changed"), {"thoughtspot/changed_at": dg.MetadataValue.timestamp((o.get("changed") or 0) / 1000)}) for what in now for o in now[what]}

            sensors.append(_bi_change_sensor(f"{prefix}_changes", self.change_sensor_interval_seconds, {i: s.key for i, s in specs.items()}, look))
        return dg.Definitions(assets=assets, sensors=sensors)

    def _link(self, path):
        return dg.MetadataValue.url(f"{self.base_url.rstrip('/')}/#/{path}")

    def _answer_asset(self, answer, slug, deps):
        spec = _bi_spec(self, "answer_data", answer, slug, deps=deps, kinds={"thoughtspot", "pandas"}, description=f"The rows of the ThoughtSpot answer {answer['name']!r}.", metadata={"thoughtspot/id": answer["id"]})

        @_bi_table_asset(spec)
        def _rows(context: dg.AssetExecutionContext):
            import pandas as pd

            columns, rows, size = ["region", "revenue"], [["north", 120.0], ["south", 80.0]], 10000
            if not self.demo_mode:
                ts, columns, rows = _ThoughtSpot(self), [], []
                while True:
                    body = {"metadata_identifier": answer["id"], "data_format": "COMPACT", "record_offset": len(rows), "record_size": size}
                    got = ts.post("metadata/answer/data", body).json()["contents"][0]
                    columns = got["column_names"]
                    rows.extend(got["data_rows"])
                    total = got.get("available_data_row_count") or 0
                    if max(total, len(rows)) > self.answer_row_limit:
                        raise dg.Failure(f"The answer {answer['name']!r} has more than {self.answer_row_limit} rows. Raise answer_row_limit, or read the table it is built on.")
                    if not got["data_rows"] or len(rows) >= total:
                        break
            frame = pd.DataFrame(rows, columns=columns)
            context.add_output_metadata(_bi_preview(frame))
            return frame

        return _rows

    def _export_asset(self, export, liveboards, slugs, upstream):
        unknown = set(export) - {"liveboard", "format", "visualizations"}
        if unknown or not export.get("liveboard"):
            raise ValueError(f"An export names a liveboard, and maybe a format and visualizations. Got: {export}.")
        board = _bi_find(liveboards, export["liveboard"], "Liveboard")
        kind = str(export.get("format") or "PDF").upper()
        if kind not in ("PDF", "PNG", "CSV", "XLSX"):
            raise ValueError(f"ThoughtSpot can't save a Liveboard as {kind}.")
        spec = _bi_spec(self, "export", {"id": f"export:{board['id']}", "name": f"{board['name']} ({kind})"}, f"{slugs[board['id']]}_{kind.lower()}", deps=upstream(board), kinds={"thoughtspot", "file"},
                        description=f"The ThoughtSpot Liveboard {board['name']!r}, saved as {kind}.", metadata={"thoughtspot/id": board["id"]})

        @dg.multi_asset(name=spec.key.to_python_identifier(), specs=[spec])
        def _export(context: dg.AssetExecutionContext):
            content = b"demo"
            if not self.demo_mode:
                body = {"metadata_identifier": board["id"], "file_format": kind}
                if export.get("visualizations"):
                    body["visualization_identifiers"] = list(export["visualizations"])
                content = _ThoughtSpot(self).post("report/liveboard", body, headers={"Accept": "application/octet-stream"}, timeout=900).content
            # If the CSVs of several charts come packed as a zip, the file is named that way.
            path = _bi_save(self.export_folder, _bi_file_name(self.export_file_name, board["name"], "zip" if content[:4] == b"PK\x03\x04" and kind == "CSV" else kind.lower(), context), content)
            return dg.MaterializeResult(metadata={"path": dg.MetadataValue.path(path), "size_bytes": len(content)})

        return _export
