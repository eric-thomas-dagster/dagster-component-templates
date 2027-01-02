"""QuickSight Workspace Component.

Puts an Amazon QuickSight account on the asset graph: warehouse table -> dataset -> dashboard.

A dataset kept in SPICE (QuickSight's own copy of the data) is an asset you can run: it starts a refresh,
waits for it, and records the rows loaded and dropped. A dataset that asks the warehouse directly has
nothing to refresh, so it is shown for lineage only. A sensor can pick up refreshes QuickSight ran itself.

API: https://docs.aws.amazon.com/quicksight/latest/APIReference/API_CreateIngestion.html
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


_STARTED_HERE = "dagster-"  # refresh ids that start like this are ours, so the sensor doesn't report them again


class _NotSignedIn(ValueError):
    """No login to use. Definitions still load without one."""


def _quicksight(component):
    """(client, account id). Keys from the env vars named, or whatever AWS login the machine has."""
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError

    login = {}
    for field, argument in (("aws_access_key_id_env_var", "aws_access_key_id"), ("aws_secret_access_key_env_var", "aws_secret_access_key"), ("aws_session_token_env_var", "aws_session_token")):
        name = getattr(component, field)
        if name:
            login[argument] = os.environ.get(name)
            if not login[argument]:
                raise _NotSignedIn(f"quicksight_workspace: {name} isn't set.")
    try:
        session = boto3.Session(region_name=component.region or None, **login)
        if component.role_arn:
            role = session.client("sts").assume_role(RoleArn=component.role_arn, RoleSessionName="dagster-quicksight")["Credentials"]
            session = boto3.Session(region_name=session.region_name, aws_access_key_id=role["AccessKeyId"], aws_secret_access_key=role["SecretAccessKey"], aws_session_token=role["SessionToken"])
        account = component.aws_account_id or session.client("sts").get_caller_identity()["Account"]
    except NoCredentialsError as e:
        raise _NotSignedIn("quicksight_workspace: no AWS login found.") from e
    except ClientError as e:
        raise RuntimeError(f"quicksight_workspace: AWS refused the login: {e}") from e
    return session.client("quicksight"), str(account)


def _pages(call, key, **kwargs):
    """Every item of a QuickSight list call."""
    while True:
        page = call(**kwargs)
        yield from page.get(key) or []
        if not page.get("NextToken"):
            return
        kwargs["NextToken"] = page["NextToken"]


def _read_account(client, account) -> Dict[str, Any]:
    from botocore.exceptions import ClientError

    sources = {s["Arn"]: {"name": s["Name"], "type": s.get("Type")} for s in _pages(client.list_data_sources, "DataSources", AwsAccountId=account)}
    datasets, dashboards = [], []
    for d in _pages(client.list_data_sets, "DataSetSummaries", AwsAccountId=account):
        one = {"id": d["DataSetId"], "arn": d["Arn"], "name": d["Name"], "mode": d.get("ImportMode"), "tables": [], "sql": [], "parents": [], "sources": []}
        try:
            full = client.describe_data_set(AwsAccountId=account, DataSetId=d["DataSetId"])["DataSet"]
        except ClientError as e:
            # Datasets made from an uploaded file can't be described. They have no table behind them and can't be refreshed.
            if e.response["Error"]["Code"] not in ("InvalidParameterValueException", "ResourceNotFoundException"):
                raise
            one["mode"] = "FILE"
            datasets.append(one)
            continue
        for table in (full.get("PhysicalTableMap") or {}).values():
            (kind, body), = table.items()
            if body.get("DataSourceArn") in sources:
                one["sources"].append(sources[body["DataSourceArn"]]["name"])
            if kind == "RelationalTable":
                one["tables"].append({"database": body.get("Catalog"), "schema": body.get("Schema"), "table": body["Name"]})
            elif kind == "CustomSql":
                one["sql"].append(body["SqlQuery"])
        for table in (full.get("LogicalTableMap") or {}).values():
            parent = (table.get("Source") or {}).get("DataSetArn")
            if parent:
                one["parents"].append(parent)
        datasets.append(one)
    for d in _pages(client.list_dashboards, "DashboardSummaryList", AwsAccountId=account):
        full = client.describe_dashboard(AwsAccountId=account, DashboardId=d["DashboardId"])["Dashboard"]
        dashboards.append({"id": d["DashboardId"], "name": d["Name"], "datasets": (full.get("Version") or {}).get("DataSetArns") or []})
    return {"account": account, "region": client.meta.region_name, "datasets": datasets, "dashboards": dashboards}


_DEMO = {
    "account": "123456789012", "region": "us-east-1",
    "datasets": [
        {"id": "orders", "arn": "arn:orders", "name": "Orders", "mode": "SPICE", "tables": [{"database": None, "schema": "marts", "table": "orders"}], "sql": [], "parents": [], "sources": ["Warehouse"]},
        {"id": "live-stock", "arn": "arn:live-stock", "name": "Live stock", "mode": "DIRECT_QUERY", "tables": [], "sql": ["SELECT * FROM marts.stock"], "parents": [], "sources": ["Warehouse"]},
    ],
    "dashboards": [{"id": "sales", "name": "Sales overview", "datasets": ["arn:orders", "arn:live-stock"]}],
}


class QuickSightWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """QuickSight datasets and dashboards as assets, with SPICE refreshes started and waited for.

    Example:
        ```yaml
        type: dagster_community_components.QuickSightWorkspaceComponent
        attributes:
          region: us-east-1
          include_dashboards: ["Sales*"]
          refresh_sensor: true
        ```
    """

    region: Optional[str] = Field(default=None, description="AWS region of the QuickSight datasets, such as us-east-1. Empty uses the machine's default region.")
    aws_account_id: Optional[str] = Field(default=None, description="AWS account number. Empty uses the account of the login.")
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var with the AWS access key id. Empty uses the machine's own AWS login (a role or a profile).", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var with the AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var with the AWS session token, for temporary keys.", json_schema_extra={"ui:widget": "env_var"})
    role_arn: Optional[str] = Field(default=None, description="Role to switch to first, for a QuickSight account that isn't the login's own.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of an AWS access key login in this project (a service_login_resource component). It fills in whichever of these are left empty: aws_access_key_id_env_var, aws_secret_access_key_env_var, region.")
    include_datasets: Optional[List[str]] = Field(default=None, description="Only datasets whose name matches one of these patterns, such as 'Sales*'. Empty means all.")
    exclude_datasets: Optional[List[str]] = Field(default=None, description="Leave out datasets whose name matches one of these patterns.")
    include_dashboards: Optional[List[str]] = Field(default=None, description="Only dashboards whose name matches one of these patterns. Datasets no chosen dashboard uses are then left out too.")
    exclude_dashboards: Optional[List[str]] = Field(default=None, description="Leave out dashboards whose name matches one of these patterns.")
    incremental_datasets: Optional[List[str]] = Field(default=None, description="Datasets (name patterns) to refresh with only the new rows. Incremental refresh has to be set up on them in QuickSight. The rest reload in full.")
    max_parallel_refreshes: int = Field(default=5, description="How many SPICE refreshes to have running at once.")
    poll_interval_seconds: float = Field(default=15, description="Seconds between looks at a running refresh.")
    refresh_timeout_minutes: float = Field(default=120, description="Stop waiting for a refresh after this long. The refresh is cancelled.")
    refresh_sensor: bool = Field(default=False, description="Add a sensor that records refreshes Dagster didn't start: QuickSight's own schedule, or someone pressing Refresh.")
    refresh_sensor_interval_seconds: int = Field(default=300, description="Seconds between looks for such refreshes.")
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
        description="Changes for single assets, by their exact name (or id) in QuickSight. Each entry can set key, group_name, description, kinds and owners, and add deps, metadata and tags.",
    )
    asset_key_prefix: List[str] = Field(default=["quicksight"], description="First part of every asset key this makes. Give each workspace its own when you connect several.")
    group_name: Optional[str] = Field(default="quicksight", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: email addresses or team:names.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags for every asset.")
    demo_mode: bool = Field(default=False, description="Use a small made-up workspace instead of calling QuickSight. Shows what you get without an account.")
    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    _loaded_from: Any = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "asset_key_prefix", "include_datasets", "exclude_datasets", "include_dashboards", "exclude_dashboards", "incremental_datasets"), csv=(), tags=("asset_tags", "table_keys"))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="QuickSight Workspace", editable=True)

    @classmethod
    def load(cls, attributes, context):
        component = super().load(attributes, context)
        component._loaded_from = context.path  # `dg utils refresh-defs-state` asks for the state without a context
        return component

    def _connected(self):
        """This component with its connection's settings, for when there is no build context."""
        if not self.resource_key or self._loaded_from is None:
            return self
        return _use_connection(self, SimpleNamespace(path=self._loaded_from), {"aws_access_key_id_env_var": "client_id_env_var", "aws_secret_access_key_env_var": "secret_env_var", "region": "region"}, service="AWS access key")
    @property
    def defs_state_config(self) -> DefsStateConfig:
        where = "/".join(str(v) for v in (self.resource_key, self.aws_account_id, self.role_arn, self.region if not self.resource_key else None) if v)
        return DefsStateConfig.from_args(self.defs_state, default_key=f"QuickSightWorkspaceComponent[{where or 'default'}]")

    def write_state_to_path(self, state_path: Path) -> None:
        self = self._connected()
        state: Dict[str, Any] = {}
        if self.demo_mode:
            state = _DEMO
        else:
            try:
                state = _read_account(*_quicksight(self))
            except _NotSignedIn as e:  # no login here (a build, say): load without assets instead of failing the project
                dg.get_dagster_logger().warning(f"{e} No QuickSight assets until there is one and the state is refreshed.")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"aws_access_key_id_env_var": "client_id_env_var", "aws_secret_access_key_env_var": "secret_env_var", "region": "region"}, service="AWS access key")
        return StateBackedComponent.build_defs(self, context)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path and state_path.exists() else {}
        if not state:
            return dg.Definitions()
        prefix = _bi_slug("_".join(self.asset_key_prefix))
        dashboards = [d for d in state["dashboards"] if _bi_selected(d["name"], self.include_dashboards, self.exclude_dashboards)]
        by_arn = {d["arn"]: d for d in state["datasets"]}
        used, waiting = set(), [arn for d in dashboards for arn in d["datasets"]]
        while waiting:  # the datasets on the dashboards, and the ones those are made from
            arn = waiting.pop()
            if arn in by_arn and arn not in used:
                used.add(arn)
                waiting.extend(by_arn[arn]["parents"])
        datasets = [d for d in state["datasets"] if _bi_selected(d["name"], self.include_datasets, self.exclude_datasets) and (not self.include_dashboards or d["arn"] in used)]

        slugs = _bi_slugs(datasets)
        keys = {d["arn"]: _bi_spec(self, "dataset", d, slugs[d["id"]]).key for d in datasets}
        console = f"https://{state['region']}.quicksight.aws.amazon.com/sn"
        specs = {}
        for d in datasets:
            tables = [*d["tables"], *(t for sql in d["sql"] for t in _bi_sql_tables(sql))]
            specs[d["id"]] = _bi_spec(
                self, "dataset", d, slugs[d["id"]], deps=[*(_bi_table_key(self, t) for t in tables), *(keys[p] for p in d["parents"] if p in keys)], kinds={"quicksight", "dataset"},
                metadata={"quicksight/id": d["id"], "quicksight/import_mode": d["mode"], "quicksight/data_sources": ", ".join(sorted(set(d["sources"]))),
                          "quicksight/url": dg.MetadataValue.url(f"{console}/data-sets/{d['id']}"), "quicksight/sql": dg.MetadataValue.md("\n\n".join(f"```sql\n{s}\n```" for s in d["sql"])) if d["sql"] else None},
            )
        dashboard_slugs = _bi_slugs(dashboards)
        dashboard_specs = [
            _bi_spec(self, "dashboard", d, dashboard_slugs[d["id"]], deps={keys[a] for a in d["datasets"] if a in keys}, kinds={"quicksight", "dashboard"},
                     metadata={"quicksight/id": d["id"], "quicksight/url": dg.MetadataValue.url(f"{console}/dashboards/{d['id']}")})
            for d in dashboards
        ]
        spice = [d for d in datasets if d["mode"] == "SPICE"]
        assets: List[Any] = [*dashboard_specs, *(specs[d["id"]] for d in datasets if d["mode"] != "SPICE")]
        if spice:
            assets.append(self._refresh_assets(f"{prefix}_spice_refreshes", spice, specs))
        sensors = [self._refresh_sensor(f"{prefix}_refreshes", spice, specs)] if self.refresh_sensor and spice else []
        return dg.Definitions(assets=assets, sensors=sensors)

    def _refresh_assets(self, name, datasets, specs):
        checks = [dg.AssetCheckSpec("no_rows_dropped", asset=specs[d["id"]].key, description="QuickSight loaded every row. It drops rows it can't read, such as a date in another format.") for d in datasets]

        @dg.multi_asset(name=name, specs=[specs[d["id"]] for d in datasets], check_specs=checks, can_subset=True)
        def _refresh(context: dg.AssetExecutionContext):
            client, account = (None, "") if self.demo_mode else _quicksight(self)
            waiting = [d for d in datasets if specs[d["id"]].key in context.selected_asset_keys]
            running: Dict[str, Dict[str, Any]] = {}
            failed: Dict[str, str] = {}
            try:
                while waiting or running:
                    for d in list(waiting):
                        if len(running) >= max(self.max_parallel_refreshes, 1):
                            break
                        parents = set(d["parents"])
                        if any(o["arn"] in parents for o in (*waiting, *(r["dataset"] for r in running.values()))):
                            continue  # made from a dataset that is still refreshing
                        waiting.remove(d)
                        if any(o["arn"] in parents and o["id"] in failed for o in datasets):
                            failed[d["id"]] = "not refreshed, because a dataset it is made from failed"
                            continue
                        kind = "INCREMENTAL_REFRESH" if self.incremental_datasets and _bi_selected(d["name"], self.incremental_datasets, None) else "FULL_REFRESH"
                        refresh_id = f"{_STARTED_HERE}{context.run_id[:8]}-{int(time.time() * 1000)}"
                        if client:
                            try:
                                client.create_ingestion(AwsAccountId=account, DataSetId=d["id"], IngestionId=refresh_id, IngestionType=kind)
                            except client.exceptions.ClientError as e:
                                failed[d["id"]] = str(e)
                                continue
                        running[d["id"]] = {"dataset": d, "id": refresh_id, "type": kind, "since": time.monotonic()}
                        context.log.info(f"{d['name']}: {kind.replace('_', ' ').lower()} started")
                    yield from self._look(context, client, account, running, failed, specs)
                    if running:
                        time.sleep(self.poll_interval_seconds)
            finally:
                for one in running.values():  # stopped or timed out: don't leave refreshes running unwatched
                    if client:
                        client.cancel_ingestion(AwsAccountId=account, DataSetId=one["dataset"]["id"], IngestionId=one["id"])
            if failed:
                names = {d["id"]: d["name"] for d in datasets}
                raise dg.Failure(f"{len(failed)} QuickSight refresh(es) failed", metadata={names[i]: why for i, why in failed.items()})

        return _refresh

    def _look(self, context, client, account, running, failed, specs):
        """Look at every running refresh once. Gives the results of those that finished."""
        for i, one in list(running.items()):
            d, key = one["dataset"], specs[i].key
            if client:
                now = client.describe_ingestion(AwsAccountId=account, DataSetId=i, IngestionId=one["id"])["Ingestion"]
            else:
                now = {"IngestionStatus": "COMPLETED", "RowInfo": {"RowsIngested": 1000, "RowsDropped": 0, "TotalRowsInDataset": 1000}}
            status = now["IngestionStatus"]
            if status in ("FAILED", "CANCELLED"):
                error = now.get("ErrorInfo") or {}
                failed[i] = f"{status.lower()}: {error.get('Type', '')} {error.get('Message', '')}".strip()
                context.log.error(f"{d['name']} {failed[i]}")
                del running[i]
            elif status == "COMPLETED":
                del running[i]
                yield dg.MaterializeResult(asset_key=key, metadata={"quicksight/refresh_type": one["type"], **_refresh_metadata(now, one["id"])})
                if dg.AssetCheckKey(key, "no_rows_dropped") in context.selected_asset_check_keys:
                    dropped = (now.get("RowInfo") or {}).get("RowsDropped") or 0
                    yield dg.AssetCheckResult(asset_key=key, check_name="no_rows_dropped", passed=dropped == 0, severity=dg.AssetCheckSeverity.WARN, metadata={"rows_dropped": dropped})
            elif time.monotonic() - one["since"] > self.refresh_timeout_minutes * 60:
                client.cancel_ingestion(AwsAccountId=account, DataSetId=i, IngestionId=one["id"])
                failed[i] = f"cancelled: still {status.lower()} after {self.refresh_timeout_minutes:g} minutes"
                del running[i]

    def _refresh_sensor(self, name, datasets, specs):
        @dg.sensor(name=name, minimum_interval_seconds=self.refresh_sensor_interval_seconds, description="Records SPICE refreshes that Dagster didn't start.")
        def _refreshes(context: dg.SensorEvaluationContext):
            if self.demo_mode:
                return dg.SkipReason("Demo mode has no refreshes of its own")
            client, account = _quicksight(self)
            seen = json.loads(context.cursor) if context.cursor else {}
            events = []
            for d in datasets:
                since = seen.get(d["id"])
                fresh = []
                # Newest first, so one page is enough unless a dataset refreshes a hundred times between two looks.
                for r in client.list_ingestions(AwsAccountId=account, DataSetId=d["id"], MaxResults=100).get("Ingestions") or []:
                    if r["IngestionStatus"] in ("COMPLETED", "FAILED") and (since is None or r["CreatedTime"].timestamp() > since):
                        fresh.append(r)
                fresh.sort(key=lambda r: r["CreatedTime"])
                for r in fresh if since is not None else fresh[-1:]:  # the first look records only the latest one
                    seen[d["id"]] = r["CreatedTime"].timestamp()
                    if r["IngestionId"].startswith(_STARTED_HERE):
                        continue
                    if r["IngestionStatus"] == "COMPLETED":
                        events.append(dg.AssetMaterialization(asset_key=specs[d["id"]].key, metadata=_refresh_metadata(r, r["IngestionId"]), description="Refreshed by QuickSight"))
                    else:
                        error = r.get("ErrorInfo") or {}
                        events.append(dg.AssetObservation(asset_key=specs[d["id"]].key, description="Refresh failed in QuickSight",
                                                          metadata={**_refresh_metadata(r, r["IngestionId"]), "quicksight/error": f"{error.get('Type', '')} {error.get('Message', '')}".strip() or "unknown"}))
            cursor = json.dumps(seen)
            if events:
                return dg.SensorResult(asset_events=events, cursor=cursor)
            return dg.SensorResult(skip_reason="No refreshes besides Dagster's own", cursor=cursor)

        return _refreshes


def _refresh_metadata(refresh, refresh_id) -> Dict[str, Any]:
    rows = refresh.get("RowInfo") or {}
    made = {
        "quicksight/refresh_id": refresh_id, "quicksight/started_by": refresh.get("RequestSource"), "quicksight/rows_loaded": rows.get("RowsIngested"),
        "quicksight/rows_dropped": rows.get("RowsDropped"), "dagster/row_count": rows.get("TotalRowsInDataset"),
        "quicksight/seconds": refresh.get("IngestionTimeInSeconds"), "quicksight/size_bytes": refresh.get("IngestionSizeInBytes"),
    }
    return {k: v for k, v in made.items() if v is not None}
