"""DagsterPlusAssetCheckEventsIngestionComponent.

Pull asset check executions from the Dagster+ GraphQL API into a DataFrame: one row per execution, with the asset
key, check name, status, severity, timestamp, run id, partition and the evaluation's metadata as JSON. Use it to keep
a history of data quality results (e.g. what enhanced_data_quality_checks records) in a warehouse table, chart pass
rates, or alert on trends.

How it reads
------------
1. `assetNodes` lists every asset and its checks (filtered by asset_keys / groups / check_names).
2. `assetCheckExecutions(assetKey, checkName, limit)` per check, ten checks per request (Dagster+ refuses a field
   that appears more than ten times in one query) -- the same query asset_check_monitor_site uses.
3. Executions older than lookback_days are dropped.

Authentication: a Dagster+ user token in the env var named by token_env_var, sent as `Dagster-Cloud-Api-Token`.
"""

import json
import re
import time
from typing import Optional

import dagster as dg
import pandas as pd
from pydantic import Field

# A setup placeholder such as __ASK_DAGSTER_ORG__ (left by the DCC agent, listed in SETUP_TODO.md) passes load-time
# format checks so the project loads; the real value is needed before the asset runs. Validators search for it (not
# fullmatch): it may sit inside a larger value, e.g. https://__ASK_DAGSTER_ORG__.dagster.cloud/prod/graphql.
_ASK_TOKEN = re.compile(r"__ASK_[A-Za-z0-9_]+__")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PER_QUERY = 10

NODES_QUERY = """query CheckEventNodes { assetNodes {
  assetKey { path } groupName
  assetChecksOrError { __typename ... on AssetChecks { checks { name } } }
} }"""

META = """metadataEntries { label __typename
  ... on TextMetadataEntry { text } ... on IntMetadataEntry { intValue intRepr } ... on FloatMetadataEntry { floatValue }
  ... on BoolMetadataEntry { boolValue } ... on JsonMetadataEntry { jsonString } ... on MarkdownMetadataEntry { mdStr }
  ... on UrlMetadataEntry { url } ... on PathMetadataEntry { path } ... on TimestampMetadataEntry { timestamp } }"""

EXEC = ("id runId status timestamp stepKey "
        "evaluation { severity success timestamp description targetMaterialization { runId timestamp } " + META + " }")

COLUMNS = ["asset_key", "check_name", "status", "success", "severity", "timestamp", "run_id", "partition",
           "description", "execution_id", "target_materialization_run_id", "metadata"]

# Metadata labels a partition key may be recorded under (the execution itself carries none in the GraphQL schema).
PARTITION_KEYS = ("dagster/partition", "partition", "partition_key")


def _post(url: str, json_body: dict, headers: dict):
    """The one HTTP call -- tests monkeypatch this."""
    import requests
    return requests.post(url, json=json_body, headers=headers, timeout=120)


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


def _meta_value(e: dict):
    if e.get("intValue") is not None:
        return int(e["intValue"])
    if e.get("intRepr") is not None:
        try:
            return int(e["intRepr"])
        except ValueError:
            return e["intRepr"]
    if e.get("floatValue") is not None:
        return float(e["floatValue"])
    if e.get("boolValue") is not None:
        return e["boolValue"]
    if e.get("jsonString") is not None:
        try:
            return json.loads(e["jsonString"])
        except ValueError:
            return e["jsonString"]
    for k in ("text", "mdStr", "url", "path", "timestamp"):
        if e.get(k) is not None:
            return e[k]
    return None


def _ts(v) -> Optional[float]:
    """Execution timestamps come as unix seconds (sometimes as a string); normalise to float seconds."""
    if v is None or v == "":
        return None
    try:
        t = float(v)
    except (TypeError, ValueError):
        return None
    return t / 1000.0 if t > 1e11 else t  # milliseconds -> seconds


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


class DagsterPlusAssetCheckEventsIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Pull asset check executions from Dagster+ (GraphQL assetCheckExecutions) into a DataFrame, one row per execution."""

    asset_name: str = Field(description="Dagster asset name of the output DataFrame.")
    graphql_url: Optional[str] = Field(default=None, description="Dagster+ GraphQL endpoint, e.g. https://acme.dagster.cloud/prod/graphql. "
                                       "Set this, or organization (+ deployment).")
    organization: Optional[str] = Field(default=None, description="Dagster+ organization: the endpoint becomes "
                                        "https://<organization>.dagster.cloud/<deployment>/graphql. Ignored when graphql_url is set.")
    deployment: str = Field(default="prod", description="Dagster+ deployment, used with organization.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Dagster+ login in this project (a service_login_resource component). It fills in whichever of these are left empty: token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    token_env_var: str = Field(default="DAGSTER_CLOUD_API_TOKEN", description="Env var holding a Dagster+ user token (the name, not the token).",
                               json_schema_extra={"ui:widget": "env_var"})
    lookback_days: int = Field(default=7, ge=1, le=365, description="Keep executions from the last this many days.")
    limit_per_check: int = Field(default=100, ge=1, le=1000, description="Most recent executions read per check.")
    asset_keys: Optional[List[str]] = Field(default=None, description="Only these assets, as slash-separated keys ('raw/orders'). Default: all.")
    groups: Optional[List[str]] = Field(default=None, description="Only assets in these groups. Default: all.")
    check_names: Optional[List[str]] = Field(default=None, description="Only checks with these names. Default: all.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    group_name: str = Field(default="dagster_plus", description="Asset group.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default: dagster-plus, asset-checks).")
    include_preview_metadata: bool = Field(default=True, description="Attach a markdown preview of the rows to the materialization.")
    preview_rows: int = Field(default=20, description="Rows in the preview.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "asset_keys", "groups", "check_names"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _check(self):
        if not self.graphql_url and not self.organization:
            raise ValueError("set graphql_url (https://<org>.dagster.cloud/<deployment>/graphql) or organization")
        if self.graphql_url and not re.match(r"^https?://", self.graphql_url) and not _ASK_TOKEN.search(self.graphql_url):
            raise ValueError("graphql_url must be an http(s) URL, e.g. https://acme.dagster.cloud/prod/graphql")
        for name, value in (("organization", self.organization), ("deployment", self.deployment)):
            if value and not re.match(r"^[A-Za-z0-9][A-Za-z0-9_-]*$", value) and not _ASK_TOKEN.search(value):
                raise ValueError(f"{name} is a name like 'acme' (letters, digits, - and _), got {value!r}")
        if not _ENV_NAME.match(self.token_env_var) and not _ASK_TOKEN.search(self.token_env_var):
            raise ValueError("token_env_var is the NAME of the env var holding the token (letters, digits, _), not the token itself")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Dagster Plus Asset Check Events Ingestion", editable=True)

    def endpoint(self) -> str:
        if self.graphql_url:
            return self.graphql_url
        return f"https://{self.organization}.dagster.cloud/{self.deployment}/graphql"

    # ---- reading -------------------------------------------------------------------------------------------------
    def _gql(self, headers: dict, query: str) -> dict:
        r = _post(self.endpoint(), {"query": query, "variables": {}}, headers)
        if r.status_code != 200:
            raise RuntimeError(f"Dagster+ GraphQL failed: HTTP {r.status_code} {str(getattr(r, 'text', ''))[:300]}")
        body = r.json()
        if body.get("errors"):
            raise RuntimeError(f"Dagster+ GraphQL errors: {body['errors']}")
        return body.get("data") or {}

    def _targets(self, headers: dict) -> list:
        nodes = self._gql(headers, NODES_QUERY).get("assetNodes") or []
        keys = set(self.asset_keys or [])
        groups = set(self.groups or [])
        names = set(self.check_names or [])
        out = []
        for n in nodes:
            path = n["assetKey"]["path"]
            key = "/".join(path)
            if keys and key not in keys:
                continue
            if groups and n.get("groupName") not in groups:
                continue
            checks = (n.get("assetChecksOrError") or {}).get("checks") or []
            for c in checks:
                if names and c["name"] not in names:
                    continue
                out.append((path, c["name"]))
        return out

    def fetch(self, now: Optional[float] = None) -> pd.DataFrame:
        token = _require_env(self.token_env_var)
        headers = {"Dagster-Cloud-Api-Token": token, "Content-Type": "application/json"}
        now = time.time() if now is None else now
        since = now - self.lookback_days * 86400
        targets = self._targets(headers)
        rows = []
        for i in range(0, len(targets), PER_QUERY):
            chunk = targets[i:i + PER_QUERY]
            fields = [f"c{j}: assetCheckExecutions(assetKey: {{ path: {json.dumps(path)} }}, checkName: {json.dumps(name)}, "
                      f"limit: {self.limit_per_check}) {{ {EXEC} }}" for j, (path, name) in enumerate(chunk)]
            data = self._gql(headers, "query CheckEvents { " + "\n".join(fields) + " }")
            for j, (path, name) in enumerate(chunk):
                for ex in data.get(f"c{j}") or []:
                    ev = ex.get("evaluation") or {}
                    t = _ts(ex.get("timestamp")) or _ts(ev.get("timestamp"))
                    if t is None or t < since:
                        continue
                    meta = {e["label"]: _meta_value(e) for e in ev.get("metadataEntries") or [] if e.get("label")}
                    part = next((meta[k] for k in PARTITION_KEYS if meta.get(k) not in (None, "")), None)
                    tm = ev.get("targetMaterialization") or {}
                    rows.append({
                        "asset_key": "/".join(path), "check_name": name, "status": ex.get("status"),
                        "success": ev.get("success"), "severity": ev.get("severity"),
                        "timestamp": pd.Timestamp(t, unit="s", tz="UTC"), "run_id": ex.get("runId"),
                        "partition": None if part is None else str(part), "description": ev.get("description"),
                        "execution_id": ex.get("id"), "target_materialization_run_id": tm.get("runId"),
                        "metadata": json.dumps(meta, default=str, sort_keys=True),
                    })
        df = pd.DataFrame(rows, columns=COLUMNS)
        if len(df):
            df = df.sort_values(["timestamp", "asset_key", "check_name"], ascending=[False, True, True]).reset_index(drop=True)
        return df

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"token_env_var": "secret_env_var"}, service="Dagster+")
        _self = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Asset check executions from Dagster+, one row per execution.",
            group_name=self.group_name,
            kinds=set(self.kinds or ["dagster-plus", "asset-checks"]),
            owners=self.owners or None,
            tags=self.asset_tags or None,
        )
        def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            df = _self.fetch()
            metadata = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "checks": dg.MetadataValue.int(int(df[["asset_key", "check_name"]].drop_duplicates().shape[0]) if len(df) else 0),
                "failed": dg.MetadataValue.int(int((df["success"] == False).sum()) if len(df) else 0),  # noqa: E712
                "lookback_days": dg.MetadataValue.int(_self.lookback_days),
            }
            if _self.include_preview_metadata and len(df):
                try:
                    metadata["preview"] = dg.MetadataValue.md(df.drop(columns=["metadata"]).head(_self.preview_rows).to_markdown(index=False))
                except Exception as exc:  # tabulate missing
                    context.log.warning(f"preview emission failed: {exc}")
            return dg.MaterializeResult(value=df, metadata=metadata)

        return dg.Definitions(assets=[_asset])
