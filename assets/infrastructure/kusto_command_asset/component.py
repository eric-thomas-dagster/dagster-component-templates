"""Kusto (Azure Data Explorer / Fabric Eventhouse KQL database) control command as an asset.

Runs ONE management (control) command -- `.set-or-append`, `.append`, `.drop table`,
`.create-merge table`, `.alter policy`, ... -- with azure-kusto-data's `execute_mgmt`, as a
pipeline step. It is the Fabric `KustoQueryLanguage` activity's `command` / `commandTimeout`.

`dataframe_from_kusto` runs a read query and returns its rows; `dataframe_to_kusto` ingests a
DataFrame. This component runs a command whose effect is on the cluster; the command's result
table (e.g. the extents a `.set-or-append` created) is recorded as metadata.

Auth: a service principal from env vars (tenant / client id / secret), else the az CLI login,
as `dataframe_from_kusto` does. azure-kusto-data is imported only when the asset runs.
"""
import os
import re
from datetime import timedelta
from typing import Any, Dict, List, Optional, Union

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


def _parse_command_timeout(value: Union[str, int, float, None]) -> Optional[timedelta]:
    """`commandTimeout` as Fabric writes it (`HH:MM:SS`, or `D.HH:MM:SS`), or a number of seconds."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return timedelta(seconds=float(value))
    s = str(value).strip()
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return timedelta(seconds=float(s))
    m = re.fullmatch(r"(?:(\d+)\.)?(\d{1,2}):(\d{2}):(\d{2})(?:\.\d+)?", s)
    if not m:
        raise ValueError(f"command_timeout {value!r}: expected 'HH:MM:SS', 'D.HH:MM:SS' or seconds")
    days, h, mi, sec = (int(x) if x else 0 for x in m.groups())
    return timedelta(days=days, hours=h, minutes=mi, seconds=sec)


def _rows_of(table: Any) -> List[Dict[str, Any]]:
    """Rows of an azure-kusto-data KustoResultTable as dicts (column name -> value)."""
    if table is None:
        return []
    cols = [getattr(c, "column_name", str(c)) for c in getattr(table, "columns", [])]
    out = []
    for row in getattr(table, "rows", []) or []:
        values = list(row) if not hasattr(row, "to_dict") else list(row.to_dict().values())
        out.append(dict(zip(cols, values)))
    return out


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


class KustoCommandAssetComponent(Component, Model, Resolvable):
    """Run one Kusto control command (`.set-or-append`, `.drop`, ...) as a Dagster asset.

    ```yaml
    type: dagster_community_components.KustoCommandAssetComponent
    attributes:
      asset_name: kql/daily_sales_rollup
      cluster_url: https://mycluster.eastus.kusto.windows.net
      database: Sales
      command: |
        .set-or-append DailySales <| Sales | summarize total = sum(amount) by bin(ts, 1d)
      command_timeout: "00:20:00"
    ```
    """

    asset_name: str = Field(description="Dagster asset key ('/' for a key path).")
    cluster_url: str = Field(
        description="Cluster URI: an ADX cluster ('https://mycluster.eastus.kusto.windows.net') or a Fabric Eventhouse query URI."
    )
    database: str = Field(description="Database (KQL database) the command runs in.")
    command: str = Field(
        description=(
            "The control command, starting with '.' (e.g. '.set-or-append T <| query', '.drop table T ifexists'). "
            "On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} are substituted."
        )
    )
    command_timeout: Optional[str] = Field(
        default=None,
        description="Server timeout for the command (Fabric commandTimeout): 'HH:MM:SS', 'D.HH:MM:SS' or seconds. Unset: the service default.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Entra app login in this project (a service_login_resource component). It fills in whichever of these are left empty: tenant_id_env_var, client_id_env_var, client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    tenant_id_env_var: Optional[str] = Field(default=None, description="Env var with the Entra ID tenant ID (service principal auth). With the two below; else the az CLI login is used.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Env var with the application (client) ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var with the client secret.", json_schema_extra={"ui:widget": "env_var"})
    dry_run: bool = Field(default=False, description="Log the command and skip it: no client is built and nothing is sent.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this command runs after (lineage only).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default azure, kusto).")
    partition_type: Optional[str] = Field(default=None, description="'daily' | 'weekly' | 'monthly' | 'hourly' to partition the asset (substitutes {partition_*} in command).")
    partition_start: Optional[str] = Field(default=None, description="First partition date (YYYY-MM-DD) when partition_type is set.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Kusto Command", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"tenant_id_env_var": "tenant_id_env_var", "client_id_env_var": "client_id_env_var", "client_secret_env_var": "secret_env_var"}, service="Microsoft Entra app")
        if not self.command.strip().startswith("."):
            raise ValueError("KustoCommandAssetComponent: command must be a control command starting with '.'; use dataframe_from_kusto for a query.")
        timeout = _parse_command_timeout(self.command_timeout)  # validate at load
        partitions_def = None
        if self.partition_type:
            import dagster as dg
            if not self.partition_start:
                raise ValueError("partition_start is required when partition_type is set.")
            cls_by_type = {
                "daily": dg.DailyPartitionsDefinition,
                "weekly": dg.WeeklyPartitionsDefinition,
                "monthly": dg.MonthlyPartitionsDefinition,
                "hourly": dg.HourlyPartitionsDefinition,
            }
            if self.partition_type not in cls_by_type:
                raise ValueError(f"partition_type must be one of {sorted(cls_by_type)}")
            partitions_def = cls_by_type[self.partition_type](start_date=self.partition_start)

        cfg = self
        kinds = self.kinds or ["azure", "kusto"]

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Kusto control command on {self.cluster_url} / {self.database}",
            owners=self.owners or [],
            kinds=set(kinds),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
            partitions_def=partitions_def,
        )
        def kusto_command(context: AssetExecutionContext) -> MaterializeResult:
            command = _substitute_partition(cfg.command, _partition_vars(context))
            base_md = {
                "cluster": MetadataValue.text(cfg.cluster_url),
                "database": MetadataValue.text(cfg.database),
                "command": MetadataValue.text(command[:1000]),
            }
            if cfg.dry_run:
                context.log.info(f"[DRY RUN] would run on {cfg.cluster_url} / {cfg.database}: {command[:500]}")
                return MaterializeResult(metadata={**base_md, "dry_run": MetadataValue.bool(True)})
            try:
                from azure.kusto.data import ClientRequestProperties, KustoClient, KustoConnectionStringBuilder
            except ImportError as e:
                raise ImportError("azure-kusto-data required: pip install azure-kusto-data") from e

            tenant = os.environ.get(cfg.tenant_id_env_var) if cfg.tenant_id_env_var else None
            client_id = os.environ.get(cfg.client_id_env_var) if cfg.client_id_env_var else None
            secret = os.environ.get(cfg.client_secret_env_var) if cfg.client_secret_env_var else None
            if tenant and client_id and secret:
                kcsb = KustoConnectionStringBuilder.with_aad_application_key_authentication(
                    cfg.cluster_url, client_id, secret, tenant
                )
            else:
                kcsb = KustoConnectionStringBuilder.with_az_cli_authentication(cfg.cluster_url)
            properties = None
            if timeout is not None:
                properties = ClientRequestProperties()
                properties.set_option(ClientRequestProperties.request_timeout_option_name, timeout)
            client = KustoClient(kcsb)
            try:
                context.log.info(f"Running control command on {cfg.cluster_url} / {cfg.database}")
                response = client.execute_mgmt(cfg.database, command, properties)
            finally:
                close = getattr(client, "close", None)
                if callable(close):
                    close()
            primary = getattr(response, "primary_results", None) or []
            rows = _rows_of(primary[0]) if primary else []
            md = {**base_md, "result_row_count": MetadataValue.int(len(rows))}
            if timeout is not None:
                md["command_timeout_seconds"] = MetadataValue.float(timeout.total_seconds())
            if rows:
                md["result_preview"] = MetadataValue.json(
                    [{k: (v if isinstance(v, (int, float, str, bool)) or v is None else str(v)) for k, v in r.items()} for r in rows[:20]]
                )
            return MaterializeResult(metadata=md)

        return Definitions(assets=[kusto_command])


def _partition_vars(context) -> Dict[str, str]:
    if not getattr(context, "has_partition_key", False):
        return {}
    key = context.partition_key
    out = {"partition_key": str(key), "partition_date": str(key)[:10]}
    try:
        window = context.partition_time_window
        out["partition_start"] = window.start.isoformat()
        out["partition_end"] = window.end.isoformat()
    except Exception:
        pass
    return out


def _substitute_partition(value: str, tokens: Dict[str, str]) -> str:
    for k, v in tokens.items():
        value = value.replace("{" + k + "}", v)
    return value
