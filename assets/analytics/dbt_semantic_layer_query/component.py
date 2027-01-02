"""DbtSemanticLayerQueryComponent -- query dbt's Semantic Layer and materialize the result as a DataFrame.

Gets numbers from governed metric definitions (MetricFlow metrics in a dbt project) instead of ad-hoc SQL:
the asset names metrics, group-bys and filters, and dbt compiles the SQL and runs it on the warehouse.

API: the dbt Semantic Layer GraphQL API (https://<host>/api/graphql).
  1. mutation createQuery(environmentId, metrics, groupBy, where, orderBy, limit) -> queryId
  2. poll query(environmentId, queryId, pageNum) {status error sql totalPages jsonResult|arrowResult}
     until status is SUCCESSFUL or FAILED, then fetch the remaining pages.
Docs: https://docs.getdbt.com/docs/dbt-cloud-apis/sl-graphql

Auth: a dbt service token (Semantic Layer Only / Metadata Only permission) in the env var named by
`service_token_env_var`, and the dbt environment id in the env var named by `environment_id_env_var`.
Both are read when the asset runs, never at load time.

`where` filters use dbt's own Jinja syntax ({{ Dimension('customer__region') }} = 'EMEA'). Dagster's
component YAML is itself rendered as Jinja at load time, so in defs.yaml wrap such a filter in
{% raw %}...{% endraw %} (see README). A partitioned run substitutes {partition_key}, {partition_date},
{partition_start} and {partition_end} (single braces) inside `where`.
"""
import base64
import json
import os
import re
import time
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator

DEFAULT_HOST = "semantic-layer.cloud.getdbt.com"

# MetricFlow's standard time granularities (TimeGranularity enum in the GraphQL schema).
STANDARD_GRAINS = (
    "nanosecond", "microsecond", "millisecond", "second", "minute", "hour",
    "day", "week", "month", "quarter", "year",
)
_GRAIN_SUFFIX = re.compile(r"^(?P<name>.+?)__(?P<grain>" + "|".join(STANDARD_GRAINS) + r")$", re.IGNORECASE)

CREATE_QUERY = """
mutation CreateQuery(
  $environmentId: BigInt!,
  $metrics: [MetricInput!]!,
  $groupBy: [GroupByInput!],
  $where: [WhereInput!],
  $orderBy: [OrderByInput!],
  $limit: Int
) {
  createQuery(
    environmentId: $environmentId,
    metrics: $metrics,
    groupBy: $groupBy,
    where: $where,
    orderBy: $orderBy,
    limit: $limit
  ) {
    queryId
  }
}
""".strip()

_POLL_QUERY = """
query GetQueryResults($environmentId: BigInt!, $queryId: String!, $pageNum: Int!) {
  query(environmentId: $environmentId, queryId: $queryId, pageNum: $pageNum) {
    status
    error
    sql
    totalPages
    %s
  }
}
""".strip()


def poll_query(result_format: str) -> str:
    """The polling query, asking for jsonResult (default) or arrowResult."""
    return _POLL_QUERY % ("arrowResult" if result_format == "arrow" else "jsonResult")


def _grain(value: Optional[str]) -> Optional[str]:
    """Standard grains go upper-case (the TimeGranularity enum); a custom granularity name is passed as written."""
    if value is None or str(value).strip() == "":
        return None
    value = str(value).strip()
    return value.upper() if value.lower() in STANDARD_GRAINS else value


def normalize_group_by_item(item: Union[str, Dict[str, Any]]) -> Dict[str, Any]:
    """'customer__region' -> {name}; 'metric_time__month' -> {name: metric_time, grain: MONTH};
    {name, grain} -> {name, grain} (grain upper-cased when standard)."""
    if isinstance(item, str):
        text = item.strip()
        if not text:
            raise ValueError("group_by entries must be non-empty")
        match = _GRAIN_SUFFIX.match(text)
        if match:
            return {"name": match.group("name"), "grain": _grain(match.group("grain"))}
        return {"name": text}
    if isinstance(item, dict):
        name = str(item.get("name") or "").strip()
        if not name:
            raise ValueError(f"group_by entry {item!r} needs a 'name'")
        unknown = set(item) - {"name", "grain"}
        if unknown:
            raise ValueError(f"group_by entry {item!r} has unknown keys {sorted(unknown)} (allowed: name, grain)")
        grain = _grain(item.get("grain"))
        if grain is None:
            match = _GRAIN_SUFFIX.match(name)
            if match:
                return {"name": match.group("name"), "grain": _grain(match.group("grain"))}
            return {"name": name}
        return {"name": name, "grain": grain}
    raise ValueError(f"group_by entries must be a string or a {{name, grain}} mapping, got {item!r}")


def normalize_order_by_item(item: Union[str, Dict[str, Any]], metrics: List[str]) -> Dict[str, Any]:
    """'-order_total' (descending) / 'order_total' -> {metric: {name}, descending};
    'metric_time__month' -> {groupBy: {name, grain}, descending};
    {metric: name} / {group_by: name | {name, grain}, grain?, descending?} likewise.
    A bare string naming one of `metrics` orders by that metric, anything else by a group-by."""
    if isinstance(item, str):
        text = item.strip()
        descending = text.startswith("-")
        text = text.lstrip("-").strip()
        if not text:
            raise ValueError("order_by entries must be non-empty")
        if text in metrics:
            return {"metric": {"name": text}, "descending": descending}
        return {"groupBy": normalize_group_by_item(text), "descending": descending}
    if isinstance(item, dict):
        descending = bool(item.get("descending", False))
        metric = item.get("metric")
        group_by = item.get("group_by", item.get("groupBy"))
        if bool(metric) == bool(group_by):
            raise ValueError(f"order_by entry {item!r} needs exactly one of 'metric' or 'group_by'")
        if metric:
            name = metric.get("name") if isinstance(metric, dict) else metric
            return {"metric": {"name": str(name).strip()}, "descending": descending}
        if isinstance(group_by, str) and item.get("grain"):
            group_by = {"name": group_by, "grain": item["grain"]}
        return {"groupBy": normalize_group_by_item(group_by), "descending": descending}
    raise ValueError(f"order_by entries must be a string or a mapping, got {item!r}")


def graphql_url(host: str) -> str:
    """'semantic-layer.emea.dbt.com' -> 'https://semantic-layer.emea.dbt.com/api/graphql'. A full URL is kept
    (with /api/graphql added when it has no path)."""
    host = (host or DEFAULT_HOST).strip().rstrip("/")
    if not re.match(r"^https?://", host):
        host = "https://" + host
    scheme_and_rest = host.split("://", 1)[1]
    if "/" not in scheme_and_rest:
        host += "/api/graphql"
    return host


def decode_json_result(value: Any):
    """jsonResult is pandas JSON (orient=table), base64-encoded by default. Accepts base64 text, raw JSON text,
    or an already-parsed object."""
    import io

    import pandas as pd

    if value is None:
        return None
    if isinstance(value, (dict, list)):
        obj = value
        text = json.dumps(value)
    else:
        text = str(value).strip()
        if not text.startswith(("{", "[")):
            text = base64.b64decode(text).decode("utf-8")
        obj = json.loads(text)
    if isinstance(obj, dict) and isinstance(obj.get("schema"), dict) and "data" in obj:
        try:
            df = pd.read_json(io.StringIO(text), orient="table")
            return df.reset_index(drop=True)
        except Exception:  # noqa: BLE001 - fall back to the plain records below
            pass
        index_fields = obj["schema"].get("primaryKey") or []
        df = pd.DataFrame(obj["data"])
        return df.drop(columns=[c for c in index_fields if c in df.columns])
    if isinstance(obj, dict) and "data" in obj:
        return pd.DataFrame(obj["data"])
    return pd.DataFrame(obj)


def decode_arrow_result(value: Optional[str]):
    """arrowResult is a base64-encoded Arrow IPC stream. pyarrow is imported only here."""
    if value is None:
        return None
    try:
        import pyarrow as pa
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise ImportError("DbtSemanticLayerQueryComponent needs pyarrow for result_format='arrow': pip install pyarrow") from exc
    raw = base64.b64decode(value)
    try:
        table = pa.ipc.open_stream(pa.BufferReader(raw)).read_all()
    except pa.ArrowInvalid:
        table = pa.ipc.open_file(pa.BufferReader(raw)).read_all()
    return table.to_pandas()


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


class DbtSemanticLayerQueryComponent(dg.Component, dg.Model, dg.Resolvable):
    """Query dbt's Semantic Layer (governed metrics) and materialize the result as a pandas DataFrame.

    Example -- monthly revenue by region for EMEA (note the {% raw %} around dbt's own Jinja):

        ```yaml
        type: dagster_community_components.DbtSemanticLayerQueryComponent
        attributes:
          asset_name: revenue_by_region_monthly
          metrics: [revenue, order_count]
          group_by:
            - metric_time__month
            - customer__region
          where:
            - "{% raw %}{{ Dimension('customer__region') }}{% endraw %} = 'EMEA'"
          order_by: [-revenue]
          limit: 100
          environment_id_env_var: DBT_CLOUD_ENVIRONMENT_ID
          service_token_env_var: DBT_CLOUD_SERVICE_TOKEN
        ```
    """

    asset_name: str = Field(description="Name of the asset this component creates (a DataFrame of the query result).")
    metrics: List[str] = Field(
        description="Semantic Layer metric names to query, e.g. [revenue, order_count]. At least one.",
    )
    group_by: List[Union[str, Dict[str, Any]]] = Field(
        default_factory=list,
        description=(
            "Dimensions / entities to group by. Each item is a name ('customer__region'), a name with a time-grain "
            "suffix ('metric_time__month'), or a mapping {name: metric_time, grain: month}."
        ),
    )
    where: List[str] = Field(
        default_factory=list,
        description=(
            "Filters in dbt's where syntax, e.g. \"{{ Dimension('customer__region') }} = 'EMEA'\" or "
            "\"{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'\". In defs.yaml wrap the {{ ... }} in "
            "{% raw %}...{% endraw %} so Dagster's own YAML templating leaves it for dbt. On a partitioned run "
            "{partition_key}, {partition_date}, {partition_start} and {partition_end} are substituted."
        ),
    )
    order_by: List[Union[str, Dict[str, Any]]] = Field(
        default_factory=list,
        description=(
            "Ordering. A metric or group-by name, prefixed with '-' for descending ('-revenue', 'metric_time__month'), "
            "or a mapping {metric: revenue, descending: true} / {group_by: metric_time, grain: month}."
        ),
    )
    limit: Optional[int] = Field(default=None, ge=1, description="Maximum rows dbt returns. Unset for no limit.")
    environment_id_env_var: str = Field(
        default="DBT_CLOUD_ENVIRONMENT_ID",
        description="Env var holding the dbt environment id (the deployment environment with the Semantic Layer configured).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a dbt Semantic Layer login in this project (a service_login_resource component). It fills in whichever of these are left empty: service_token_env_var, host.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    service_token_env_var: str = Field(
        default="DBT_CLOUD_SERVICE_TOKEN",
        description="Env var holding a dbt service token with Semantic Layer access.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    host: str = Field(
        default="semantic-layer.cloud.getdbt.com",
        description=(
            "Semantic Layer host: semantic-layer.cloud.getdbt.com (North America), semantic-layer.emea.dbt.com (EMEA), "
            "semantic-layer.au.dbt.com (APAC), or semantic-layer.<your access URL> for single tenant / multi-cell. "
            "A full https:// URL is also accepted."
        ),
    )
    timeout_seconds: int = Field(
        default=300, ge=1, description="Give up (and fail the run) if the query has not finished after this many seconds."
    )
    poll_interval_seconds: float = Field(default=1.0, gt=0, description="Seconds between status polls.")
    result_format: Literal["json", "arrow"] = Field(
        default="json",
        description="Ask dbt for jsonResult (default, no extra dependency) or arrowResult (base64 Arrow IPC, needs pyarrow; better for large results).",
    )
    include_compiled_sql: bool = Field(
        default=True, description="Attach the SQL dbt compiled for the query to the materialization metadata (compiled_sql)."
    )
    include_preview_metadata: bool = Field(default=True, description="Attach a markdown preview of the result (metadata key 'preview').")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows in the preview when include_preview_metadata=True.")

    group_name: Optional[str] = Field(default="dbt_semantic_layer", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'dbt', 'semantic-layer').")
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream Dagster asset keys this query depends on (e.g. the dbt models behind the metrics), for lineage.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None. Use the {partition_*} tokens in `where` to scope each run.",
    )
    partition_start: Optional[str] = Field(
        default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types."
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None, description="Comma-separated values for static or multi partitioning, e.g. 'emea,amer,apac'."
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'."
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None, description="Required when partition_type='cron'. A cron expression, e.g. '0 0 * * 1-5' for weekdays only."
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'."
    )
    partition_end_offset: int = Field(
        default=0, description="end_offset for time-based partitions: 0 (default) holds only completed windows; 1 includes the current one."
    )
    partition_timezone: Optional[str] = Field(
        default=None, description="IANA timezone for time-based partitions (UTC when unset)."
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill strategy for a partitioned asset. 'single_run' runs a whole range at once: filter with "
            "{partition_start}/{partition_end} (not {partition_key}) so the range is covered. Leave unset for one run per partition."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None, description="For backfill_policy='multi_run' only: maximum partitions per run."
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(data, lists=("owners", "kinds", "deps", "metrics"), csv=(), tags=("tags",))
        if isinstance(data, dict):
            data = dict(data)
            for key in ("where", "group_by", "order_by"):  # a single item may be written without the list
                if isinstance(data.get(key), (str, dict)):
                    data[key] = [data[key]]
        return data

    @model_validator(mode="after")
    def _check(self):
        if not self.metrics:
            raise ValueError("DbtSemanticLayerQueryComponent: set at least one metric in `metrics`.")
        for item in self.group_by:
            normalize_group_by_item(item)
        for item in self.order_by:
            normalize_order_by_item(item, self.metrics)
        if any(not isinstance(w, str) or not w.strip() for w in self.where):
            raise ValueError("DbtSemanticLayerQueryComponent: `where` entries must be non-empty strings.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="dbt Semantic Layer Query", editable=True)

    # -- request building (pure, no secrets) ----------------------------------

    def query_variables(self, environment_id: int, partition_tokens: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """GraphQL variables for createQuery; `where` gets the run's {partition_*} tokens substituted."""
        where = [_substitute_partition(w, partition_tokens or {}) for w in self.where]
        variables: Dict[str, Any] = {
            "environmentId": environment_id,
            "metrics": [{"name": m} for m in self.metrics],
            "groupBy": [normalize_group_by_item(g) for g in self.group_by],
            "where": [{"sql": w} for w in where],
            "orderBy": [normalize_order_by_item(o, self.metrics) for o in self.order_by],
        }
        if self.limit is not None:
            variables["limit"] = self.limit
        return variables

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"service_token_env_var": "secret_env_var", "host": "base_url"}, service="dbt Semantic Layer")
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
            self.partition_dimensions, cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset,
            timezone=self.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        component = self
        kinds = set(self.kinds or [])
        kinds.update({"dbt", "semantic-layer"})

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            group_name=self.group_name,
            description=self.description or (
                f"dbt Semantic Layer query: metrics={self.metrics}, group_by={self.group_by or []}."
            ),
            owners=self.owners,
            tags=self.tags,
            kinds=kinds,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _query(context: dg.AssetExecutionContext):
            return component._run(context)

        return dg.Definitions(assets=[_query])

    # -- execution --------------------------------------------------------------

    def _run(self, context):
        import pandas as pd

        try:
            import requests
        except ImportError as exc:  # pragma: no cover - requests ships with dagster
            raise ImportError("DbtSemanticLayerQueryComponent needs requests: pip install requests") from exc

        token = os.environ.get(self.service_token_env_var)
        if not token:
            raise dg.Failure(f"env var {self.service_token_env_var!r} is unset -- set it to a dbt service token with Semantic Layer access.")
        raw_env_id = (os.environ.get(self.environment_id_env_var) or "").strip()
        if not raw_env_id:
            raise dg.Failure(f"env var {self.environment_id_env_var!r} is unset -- set it to the dbt environment id.")
        try:
            environment_id = int(raw_env_id)
        except ValueError:
            raise dg.Failure(f"env var {self.environment_id_env_var!r} must hold a numeric dbt environment id, got {raw_env_id!r}.") from None

        url = graphql_url(self.host)
        headers = {
            "Authorization": token if token.lower().startswith("bearer ") else f"Bearer {token}",
            "Content-Type": "application/json",
        }
        request_timeout = min(60, self.timeout_seconds)

        def call(query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
            resp = requests.post(url, json={"query": query, "variables": variables}, headers=headers, timeout=request_timeout)
            if resp.status_code >= 400:
                raise dg.Failure(f"dbt Semantic Layer API returned HTTP {resp.status_code}: {resp.text[:1000]}")
            body = resp.json()
            if body.get("errors"):
                messages = "; ".join(str(e.get("message", e)) if isinstance(e, dict) else str(e) for e in body["errors"])
                raise dg.Failure(f"dbt Semantic Layer GraphQL error: {messages}")
            return body.get("data") or {}

        tokens = _partition_vars(context)
        variables = self.query_variables(environment_id, tokens)
        context.log.info(
            f"[dbt-sl] createQuery metrics={self.metrics} group_by={variables['groupBy']} "
            f"where={[w['sql'] for w in variables['where']]} -> {url}"
        )
        created = (call(CREATE_QUERY, variables).get("createQuery") or {})
        query_id = created.get("queryId")
        if not query_id:
            raise dg.Failure(f"dbt Semantic Layer createQuery returned no queryId: {created!r}")
        query_id = str(query_id)

        poll = poll_query(self.result_format)
        deadline = time.monotonic() + self.timeout_seconds
        status = None
        while True:
            result = call(poll, {"environmentId": environment_id, "queryId": query_id, "pageNum": 1}).get("query") or {}
            status = str(result.get("status") or "").upper()
            if status == "SUCCESSFUL":
                break
            if status == "FAILED":
                raise dg.Failure(
                    f"dbt Semantic Layer query {query_id} FAILED: {result.get('error') or 'no error message returned'}",
                    metadata={"query_id": query_id, "compiled_sql": dg.MetadataValue.md(f"```sql\n{result.get('sql') or ''}\n```")},
                )
            if time.monotonic() >= deadline:
                raise dg.Failure(
                    f"dbt Semantic Layer query {query_id} did not finish within {self.timeout_seconds}s (last status {status or 'unknown'})."
                )
            time.sleep(self.poll_interval_seconds)

        pages = [self._decode(result)]
        total_pages = int(result.get("totalPages") or 1)
        for page in range(2, total_pages + 1):
            more = call(poll, {"environmentId": environment_id, "queryId": query_id, "pageNum": page}).get("query") or {}
            pages.append(self._decode(more))
        frames = [p for p in pages if p is not None]
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        context.log.info(f"[dbt-sl] query {query_id} returned {len(df)} rows over {total_pages} page(s), columns={list(df.columns)}")

        metadata: Dict[str, Any] = {
            "dagster/row_count": dg.MetadataValue.int(len(df)),
            "row_count": dg.MetadataValue.int(len(df)),
            "metrics": dg.MetadataValue.json(list(self.metrics)),
            "group_by": dg.MetadataValue.json(variables["groupBy"]),
            "where": dg.MetadataValue.json([w["sql"] for w in variables["where"]]),
            "query_id": query_id,
            "pages": total_pages,
            "columns": dg.MetadataValue.json([str(c) for c in df.columns]),
            "dbt_semantic_layer_url": dg.MetadataValue.url(url),
        }
        if self.include_compiled_sql and result.get("sql"):
            metadata["compiled_sql"] = dg.MetadataValue.md(f"```sql\n{result['sql']}\n```")
        context.add_output_metadata(metadata)
        _emit_preview(context, df, self.include_preview_metadata, self.preview_rows)
        return df

    def _decode(self, result: Dict[str, Any]):
        json_result = result.get("jsonResult")
        if json_result is not None:
            return decode_json_result(json_result)
        arrow_result = result.get("arrowResult")
        if arrow_result is not None:
            return decode_arrow_result(arrow_result)
        return None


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


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END scaffold partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


# BEGIN output-preview helper (inlined per component; keep copies identical, see tests/test_output_preview.py)
def _emit_preview(context, df, enabled, n):
    """Attach a markdown preview of up to `n` rows to the asset's output metadata when `enabled`."""
    if not enabled or df is None or not hasattr(df, "head") or len(df) == 0:
        return
    try:
        import dagster as _dg

        if hasattr(df, "to_pandas"):
            df = df.to_pandas()
        sample = df.sample(min(n, len(df)), random_state=0) if len(df) > n * 10 else df.head(n)
        try:
            text = sample.to_markdown(index=False)
        except ImportError:
            text = "```\n" + sample.to_string(index=False) + "\n```"
        context.add_output_metadata({"preview": _dg.MetadataValue.md(text)})
    except Exception as exc:
        context.log.warning(f"preview emission failed: {exc}")
# END output-preview helper
