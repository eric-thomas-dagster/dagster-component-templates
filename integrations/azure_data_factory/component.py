"""Azure Data Factory Workspace Component.

Auto-discovers ADF pipelines, triggers, and (untested) linked services /
datasets / data flows / integration runtimes and emits one Dagster asset
per object.

- `workspace:` block — `Annotated[AzureDataFactoryResource, Resolver(...)]`
- `translation:` callable — per-asset customization
  (renames / tag additions / group overrides)
- `@public get_asset_spec(props)` — override in subclasses
- `AzureDataFactoryObjectProps` + `AzureDataFactoryComponentTranslator`
- Per-kind import toggles: `import_pipelines`, `import_triggers`,
  `import_linked_services`, `import_datasets`, `import_data_flows`,
  `import_integration_runtimes` (last 4 emit external assets only —
  read-only surface, validate against your ADF factory before use)
- StateBackedComponent — discovery cached to disk.
"""

import json
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Callable, Dict, List, Optional

import dagster as dg
from dagster import AssetSpec, ComponentLoadContext, Definitions, Model, Resolvable, Resolver
from dagster._annotations import public
from dagster.components.component.state_backed_component import StateBackedComponent
from dagster.components.resolved.base import resolve_fields
from dagster.components.utils.defs_state import (
    DefsStateConfig,
    DefsStateConfigArgs,
    ResolvedDefsStateConfig,
)
from dagster.components.utils.translation import (
    TranslationFn,
    TranslationFnResolver,
)
from dagster_shared.record import record
from pydantic import Field


# ── Translator props ─────────────────────────────────────────────────────────


@record
class AzureDataFactoryObjectProps:
    """Data passed to translation callables for each imported ADF object.

    A single record describing the object so `translation:` callables
    can filter, rename, add tags, etc.

    Attributes:
        object_kind: One of 'pipeline', 'trigger', 'linked_service',
            'dataset', 'data_flow', 'integration_runtime'.
        object_name: The ADF object name.
        factory_name: The parent ADF factory.
        resource_group: The Azure resource group.
        subscription_id: The Azure subscription.
        extra: Kind-specific metadata (activities_count for pipelines, etc.).
    """
    object_kind: str
    object_name: str
    factory_name: Optional[str] = None
    resource_group: Optional[str] = None
    subscription_id: Optional[str] = None
    extra: Optional[Dict[str, Any]] = None


# ── Resource ──────────────────────────────────────────────────────────────────

class AzureDataFactoryResource(dg.ConfigurableResource):
    """Shared Azure Data Factory connection config.

    Supports both DefaultAzureCredential and explicit Service Principal auth.

    **Managed Identity on Dagster+ Hybrid, with zero stored secret:** when
    `tenant_id_env_var`/`client_id_env_var`/`client_secret_env_var` are left
    unset, `get_client()` falls back to `DefaultAzureCredential()` — and that
    credential's real chain (confirmed against the installed `azure-identity`
    package, not assumed) includes Managed Identity as one of its tried
    identities. On Dagster+ **Hybrid**, where the agent runs on your own
    Azure compute, assigning that compute a Managed Identity with the right
    ADF RBAC role means this component authenticates with NO stored secret
    at all — leave all three env var fields unset and it just works. This
    does **not** apply on Dagster+ **Serverless**: Serverless runs on
    Dagster's own infrastructure, which has no Azure-assigned identity, so
    the explicit Service Principal fields (all three set) are the only
    option there.

    **Sovereign clouds:** `azure_cloud` (default `"public"`) selects the
    Microsoft Entra authority and Azure Resource Manager endpoint for
    Azure Government or Azure China — confirmed against the installed
    `azure-identity`/`azure-mgmt-core` packages' real
    `AzureAuthorityHosts`/`AzureClouds` enums, not guessed. There is no
    Azure Germany option: that sovereign cloud was decommissioned by
    Microsoft and neither package defines an entry for it.

    Example:
        ```python
        resources = {
            "adf": AzureDataFactoryResource(
                subscription_id="12345678-...",
                resource_group_name="my-rg",
                factory_name="my-adf",
                tenant_id_env_var="AZURE_TENANT_ID",
                client_id_env_var="AZURE_CLIENT_ID",
                client_secret_env_var="AZURE_CLIENT_SECRET",
            )
        }
        ```
    """

    subscription_id: str = Field(description="Azure subscription ID")
    resource_group_name: str = Field(description="Azure resource group name")
    factory_name: str = Field(description="Azure Data Factory name")
    tenant_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the Azure AD tenant ID (optional). When any of "
            "tenant_id_env_var/client_id_env_var/client_secret_env_var is "
            "absent, falls back to DefaultAzureCredential — on Dagster+ "
            "Hybrid this means a Managed Identity assigned to the agent's "
            "own Azure compute can authenticate with no stored secret at "
            "all; on Serverless, set all three."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_id_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Azure AD client/application ID (optional — see tenant_id_env_var for the DefaultAzureCredential/Managed Identity fallback).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_secret_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Azure AD client secret (optional — see tenant_id_env_var for the DefaultAzureCredential/Managed Identity fallback).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    azure_cloud: str = Field(
        default="public",
        description=(
            "Which Azure cloud to authenticate against and issue ARM calls to: "
            "'public' (default), 'government' (Azure Government), or 'china' "
            "(Azure China). No 'germany' option -- that sovereign cloud was "
            "decommissioned by Microsoft and isn't in azure-identity's or "
            "azure-mgmt-core's own cloud enums. Wires the matching "
            "AzureAuthorityHosts entry into credential construction and the "
            "matching AzureClouds entry into DataFactoryManagementClient's "
            "cloud_setting, confirmed against the real installed SDK."
        ),
    )

    def get_client(self):
        """Return an authenticated DataFactoryManagementClient."""
        credential, cloud_setting = _build_azure_credential_and_cloud(
            self.azure_cloud,
            dg.EnvVar(self.tenant_id_env_var).get_value() if self.tenant_id_env_var else None,
            dg.EnvVar(self.client_id_env_var).get_value() if self.client_id_env_var else None,
            dg.EnvVar(self.client_secret_env_var).get_value() if self.client_secret_env_var else None,
        )
        from azure.mgmt.datafactory import DataFactoryManagementClient

        kwargs = {"cloud_setting": cloud_setting} if cloud_setting is not None else {}
        return DataFactoryManagementClient(credential, self.subscription_id, **kwargs)


# ── Shared helpers ─────────────────────────────────────────────────────────────

# Real enum values confirmed by inspecting the installed azure-identity /
# azure-mgmt-core packages directly (pip install --target /tmp/azure_inspect
# azure-identity azure-mgmt-datafactory azure-core; inspect.signature +
# __doc__ on DefaultAzureCredential/ClientSecretCredential/
# DataFactoryManagementClient), not guessed. Both AzureAuthorityHosts and
# AzureClouds define exactly public/government/china -- no 'germany' member
# in either, confirming that sovereign cloud is gone, not merely undocumented
# here.
_AZURE_CLOUD_AUTHORITIES = {
    "public": None,  # None == let the SDK default to its own public-cloud authority
    "government": "login.microsoftonline.us",
    "china": "login.chinacloudapi.cn",
}


def _cloud_setting_for(azure_cloud: str):
    """Returns the real azure.mgmt.core.tools.AzureClouds member for a given
    `azure_cloud` string, or None for 'public' (DataFactoryManagementClient's
    own default, so no kwarg needs passing). Imported lazily -- azure-mgmt-core
    is a transitive dep of azure-mgmt-datafactory, not installed standalone."""
    if azure_cloud == "public":
        return None
    from azure.mgmt.core.tools import AzureClouds
    return {
        "government": AzureClouds.AZURE_US_GOVERNMENT,
        "china": AzureClouds.AZURE_CHINA_CLOUD,
    }[azure_cloud]


def _build_azure_credential_and_cloud(
    azure_cloud: str,
    tenant_id: Optional[str],
    client_id: Optional[str],
    client_secret: Optional[str],
):
    """The ONE place credential + cloud_setting construction happens, used by both
    AzureDataFactoryResource.get_client() and the standalone _get_adf_client --
    keeps the Managed-Identity-fallback and sovereign-cloud wiring identical
    across both call sites rather than duplicated and able to drift."""
    if azure_cloud not in _AZURE_CLOUD_AUTHORITIES:
        raise ValueError(
            f"azure_cloud must be one of {sorted(_AZURE_CLOUD_AUTHORITIES)}, got {azure_cloud!r} "
            "-- there is no 'germany' option, that sovereign cloud was decommissioned by Microsoft."
        )
    from azure.identity import ClientSecretCredential, DefaultAzureCredential

    authority = _AZURE_CLOUD_AUTHORITIES[azure_cloud]
    cred_kwargs = {"authority": authority} if authority is not None else {}

    if tenant_id and client_id and client_secret:
        credential = ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
            **cred_kwargs,
        )
    else:
        # DefaultAzureCredential's real chain (confirmed against the installed
        # package's own docstring): env-var service principal, workload
        # identity, Managed Identity, then several signed-in-session fallbacks.
        # On Dagster+ Hybrid, a Managed Identity assigned to the agent's own
        # Azure compute authenticates here with zero stored secret.
        credential = DefaultAzureCredential(**cred_kwargs)

    return credential, _cloud_setting_for(azure_cloud)


def _get_adf_client(
    subscription_id: str,
    tenant_id: Optional[str],
    client_id: Optional[str],
    client_secret: Optional[str],
    azure_cloud: str = "public",
):
    """Build an ADF management client from explicit credential values."""
    credential, cloud_setting = _build_azure_credential_and_cloud(
        azure_cloud, tenant_id, client_id, client_secret,
    )
    from azure.mgmt.datafactory import DataFactoryManagementClient

    kwargs = {"cloud_setting": cloud_setting} if cloud_setting is not None else {}
    return DataFactoryManagementClient(credential, subscription_id, **kwargs)


def _matches_filters(
    name: str,
    filter_by_name_pattern: Optional[str],
    exclude_name_pattern: Optional[str],
    filter_by_tags: Optional[str],
    tags: Optional[Dict[str, str]] = None,
) -> bool:
    """Return True if *name* passes all configured filters."""
    if filter_by_name_pattern and not re.search(filter_by_name_pattern, name):
        return False
    if exclude_name_pattern and re.search(exclude_name_pattern, name):
        return False
    if filter_by_tags and tags:
        required_keys = [k.strip() for k in filter_by_tags.split(",")]
        if not all(k in tags for k in required_keys):
            return False
    return True


def _fetch_pipelines(
    client,
    resource_group_name: str,
    factory_name: str,
    filter_by_name_pattern: Optional[str],
    exclude_name_pattern: Optional[str],
    filter_by_tags: Optional[str],
) -> List[Dict[str, Any]]:
    """List all matching pipelines and return serialisable dicts."""
    result = []
    for pipeline in client.pipelines.list_by_factory(resource_group_name, factory_name):
        name = pipeline.name or ""
        if not _matches_filters(
            name,
            filter_by_name_pattern,
            exclude_name_pattern,
            filter_by_tags,
        ):
            continue
        # Count activities safely
        activities = getattr(pipeline, "activities", None) or []
        result.append(
            {
                "name": name,
                "description": getattr(pipeline, "description", None) or "",
                "parameters": list((getattr(pipeline, "parameters", None) or {}).keys()),
                "activities_count": len(activities),
            }
        )
    return result


def _fetch_triggers(
    client,
    resource_group_name: str,
    factory_name: str,
    filter_by_name_pattern: Optional[str],
    exclude_name_pattern: Optional[str],
    filter_by_tags: Optional[str],
) -> List[str]:
    """List all matching trigger names."""
    result = []
    for trigger in client.triggers.list_by_factory(resource_group_name, factory_name):
        name = trigger.name or ""
        if _matches_filters(name, filter_by_name_pattern, exclude_name_pattern, filter_by_tags):
            result.append(name)
    return result


# Terminal pipeline-run statuses, same set already used by the polling loop
# below and the observation sensor -- a run not in this set is still active.
_TERMINAL_RUN_STATUSES = ("Succeeded", "Failed", "Cancelled")


def _all_runs(query, resource_group_name: str, factory_name: str, filter_params) -> list:
    """Every run a `query_by_factory` call finds: Data Factory answers in pages."""
    runs: list = []
    while True:
        response = query(resource_group_name, factory_name, filter_params)
        runs.extend(response.value or [])
        token = getattr(response, "continuation_token", None)
        if not isinstance(token, str) or not token:
            return runs
        filter_params.continuation_token = token


def _find_active_pipeline_run(
    client, resource_group_name: str, factory_name: str, pipeline_name: str,
    lookback_hours: int = 24, parameters: Optional[Dict[str, Any]] = None,
):
    """Best-effort duplicate-run guard for the direct `pipelines.create_run` path.

    Queries `pipeline_runs.query_by_factory` (the same real SDK call this
    component's own observation sensor already uses) filtered to this one
    pipeline, over a lookback window, and returns the first run found whose
    status ISN'T in `_TERMINAL_RUN_STATUSES` -- i.e. still active -- or None.
    A run with other values for `parameters` (another partition, say) is other
    work, not a duplicate, and is passed over.

    Confirmed against the real, installed `azure-mgmt-datafactory` package
    (RunQueryFilter's documented operand/operator values), not guessed. This
    is check-then-trigger, not a lock: a run started between this query and
    the subsequent `create_run` call still races through -- an honestly
    acknowledged limitation, same as everywhere else in this repo, not a
    guarantee against every possible duplicate.
    """
    from azure.mgmt.datafactory.models import (
        RunFilterParameters,
        RunQueryFilter,
        RunQueryFilterOperand,
        RunQueryFilterOperator,
    )

    now = datetime.utcnow()
    filter_params = RunFilterParameters(
        last_updated_after=now - timedelta(hours=lookback_hours),
        last_updated_before=now,
        filters=[
            RunQueryFilter(
                operand=RunQueryFilterOperand.PIPELINE_NAME,
                operator=RunQueryFilterOperator.EQUALS,
                values_property=[pipeline_name],
            )
        ],
    )
    for run in _all_runs(client.pipeline_runs.query_by_factory, resource_group_name, factory_name, filter_params):
        if run.status in _TERMINAL_RUN_STATUSES:
            continue
        theirs = getattr(run, "parameters", None) or {}
        if all(str(theirs.get(name)) == str(value) for name, value in (parameters or {}).items()):
            return run
    return None


# ── Untested: 4 additional object-kind fetch helpers ──────────────────────
# Follow the standard Azure SDK naming convention (`client.<resource>.list_by_factory`).
# If your ADF SDK version deviates, adjust the accessor name. These emit
# external assets only (no runtime action). Validate against your factory
# before relying on them in prod.


def _fetch_by_kind(client_attr, resource_group_name: str, factory_name: str,
                   filter_by_name_pattern: Optional[str],
                   exclude_name_pattern: Optional[str],
                   filter_by_tags: Optional[str]) -> List[Dict[str, Any]]:
    """Generic best-effort list_by_factory over any ADF client attribute
    (linked_services / datasets / data_flows / integration_runtimes)."""
    result: List[Dict[str, Any]] = []
    if client_attr is None:
        return result
    try:
        iterator = client_attr.list_by_factory(resource_group_name, factory_name)
    except Exception:  # noqa: BLE001 — SDK naming may differ across versions
        return result
    for obj in iterator:
        name = getattr(obj, "name", "") or ""
        if not _matches_filters(
            name, filter_by_name_pattern, exclude_name_pattern, filter_by_tags,
        ):
            continue
        result.append({
            "name": name,
            "description": getattr(obj, "description", None) or "",
            # Best-effort — kind-specific detail fields land in `extra`.
            "type_name": getattr(getattr(obj, "properties", None), "type", None) or "",
        })
    return result


def _fetch_linked_services(client, resource_group_name, factory_name,
                           filter_by_name_pattern, exclude_name_pattern, filter_by_tags):
    """UNTESTED: list ADF linked services (data source / sink connections)."""
    return _fetch_by_kind(
        getattr(client, "linked_services", None),
        resource_group_name, factory_name,
        filter_by_name_pattern, exclude_name_pattern, filter_by_tags,
    )


def _fetch_datasets(client, resource_group_name, factory_name,
                    filter_by_name_pattern, exclude_name_pattern, filter_by_tags):
    """UNTESTED: list ADF datasets (schemas over linked services)."""
    return _fetch_by_kind(
        getattr(client, "datasets", None),
        resource_group_name, factory_name,
        filter_by_name_pattern, exclude_name_pattern, filter_by_tags,
    )


def _fetch_data_flows(client, resource_group_name, factory_name,
                      filter_by_name_pattern, exclude_name_pattern, filter_by_tags):
    """UNTESTED: list ADF Mapping Data Flows (visual transformations)."""
    return _fetch_by_kind(
        getattr(client, "data_flows", None),
        resource_group_name, factory_name,
        filter_by_name_pattern, exclude_name_pattern, filter_by_tags,
    )


def _fetch_integration_runtimes(client, resource_group_name, factory_name,
                                filter_by_name_pattern, exclude_name_pattern, filter_by_tags):
    """UNTESTED: list ADF Integration Runtimes (SSIS / Azure IR / Self-hosted IR)."""
    return _fetch_by_kind(
        getattr(client, "integration_runtimes", None),
        resource_group_name, factory_name,
        filter_by_name_pattern, exclude_name_pattern, filter_by_tags,
    )


# ── assets_by_pipeline_name helpers ───────────────────────────────────────────

def _merge_spec(base: dg.AssetSpec, ov: dict) -> dg.AssetSpec:
    """Merge an override dict into a base AssetSpec."""
    extra_deps = [dg.AssetKey.from_user_string(d) for d in ov.get("deps", [])]
    return dg.AssetSpec(
        key=dg.AssetKey.from_user_string(ov["key"]) if "key" in ov else base.key,
        description=ov.get("description", base.description),
        group_name=ov.get("group_name", base.group_name),
        metadata={**(base.metadata or {}), **(ov.get("metadata") or {})},
        tags={**(base.tags or {}), **(ov.get("tags") or {})},
        kinds=set(ov["kinds"]) if "kinds" in ov else base.kinds,
        deps=list(base.deps or []) + extra_deps,
    )


def _apply_pipeline_overrides(
    default_spec: dg.AssetSpec,
    pipeline_name: str,
    overrides: Optional[dict],
) -> list:
    """Apply assets_by_pipeline_name overrides. Returns list (1 usually, >1 if one pipeline -> multiple assets)."""
    if not overrides or pipeline_name not in overrides:
        return [default_spec]
    ov = overrides[pipeline_name]
    if isinstance(ov, list):
        return [_merge_spec(default_spec, o) for o in ov]
    return [_merge_spec(default_spec, ov)]


# ── Core definition builder (no network calls) ────────────────────────────────

# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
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

    # Both shapes set: ambiguous. Pick one.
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
# END partitions-def builder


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


def _already_recorded(context, key: dg.AssetKey, run_id: str) -> bool:
    """True when a Dagster run started this Data Factory run and wrote it down itself."""
    try:
        records = context.instance.fetch_materializations(key, limit=100).records
    except Exception:
        return False
    for record in records:
        found = record.asset_materialization.metadata.get("run_id") if record.asset_materialization else None
        if found is not None and found.value == run_id:
            return True
    return False


def _build_adf_defs(
    pipelines: List[Dict[str, Any]],
    trigger_names: List[str],
    subscription_id: str,
    resource_group_name: str,
    factory_name: str,
    tenant_id: Optional[str],
    client_id: Optional[str],
    client_secret: Optional[str],
    group_name: str,
    import_pipelines: bool,
    import_triggers: bool,
    generate_sensor: bool,
    poll_interval_seconds: int,
    filter_by_name_pattern: Optional[str],
    exclude_name_pattern: Optional[str],
    assets_by_pipeline_name: Optional[dict] = None,
    # Comprehensive options — all default to backward-compatible no-ops
    pipeline_parameters: Optional[Dict[str, Any]] = None,
    partition_type: Optional[str] = None,
    partition_start: Optional[str] = None,
    partition_values: Optional[List[str]] = None,
    partition_parameter_name: Optional[str] = None,
    max_wait_seconds: int = 3600,
    run_poll_interval_seconds: int = 30,
    wait_for_completion: bool = True,
    capture_activity_metadata: bool = True,
    owners: Optional[List[str]] = None,
    asset_tags: Optional[Dict[str, str]] = None,
    extra_kinds: Optional[List[str]] = None,
    freshness_max_lag_minutes: Optional[int] = None,
    freshness_cron: Optional[str] = None,
    upstream_asset_keys: Optional[List[str]] = None,
    retry_policy_max_retries: Optional[int] = None,
    retry_policy_delay_seconds: Optional[int] = None,
    retry_policy_backoff: str = "exponential",
    get_client_fn: Optional[Callable[..., Any]] = None,
    translation_fn: Optional[Callable[[AssetSpec, "AzureDataFactoryObjectProps"], AssetSpec]] = None,
    asset_key_prefix: Optional[List[str]] = None,
    partitions_def: Optional[dg.PartitionsDefinition] = None,
) -> dg.Definitions:
    """Build Dagster Definitions from pre-fetched ADF metadata (no network calls).

    `get_client_fn(subscription_id, tenant_id, client_id, client_secret) -> client`
    is the ONE execution seam for every ADF management-client construction below
    (pipeline trigger+poll, trigger start, observation sensor) -- defaults to the
    real `_get_adf_client`, but a caller (AzureDataFactoryComponent.get_adf_client,
    itself overridable by a subclass) can swap in a fake client for a demo/test,
    without monkeypatching a private module function.
    """
    _get_client = get_client_fn or _get_adf_client
    assets: list = []
    sensors: list = []
    # Populated by the pipeline-asset loop below with the FINAL,
    # assets_by_pipeline_name-resolved AssetKey(s) each pipeline actually got
    # (a pipeline can expand to several specs) -- consumed by the observation
    # sensor so it never re-derives `adf_pipeline_<name>` independently and
    # drifts from the real asset identity under an override.
    pipeline_name_to_keys: Dict[str, List[dg.AssetKey]] = {}

    # Build the PartitionsDefinition once (shared across all pipeline assets)
    _partitions_def = partitions_def
    if _partitions_def is not None:
        pass
    elif partition_type == "daily":
        _partitions_def = dg.DailyPartitionsDefinition(start_date=partition_start or "2024-01-01")
    elif partition_type == "weekly":
        _partitions_def = dg.WeeklyPartitionsDefinition(start_date=partition_start or "2024-01-01")
    elif partition_type == "monthly":
        _partitions_def = dg.MonthlyPartitionsDefinition(start_date=partition_start or "2024-01-01")
    elif partition_type == "hourly":
        _partitions_def = dg.HourlyPartitionsDefinition(start_date=partition_start or "2024-01-01-00:00")
    elif partition_type == "static":
        _partitions_def = dg.StaticPartitionsDefinition(partition_values or [])

    # Build the FreshnessPolicy once (legacy API; safe across versions)
    _freshness = None
    if freshness_max_lag_minutes:
        try:
            _freshness = _freshness_policy_compat(freshness_max_lag_minutes, freshness_cron)
        except Exception:
            _freshness = None  # newer Dagster removed this; ignore silently

    # Build the RetryPolicy once
    _retry_policy = None
    if retry_policy_max_retries is not None:
        from dagster import Backoff, RetryPolicy
        _backoff_name = (retry_policy_backoff or "fixed").lower()
        # 'fixed' -> no backoff= kwarg at all. dagster's own calculate_delay():
        # backoff=None returns the constant base_delay on every attempt (no
        # LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
        # Backoff[...] raised a real KeyError before this fix -- same bug found
        # and fixed in shell_command_asset and aws_glue).
        _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
        _retry_policy = RetryPolicy(
            max_retries=retry_policy_max_retries,
            delay=retry_policy_delay_seconds or 1,
            backoff=_backoff,
        )

    # Default kinds for ADF pipelines + any user additions
    _kinds = {"azure", "adf", *(extra_kinds or [])}
    _key_prefix = list(asset_key_prefix or [])

    def _translate(default_spec: dg.AssetSpec, *, object_kind: str, object_name: str, extra: Optional[Dict[str, Any]] = None) -> dg.AssetSpec:
        """Real bug fixed here: `translation:` was previously invoked ONLY for
        the 4 untested external-asset kinds (linked_services/datasets/
        data_flows/integration_runtimes) -- never for pipelines or triggers,
        despite the field's own docstring claiming it's "called for each
        imported pipeline / trigger / linked_service / dataset / data_flow /
        integration_runtime". Pipeline and trigger AssetSpecs were built
        directly, with no `get_asset_spec`/translator indirection at all.
        Routes through the same `(base_spec, props) -> AssetSpec` contract
        the other 4 kinds already use (and HVR Hub's equivalent fix uses),
        so a `translation:` callable now genuinely applies to every imported
        object kind, not just 4 of 6."""
        if translation_fn is None:
            return default_spec
        props = AzureDataFactoryObjectProps(
            object_kind=object_kind, object_name=object_name,
            factory_name=factory_name, resource_group=resource_group_name,
            subscription_id=subscription_id, extra=extra,
        )
        return translation_fn(default_spec, props)

    # Helper for the ADF Monitor portal deeplink — always useful in metadata
    def _monitor_url(run_id: str) -> str:
        factory_uri = (
            f"/subscriptions/{subscription_id}/resourceGroups/{resource_group_name}"
            f"/providers/Microsoft.DataFactory/factories/{factory_name}"
        )
        return f"https://adf.azure.com/en/monitoring/pipelineruns/{run_id}?factory={factory_uri}"

    # ── Pipeline assets ────────────────────────────────────────────────────────
    if import_pipelines:
        for pipeline_meta in pipelines:
            pipeline_name = pipeline_meta["name"]

            # Build the default AssetSpec for this pipeline
            spec_kwargs = dict(
                key=dg.AssetKey([*_key_prefix, f"adf_pipeline_{pipeline_name}"]),
                description=pipeline_meta.get("description") or f"ADF pipeline: {pipeline_name}",
                group_name=group_name,
                metadata={
                    "pipeline_name": dg.MetadataValue.text(pipeline_name),
                    "factory_name": dg.MetadataValue.text(factory_name),
                    "resource_group": dg.MetadataValue.text(resource_group_name),
                    "activities_count": dg.MetadataValue.int(
                        pipeline_meta.get("activities_count", 0)
                    ),
                    "parameters": dg.MetadataValue.text(
                        ", ".join(pipeline_meta.get("parameters", [])) or "(none)"
                    ),
                },
                kinds=_kinds,
            )
            if owners:
                spec_kwargs["owners"] = owners
            if asset_tags:
                spec_kwargs["tags"] = asset_tags
            if _partitions_def is not None:
                spec_kwargs["partitions_def"] = _partitions_def
            if _freshness is not None:
                spec_kwargs["freshness_policy"] = _freshness
            if upstream_asset_keys:
                spec_kwargs["deps"] = [dg.AssetKey.from_user_string(k) for k in upstream_asset_keys]
            default_spec = dg.AssetSpec(**spec_kwargs)
            default_spec = _translate(
                default_spec, object_kind="pipeline", object_name=pipeline_name,
                extra=pipeline_meta,
            )

            # Apply any user overrides (may expand to multiple specs) -- legacy
            # `assets_by_pipeline_name` hook composes ON TOP of `translation:`,
            # consistent with its own docstring ("prefer `translation:` ...
            # this legacy hook stays for backward compatibility").
            expanded_specs = _apply_pipeline_overrides(
                default_spec, pipeline_name, assets_by_pipeline_name
            )
            pipeline_name_to_keys[pipeline_name] = [spec.key for spec in expanded_specs]

            # Build a spec_key_path tuple -> pipeline_name mapping for the execution body
            spec_key_to_pipeline: Dict[tuple, str] = {
                tuple(spec.key.path): pipeline_name for spec in expanded_specs
            }

            # Capture loop-variable values via a factory closure. Putting them as
            # default arguments confuses Dagster's multi_asset, which treats every
            # parameter as an asset input.
            def _make_pipeline_asset(
                _pipeline_name=pipeline_name,
                _subscription_id=subscription_id,
                _resource_group_name=resource_group_name,
                _factory_name=factory_name,
                _tenant_id=tenant_id,
                _client_id=client_id,
                _client_secret=client_secret,
                _spec_key_to_pipeline=spec_key_to_pipeline,
                _pipeline_parameters=pipeline_parameters,
                _partition_parameter_name=partition_parameter_name,
                _max_wait_seconds=max_wait_seconds,
                _poll_interval=run_poll_interval_seconds,
                _wait_for_completion=wait_for_completion,
                _capture_activity_metadata=capture_activity_metadata,
            ):
                @dg.multi_asset(
                    specs=expanded_specs,
                    name=f"adf_pipeline_{_pipeline_name}",
                    retry_policy=_retry_policy,
                )
                def pipeline_multi_asset(context: dg.AssetExecutionContext):
                    adf_client = _get_client(
                        _subscription_id, _tenant_id, _client_id, _client_secret
                    )

                    # Determine which ADF pipelines need to run for the selected asset keys
                    selected_keys = set(
                        tuple(k.path) for k in context.selected_asset_keys
                    )
                    pipelines_to_run: Dict[str, list] = {}
                    for key_path, p_name in _spec_key_to_pipeline.items():
                        if key_path in selected_keys:
                            pipelines_to_run.setdefault(p_name, []).append(key_path)

                    # Build the ADF pipeline parameters dict — user-provided +
                    # auto-injected partition_key (when partitioned)
                    adf_params: Dict[str, Any] = dict(_pipeline_parameters or {})
                    if context.has_partition_key:
                        adf_params = _substitute_partition(adf_params, _partition_vars(context))
                        pkey = str(context.partition_key)
                        pname = _partition_parameter_name or "partition_key"
                        adf_params.setdefault(pname, pkey)
                        context.log.info(
                            f"partitioned run: passing {pname}={pkey} to ADF"
                        )

                    for p_name, key_paths in pipelines_to_run.items():
                        # A run of this pipeline with these very parameters may still be going (an
                        # earlier try, or a trigger in Data Factory): wait for that one instead of
                        # starting a second. Best-effort, not a lock -- see _find_active_pipeline_run.
                        active_run = _find_active_pipeline_run(
                            adf_client, _resource_group_name, _factory_name, p_name, parameters=adf_params,
                        )
                        joined: Dict[str, Any] = {}
                        if active_run is not None:
                            run_id = active_run.run_id
                            joined = {"outcome": dg.MetadataValue.text("joined_active_run")}
                            context.log.info(
                                f"ADF pipeline '{p_name}' already has an active run with these parameters "
                                f"(run_id={run_id}, status={active_run.status}) -- using it instead of starting another."
                            )
                        else:
                            create_kwargs: Dict[str, Any] = {}
                            if adf_params:
                                create_kwargs["parameters"] = adf_params
                            run_id = adf_client.pipelines.create_run(
                                _resource_group_name,
                                _factory_name,
                                p_name,
                                **create_kwargs,
                            ).run_id
                            context.log.info(f"ADF pipeline run started. Run ID: {run_id}")
                        monitor_url = _monitor_url(run_id)
                        context.log.info(f"Monitor: {monitor_url}")

                        if not _wait_for_completion:
                            # Fire-and-forget — yield immediately
                            for key_path in key_paths:
                                yield dg.MaterializeResult(
                                    asset_key=dg.AssetKey(list(key_path)),
                                    metadata={
                                        "run_id": dg.MetadataValue.text(run_id),
                                        "status": dg.MetadataValue.text("Submitted"),
                                        "pipeline_name": dg.MetadataValue.text(p_name),
                                        "monitor_url": dg.MetadataValue.url(monitor_url),
                                        "parameters": dg.MetadataValue.json(adf_params),
                                        **joined,
                                    },
                                )
                            continue

                        elapsed = 0
                        pipeline_run = None
                        while elapsed < _max_wait_seconds:
                            pipeline_run = adf_client.pipeline_runs.get(
                                _resource_group_name, _factory_name, run_id,
                            )
                            status = pipeline_run.status
                            context.log.info(f"  poll: {p_name} status={status} elapsed={elapsed}s")

                            if status in ("Succeeded", "Failed", "Cancelled"):
                                duration_seconds = 0.0
                                if pipeline_run.run_end and pipeline_run.run_start:
                                    duration_seconds = (
                                        pipeline_run.run_end - pipeline_run.run_start
                                    ).total_seconds()

                                run_metadata: Dict[str, Any] = {
                                    "run_id": dg.MetadataValue.text(run_id),
                                    "status": dg.MetadataValue.text(status),
                                    "pipeline_name": dg.MetadataValue.text(p_name),
                                    "start_time": dg.MetadataValue.text(str(pipeline_run.run_start)),
                                    "end_time": dg.MetadataValue.text(str(pipeline_run.run_end)),
                                    "duration_seconds": dg.MetadataValue.float(duration_seconds),
                                    "monitor_url": dg.MetadataValue.url(monitor_url),
                                    "parameters": dg.MetadataValue.json(adf_params),
                                    **joined,
                                }

                                # Per-activity metadata: each activity's status, duration, and any error
                                if _capture_activity_metadata and pipeline_run.run_start and pipeline_run.run_end:
                                    try:
                                        from azure.mgmt.datafactory.models import RunFilterParameters
                                        activity_runs = adf_client.activity_runs.query_by_pipeline_run(
                                            _resource_group_name, _factory_name, run_id,
                                            RunFilterParameters(
                                                last_updated_after=pipeline_run.run_start,
                                                last_updated_before=pipeline_run.run_end,
                                            ),
                                        )
                                        activities_summary = []
                                        for ar in (activity_runs.value or []):
                                            ar_dur = 0.0
                                            if ar.activity_run_end and ar.activity_run_start:
                                                ar_dur = (ar.activity_run_end - ar.activity_run_start).total_seconds()
                                            activities_summary.append({
                                                "name": ar.activity_name,
                                                "type": ar.activity_type,
                                                "status": ar.status,
                                                "duration_seconds": ar_dur,
                                                "error": (ar.error or {}).get("message") if isinstance(ar.error, dict) else (str(ar.error) if ar.error else None),
                                                "output_keys": list((ar.output or {}).keys()) if isinstance(ar.output, dict) else None,
                                            })
                                            # Stream a per-activity log line so users see them in dg
                                            context.log.info(
                                                f"  activity: {ar.activity_name} ({ar.activity_type}) "
                                                f"status={ar.status} duration={ar_dur:.1f}s"
                                            )
                                        run_metadata["activities"] = dg.MetadataValue.json(activities_summary)
                                        run_metadata["activity_count"] = dg.MetadataValue.int(len(activities_summary))
                                        failed_activities = [a["name"] for a in activities_summary if a["status"] == "Failed"]
                                        if failed_activities:
                                            run_metadata["failed_activities"] = dg.MetadataValue.json(failed_activities)
                                    except Exception as _exc:
                                        context.log.warning(f"  could not fetch activity metadata: {_exc}")

                                if status == "Failed":
                                    error_msg = getattr(pipeline_run, "message", None) or "Pipeline failed"
                                    run_metadata["error"] = dg.MetadataValue.text(error_msg)
                                    # Recorded as an observation: the details stay in the catalog, and
                                    # nothing downstream takes the failed run for new data.
                                    for key_path in key_paths:
                                        yield dg.AssetObservation(
                                            partition=str(context.partition_key) if context.has_partition_key else None,
                                            asset_key=dg.AssetKey(list(key_path)),
                                            metadata={**run_metadata, "outcome": dg.MetadataValue.text("failed")},
                                        )
                                    raise Exception(
                                        f"ADF pipeline '{p_name}' failed: {error_msg} (run_id={run_id})"
                                    )

                                if status == "Cancelled":
                                    # Real bug fixed here: this used to fall through to the plain
                                    # success yield below, so a cancelled ADF pipeline run showed up
                                    # as a clean, green Dagster materialization with no failure signal
                                    # at all. Same pattern as the "Failed" branch above: record the
                                    # outcome in the catalog first, then raise so the run is reported
                                    # as failed, not silently successful.
                                    run_metadata["error"] = dg.MetadataValue.text(
                                        f"ADF pipeline run was cancelled (run_id={run_id})"
                                    )
                                    for key_path in key_paths:
                                        yield dg.AssetObservation(
                                            partition=str(context.partition_key) if context.has_partition_key else None,
                                            asset_key=dg.AssetKey(list(key_path)),
                                            metadata={**run_metadata, "outcome": dg.MetadataValue.text("cancelled")},
                                        )
                                    raise dg.Failure(
                                        description=f"ADF pipeline '{p_name}' was cancelled (run_id={run_id})"
                                    )

                                for key_path in key_paths:
                                    yield dg.MaterializeResult(
                                        asset_key=dg.AssetKey(list(key_path)),
                                        metadata=run_metadata,
                                    )
                                break

                            time.sleep(_poll_interval)
                            elapsed += _poll_interval

                        else:
                            # Real bug fixed here: this used to yield a plain MaterializeResult
                            # with status="Timeout" tucked into metadata and return normally — a
                            # polling timeout (the real ADF pipeline's outcome is still UNKNOWN,
                            # it never reached a terminal status within max_wait_seconds) was
                            # reported as a clean, successful materialization. Record the same
                            # visibility metadata for the catalog, then raise dg.Failure so the
                            # run is actually reported as failed — same convention this repo's
                            # sibling HVR Hub component already uses for its own refresh timeout.
                            context.log.warning(
                                f"ADF pipeline run timed out after {_max_wait_seconds}s"
                            )
                            for key_path in key_paths:
                                yield dg.AssetObservation(
                                            partition=str(context.partition_key) if context.has_partition_key else None,
                                    asset_key=dg.AssetKey(list(key_path)),
                                    metadata={
                                        "run_id": dg.MetadataValue.text(run_id),
                                        "status": dg.MetadataValue.text("Timeout"),
                                        "pipeline_name": dg.MetadataValue.text(p_name),
                                        "monitor_url": dg.MetadataValue.url(monitor_url),
                                        "max_wait_seconds": dg.MetadataValue.int(_max_wait_seconds),
                                        "outcome": dg.MetadataValue.text("timeout"),
                                    },
                                )
                            raise dg.Failure(
                                description=(
                                    f"ADF pipeline '{p_name}' did not reach a terminal status within "
                                    f"{_max_wait_seconds}s (run_id={run_id}); its real outcome is unknown -- "
                                    f"check {monitor_url}"
                                )
                            )

                return pipeline_multi_asset

            assets.append(_make_pipeline_asset())

    # ── Trigger assets ─────────────────────────────────────────────────────────
    if import_triggers:
        for trigger_name in trigger_names:
            # Real bug fixed here: trigger assets previously ignored `extra_kinds`
            # (hardcoded `kinds={"azure", "adf"}`, unlike pipeline/external-asset
            # specs which both fold in `extra_kinds`) and never applied `owners`/
            # `asset_tags` at all -- the only one of the 6 object kinds missing
            # both. Built through the same default-spec + `_translate` path as
            # pipelines now, so `asset_key_prefix`/`translation:` apply here too.
            _trigger_spec_kwargs: Dict[str, Any] = dict(
                key=dg.AssetKey([*_key_prefix, f"adf_trigger_{trigger_name}"]),
                description=f"ADF trigger: {trigger_name}",
                group_name=group_name,
                metadata={
                    "trigger_name": dg.MetadataValue.text(trigger_name),
                    "factory_name": dg.MetadataValue.text(factory_name),
                    "resource_group": dg.MetadataValue.text(resource_group_name),
                },
                kinds=_kinds,
            )
            if owners:
                _trigger_spec_kwargs["owners"] = owners
            if asset_tags:
                _trigger_spec_kwargs["tags"] = asset_tags
            _trigger_spec = _translate(
                dg.AssetSpec(**_trigger_spec_kwargs),
                object_kind="trigger", object_name=trigger_name,
            )

            # A function of its own: an @asset takes every extra parameter for an upstream asset.
            def _make_trigger_asset(_trigger_name, _trigger_spec):
                @dg.asset(
                    retry_policy=_retry_policy,
                    key=_trigger_spec.key,
                    group_name=_trigger_spec.group_name,
                    description=_trigger_spec.description,
                    metadata=dict(_trigger_spec.metadata or {}),
                    tags=dict(_trigger_spec.tags or {}),
                    kinds=set(_trigger_spec.kinds or set()),
                    owners=list(_trigger_spec.owners) if _trigger_spec.owners else None,
                )
                def trigger_asset(context: dg.AssetExecutionContext):
                    """Start an Azure Data Factory trigger (no-op if already running)."""
                    adf_client = _get_client(
                        subscription_id, tenant_id, client_id, client_secret
                    )

                    trigger = adf_client.triggers.get(
                        resource_group_name,
                        factory_name,
                        _trigger_name,
                    )
                    runtime_state = getattr(trigger, "runtime_state", "Unknown")
                    context.log.info(f"Trigger runtime state: {runtime_state}")

                    if runtime_state != "Started":
                        adf_client.triggers.begin_start(
                            resource_group_name,
                            factory_name,
                            _trigger_name,
                        ).result()
                        context.log.info(f"Trigger {_trigger_name} started")
                    else:
                        context.log.info(f"Trigger {_trigger_name} already running")

                    return dg.MaterializeResult(
                        metadata={
                            "trigger_name": dg.MetadataValue.text(_trigger_name),
                            "runtime_state": dg.MetadataValue.text("Started"),
                            "trigger_type": dg.MetadataValue.text(
                                getattr(trigger, "type", "Unknown") or "Unknown"
                            ),
                        }
                    )

                return trigger_asset

            assets.append(_make_trigger_asset(trigger_name, _trigger_spec))

    # ── Observation sensor ─────────────────────────────────────────────────────
    if generate_sensor and (import_pipelines or import_triggers):

        @dg.sensor(
            name=f"{group_name}_observation_sensor",
            minimum_interval_seconds=poll_interval_seconds,
        )
        def adf_observation_sensor(context: dg.SensorEvaluationContext):
            """Observe Azure Data Factory pipeline runs and trigger runs.

            Sensor evaluations may only yield SkipReason / RunRequest /
            DagsterRunReaction / SensorResult. Wrap the collected
            AssetMaterializations in a `SensorResult(asset_events=[...])`.
            """
            from azure.mgmt.datafactory.models import RunFilterParameters

            adf_client = _get_client(subscription_id, tenant_id, client_id, client_secret)

            cursor = context.cursor
            last_check = (
                datetime.fromisoformat(cursor)
                if cursor
                else datetime.utcnow() - timedelta(hours=1)
            )
            now = datetime.utcnow()

            filter_params = RunFilterParameters(
                last_updated_after=last_check,
                last_updated_before=now,
            )

            asset_events: List[Any] = []
            for run in _all_runs(adf_client.pipeline_runs.query_by_factory, resource_group_name, factory_name, filter_params):
                if run.status not in ("Succeeded", "Failed", "Cancelled"):
                    continue
                run_pipeline_name = run.pipeline_name or ""
                if not _matches_filters(
                    run_pipeline_name,
                    filter_by_name_pattern,
                    exclude_name_pattern,
                    None,
                ):
                    continue

                duration = 0.0
                if run.run_end and run.run_start:
                    duration = (run.run_end - run.run_start).total_seconds()

                meta: Dict[str, Any] = {
                    "run_id": dg.MetadataValue.text(run.run_id or ""),
                    "status": dg.MetadataValue.text(run.status),
                    "pipeline_name": dg.MetadataValue.text(run_pipeline_name),
                    "start_time": dg.MetadataValue.text(str(run.run_start)),
                    "end_time": dg.MetadataValue.text(str(run.run_end)),
                    "duration_seconds": dg.MetadataValue.float(duration),
                }
                if run.status == "Failed" and getattr(run, "message", None):
                    meta["error"] = dg.MetadataValue.text(run.message)

                # Resolved AssetKey(s) for this pipeline -- NOT a re-derived
                # f"adf_pipeline_{name}" guess, which silently drifts from the
                # real asset identity under an assets_by_pipeline_name override
                # (and can't express the override expanding to several specs).
                resolved_keys = pipeline_name_to_keys.get(run_pipeline_name)
                if not resolved_keys:
                    context.log.warning(
                        f"ADF run for pipeline {run_pipeline_name!r} has no matching "
                        "imported asset (not in import_pipelines' pipeline list, or "
                        "filtered out) -- skipping observation."
                    )
                    continue
                partition = (getattr(run, "parameters", None) or {}).get(partition_parameter_name or "partition_key") if _partitions_def else None
                for key in resolved_keys:
                    if run.status != "Succeeded":  # no new data, only news
                        asset_events.append(dg.AssetObservation(asset_key=key, partition=partition, metadata=meta))
                    elif not _already_recorded(context, key, run.run_id):
                        asset_events.append(dg.AssetMaterialization(asset_key=key, partition=partition, metadata=meta))

            # Log trigger run activity (not asset-shaped, just log)
            filter_params = RunFilterParameters(last_updated_after=last_check, last_updated_before=now)
            for run in _all_runs(adf_client.trigger_runs.query_by_factory, resource_group_name, factory_name, filter_params):
                if run.status in ("Succeeded", "Failed"):
                    context.log.info(
                        f"Trigger run: {run.trigger_name} — Status: {run.status} — "
                        f"Time: {run.trigger_run_timestamp}"
                    )

            return dg.SensorResult(
                asset_events=asset_events,
                cursor=now.isoformat(),
            )

        sensors.append(adf_observation_sensor)

    return dg.Definitions(assets=assets, sensors=sensors)


# ── Untested: emit external assets for 4 additional object kinds ────────────
# Discovery calls the ADF Management API; each object becomes a Dagster
# external asset (no materialization action — read-only view in the catalog).
# Validate against your factory before relying on them.


def _emit_external_assets(
    rows: List[Dict[str, Any]],
    kind: str,
    factory_name: str,
    resource_group_name: str,
    subscription_id: str,
    group_name: str,
    key_prefix: List[str],
    extra_kinds: Optional[List[str]] = None,
    apply_translation=None,  # optional callable: (base_spec, props) -> spec
) -> List[AssetSpec]:
    """Turn a list of {name, description, type_name} rows into AssetSpecs."""
    kinds = {"azure", "adf", kind, *(extra_kinds or [])}
    specs: List[AssetSpec] = []
    for row in rows:
        name = row["name"]
        base = AssetSpec(
            key=dg.AssetKey([*key_prefix, f"adf_{kind}_{name}"]),
            description=row.get("description") or f"ADF {kind}: {name}",
            group_name=group_name,
            kinds=kinds,
            metadata={
                "adf/kind":            dg.MetadataValue.text(kind),
                "adf/name":            dg.MetadataValue.text(name),
                "adf/type":            dg.MetadataValue.text(row.get("type_name") or "unknown"),
                "adf/factory":         dg.MetadataValue.text(factory_name),
                "adf/resource_group":  dg.MetadataValue.text(resource_group_name),
                "adf/subscription_id": dg.MetadataValue.text(subscription_id),
                "adf/validation":      dg.MetadataValue.text("untested — validate against your factory"),
            },
        )
        if apply_translation is not None:
            props = AzureDataFactoryObjectProps(
                object_kind=kind,
                object_name=name,
                factory_name=factory_name,
                resource_group=resource_group_name,
                subscription_id=subscription_id,
                extra=row,
            )
            base = apply_translation(base, props)
        specs.append(base)
    return specs


# ── Component ─────────────────────────────────────────────────────────────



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


@public
class AzureDataFactoryComponent(StateBackedComponent, Model, Resolvable):
    """Azure Data Factory workspace component — one Dagster asset per ADF object.

    Canonical `workspace:` block (`AzureDataFactoryResource`),
    `translation:` callable, `@public get_asset_spec` hook,
    StateBackedComponent discovery caching.

    Example:

        ```yaml
        type: dagster_community_components.AzureDataFactoryComponent
        attributes:
          workspace:
            subscription_id: "{{ env.AZURE_SUBSCRIPTION_ID }}"
            resource_group_name: my-resource-group
            factory_name: my-adf
            tenant_id_env_var: AZURE_TENANT_ID
            client_id_env_var: AZURE_CLIENT_ID
            client_secret_env_var: AZURE_CLIENT_SECRET
          import_pipelines: true
          import_triggers: false
          # Untested additions — external assets only:
          import_linked_services: true
          import_datasets: true
          import_data_flows: true
          import_integration_runtimes: true
          polling_sensor: true
          poll_interval_seconds: 60
        ```

    Populate the discovery cache:
        dagster dev                        # automatic in dev
        dg utils refresh-defs-state        # CI/CD / image build
    """

    # ── Connection: workspace: block IS an AzureDataFactoryResource ──
    workspace: Annotated[
        AzureDataFactoryResource,
        Resolver(
            lambda context, model: AzureDataFactoryResource(
                **resolve_fields(model, AzureDataFactoryResource, context)  # ty: ignore[invalid-argument-type]
            ),
        ),
    ] = Field(
        description=(
            "Azure Data Factory connection as an AzureDataFactoryResource. "
            "Fields: subscription_id + resource_group_name + factory_name + "
            "optional {tenant_id_env_var, client_id_env_var, client_secret_env_var} "
            "(Service Principal) OR omit for DefaultAzureCredential. Secrets "
            "typically arrive via `{{ env.XXX }}` templating in defs.yaml."
        ),
    )

    # ── Translation hook ─────────────────────────────────────────────────
    translation: Annotated[
        Optional[TranslationFn[AzureDataFactoryObjectProps]],
        TranslationFnResolver(template_vars_for_translation_fn=lambda data: {"props": data}),
    ] = Field(
        default=None,
        description=(
            "Function used to translate ADF object properties into Dagster "
            "asset specs. Called for each imported pipeline / trigger / "
            "linked_service / dataset / data_flow / integration_runtime. "
            "Signature: `def fn(base_spec: AssetSpec, props: AzureDataFactoryObjectProps) -> AssetSpec` "
            "(Dagster's own TranslationFn contract -- use `base_spec.replace_attributes(...)` "
            "to override only what you need). If unset, the base translator's default AssetSpec is used."
        ),
    )

    # ── Import toggles ──────────────────────────────────────────────────
    import_pipelines: bool = Field(default=True, description="Import ADF pipelines as materializable assets (default true).")
    import_triggers: bool = Field(default=False, description="Import ADF triggers as observable external assets.")

    # ── Untested: 4 additional object kinds ─────────────────────────────
    # Emit as external assets only (no runtime action). Follows the standard
    # Azure SDK naming (`client.<resource>.list_by_factory`). Validate against
    # your ADF factory before relying on them in prod.
    import_linked_services: bool = Field(
        default=False,
        description=(
            "**Untested.** Import ADF linked services (source/sink connection "
            "configurations) as external Dagster assets. Read-only surface — "
            "no runtime action. Validate against your factory before use."
        ),
    )
    import_datasets: bool = Field(
        default=False,
        description=(
            "**Untested.** Import ADF datasets (schemas over linked services) "
            "as external Dagster assets. Read-only surface. Validate before use."
        ),
    )
    import_data_flows: bool = Field(
        default=False,
        description=(
            "**Untested.** Import ADF Mapping Data Flows (visual "
            "transformations) as external Dagster assets. Read-only surface. "
            "Validate before use."
        ),
    )
    import_integration_runtimes: bool = Field(
        default=False,
        description=(
            "**Untested.** Import ADF Integration Runtimes (SSIS / Azure IR / "
            "Self-hosted IR) as external Dagster assets. Read-only surface. "
            "Validate before use."
        ),
    )

    # ── Filtering ───────────────────────────────────────────────────────
    filter_by_name_pattern: Optional[str] = Field(default=None, description="Regex to filter entities by name.")
    exclude_name_pattern: Optional[str] = Field(default=None, description="Regex to exclude entities by name.")
    filter_by_tags: Optional[str] = Field(default=None, description="Comma-separated tag keys entities must carry.")

    # ── Observation sensor ──────────────────────────────────────────────
    polling_sensor: bool = Field(
        default=True,
        description=(
            "Emit a polling sensor that observes ADF pipeline-run status and "
            "emits AssetObservation events."
        ),
    )
    poll_interval_seconds: int = Field(default=60, description="Sensor polling interval (seconds).")

    # ── Presentation ────────────────────────────────────────────────────
    group_name: str = Field(default="azure_data_factory", description="Asset group.")
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    extra_kinds: Optional[List[str]] = Field(default=None, description="Extra `dagster/kind/*` tags applied to every asset.")
    asset_key_prefix: List[str] = Field(
        default_factory=list,
        description="Optional key prefix. Every asset key gets `[<prefix>..., adf_<kind>_<name>]`.",
    )

    # ── Per-pipeline asset overrides (legacy hook, still supported) ─────
    assets_by_pipeline_name: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Override or expand AssetSpecs for specific ADF pipelines. Keys "
            "are ADF pipeline names; values are either a single spec-override "
            "dict OR a list of them (one pipeline → multiple Dagster assets). "
            "Supported override keys: key, description, group_name, metadata, "
            "tags, kinds, deps. For finer-grained per-asset customization, "
            "prefer the `translation:` callable — this legacy hook stays for "
            "backward compatibility with existing YAML."
        ),
    )

    # ── Pipeline-execution config ───────────────────────────────────────
    pipeline_parameters: Optional[Dict[str, Any]] = Field(default=None)
    partition_parameter_name: Optional[str] = Field(default=None)
    max_wait_seconds: int = Field(default=3600)
    run_poll_interval_seconds: int = Field(default=30)
    wait_for_completion: bool = Field(default=True)
    capture_activity_metadata: bool = Field(default=True)

    # ── Partitions ──────────────────────────────────────────────────────
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in pipeline_parameters.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")

    # ── Freshness / retry ───────────────────────────────────────────────
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)
    upstream_asset_keys: Optional[Union[str, List[str]]] = Field(default=None)
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(default="exponential")

    # ── State backing ───────────────────────────────────────────────────
    defs_state: ResolvedDefsStateConfig = Field(
        default_factory=DefsStateConfigArgs.local_filesystem,
        description=(
            "State backend for cached workspace discovery. Local filesystem by "
            "default. Override per-deploy for Dagster Cloud."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="multi", optional=True)

    @public
    def get_asset_spec(self, props: AzureDataFactoryObjectProps) -> AssetSpec:
        """Generates an AssetSpec for a given ADF object.

        Override in a subclass to customize how ADF objects are converted
        to Dagster asset specs. Default delegates to the configured
        translator, which respects the `translation:` field.
        """
        return self._base_translator.get_asset_spec(props)

    @property
    def _base_translator(self) -> "AzureDataFactoryComponentTranslator":
        cached = getattr(self, "__base_translator_cached", None)
        if cached is None:
            cached = AzureDataFactoryComponentTranslator(self)
            object.__setattr__(self, "__base_translator_cached", cached)
        return cached

    @property
    def defs_state_config(self) -> DefsStateConfig:
        default_key = (
            f"{self.__class__.__name__}"
            f"[{self.workspace.subscription_id}/{self.workspace.resource_group_name}"
            f"/{self.workspace.factory_name}]"
        )
        return DefsStateConfig.from_args(self.defs_state, default_key=default_key)

    def _apply_translation(self, base_spec: AssetSpec, props: AzureDataFactoryObjectProps) -> AssetSpec:
        """Fold the `translation:` callable into a base AssetSpec. When no
        callable is set, returns `base_spec` unchanged.

        Real bug fixed here: this used to discard the caller's `base_spec`
        entirely and rebuild a DIFFERENT, poorer default through
        `get_asset_spec`/`AzureDataFactoryComponentTranslator` -- one with no
        `asset_key_prefix` applied and missing this call site's kind-specific
        metadata (`adf/type`, the "untested — validate against your factory"
        caveat). Any factory with `asset_key_prefix` set AND a `translation:`
        callable configured silently got unprefixed external-asset keys the
        moment translation kicked in. Pass `base_spec` straight through to the
        callable per Dagster's own `TranslationFn` contract instead."""
        if self.translation is None:
            return base_spec
        return self.translation(base_spec, props)  # type: ignore[misc]

    # ── Discovery (state-backed) ────────────────────────────────────────
    async def refresh_state(self, project_root: Path) -> str:
        """Refresh LOCAL_FILESYSTEM state atomically.

        The stock ``StateBackedComponent.refresh_state`` does ``shutil.rmtree(state_path)`` and only then
        runs ``write_state_to_path`` (network calls, seconds long), so for the whole fetch -- and again
        while the file is half-written -- a concurrent reader (run worker, step subprocess, ``dg list defs``;
        every ``dg`` command refreshes in dev mode) sees missing/partial state: empty Definitions or a
        JSONDecodeError. Here the new state is built beside the old and swapped in with a rename, so the
        previous state stays readable until the new one is complete (and survives a failed refresh)."""
        import os
        import shutil
        import uuid

        from dagster._core.storage.defs_state.base import DefsStateStorage
        from dagster.components.utils.project_paths import get_local_state_path
        from dagster_shared.serdes.objects.models.defs_state_info import (
            LOCAL_STATE_VERSION,
            DefsStateManagementType,
        )

        config = self.defs_state_config
        if config.management_type != DefsStateManagementType.LOCAL_FILESYSTEM:
            return await super().refresh_state(project_root)
        state_path = get_local_state_path(config.key, project_root)
        state_path.parent.mkdir(parents=True, exist_ok=True)
        token = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        work = state_path.parent / f".{state_path.name}.refresh-{token}"
        old = state_path.parent / f".{state_path.name}.old-{token}"
        try:
            await self._write_state_to_path_async(work)
            if work.exists():
                if work.is_dir() and state_path.is_dir():
                    try:
                        os.rename(state_path, old)
                        os.rename(work, state_path)
                    except OSError:  # e.g. Windows: directory held open by another process
                        shutil.rmtree(state_path, ignore_errors=True)
                        os.rename(work, state_path)
                else:
                    if state_path.is_dir():
                        shutil.rmtree(state_path, ignore_errors=True)
                    elif work.is_dir() and state_path.exists():
                        state_path.unlink()
                    os.replace(work, state_path)
        finally:
            for _p in (work, old):
                if _p.is_dir():
                    shutil.rmtree(_p, ignore_errors=True)
                else:
                    _p.unlink(missing_ok=True)
        state_storage = DefsStateStorage.get()
        if state_storage:
            state_storage.set_latest_version(config.key, LOCAL_STATE_VERSION)
        return LOCAL_STATE_VERSION

    async def write_state_to_path(self, state_path: Path) -> None:
        """Call ADF Management API and cache all requested object kinds to disk."""
        client = self.workspace.get_client()
        rg = self.workspace.resource_group_name
        fac = self.workspace.factory_name

        state: Dict[str, Any] = {"pipelines": [], "triggers": [],
                                 "linked_services": [], "datasets": [],
                                 "data_flows": [], "integration_runtimes": []}

        if self.import_pipelines:
            state["pipelines"] = _fetch_pipelines(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )
        if self.import_triggers:
            state["triggers"] = _fetch_triggers(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )
        # UNTESTED kinds:
        if self.import_linked_services:
            state["linked_services"] = _fetch_linked_services(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )
        if self.import_datasets:
            state["datasets"] = _fetch_datasets(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )
        if self.import_data_flows:
            state["data_flows"] = _fetch_data_flows(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )
        if self.import_integration_runtimes:
            state["integration_runtimes"] = _fetch_integration_runtimes(
                client, rg, fac,
                self.filter_by_name_pattern, self.exclude_name_pattern, self.filter_by_tags,
            )

        state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def get_adf_client(
        self,
        subscription_id: str,
        tenant_id: Optional[str],
        client_id: Optional[str],
        client_secret: Optional[str],
    ):
        """Build the Azure Data Factory management client used for every pipeline
        trigger+poll, trigger start, and observation-sensor call this component
        makes. The ONE execution seam for this component -- override it in a
        subclass to return a fake client for a demo or test, instead of
        monkeypatching the private module-level `_get_adf_client` function.

        Signature intentionally unchanged (no `azure_cloud` parameter added
        here) so an existing subclass override keeps working — `azure_cloud`
        is read from `self.workspace` instead, since this is a bound method.
        """
        return _get_adf_client(
            subscription_id, tenant_id, client_id, client_secret,
            azure_cloud=self.workspace.azure_cloud,
        )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Azure Data Factory", editable=True)

    def build_defs_from_state(
        self, context: ComponentLoadContext, state_path: Optional[Path]
    ) -> Definitions:
        """Build assets from cached ADF metadata — no network calls."""
        if state_path is None or not state_path.exists():
            if hasattr(context, "log"):
                context.log.warning(  # type: ignore[union-attr]
                    "AzureDataFactoryComponent: no cached state. Run "
                    "`dg utils refresh-defs-state` or `dagster dev` to populate."
                )
            return Definitions()

        state = json.loads(state_path.read_text(encoding="utf-8"))
        pipelines = state.get("pipelines", [])
        trigger_names = [
            t["name"] if isinstance(t, dict) else t
            for t in state.get("triggers", [])
        ]
        linked_services = state.get("linked_services", [])
        datasets = state.get("datasets", [])
        data_flows = state.get("data_flows", [])
        integration_runtimes = state.get("integration_runtimes", [])

        # Resolve auth for the runtime (pipeline-run trigger + polling sensor).
        _ten = os.environ.get(self.workspace.tenant_id_env_var) if self.workspace.tenant_id_env_var else None
        _cid = os.environ.get(self.workspace.client_id_env_var) if self.workspace.client_id_env_var else None
        _sec = os.environ.get(self.workspace.client_secret_env_var) if self.workspace.client_secret_env_var else None

        _first_day = {"hourly": "2024-01-01-00:00"}.get(self.partition_type or "", "2024-01-01") if self.partition_type in ("daily", "weekly", "monthly", "hourly") else None
        base_defs = _build_adf_defs(
            pipelines=pipelines,
            trigger_names=trigger_names,
            subscription_id=self.workspace.subscription_id,
            resource_group_name=self.workspace.resource_group_name,
            factory_name=self.workspace.factory_name,
            tenant_id=_ten, client_id=_cid, client_secret=_sec,
            group_name=self.group_name,
            import_pipelines=self.import_pipelines,
            import_triggers=self.import_triggers,
            generate_sensor=self.polling_sensor,       # renamed field, same signature
            poll_interval_seconds=self.poll_interval_seconds,
            filter_by_name_pattern=self.filter_by_name_pattern,
            exclude_name_pattern=self.exclude_name_pattern,
            assets_by_pipeline_name=self.assets_by_pipeline_name,
            pipeline_parameters=self.pipeline_parameters,
            partition_type=self.partition_type,
            partition_start=self.partition_start,
            partition_values=self.partition_values,
            partition_parameter_name=self.partition_parameter_name,
            max_wait_seconds=self.max_wait_seconds,
            run_poll_interval_seconds=self.run_poll_interval_seconds,
            wait_for_completion=self.wait_for_completion,
            capture_activity_metadata=self.capture_activity_metadata,
            owners=self.owners,
            asset_tags=self.asset_tags,
            extra_kinds=self.extra_kinds,
            freshness_max_lag_minutes=self.freshness_max_lag_minutes,
            freshness_cron=self.freshness_cron,
            upstream_asset_keys=self.upstream_asset_keys,
            retry_policy_max_retries=self.retry_policy_max_retries,
            retry_policy_delay_seconds=self.retry_policy_delay_seconds,
            retry_policy_backoff=self.retry_policy_backoff,
            get_client_fn=self.get_adf_client,
            translation_fn=self.translation,
            asset_key_prefix=self.asset_key_prefix,
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start or _first_day, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
        )

        # Extend with UNTESTED external-asset kinds.
        extras: List[Any] = list(base_defs.assets or [])
        for rows, kind, flag in [
            (linked_services,       "linked_service",       self.import_linked_services),
            (datasets,              "dataset",              self.import_datasets),
            (data_flows,            "data_flow",            self.import_data_flows),
            (integration_runtimes,  "integration_runtime",  self.import_integration_runtimes),
        ]:
            if not flag or not rows:
                continue
            extras.extend(_emit_external_assets(
                rows=rows, kind=kind,
                factory_name=self.workspace.factory_name,
                resource_group_name=self.workspace.resource_group_name,
                subscription_id=self.workspace.subscription_id,
                group_name=self.group_name,
                key_prefix=self.asset_key_prefix,
                extra_kinds=self.extra_kinds,
                apply_translation=self._apply_translation,
            ))

        return Definitions(
            assets=extras,
            sensors=list(base_defs.sensors or []),
        )


# ── Translator ──────────────────────────────────────────────────────────────
class AzureDataFactoryComponentTranslator:
    """Base translator turning `AzureDataFactoryObjectProps` into an
    AssetSpec. Bridges the user's `translation:` callable with the default
    per-object spec."""

    def __init__(self, component: "AzureDataFactoryComponent"):
        self._component = component

    @property
    def component(self) -> "AzureDataFactoryComponent":
        return self._component

    def get_asset_spec(self, props: AzureDataFactoryObjectProps) -> AssetSpec:
        # Default base spec — the exact same shape _emit_external_assets and
        # the pipeline builder produce, so translation callables see a stable
        # input regardless of which kind fired.
        base = AssetSpec(
            key=dg.AssetKey([f"adf_{props.object_kind}_{props.object_name}"]),
            description=f"ADF {props.object_kind}: {props.object_name}",
            group_name=self._component.group_name,
            kinds={"azure", "adf", props.object_kind, *(self._component.extra_kinds or [])},
            metadata={
                "adf/kind":            props.object_kind,
                "adf/name":            props.object_name,
                "adf/factory":         props.factory_name or "",
                "adf/resource_group":  props.resource_group or "",
                "adf/subscription_id": props.subscription_id or "",
            },
        )
        if self._component.translation is None:
            return base
        # Real bug fixed here: this called `translation(props)` with a single
        # argument, but Dagster's own `TranslationFn` contract (confirmed via
        # `inspect`: `Callable[[AssetSpec, T], AssetSpec]`) takes the base spec
        # too -- any callable written to that real signature crashed with a
        # missing-argument TypeError the moment `translation:` was configured.
        return self._component.translation(base, props)  # type: ignore[misc]


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
