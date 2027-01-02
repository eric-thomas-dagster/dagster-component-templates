"""HVR Hub Workspace Component (Fivetran-shape for standalone HVR Hub 6.x).

Full Fivetran-shape workspace component:
- `HvrHubResource(ConfigurableResource)` — connection auth
- `workspace: HvrHubResource` — canonical `{{ env.XXX }}`-templated auth block
- `channel_selector:` — include/exclude filters (mirrors FivetranWorkspace connector_selector)
- `translation:` callable — per-asset customization hook
- `polling_sensor` (alias `generate_sensor`) — opt-in observation sensor
- `StateBackedComponent` — discovery cached to disk via `write_state_to_path`;
  code-location reloads are instant. Refresh via `dg utils refresh-defs-state`.
- `action:` field — `noop` (default; HVR CDC is continuous) OR `refresh`
  (materialize triggers `POST /channels/{c}/refresh` + polls, Fivetran-style).
- `job_control:` field — `start` or `suspend`; one asset PER CHANNEL (not per
  table) that calls HVR's Job Interface (`jobs_start`/`jobs_suspend`) against
  that channel's Capture + Integrate jobs.

Emits one Dagster asset per (channel × target-location × table). Optional
observation sensor polls integrate-lag per job and emits
`AssetMaterialization` events (or `AssetObservation` when
`emit_materialization: false`) with per-job cursor dedup — asset tiles
go GREEN in the UI when integrate lag or state actually advances,
same UX as tasks / snowpipes / DTs in `snowflake_workspace`.

Aligns with the same conventions as SnowflakeWorkspaceComponent /
MLflowWorkspaceComponent / QlikReplicateWorkspaceComponent / FivetranAccountComponent.

Auth: HVR 6.x REST API uses bearer JWT (`POST /auth/v1/password`).

Endpoints exercised:
    POST /auth/v1/password                                — bearer JWT
    GET  /api/{ver}/hubs/{hub}/definition/channels        — list channels
    GET  /api/{ver}/hubs/{hub}/definition/channels/{c}/tables       — tables
    GET  /api/{ver}/hubs/{hub}/definition/channels/{c}/loc_groups   — locations
    GET  /api/{ver}/hubs/{hub}/jobs?fetch=latency         — integrate lag per job
    POST /api/{ver}/hubs/{hub}/channels/{c}/refresh       — optional trigger (action=refresh)
    GET  /api/{ver}/hubs/{hub}/events?ev_id={id}          — refresh outcome (DONE/FAILED/CANCELED/ACTIVE)
    POST /api/{ver}/hubs/{hub}/jobs_start                 — optional trigger (job_control=start)
    POST /api/{ver}/hubs/{hub}/jobs_suspend               — optional trigger (job_control=suspend)
"""
import fnmatch
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Dict, List, Optional

import dagster as dg
from dagster import (
    AssetKey,
    AssetSpec,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    Resolver,
)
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


# ── Translator props ─────────────────────────────────────────────────


@record
class HvrObjectProps:
    """Data passed to translation callables for each imported HVR object.

    Mirrors `FivetranConnectorTableProps` / `QlikReplicateObjectProps` /
    `SnowflakeObjectProps` — a single record describing the object so
    `translation:` callables can filter, rename, add tags, etc.

    Attributes:
        object_kind: One of 'table' (currently the only enumerated kind).
        object_name: The table name.
        channel: The HVR channel name.
        target_loc: The HVR target-side location-group name.
        hub_name: The HVR hub name (surfaces multi-hub deployments).
        extra: Kind-specific metadata (column info at discovery, etc.).
    """
    object_kind: str
    object_name: str
    channel: Optional[str] = None
    target_loc: Optional[str] = None
    hub_name: Optional[str] = None
    extra: Optional[Dict[str, Any]] = None


# ── Resource ─────────────────────────────────────────────────────────


class HvrHubResource(dg.ConfigurableResource):
    """HVR Hub Server connection.

    Mirrors `FivetranWorkspace` / `QlikReplicateResource` / `PowerBIWorkspace` /
    `SnowflakeResource` — a `ConfigurableResource` holding just the connection
    fields. Values typically arrive via `{{ env.XXX }}` templating from YAML.
    """

    hub_url: str = Field(
        description=(
            "Base URL of the HVR Hub Server, e.g. `http://hvr-hub.internal:4340` "
            "(4340 is the default HVR HTTP port). No trailing slash, no `/api` suffix."
        ),
    )
    hub_name: str = Field(
        description="HVR hub name as declared on the Hub Server (e.g. `prod_hub`).",
    )
    username: str = Field(description="HVR admin username.")
    password: str = Field(description="HVR admin password.")
    api_version: str = Field(
        default="latest",
        description="REST API path version. Default `latest`; pin (e.g. `v6.1.5.2`) for stability across upgrades.",
    )
    verify_ssl: bool = Field(
        default=True,
        description="TLS cert verification. Set false for self-signed dev environments.",
    )
    request_timeout_seconds: int = Field(
        default=30,
        description="Per-request timeout for HVR API calls.",
    )

    def client(self) -> "HvrHubClient":
        return HvrHubClient(
            hub_url=self.hub_url.rstrip("/"),
            hub_name=self.hub_name,
            username=self.username,
            password=self.password,
            api_version=self.api_version,
            verify_ssl=self.verify_ssl,
            timeout=self.request_timeout_seconds,
        )


# ── Selector ─────────────────────────────────────────────────────────


@dataclass
class ChannelSelector(dg.Resolvable):
    """Selector for filtering HVR channels.

    Mirrors the FivetranWorkspace `connector_selector` shape:

        channel_selector:
          by_name: [sales_cdc, orders_stream]     # exact names to include
          by_pattern: [sales_*, orders_*]         # globs to include
          exclude_by_name: [test_channel]         # exact names to exclude
          exclude_by_pattern: [*_deprecated, *_test]

    Empty `by_name` + empty `by_pattern` = include all channels.
    `exclude_by_*` always wins over `by_*`.
    """
    by_name: Optional[List[str]] = None
    by_pattern: Optional[List[str]] = None
    exclude_by_name: Optional[List[str]] = None
    exclude_by_pattern: Optional[List[str]] = None

    def matches(self, channel_name: str) -> bool:
        if self.exclude_by_name and channel_name in self.exclude_by_name:
            return False
        if self.exclude_by_pattern and any(fnmatch.fnmatch(channel_name, p) for p in self.exclude_by_pattern):
            return False
        if not self.by_name and not self.by_pattern:
            return True
        if self.by_name and channel_name in self.by_name:
            return True
        if self.by_pattern and any(fnmatch.fnmatch(channel_name, p) for p in self.by_pattern):
            return True
        return False


# ── Translator ───────────────────────────────────────────────────────


class HvrHubComponentTranslator:
    """Base translator that turns HvrObjectProps into an AssetSpec.

    Mirrors FivetranAccountComponent / QlikReplicateComponentTranslator —
    user's `translation:` callable wraps this via TranslationFn.
    """
    def __init__(self, component: "HvrHubWorkspaceComponent"):
        self._component = component

    def get_asset_spec(self, props: HvrObjectProps) -> AssetSpec:
        prefix = self._component.asset_key_prefix or ["hvr", props.hub_name or "hub"]
        base_spec = AssetSpec(
            key=AssetKey([*prefix, props.channel or "?", props.target_loc or "?", props.object_name]),
            description=(
                f"HVR-replicated table `{props.object_name}` in channel "
                f"`{props.channel}` → target location `{props.target_loc}`."
            ),
            group_name=self._component.group_name,
            metadata={
                "hvr/channel": props.channel or "",
                "hvr/target_loc": props.target_loc or "",
                "hvr/table": props.object_name,
                "hvr/hub_name": props.hub_name or "",
                **({"hvr/columns": ", ".join(props.extra.get("columns", []))} if props.extra and props.extra.get("columns") else {}),
            },
            kinds=set(self._component.kinds or ["hvr", "cdc"]),
            tags=dict(self._component.tags or {}),
            owners=self._component.owners,
        )
        # Real bug fixed here: the `translation:` field is resolved via
        # `TranslationFnResolver` and documented as being "called for each
        # imported table", but no code path anywhere in this component ever
        # invoked it -- confirmed by grepping the whole file for
        # `self._component.translation` before this fix: zero matches. Every
        # user-supplied `translation:` callable was silently a no-op. Wired
        # up per Dagster's own `TranslationFn` contract (confirmed via
        # `inspect`: `Callable[[AssetSpec, T], AssetSpec]`), same convention
        # `QlikReplicateComponentTranslator.get_asset_spec` already uses.
        if self._component.translation is None:
            return base_spec
        return self._component.translation(base_spec, props)


# ── Component ────────────────────────────────────────────────────────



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
class HvrHubWorkspaceComponent(StateBackedComponent, Model, Resolvable):
    """Auto-emit one Dagster asset per HVR-replicated table.

    Fivetran-shape: one YAML wires the whole HVR Hub. On
    `write_state_to_path`, enumerate every channel + table across the Hub
    via REST (with optional `channel_selector` filtering). On
    `build_defs_from_state`, read the cached snapshot and emit one asset
    per (channel × target_loc × table). Materializing an asset either
    no-ops (default — HVR CDC is continuous) OR triggers a channel
    refresh (`action: refresh`) and polls to completion.

    Complements — does NOT overlap — the official `dagster-fivetran`
    package, which reaches Fivetran-SaaS-managed HVR connectors. This
    component is for customers running standalone HVR Hub on their own
    hardware.

    Example (canonical `workspace:` block, mirrors dagster-fivetran):

        ```yaml
        type: dagster_community_components.HvrHubWorkspaceComponent
        attributes:
          workspace:
            hub_url:  "{{ env.HVR_HUB_URL }}"
            hub_name: "{{ env.HVR_HUB_NAME }}"
            username: "{{ env.HVR_USERNAME }}"
            password: "{{ env.HVR_PASSWORD }}"
            verify_ssl: true
          channel_selector:
            by_pattern: [sales_*, orders_*]
            exclude_by_pattern: [*_test]
          group_name: hvr
          action: noop                      # or 'refresh' to trigger channel refresh on materialize
          polling_sensor: true              # emit integrate-lag observations
          freshness_lag_threshold_seconds: 900
        ```
    """

    # ── Connection ────────────────────────────────────────────────────
    workspace: Annotated[
        HvrHubResource,
        Resolver(
            lambda context, model: HvrHubResource(
                **resolve_fields(model, HvrHubResource, context)  # ty: ignore[invalid-argument-type]
            ),
        ),
    ] = Field(
        description=(
            "HVR Hub connection as an HvrHubResource (hub_url + hub_name + "
            "username + password + verify_ssl). Secrets typically arrive via "
            "`{{ env.XXX }}` Jinja templating in defs.yaml."
        ),
    )

    # ── Translation hook ──────────────────────────────────────────────
    translation: Annotated[
        Optional[TranslationFn[HvrObjectProps]],
        TranslationFnResolver(template_vars_for_translation_fn=lambda data: {"props": data}),
    ] = Field(
        default=None,
        description=(
            "Function used to translate HVR object properties into Dagster asset "
            "specs. Called for each imported table. Signature: "
            "`def fn(base_spec: AssetSpec, props: HvrObjectProps) -> AssetSpec` "
            "(Dagster's own TranslationFn contract -- use `base_spec.replace_attributes(...)` "
            "to override only what you need). If unset, the base translator's "
            "default AssetSpec is used."
        ),
    )

    # ── Filters ───────────────────────────────────────────────────────
    channel_selector: Optional[ChannelSelector] = Field(
        default=None,
        description="Optional inclusion/exclusion filter for channel names.",
    )

    # ── Catalog / governance ──────────────────────────────────────────
    asset_key_prefix: Optional[List[str]] = Field(
        default=None,
        description=(
            "Asset key prefix parts. Default: `['hvr', <hub_name>]`. Every emitted "
            "asset gets `[<prefix>..., <channel>, <target_loc>, <table>]`."
        ),
    )
    group_name: Optional[str] = Field(
        default="hvr",
        description="Dagster asset group for all emitted assets.",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['hvr', 'cdc'].",
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Extra tags applied to every emitted asset.",
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners applied to every emitted asset.",
    )

    # ── Materialization behavior ──────────────────────────────────────
    action: str = Field(
        default="noop",
        description=(
            "What each asset does when materialized: `noop` (default — HVR CDC "
            "is continuous; there's nothing to trigger) or `refresh` (POST "
            "`/channels/{c}/refresh` + poll until integrate catches up)."
        ),
    )
    wait_for_completion: bool = Field(
        default=True,
        description="If `action: refresh` and this is true, poll until the refresh completes.",
    )
    poll_interval_seconds: int = Field(
        default=30,
        description="Poll interval while waiting for refresh completion.",
    )
    timeout_seconds: int = Field(
        default=3600,
        description="Give up waiting after this many seconds (asset materialization fails).",
    )
    concurrency_key: Optional[str] = Field(
        default=None,
        description=(
            "Tags each `action: refresh` asset with `dagster/concurrency_key` set to "
            "this value, so overlapping scheduled refreshes of the SAME channel can "
            "be prevented. Tagging alone only makes the key available -- the actual "
            "limit (e.g. 1 concurrent run) still has to be set separately, either in "
            "Dagster+'s Concurrency settings or via `run_coordinator.tag_concurrency_limits` "
            "in your instance config. No default, since a component can't set a "
            "deployment-level limit on your behalf -- set this explicitly if "
            "concurrent refreshes of the same channel would be unsafe."
        ),
    )
    job_control: Optional[str] = Field(
        default=None,
        description=(
            "If set to `start` or `suspend`, emits ONE additional materializable asset "
            "PER CHANNEL (not per table -- Capture/Integrate are channel/location-level "
            "continuous jobs, unlike the per-table `action: refresh` assets) that calls "
            "HVR's Job Interface (`POST /jobs_start` or `POST /jobs_suspend`) against "
            "that channel's Capture job plus every Integrate job (one per target_loc). "
            "Confirmed against HVR 6.3.5's real REST API reference: both endpoints take "
            "a `jobs` array of job NAMES (bulk, not a single-job endpoint) and require "
            "`exec_jobs` access on the hub -- a DIFFERENT permission than `action: "
            "refresh`'s `exec_refresh`. Honest limitation: that reference documents no "
            "job-naming convention at all -- the Capture job name is a best-effort "
            "`{channel}-cap-{source_loc}` guess, the same convention "
            "`_integrate_job_name` already uses for the observation sensor "
            "(`{channel}-integ-{target_loc}`); if wrong for your hub, HVR returns a "
            "documented `404 Not Found: Job does not exist` rather than silently doing "
            "nothing. Unset (default) emits no job-control asset at all."
        ),
    )

    # ── Observation sensor ────────────────────────────────────────────
    polling_sensor: bool = Field(
        default=False,
        description=(
            "If true, adds a polling sensor `{hub_name}_hvr_observer` that polls "
            "`GET /jobs?fetch=latency` and emits AssetMaterialization events "
            "(or AssetObservation — see `emit_materialization`) with "
            "`integrate_lag_seconds`, `state`, `job_name`, `observed_at` metadata "
            "per asset. Per-job signature dedup via `context.cursor` — only emits "
            "when lag/state actually change, so downstream `AutomationCondition.eager()` "
            "only fires on real progress. Matches the `polling_sensor` convention "
            "on FivetranAccountComponent / SnowflakeWorkspaceComponent."
        ),
    )
    observation_interval_seconds: int = Field(
        default=300,
        description="Polling sensor cadence.",
    )
    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), the polling sensor emits AssetMaterialization "
            "events — HVR asset tiles go GREEN in the Dagster UI when integrate "
            "lag or state advances, matching how snowflake_workspace, tasks, "
            "snowpipes, and dynamic tables surface external state. Downstream "
            "`AutomationCondition.eager()` fires naturally on new events. "
            "When False, emits AssetObservation instead — tiles stay in their "
            "'external' (dashed / gray) visual state; useful for teams that want "
            "the semantic 'we observed state, we did not materialize'. Both event "
            "types carry the same `dagster/data_version` tag, so the freshness "
            "asset check reads either transparently."
        ),
    )
    freshness_lag_threshold_seconds: Optional[int] = Field(
        default=None,
        description=(
            "If set, emit an asset check `integrate_lag_within_sla` per asset — "
            "PASSES when the most recent `integrate_lag_seconds` observation ≤ "
            "threshold. Wire into an asset-checks-first schedule / alert."
        ),
    )

    # ── State backend ─────────────────────────────────────────────────
    defs_state: ResolvedDefsStateConfig = Field(
        default_factory=DefsStateConfigArgs.local_filesystem,
        description=(
            "State backend for cached workspace discovery. Local filesystem by "
            "default. Overridden per-deploy for Dagster Cloud."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=(), tags=('tags',))

    # ── Translator hook ───────────────────────────────────────────────
    @public
    def get_asset_spec(self, props: HvrObjectProps) -> AssetSpec:
        """Generate an AssetSpec for a given HVR object.

        Override in a subclass to customize how HVR objects are converted
        to Dagster asset specs. Default delegates to the configured
        translator, which respects the `translation:` field.
        """
        return self._base_translator.get_asset_spec(props)

    @property
    def _base_translator(self) -> HvrHubComponentTranslator:
        cached = getattr(self, "__base_translator_cached", None)
        if cached is None:
            cached = HvrHubComponentTranslator(self)
            object.__setattr__(self, "__base_translator_cached", cached)
        return cached

    @property
    def defs_state_config(self) -> DefsStateConfig:
        # Key on hub_url + hub_name so multiple Hubs don't collide in a
        # shared local-filesystem state dir.
        composite = f"{self.workspace.hub_url}::{self.workspace.hub_name}"
        url_hash = hashlib.sha256(composite.encode()).hexdigest()[:12]
        default_key = f"{self.__class__.__name__}[{url_hash}]"
        return DefsStateConfig.from_args(self.defs_state, default_key=default_key)

    # ── State-backed: discover + emit ─────────────────────────────────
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
        """Discover channels + tables via REST + write to state_path as JSON."""
        client = self.workspace.client()
        rows: List[Dict[str, Any]] = []
        for channel_name in client.list_channels():
            if self.channel_selector and not self.channel_selector.matches(channel_name):
                continue
            try:
                tables = client.list_tables(channel_name)
                loc_groups = client.list_loc_groups(channel_name)
            except Exception as e:  # noqa: BLE001
                # Skip channel with a broken definition rather than fail the
                # whole discovery. Real bug fixed here: this was silently
                # swallowed with zero logging (the comment said "log-worthy"
                # but no log call existed) -- a customer with one broken
                # channel definition had no way to know discovery had quietly
                # dropped it, short of noticing a missing asset. No `context`
                # object is available in this async state-refresh path, so
                # this uses the standard `logging` module, same as every
                # other out-of-band warning a component logs outside asset
                # execution (e.g. `dagster.components` itself does).
                logging.getLogger(__name__).warning(
                    f"[hvr_hub_workspace] skipping channel {channel_name!r}: "
                    f"could not fetch tables/loc_groups ({e}). This channel "
                    f"will have no assets until its definition is fixed and "
                    f"discovery state is refreshed."
                )
                continue
            target_locs = _target_locations(loc_groups) or list(loc_groups.keys())
            # `source_loc` is required by HVR's own REST API for POST
            # .../channels/{c}/refresh (confirmed against the real HVR 6.3.5 REST API
            # reference: both `source_loc` and `target_loc` are required body fields,
            # with no default) -- resolved once per channel here (it doesn't vary by
            # target_loc) and carried on every row so `action: refresh` has it at
            # materialize time without a second discovery call.
            source_loc = _source_location(loc_groups, target_locs)
            for target_loc in target_locs:
                for table_name in tables:
                    rows.append({
                        "channel": channel_name,
                        "target_loc": target_loc,
                        "source_loc": source_loc,  # may be None -- see _source_location's own docstring
                        "table": table_name,
                        "columns": [],  # column enumeration is a future enhancement
                    })
        snapshot = {
            "hub_url": self.workspace.hub_url,
            "hub_name": self.workspace.hub_name,
            "rows": rows,
            "polled_at": time.time(),
        }
        state_path.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="HVR Hub Workspace", editable=True)

    def build_defs_from_state(
        self,
        context: ComponentLoadContext,
        state_path: Optional[Path],
    ) -> Definitions:
        if state_path is None or not state_path.exists():
            return Definitions()
        if self.job_control is not None and self.job_control not in ("start", "suspend"):
            raise ValueError(
                f"job_control must be 'start', 'suspend', or unset -- got {self.job_control!r}"
            )
        state = json.loads(state_path.read_text(encoding="utf-8"))
        rows = state.get("rows", [])
        hub_name = state.get("hub_name", self.workspace.hub_name)

        assets: List[Any] = []
        specs: List[AssetSpec] = []
        for row in rows:
            spec = self._spec_for_row(row, hub_name)
            specs.append(spec)
            assets.append(self._build_asset_or_spec(row, spec))

        checks: List[Any] = []
        if self.freshness_lag_threshold_seconds is not None and specs:
            checks.append(self._build_lag_check(specs))

        sensors: List[Any] = []
        if self.polling_sensor and rows:
            sensors.append(self._build_observation_sensor(rows))

        if self.job_control is not None and rows:
            assets.extend(self._build_job_control_assets(rows, hub_name))

        # Real bug fixed here: `action: refresh` assets declare
        # `required_resource_keys={"hvr_hub"}` and read `context.resources.hvr_hub`,
        # but this `Definitions` call never registered a `hvr_hub` resource at all --
        # materializing any refresh asset failed immediately with Dagster's own
        # "resource key hvr_hub not provided" error. `self.workspace` IS already a
        # real `HvrHubResource` instance (resolved from the `workspace:` YAML block
        # at component-load time), so registering it is just handing it to
        # `Definitions` under the key the asset already expects. Job-control assets
        # need the same resource, so they're included in this condition too.
        resources: Dict[str, Any] = {}
        if (self.action != "noop" or self.job_control is not None) and assets:
            resources["hvr_hub"] = self.workspace

        return Definitions(assets=assets, asset_checks=checks, sensors=sensors, resources=resources)

    def _spec_for_row(self, row: Dict[str, Any], hub_name: str) -> AssetSpec:
        props = HvrObjectProps(
            object_kind="table",
            object_name=row["table"],
            channel=row["channel"],
            target_loc=row["target_loc"],
            hub_name=hub_name,
            extra={"columns": row.get("columns") or []},
        )
        return self.get_asset_spec(props)

    def _build_asset_or_spec(self, row: Dict[str, Any], spec: AssetSpec):
        """Return an `@asset` when `action=refresh` (materializable), else the
        AssetSpec itself (external asset)."""
        if self.action == "noop":
            return spec

        # action = refresh → materializable asset that triggers channel refresh.
        channel = row["channel"]
        target_loc = row["target_loc"]
        source_loc = row.get("source_loc")
        table = row["table"]
        action = self.action

        # `dagster/concurrency_key` has to be an OP tag, not an asset tag --
        # confirmed directly that @dg.asset's `tags=` only sets catalog
        # metadata; Dagster's run/op concurrency enforcement reads `op_tags`.
        op_tags = {"dagster/concurrency_key": self.concurrency_key} if self.concurrency_key else None

        @dg.asset(
            key=spec.key,
            description=spec.description,
            group_name=spec.group_name,
            tags=dict(spec.tags or {}),
            op_tags=op_tags,
            kinds=set(spec.kinds or []),
            metadata=dict(spec.metadata or {}),
            owners=list(spec.owners or []),
            required_resource_keys={"hvr_hub"},
        )
        def _asset(context: dg.AssetExecutionContext):
            hub: HvrHubResource = context.resources.hvr_hub  # type: ignore[attr-defined]
            client = hub.client()
            context.log.info(f"[hvr_hub] {action} channel={channel!r}")
            if not source_loc:
                # Real bug fixed here: trigger_refresh used to POST with no body at all,
                # even though HVR's own REST API reference marks source_loc/target_loc as
                # REQUIRED (no default) for this endpoint. source_loc couldn't be resolved
                # unambiguously for this channel (see _source_location's own docstring for
                # why) -- refuse to guess and send an incomplete/wrong request; fail with
                # an actionable message instead.
                raise dg.Failure(
                    description=(
                        f"HVR refresh for channel {channel!r}: could not determine the source "
                        f"location group unambiguously from /definition/channels/{channel}/loc_groups. "
                        f"Set a `Source: y` action on the real source loc_group in HVR (or name it with "
                        f"a recognizable source_*/src_*/s_* prefix) so this can be resolved, then refresh "
                        f"this component's discovery state."
                    )
                )
            # Real bug fixed here: this component emits one materializable asset PER
            # TABLE, but `trigger_refresh` was never given a `tables` scope -- so
            # materializing N tables in the same channel fired N full, redundant
            # channel-wide refreshes (the 2nd through Nth were pure wasted HVR-side
            # work re-doing what the 1st already did). Scoping to just this asset's
            # own table fixes that. Confirmed against HVR 6.3.5's real REST API
            # reference: `tables` is a documented optional refresh-body field of type
            # `(<str>+)` (an array of table names) -- the page's own prototype
            # confirms the type, but doesn't spell out the restriction semantics in
            # prose. This is still strictly non-regressive either way: if HVR scopes
            # the refresh to `tables` as its name implies, every table's refresh now
            # does only its own necessary work; if HVR ignores an unrecognized
            # optional field instead, behavior is identical to before this fix.
            refresh_response = client.trigger_refresh(
                channel, source_loc=source_loc, target_loc=target_loc, tables=[table],
            ) or {}
            posted_ev_id = refresh_response.get("posted_ev_id")
            if self.wait_for_completion:
                deadline = time.time() + self.timeout_seconds
                while time.time() < deadline:
                    time.sleep(self.poll_interval_seconds)
                    # FIXED, confirmed against HVR 6.3.5's real REST API reference
                    # (`GET .../events`): the refresh POST's own response carries
                    # `posted_ev_id`, and `/events` documents an `ev_id` filter of
                    # the SAME type (`<date_str_usecs_z>`) as the response-body map
                    # key -- the strongest correlation signal available (the docs
                    # don't spell out "query the refresh by posted_ev_id" in prose,
                    # but the identical, otherwise-unused type match is as close to
                    # confirmed as this gets without a live licensed hub, which
                    # stayed unreachable both times this session -- see the
                    # module's own "Testing locally without a real Hub" README
                    # section). An event's real `state` is one of `ACTIVE` |
                    # `DONE` | `CANCELED` | `FAILED` (all four documented, not
                    # guessed) -- this replaces the old "job no longer appears in
                    # the running-jobs list" heuristic, which could not tell an
                    # errored refresh from a successful one.
                    if posted_ev_id:
                        event = client.get_event(posted_ev_id)
                        if event is None:
                            continue  # not yet queryable -- keep polling
                        state = event.get("state")
                        if state == "ACTIVE":
                            continue
                        if state == "DONE":
                            context.log.info(
                                f"[hvr_hub] refresh for {channel!r} completed (event {posted_ev_id} state=DONE)"
                            )
                            return dg.MaterializeResult(
                                metadata={"channel": channel, "action": action, "event_state": state}
                            )
                        if state in ("FAILED", "CANCELED"):
                            # `response` is the nearest documented field to an error message on
                            # an event -- HVR's docs don't specify its exact content format for
                            # a failure, so it's surfaced as-is rather than parsed.
                            raise dg.Failure(
                                description=(
                                    f"HVR refresh for channel {channel!r} {state.lower()} "
                                    f"(event {posted_ev_id}): "
                                    f"{event.get('response') or 'no further detail in the event response'}"
                                )
                            )
                        # An undocumented/unrecognized state value -- fail closed rather than
                        # silently treat anything-not-ACTIVE as success.
                        raise dg.Failure(
                            description=(
                                f"HVR refresh for {channel!r}: event {posted_ev_id} returned an "
                                f"unrecognized state {state!r}; refusing to assume success"
                            )
                        )
                    # Degraded fallback: the refresh POST response didn't include
                    # `posted_ev_id` (shouldn't happen per HVR's documented response
                    # shape, but handled defensively rather than crashing) -- falls
                    # back to the OLD, less-reliable "cleared from the running-jobs
                    # list" signal, which genuinely cannot distinguish an errored
                    # refresh from a successful one. Logged loudly so this degraded
                    # path is never silently mistaken for the real fix above.
                    jobs = client.list_jobs_with_latency()
                    refresh_running = any(
                        (j.get("name") or "").startswith(f"{channel}-refr") for j in jobs
                    )
                    if not refresh_running:
                        context.log.warning(
                            f"[hvr_hub] refresh for {channel!r}: no posted_ev_id on the refresh "
                            f"response to confirm outcome via /events; falling back to the "
                            f"less-reliable jobs-list signal, which cannot detect a failed refresh"
                        )
                        return dg.MaterializeResult(
                            metadata={"channel": channel, "action": action, "event_state": "unknown (fallback)"}
                        )
                raise dg.Failure(description=f"HVR refresh for {channel!r} timed out after {self.timeout_seconds}s")
            return dg.MaterializeResult(metadata={"channel": channel, "action": action, "waited": False})

        return _asset

    def _build_lag_check(self, specs: List[AssetSpec]):
        threshold = int(self.freshness_lag_threshold_seconds)  # type: ignore[arg-type]
        keys = [s.key for s in specs]

        @dg.multi_asset_check(
            specs=[
                dg.AssetCheckSpec(
                    name="integrate_lag_within_sla",
                    asset=k,
                    description=f"Integrate lag ≤ {threshold}s SLA.",
                )
                for k in keys
            ],
        )
        def _lag_check(context: dg.AssetCheckExecutionContext):
            for k in keys:
                lag: Optional[float] = None
                # Read the latest event's metadata regardless of type
                # (AssetMaterialization when emit_materialization=True, else
                # AssetObservation) — the sensor writes integrate_lag_seconds
                # into metadata either way.
                latest = context.instance.get_latest_data_version_record(k)
                event = None
                if latest is not None:
                    event = getattr(latest, "asset_materialization", None) or \
                            getattr(latest, "asset_observation", None)
                if event is not None:
                    md = event.metadata or {}
                    v = md.get("integrate_lag_seconds")
                    if v is not None:
                        lag = float(getattr(v, "value", v))
                if lag is None:
                    yield dg.AssetCheckResult(
                        asset_key=k, check_name="integrate_lag_within_sla",
                        passed=False, severity=dg.AssetCheckSeverity.WARN,
                        description="no observation event yet",
                    )
                else:
                    yield dg.AssetCheckResult(
                        asset_key=k, check_name="integrate_lag_within_sla",
                        passed=lag <= threshold, severity=dg.AssetCheckSeverity.ERROR,
                        metadata={"observed_lag_seconds": lag, "threshold_seconds": threshold},
                    )

        return _lag_check

    def _build_observation_sensor(self, rows: List[Dict[str, Any]]):
        sensor_name = f"{self.workspace.hub_name}_hvr_observer"
        interval = self.observation_interval_seconds
        emit_mat = self.emit_materialization
        _self = self

        job_to_keys: Dict[str, List[AssetKey]] = {}
        hub_name = _self.workspace.hub_name
        for row in rows:
            job_key = _integrate_job_name(row["channel"], row["target_loc"])
            spec = _self._spec_for_row(row, hub_name)
            job_to_keys.setdefault(job_key, []).append(spec.key)

        @dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=interval,
            description=(
                f"Polls HVR Hub {hub_name!r} for integrate-lag per job every "
                f"{interval}s. Per-job signature dedup — only emits when lag or "
                f"state actually changes."
            ),
        )
        def _observer(context: dg.SensorEvaluationContext):
            """Observation sensor for HVR Hub integrate-lag + state.

            Emits AssetMaterialization (default) or AssetObservation via
            `SensorResult(asset_events=[...])` — matches the canonical DCC
            workspace-sensor pattern (snowflake_workspace, mlflow_workspace,
            qlik_replicate_workspace). Per-job cursor dedup via a
            `{job_name: signature}` JSON dict in `context.cursor` prevents
            re-emitting unchanged observations across ticks.
            """
            # Cursor shape: {job_name: "<lag>:<state>"}
            try:
                prev: Dict[str, str] = json.loads(context.cursor) if context.cursor else {}
            except Exception:
                prev = {}
            new_cursor: Dict[str, str] = dict(prev)

            try:
                client = _self.workspace.client()
                jobs = client.list_jobs_with_latency()
            except Exception as e:  # noqa: BLE001
                context.log.warning(f"[hvr_observer] poll failed: {e}")
                return dg.SensorResult(
                    asset_events=[],
                    cursor=json.dumps(prev),
                    skip_reason=dg.SkipReason(f"HVR poll failed: {e}"),
                )

            event_cls = dg.AssetMaterialization if emit_mat else dg.AssetObservation
            events: list = []
            observed_at = time.time()
            for job in jobs:
                job_name = job.get("name") or job.get("job") or ""
                lag = job.get("latency")
                state = job.get("state") or job.get("status")
                # Stable per-job signature — advances iff HVR-side state moves.
                # Downstream AutomationCondition.eager() fires only when this
                # tag advances, so we don't cascade on quiet ticks.
                sig = f"{lag}:{state}"
                if prev.get(job_name) == sig:
                    continue   # unchanged — skip emission
                new_cursor[job_name] = sig
                keys = job_to_keys.get(job_name, [])
                for key in keys:
                    events.append(event_cls(
                        asset_key=key,
                        metadata={
                            "integrate_lag_seconds": float(lag) if lag is not None else -1.0,
                            "state": str(state) if state is not None else "unknown",
                            "job_name": job_name,
                            "observed_at": observed_at,
                            "source": "hvr_hub_observer",
                        },
                        tags={"dagster/data_version": sig},
                    ))

            new_cursor_str = json.dumps(new_cursor)
            if events:
                return dg.SensorResult(asset_events=events, cursor=new_cursor_str)
            return dg.SensorResult(
                asset_events=[],
                cursor=new_cursor_str,
                skip_reason=dg.SkipReason(
                    "No matching jobs" if not jobs else
                    "No HVR jobs advanced their integrate lag or state since the last tick."
                ),
            )

        return _observer

    def _build_job_control_assets(self, rows: List[Dict[str, Any]], hub_name: str) -> List[Any]:
        """One materializable asset PER CHANNEL (not per table -- Capture/Integrate are
        channel/location-level continuous jobs). Groups the already-discovered rows by
        channel to recover each channel's resolved `source_loc` + every `target_loc` it
        has, then builds one asset per channel that calls `jobs_start`/`jobs_suspend`
        against that channel's Capture job + every Integrate job."""
        by_channel: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            entry = by_channel.setdefault(
                row["channel"], {"source_loc": row.get("source_loc"), "target_locs": set()}
            )
            entry["target_locs"].add(row["target_loc"])
        prefix = self.asset_key_prefix or ["hvr", hub_name]
        return [
            self._build_job_control_asset(channel, info["source_loc"], sorted(info["target_locs"]), prefix)
            for channel, info in by_channel.items()
        ]

    def _build_job_control_asset(
        self, channel: str, source_loc: Optional[str], target_locs: List[str], prefix: List[str],
    ):
        mode = self.job_control
        key = AssetKey([*prefix, channel, "jobs"])

        @dg.asset(
            key=key,
            description=(
                f"Controls HVR Capture + Integrate jobs for channel `{channel}` "
                f"(start/suspend via the hub's Job Interface)."
            ),
            group_name=self.group_name,
            kinds=set(self.kinds or ["hvr", "cdc"]),
            tags=dict(self.tags or {}),
            owners=self.owners,
            required_resource_keys={"hvr_hub"},
        )
        def _jobs_asset(context: dg.AssetExecutionContext):
            hub: HvrHubResource = context.resources.hvr_hub  # type: ignore[attr-defined]
            client = hub.client()
            jobs: List[str] = []
            if source_loc:
                jobs.append(_capture_job_name(channel, source_loc))
            jobs.extend(_integrate_job_name(channel, t) for t in target_locs)
            if not jobs:
                # Mirrors the `action: refresh` asset's own discipline: refuse to send an
                # incomplete/guessed request rather than silently doing less than asked.
                raise dg.Failure(
                    description=(
                        f"HVR job control for channel {channel!r}: could not determine the "
                        f"source location group (see _source_location's own docstring for "
                        f"why), so the Capture job name can't be built, and no Integrate "
                        f"target_locs were found either -- nothing to {mode}."
                    )
                )
            context.log.info(f"[hvr_hub] {mode} jobs={jobs!r} for channel={channel!r}")
            if mode == "start":
                result = client.start_jobs(jobs) or {}
                not_started = {
                    j: v.get("not_started") for j, v in result.items()
                    if isinstance(v, dict) and v.get("not_started")
                }
                if not_started:
                    raise dg.Failure(
                        description=f"HVR could not start job(s) for channel {channel!r}: {not_started}"
                    )
            else:
                client.suspend_jobs(jobs)
            return dg.MaterializeResult(metadata={"channel": channel, "jobs": jobs, "mode": mode})

        return _jobs_asset


# ── HTTP client ───────────────────────────────────────────────────────


class HvrHubClient:
    """Thin HVR Hub REST client — auth + discovery + refresh trigger."""

    def __init__(
        self,
        *,
        hub_url: str,
        hub_name: str,
        username: str,
        password: str,
        api_version: str = "latest",
        verify_ssl: bool = True,
        timeout: int = 30,
    ):
        self.hub_url = hub_url.rstrip("/")
        self.hub_name = hub_name
        self.username = username
        self.password = password
        self.api_version = api_version
        self.verify_ssl = verify_ssl
        self.timeout = timeout
        self._token: Optional[str] = None
        self._token_expires_at: float = 0.0

    def _auth(self) -> str:
        if self._token and time.time() < (self._token_expires_at - 30):
            return self._token
        import requests
        r = requests.post(
            f"{self.hub_url}/auth/v1/password",
            json={"username": self.username, "password": self.password, "refresh": "token"},
            timeout=self.timeout, verify=self.verify_ssl,
        )
        r.raise_for_status()
        body = r.json()
        self._token = body["access_token"]
        self._token_expires_at = time.time() + int(body.get("expires_in", 900))
        return self._token

    def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        import requests
        r = requests.get(
            f"{self.hub_url}{path}",
            headers={"Authorization": f"Bearer {self._auth()}"},
            params=params, timeout=self.timeout, verify=self.verify_ssl,
        )
        r.raise_for_status()
        return r.json()

    def _post(self, path: str, body: Optional[Dict[str, Any]] = None) -> Any:
        import requests
        r = requests.post(
            f"{self.hub_url}{path}",
            headers={"Authorization": f"Bearer {self._auth()}"},
            json=body or {}, timeout=self.timeout, verify=self.verify_ssl,
        )
        r.raise_for_status()
        try:
            return r.json()
        except ValueError:
            return {}

    def _hub_path(self, tail: str) -> str:
        return f"/api/{self.api_version}/hubs/{self.hub_name}{tail}"

    def list_channels(self) -> List[str]:
        body = self._get(self._hub_path("/definition/channels"))
        if isinstance(body, dict):
            return sorted(body.keys())
        if isinstance(body, list):
            return sorted(str(x.get("name", x)) if isinstance(x, dict) else str(x) for x in body)
        return []

    def list_tables(self, channel: str) -> List[str]:
        body = self._get(self._hub_path(f"/definition/channels/{channel}/tables"))
        if isinstance(body, dict):
            return sorted(body.keys())
        if isinstance(body, list):
            return sorted(str(x.get("name", x)) if isinstance(x, dict) else str(x) for x in body)
        return []

    def list_loc_groups(self, channel: str) -> Dict[str, Dict[str, Any]]:
        body = self._get(self._hub_path(f"/definition/channels/{channel}/loc_groups"))
        if isinstance(body, dict):
            return body
        if isinstance(body, list):
            return {str(x.get("name", x)): x for x in body if isinstance(x, dict)}
        return {}

    def list_jobs_with_latency(self) -> List[Dict[str, Any]]:
        body = self._get(self._hub_path("/jobs"), params={"fetch": "latency"})
        if isinstance(body, dict):
            return [{"name": name, **(job if isinstance(job, dict) else {})} for name, job in body.items()]
        if isinstance(body, list):
            return body
        return []

    def get_event(self, ev_id: str) -> Optional[Dict[str, Any]]:
        """Fetch one event by id via `GET /events?ev_id=<ev_id>`. Confirmed against HVR
        6.3.5's real REST API reference: `/events` documents an `ev_id` filter param
        (`?: (<date_str_usecs_z>+)`) of the identical type to the refresh POST's own
        `posted_ev_id` response field, and the response body is keyed by event id. Returns
        the single matching event dict, or `None` if the id isn't present in the response
        (e.g. not yet indexed, or genuinely not found)."""
        body = self._get(self._hub_path("/events"), params={"ev_id": [ev_id]})
        if isinstance(body, dict):
            if ev_id in body:
                return body[ev_id]
            if len(body) == 1:
                return next(iter(body.values()))
            return None
        return None

    def trigger_refresh(
        self, channel: str, *, source_loc: str, target_loc: str, tables: Optional[List[str]] = None,
    ) -> Any:
        """POST /channels/{c}/refresh. `source_loc`/`target_loc` are REQUIRED body
        fields per HVR 6.3.5's own REST API reference (confirmed directly against
        it, not guessed) -- the endpoint previously received no body at all.
        `tables`, when given, is sent as the endpoint's own documented optional
        `tables` field (confirmed against the real REST reference: type `(<str>+)`,
        an array of table names) -- scopes the refresh to just those tables
        instead of the whole channel. Every other documented field (contexts,
        granularity, create_tables.*, foreign_keys, online_refresh, ...) is
        optional and not set here; callers needing those should extend this
        call, not work around it."""
        body: Dict[str, Any] = {"source_loc": source_loc, "target_loc": target_loc}
        if tables:
            body["tables"] = tables
        return self._post(self._hub_path(f"/channels/{channel}/refresh"), body=body)

    def start_jobs(
        self, jobs: List[str], *, unsuspend: bool = True, trigger_failed: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """POST /jobs_start. Confirmed verbatim against HVR 6.3.5's real REST API
        reference (Job Interface section): `jobs` is a REQUIRED array of job names
        (`(name<str>+)`, bulk -- there is no single-job start endpoint); `unsuspend`/
        `trigger_failed` are documented optional booleans. Requires `exec_jobs` access
        on the hub (a DIFFERENT permission than `trigger_refresh`'s `exec_refresh`).
        Response: the reference page documents BOTH `STATUS 204 No Content` and a JSON
        response body (`{job: {trigger_ctrl_id?, not_started?}}`) for this same
        endpoint -- an unresolved discrepancy on the page itself, not a guess on this
        component's part. `_post` already tolerates either shape (returns `{}` on an
        empty/204 body), so this method just returns whatever comes back."""
        body: Dict[str, Any] = {"jobs": list(jobs)}
        if unsuspend is not None:
            body["unsuspend"] = unsuspend
        if trigger_failed is not None:
            body["trigger_failed"] = trigger_failed
        return self._post(self._hub_path("/jobs_start"), body=body) or {}

    def suspend_jobs(self, jobs: List[str]) -> None:
        """POST /jobs_suspend. Confirmed verbatim against the real REST API reference:
        `jobs` is a REQUIRED array of job names (bulk); the endpoint has no response
        body ("No response body" per the docs) and requires `exec_jobs` access on the
        hub."""
        self._post(self._hub_path("/jobs_suspend"), body={"jobs": list(jobs)})

    def unsuspend_jobs(self, jobs: List[str]) -> None:
        """POST /jobs_unsuspend. Same request/response shape as `suspend_jobs`; a
        sibling endpoint confirmed on the same reference page. Not currently called by
        this component's own `job_control` field (which uses `start_jobs`'
        `unsuspend=True` to cover that case in one call) -- exposed on the client for
        callers who want the two operations separated."""
        self._post(self._hub_path("/jobs_unsuspend"), body={"jobs": list(jobs)})


# ── Helpers ───────────────────────────────────────────────────────────


def _target_locations(loc_groups: Dict[str, Dict[str, Any]]) -> List[str]:
    """Best-effort identification of target-side location groups. HVR marks
    targets via a `Target: y` action on the loc_group; falls back to naming
    heuristics when action metadata isn't in the loc_groups response."""
    targets: List[str] = []
    for name, body in loc_groups.items():
        role = None
        if isinstance(body, dict):
            role = body.get("role") or body.get("Role")
            if role and str(role).lower() in ("target", "tgt"):
                targets.append(name)
                continue
        low = name.lower()
        if low.startswith(("t_", "tgt", "target")) or "_dw" in low or "_target" in low:
            targets.append(name)
    return sorted(set(targets))


def _source_location(loc_groups: Dict[str, Dict[str, Any]], target_locs: List[str]) -> Optional[str]:
    """Best-effort identification of the source-side location group -- the complement
    of `_target_locations` above. Tries, in order: (1) a `Source: y`/role="source" action
    on the loc_group (the real HVR metadata signal, mirroring how _target_locations reads
    `Target: y`); (2) the same naming-heuristic fallback (`s_`/`src`/`source` prefix); (3)
    "the one loc_group left over once every identified target is excluded", only when
    that leaves EXACTLY one candidate.

    Returns `None` (never a guess) when none of these resolves it unambiguously -- e.g. a
    channel with more than one non-target loc_group and no role/naming signal at all. The
    caller (the `action: refresh` asset) must treat `None` as "can't safely trigger a
    refresh for this row" and raise a clear, actionable error rather than sending HVR's
    REST API a refresh request with a missing or wrong `source_loc` -- both `source_loc`
    and `target_loc` are REQUIRED fields per HVR 6.3.5's own REST API reference
    (`POST /channels/{c}/refresh`); sending neither (the pre-fix behavior) or a wrong one
    is worse than refusing to guess.

    Real bug fixed here: steps (1) and (2) used to return the FIRST matching name the moment
    they found one -- unlike step (3), which already correctly refused (`len(remaining) == 1`)
    when more than one candidate was left. A channel with two loc_groups BOTH role=source (or
    both matching the naming prefix, e.g. `src_prod` and `src_backup`) silently got whichever
    one happened to come first in the API response, picked with no more justification than
    dict iteration order -- exactly the kind of guess this function's own docstring says it
    never makes. Both steps now collect every match and only return when there's exactly one,
    falling through (not guessing) when there's more than one."""
    role_matches = [
        name for name, body in loc_groups.items()
        if isinstance(body, dict) and str(body.get("role") or body.get("Role") or "").lower() in ("source", "src")
    ]
    if len(role_matches) == 1:
        return role_matches[0]
    if len(role_matches) > 1:
        return None  # ambiguous -- refuse rather than guess
    naming_matches = [name for name in loc_groups if name.lower().startswith(("s_", "src", "source"))]
    if len(naming_matches) == 1:
        return naming_matches[0]
    if len(naming_matches) > 1:
        return None  # ambiguous -- refuse rather than guess
    remaining = [n for n in loc_groups if n not in target_locs]
    if len(remaining) == 1:
        return remaining[0]
    return None


def _integrate_job_name(channel: str, target_loc: str) -> str:
    """HVR integrate-job naming convention: `{channel}-integ-{target_loc}`.
    Customer can override via Job_Name action; this covers stock naming."""
    return f"{channel}-integ-{target_loc}"


def _capture_job_name(channel: str, source_loc: str) -> str:
    """Best-effort HVR Capture-job naming convention: `{channel}-cap-{source_loc}` --
    the Capture-side analog of `_integrate_job_name` above. HVR's REST API reference
    documents no job-naming scheme at all (confirmed by reading its Job Interface
    section verbatim: `jobs_start`/`jobs_suspend`/`jobs_unsuspend` just take an array
    of job-name strings, with no naming convention spelled out), so this mirrors the
    same stock-naming assumption `_integrate_job_name` already makes and already relies
    on elsewhere (the observation sensor's job-to-asset matching). Customers can
    override job names via a `Job_Name` action in HVR; this covers stock naming only.
    If this guess is wrong for a given hub, `jobs_start`/`jobs_suspend` return a
    documented `404 Not Found: Job does not exist` rather than silently doing
    nothing -- a safe failure mode, not a silent no-op."""
    return f"{channel}-cap-{source_loc}"
