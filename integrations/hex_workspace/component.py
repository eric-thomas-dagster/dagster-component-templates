"""Hex Workspace Component.

The upstream `dagster_hex.assets.build_hex_asset` (dagster-hex 0.1.10) cannot
back a registry component as-is: it calls `resource.get_project(project_id)`
and `resource.get_project_details(project_id)` -- both real HTTP calls --
INSIDE itself, at definitions-build time, not at materialization time
(confirmed by reading the installed `dagster_hex.assets` source directly).
That means every code-location load/reload would hit the real Hex API, and
it's one call per `HexResource`/project_id pair, so N Hex projects need N
component instances. It also uses the plain `HexResource` class (not a
`ConfigurableResource`), with no demo-mode/no-credentials path.

This component instead uses `StateBackedComponent` (discovery -- resolving
each configured project's id by title via GET /v1/projects -- happens once,
cached) and builds its own executable assets at materialization time, via
`dagster_hex.resources.HexResource.run_and_poll` directly (the same real,
already-upstream client dagster-hex itself uses, just not through
`build_hex_asset`'s eager-load path).

Hex's public API (confirmed against https://static.hex.site/openapi.json,
server https://app.hex.tech/api):
    GET  /v1/projects                          -- list projects (id, title, ...)
    POST /v1/project/{id}/run                  -- trigger a run (RunProject)
    GET  /v1/project/{id}/run/{runId}          -- poll one run (GetRunStatus)
    GET  /v1/projects/{id}/runs                -- list a project's runs
                                                   (GetProjectRuns; plural
                                                   "projects", unlike the
                                                   singular run-trigger/status
                                                   paths above -- both
                                                   confirmed verbatim in the
                                                   OpenAPI spec, a real
                                                   inconsistency in Hex's own
                                                   API, not a typo here)
"""
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = dg.Component
    _HAS_STATE_BACKED = False


_TERMINAL_RUN_STATUSES = {"COMPLETED", "ERRORED", "UNABLE_TO_ALLOCATE_KERNEL", "KILLED"}


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name, cron_schedule, cron_fmt, end_offset=0, timezone=None):
    """Same shape as aws_glue/aws_redshift/step_functions_asset's own
    `_build_partitions_def` -- duplicated, not imported (components in this
    registry are self-contained, see tests/test_self_contained.py).
    end_offset/timezone are repo-wide coverage (see
    tests/test_partition_end_offset_coverage.py, 681+ components)."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _apply_entity_overrides(base_kwargs: dict, cfg: Dict[str, Any]) -> dict:
    """Merge a `projects_by_name` entry onto a base AssetSpec kwargs dict.
    Same merge semantics as aws_redshift/sql_server_stored_procedure_workspace's
    own override helpers: key/group_name/description/kinds/owners REPLACE,
    deps/metadata/tags MERGE."""
    result = dict(base_kwargs)
    if "key" in cfg:
        result["key"] = dg.AssetKey.from_user_string(str(cfg["key"]))
    if "group_name" in cfg:
        result["group_name"] = cfg["group_name"]
    if "description" in cfg:
        result["description"] = cfg["description"]
    if "deps" in cfg:
        existing = list(result.get("deps") or [])
        existing.extend(dg.AssetKey.from_user_string(d) for d in cfg["deps"])
        result["deps"] = existing
    if "metadata" in cfg:
        existing = dict(result.get("metadata") or {})
        existing.update(cfg["metadata"])
        result["metadata"] = existing
    if "tags" in cfg:
        existing = dict(result.get("tags") or {})
        existing.update(cfg["tags"])
        result["tags"] = existing
    if "kinds" in cfg:
        result["kinds"] = set(cfg["kinds"])
    if "owners" in cfg:
        result["owners"] = cfg["owners"]
    return result


def _render_inputs(raw_inputs: Dict[str, Any], context) -> Dict[str, Any]:
    """Substitute {partition_key}/{run_id} into projects_by_name[...].inputs
    values -- same template tokens this registry's other partitioned
    workspace components use."""
    partition_key = str(context.partition_key) if getattr(context, "has_partition_key", False) else ""
    run_id = context.run.run_id if getattr(context, "run", None) else ""
    rendered: Dict[str, Any] = {}
    for k, v in (raw_inputs or {}).items():
        if isinstance(v, str):
            rendered[k] = v.replace("{partition_key}", partition_key).replace("{run_id}", run_id)
        else:
            rendered[k] = v
    return rendered


class HexWorkspaceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Trigger-and-poll Hex project runs as Dagster assets, with an opt-in
    sensor observing runs Dagster didn't start (Hex's own schedule, a
    manual run in the Hex UI).

    Example:
        ```yaml
        type: dagster_community_components.HexWorkspaceComponent
        attributes:
          api_key_env_var: HEX_API_KEY
          projects_by_name:
            "Revenue Dashboard":
              key: bi/revenue_dashboard
              deps: [marts/revenue]
              inputs:
                business_date: "{partition_key}"
            "Leadership KPIs":
              observe_only: true   # stays on Hex's own 07:00 schedule
          partition_type: daily
          partition_start: "2024-01-01"
          polling_sensor: true
        ```
    """

    hex_instance_url: str = Field(default="https://app.hex.tech", description="Hex instance base URL (self-hosted/EU instances differ from the default).")
    api_key_env_var: str = Field(description="Env var holding the Hex API token (from Hex's workspace settings).", json_schema_extra={"ui:widget": "env_var"})
    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip real Hex API calls entirely. Project lookup returns synthetic ids, run-and-poll "
            "logs a simulated run lifecycle, the polling sensor simulates an occasional externally-"
            "triggered run. Use to smoke-test the whole shape with no real Hex workspace."
        ),
    )
    projects_by_name: Dict[str, Dict[str, Any]] = Field(
        description=(
            "One entry per Hex project, keyed by the project's exact title in Hex. Per-entry keys: "
            "project_id (skip the title lookup if already known), key/group_name/description/deps/"
            "metadata/tags/kinds/owners (asset-spec overrides), inputs (dict of Hex input-parameter "
            "name -> value; {partition_key}/{run_id} substituted at execute time), "
            "use_cached_sql (default true, passed to run_and_poll), observe_only (bool, default "
            "false -- true means this project stays on Hex's own schedule/manual runs; Dagster "
            "never triggers it, only observes, via polling_sensor)."
        )
    )
    group_name: Optional[str] = Field(default="hex", description="Dagster asset group.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds badge. Default: ['hex', 'bi'].")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional asset tags.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team names / email addresses).")
    asset_key_prefix: Optional[List[str]] = Field(default=None, description="Prefix for every emitted asset key. Default: ['hex'].")

    polling_sensor: bool = Field(
        default=False,
        description=(
            "If true, adds ONE sensor polling GET /v1/projects/{id}/runs for each project and "
            "emitting an event for runs Dagster did not itself trigger (Hex's own schedule, a "
            "manual run in the Hex UI). observe_only projects get an AssetMaterialization (they "
            "have no Dagster-triggered runs to distinguish from); other projects get an "
            "AssetObservation, deduped against this asset's own materialization metadata so a "
            "Dagster-triggered run is never double-reported."
        ),
    )
    observation_interval_seconds: int = Field(default=300, description="Seconds between sensor polls. Only used when polling_sensor=True.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every project.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying time-based partitions definition. 0 (default) excludes the current, still-in-progress window; 1 includes it.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying time-based partitions definition (defaults to UTC).")

    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @property
    def defs_state_config(self) -> "DefsStateConfig":
        return DefsStateConfig.from_args(self.defs_state, default_key=f"HexWorkspaceComponent[{self.hex_instance_url}]")

    # ─── Hex client ──────────────────────────────────────────────────────────

    def _get_hex_resource(self):
        import os
        from dagster_hex.resources import HexResource

        if self.demo_mode:
            raise RuntimeError(
                "_get_hex_resource() called while demo_mode=true -- this is a bug in the "
                "component (a real Hex path was reached that should have branched to a "
                "simulated one first)."
            )
        api_key = os.environ.get(self.api_key_env_var, "")
        if not api_key:
            raise ValueError(
                f"hex_workspace: {self.api_key_env_var} is not set. If it's templated from an "
                "environment variable (e.g. \"{{ env.YOUR_VAR }}\"), make sure that variable has "
                "a value before this asset runs."
            )
        return HexResource(api_key=api_key, base_url=self.hex_instance_url)

    def _list_projects_demo(self) -> List[Dict[str, Any]]:
        return [{"id": f"demo-project-{name.lower().replace(' ', '-')}", "title": name} for name in self.projects_by_name]

    def _list_all_projects(self, hex_resource) -> List[Dict[str, Any]]:
        """GET /v1/projects, paginated via the confirmed cursor fields
        (pagination.after/before -- PaginationApiResource, confirmed verbatim
        in Hex's OpenAPI spec). The envelope shape itself (a 'values' list
        alongside 'pagination') was NOT independently verified against a
        live workspace -- if Hex's real response differs, this falls back
        to treating the whole body as the list (some ListX endpoints return
        a bare array)."""
        all_projects: List[Dict[str, Any]] = []
        after = None
        while True:
            params = {"limit": 100}
            if after:
                params["after"] = after
            page = hex_resource.make_request("GET", "api/v1/projects", data=params)
            items = page.get("values") if isinstance(page, dict) else page
            if not items:
                break
            all_projects.extend(items)
            after = (page.get("pagination") or {}).get("after") if isinstance(page, dict) else None
            if not after:
                break
        return all_projects

    def write_state_to_path(self, state_path: Path) -> None:
        """Resolve each configured project's Hex id by title and cache it --
        so code-location reloads make zero Hex API calls. A missing
        credential or unreachable Hex workspace falls back to empty state
        rather than crashing the whole code location, same as
        `domo_workspace`/`warehouse_schema_assets`."""
        resolved: Dict[str, Dict[str, Optional[str]]] = {}
        try:
            if self.demo_mode:
                projects = self._list_projects_demo()
            else:
                hex_resource = self._get_hex_resource()
                projects = self._list_all_projects(hex_resource)
            projects_by_title = {p.get("title"): p.get("id") for p in projects}
            for name, cfg in (self.projects_by_name or {}).items():
                project_id = cfg.get("project_id") or projects_by_title.get(name)
                resolved[name] = {"project_id": project_id}
        except Exception:  # noqa: BLE001
            resolved = {}
        state_path.write_text(json.dumps(resolved), encoding="utf-8")

    # ─── Asset specs ─────────────────────────────────────────────────────────

    def _get_asset_spec(self, name: str, cfg: Dict[str, Any], partitions_def) -> dg.AssetSpec:
        prefix = self.asset_key_prefix or ["hex"]
        _kinds = set(cfg.get("kinds") or self.kinds or []) or {"hex", "bi"}
        tags = dict(self.tags or {}) if isinstance(self.tags, dict) else {}
        tags.update(cfg.get("tags") or {})
        deps = [dg.AssetKey.from_user_string(d) for d in (cfg.get("deps") or [])]
        base_kwargs: Dict[str, Any] = dict(
            key=dg.AssetKey([*prefix, name.lower().replace(" ", "_")]),
            group_name=cfg.get("group_name", self.group_name),
            description=cfg.get("description") or f"Hex project {name!r}",
            deps=deps,
            metadata={"hex/project_title": name, **(cfg.get("metadata") or {})},
            tags=tags,
            owners=cfg.get("owners") or self.owners,
            kinds=_kinds,
            partitions_def=partitions_def,
        )
        return dg.AssetSpec(**_apply_entity_overrides(base_kwargs, cfg))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Hex Workspace", editable=True)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        cached_state: Dict[str, Dict[str, Any]] = {}
        if state_path is not None and state_path.exists():
            try:
                cached_state = json.loads(state_path.read_text(encoding="utf-8"))
            except Exception:
                cached_state = {}

        if not self.projects_by_name:
            return dg.Definitions()

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        specs_by_name = {name: self._get_asset_spec(name, cfg, partitions_def) for name, cfg in self.projects_by_name.items()}
        triggerable = {name: cfg for name, cfg in self.projects_by_name.items() if not cfg.get("observe_only")}

        _self = self

        @dg.multi_asset(specs=list(specs_by_name.values()), can_subset=True, name="hex_projects")
        def _hex_assets(context: dg.AssetExecutionContext):
            selected = context.selected_asset_keys
            for name, spec in specs_by_name.items():
                if spec.key not in selected:
                    continue
                cfg = _self.projects_by_name[name]
                if cfg.get("observe_only"):
                    yield dg.MaterializeResult(asset_key=spec.key, metadata={"hex/action": "observe_only"})
                    continue
                project_id = cached_state.get(name, {}).get("project_id")
                if not project_id:
                    raise ValueError(
                        f"hex_workspace: could not resolve a Hex project id for {name!r} -- confirm "
                        "the title in projects_by_name matches exactly, or set project_id explicitly."
                    )
                inputs = _render_inputs(cfg.get("inputs") or {}, context)
                if _self.demo_mode:
                    result = _self._run_and_poll_demo(name, context)
                else:
                    hex_resource = _self._get_hex_resource()
                    output = hex_resource.run_and_poll(
                        project_id=project_id, inputs=inputs or None,
                        use_cached_sql=cfg.get("use_cached_sql", True),
                    )
                    result = {
                        "run_id": output.run_response["runId"],
                        "run_url": output.run_response["runUrl"],
                        "elapsed_time": output.status_response.get("elapsedTime"),
                    }
                yield dg.MaterializeResult(
                    asset_key=spec.key,
                    metadata={
                        "hex/project_id": project_id,
                        "hex/run_id": result["run_id"],
                        "hex/run_url": dg.MetadataValue.url(result["run_url"]) if result.get("run_url") else None,
                        "hex/elapsed_time_seconds": result.get("elapsed_time"),
                    },
                )

        sensors: List[Any] = []
        if self.polling_sensor:
            sensors.append(self._build_observation_sensor(specs_by_name, cached_state))

        return dg.Definitions(assets=[_hex_assets], sensors=sensors)

    def _run_and_poll_demo(self, name: str, context) -> Dict[str, Any]:
        import random

        rng = random.Random(name)
        run_id = str(rng.randint(1, 1000000))
        context.log.info(f"[HEX DEMO] run_and_poll {name!r} -> COMPLETED")
        return {"run_id": run_id, "run_url": f"https://app.hex.tech/demo/{name}/runs/{run_id}", "elapsed_time": rng.randint(5, 120)}

    # ─── Observation sensor ──────────────────────────────────────────────────

    def _materialized_run_ids(self, instance, asset_key: dg.AssetKey) -> set:
        """Run ids this component's OWN execution already recorded (via the
        `hex/run_id` MaterializeResult metadata), so the sensor never
        re-reports a Dagster-triggered run as an externally-triggered one.
        Same idiom as this registry's other run-id-metadata-dedup sensors
        (aws_glue, domo_workspace)."""
        from dagster._core.events import DagsterEventType

        ids: set = set()
        try:
            records = instance.event_log_storage.get_event_records(
                event_records_filter=dg.EventRecordsFilter(event_type=DagsterEventType.ASSET_MATERIALIZATION),
                limit=200,
                ascending=False,
            )
        except Exception:
            return ids
        for rec in records:
            entry = getattr(rec, "event_log_entry", None) or rec
            evt = getattr(entry, "dagster_event", None)
            if evt is None:
                continue
            data = evt.event_specific_data
            if getattr(data, "asset_key", None) != asset_key:
                continue
            mat = getattr(data, "materialization", None) or data
            meta = getattr(mat, "metadata", None) or {}
            mval = meta.get("hex/run_id")
            if mval is None:
                continue
            for attr in ("value", "text"):
                if hasattr(mval, attr) and getattr(mval, attr) is not None:
                    ids.add(str(getattr(mval, attr)))
                    break
        return ids

    def _build_observation_sensor(self, specs_by_name: Dict[str, dg.AssetSpec], cached_state: Dict[str, Dict[str, Any]]):
        _self = self
        asset_keys = [spec.key for spec in specs_by_name.values()]

        @dg.sensor(
            name="hex_workspace_run_observation_sensor",
            minimum_interval_seconds=self.observation_interval_seconds,
            asset_selection=dg.AssetSelection.assets(*asset_keys) if asset_keys else dg.AssetSelection.assets(),
        )
        def _sensor(context: dg.SensorEvaluationContext):
            last_seen: Dict[str, str] = json.loads(context.cursor) if context.cursor else {}
            new_seen = dict(last_seen)
            events = []

            if _self.demo_mode:
                import random

                tick = int(last_seen.get("__tick", 0)) + 1
                for name, spec in specs_by_name.items():
                    cfg = _self.projects_by_name[name]
                    run_id = str(tick * 1000 + abs(hash(name)) % 1000)
                    if last_seen.get(name) == run_id:
                        continue
                    new_seen[name] = run_id
                    event_cls = dg.AssetMaterialization if cfg.get("observe_only") else dg.AssetObservation
                    events.append(event_cls(asset_key=spec.key, metadata={"hex/run_id": run_id, "hex/trigger": "demo"}))
                new_seen["__tick"] = tick
                cursor = json.dumps(new_seen)
                return dg.SensorResult(asset_events=events, cursor=cursor) if events else dg.SensorResult(cursor=cursor, skip_reason="no new demo run")

            hex_resource = _self._get_hex_resource()
            for name, spec in specs_by_name.items():
                cfg = _self.projects_by_name[name]
                project_id = cached_state.get(name, {}).get("project_id")
                if not project_id:
                    continue
                known_run_ids = set() if cfg.get("observe_only") else _self._materialized_run_ids(context.instance, spec.key)
                last_run_id = last_seen.get(name)
                try:
                    page = hex_resource.make_request(
                        "GET", f"api/v1/projects/{project_id}/runs",
                        data={"limit": 25, "runTriggerFilter": "ALL"},
                    )
                except Exception as exc:
                    context.log.error(f"hex_workspace: listing runs failed for project {name!r}: {exc}")
                    continue
                runs = (page.get("runs") if isinstance(page, dict) else page) or []
                new_runs = [r for r in runs if r.get("status") in _TERMINAL_RUN_STATUSES]
                new_runs.sort(key=lambda r: r.get("startTime") or "")
                for run in new_runs:
                    run_id = str(run.get("runId"))
                    if run_id == last_run_id or run_id in known_run_ids:
                        continue
                    event_cls = dg.AssetMaterialization if cfg.get("observe_only") else dg.AssetObservation
                    events.append(event_cls(
                        asset_key=spec.key,
                        metadata={
                            "hex/run_id": run_id,
                            "hex/status": run.get("status"),
                            "hex/trigger": run.get("runTrigger"),
                            "hex/start_time": run.get("startTime"),
                        },
                    ))
                    new_seen[name] = run_id

            cursor = json.dumps(new_seen)
            if events:
                return dg.SensorResult(asset_events=events, cursor=cursor)
            return dg.SensorResult(cursor=cursor, skip_reason="no new externally-triggered runs since last tick")

        return _sensor
