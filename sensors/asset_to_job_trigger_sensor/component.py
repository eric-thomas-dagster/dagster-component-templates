"""Asset-to-Job Trigger Sensor Component.

Bridges an upstream asset event to a job-shaped target -- the one thing
`post_processing`'s `deps:`/`automation_condition:` can't do, since those
only attach to real assets (AssetSpec/AssetsDefinition), not a bare `@dg.job`
wrapping an arbitrary op. A plain job can't be made reactive via
AutomationCondition either -- that requires an asset-backed job built via
`define_asset_job`, which a bare-op job isn't.

Real, concrete case this exists for: a component that mirrors an external
system's own pre-existing jobs (e.g. `enriched_dbt_cloud_workspace`'s
`mirror_jobs: job`, which triggers a *specific, already-configured* dbt
Cloud job by ID rather than letting Dagster decide what to build) produces
a job-shaped trigger on purpose, to preserve that external job's own
configuration. Reacting to an upstream event for a job-shaped target needs
an explicit sensor; this is that sensor, built once and configured per
case instead of hand-written each time.

Selection resolution mirrors `enhanced_data_quality_checks` /
`automation_condition_applicator` / `aggregate_freshness_sensor`: an explicit
asset-key list, the full Dagster selection DSL via
`AssetSelection.from_string()` (tag:/group:/kind:/boolean composition),
`"*"` for everything, or a bare fnmatch glob fallback -- resolved against
sibling assets in the same defs folder.
"""
import json
from typing import Any, List, Optional, Union

import dagster as dg
from pydantic import Field

# Run tag naming the materializations a run consumes: {asset key: [storage ids]} (read by task_graph_job's
# triggering_asset_events / triggering_dataset_events). The run gets both names: the neutral one and the
# older `airflow/...` name, which is still written so existing readers keep working.
TRIGGERING_EVENTS_TAG = "trigger/asset_events"
LEGACY_TRIGGERING_EVENTS_TAG = "airflow/triggering_asset_events"


# BEGIN sibling defs (skip self)
def _build_sibling_defs(context, search_path):
    """Build the components in `search_path` except the one being built now (and any folder that
    contains it). `context.build_defs(parent)` would build this component again from inside its
    own build and recurse until RecursionError, which surfaced only as "matched no assets"."""
    from pathlib import Path as _P
    import dagster as _dg
    import logging as _logging
    search_path = _P(search_path)
    if not search_path.is_dir():
        return context.build_defs(search_path)
    own = _P(context.path).resolve()
    # Components that look around them build each other. Dagster keeps what it has built, but not what it is still building, so
    # those are left out; the list is on the project's own tree, where every component of this kind sees it.
    tree = getattr(context, "component_tree", None)
    building = vars(tree).setdefault("_looking_at_siblings", []) if hasattr(tree, "__dict__") else []
    parts = []
    for child in sorted(search_path.iterdir()):
        if child.name.startswith(("_", ".")) or child.name in ("defs.yaml", "component.yaml"):
            continue
        if not (child.is_dir() or child.suffix in (".py", ".yaml", ".yml")):
            continue
        r = child.resolve()
        if any(r == one or r in one.parents for one in (own, *building)):
            continue
        building.append(own)
        try:
            d = context.build_defs(child)
        except Exception as _exc:  # one broken sibling must not hide the others
            _logging.getLogger(__name__).warning(f"Skipping sibling {child.name} during asset discovery ({type(_exc).__name__}: {_exc})")
            continue
        finally:
            building.pop()
        if d is not None:
            parts.append(d)
    return _dg.Definitions.merge(*parts) if parts else None
# END sibling defs (skip self)


def _discover_sibling_assets(context: dg.ComponentLoadContext):
    """Returns (list_of_key_strings, sibling_defs). Same mechanism
    `enhanced_data_quality_checks`/`aggregate_freshness_sensor` use: load
    sibling components in the same defs folder so `sibling_defs.resolve_asset_graph()`
    can power the full Dagster selection language via `AssetSelection.from_string()`."""
    keys: List[str] = []
    sibling_defs: Optional[dg.Definitions] = None
    try:
        parent_path = context.path.parent if hasattr(context.path, "parent") else None
        if parent_path:
            sibling_defs = _build_sibling_defs(context, parent_path)
            if sibling_defs and sibling_defs.assets:
                for assets_def in sibling_defs.assets:
                    for key in assets_def.keys:
                        keys.append(key.to_user_string())
    except Exception as _exc:
        import logging
        logging.getLogger(__name__).warning(f"Could not discover sibling assets; the sensor will see no assets ({type(_exc).__name__}: {_exc})")
    return keys, sibling_defs


def _resolve_selection(
    selection: Union[str, List[str]],
    discovered_keys: List[str],
    sibling_defs: Optional[dg.Definitions],
) -> List[str]:
    """Resolve `monitored_selection` into a list of asset key strings.

    - Explicit list:       ["sap/bseg", "sap/konv"]
    - All assets:          "*"
    - Group:               "group:sap_hourly"
    - Tag:                 "tag:cadence=hourly"
    - Kind:                "kind:snowflake"
    - Boolean composition: "group:sap_landing and tag:cadence=hourly"
    - Bare fnmatch glob:   "sap/*" (backward-compat fallback)
    """
    import fnmatch

    if isinstance(selection, list):
        return selection

    if not discovered_keys:
        return []

    if selection == "*":
        return list(discovered_keys)

    if sibling_defs is not None:
        try:
            graph = sibling_defs.resolve_asset_graph()
            matched = dg.AssetSelection.from_string(selection).resolve(graph)
            if matched:
                return sorted(k.to_user_string() for k in matched)
        except Exception as _exc:
            import logging
            logging.getLogger(__name__).warning(f"Could not resolve the asset selection; falling back to key matching ({type(_exc).__name__}: {_exc})")

    return [k for k in discovered_keys if fnmatch.fnmatch(k, selection)]


def _parse_condition(expr: str):
    """Parse a dataset condition like "(a & b) | c" into a nested tuple tree.

    Names are slash-delimited keys of the monitored assets (e.g. "sap/bseg"); `&` binds
    tighter than `|`; parentheses group. Returns ("name", key) / ("and", l, r) / ("or", l, r).
    Raises ValueError with the position of the problem on bad syntax.
    """
    import re as _re

    tokens = [
        (m.group(0), m.start())
        for m in _re.finditer(r"[&|()]|[^\s&|()]+", expr)
    ]
    if not tokens:
        raise ValueError(f"condition {expr!r} is empty.")
    pos = 0

    def peek():
        return tokens[pos][0] if pos < len(tokens) else None

    def take(expected=None):
        nonlocal pos
        if pos >= len(tokens):
            raise ValueError(f"condition {expr!r}: unexpected end (expected {expected or 'an asset key'}).")
        tok, at = tokens[pos]
        if expected and tok != expected:
            raise ValueError(f"condition {expr!r}: expected {expected!r} at position {at}, got {tok!r}.")
        pos += 1
        return tok, at

    def parse_or():
        node = parse_and()
        while peek() == "|":
            take("|")
            node = ("or", node, parse_and())
        return node

    def parse_and():
        node = parse_atom()
        while peek() == "&":
            take("&")
            node = ("and", node, parse_atom())
        return node

    def parse_atom():
        tok, at = take()
        if tok == "(":
            node = parse_or()
            take(")")
            return node
        if tok in ("&", "|", ")"):
            raise ValueError(f"condition {expr!r}: expected an asset key at position {at}, got {tok!r}.")
        return ("name", tok)

    tree = parse_or()
    if pos != len(tokens):
        tok, at = tokens[pos]
        raise ValueError(f"condition {expr!r}: unexpected {tok!r} at position {at}.")
    return tree


def _condition_names(tree) -> List[str]:
    if tree[0] == "name":
        return [tree[1]]
    return _condition_names(tree[1]) + _condition_names(tree[2])


def _eval_condition(tree, updated) -> bool:
    if tree[0] == "name":
        return tree[1] in updated
    if tree[0] == "and":
        return _eval_condition(tree[1], updated) and _eval_condition(tree[2], updated)
    return _eval_condition(tree[1], updated) or _eval_condition(tree[2], updated)


def _partitions_of_job(context, job_name: str):
    """The target job's partitions, or None for a job without (or when the sensor runs without a repository)."""
    repository = getattr(context, "repository_def", None)
    if repository is None or not repository.has_job(job_name):
        return None
    return repository.get_job(job_name).partitions_def


def _start_per_partition(context, sensor_name: str, job_name: str, job_partitions, met):
    """One run per partition. Materializations only count together when they are of the same partition, and a partition
    whose other assets aren't there yet stays in the queue. An asset without partitions counts for every partition."""
    by_partition: dict = {}
    for_all: dict = {}
    partitioned = False
    for key in context.asset_keys:
        assets_def = context.assets_defs_by_key.get(key)
        spec = assets_def.specs_by_key.get(key) if assets_def is not None else None
        if spec is not None and spec.partitions_def is not None:
            partitioned = True
            for partition, record in context.latest_materialization_records_by_partition(key).items():
                by_partition.setdefault(partition, {})[key] = record
        else:
            record = context.latest_materialization_records_by_key([key]).get(key)
            if record is not None:
                for_all[key] = record
    if not partitioned:
        yield dg.SkipReason(
            f"{job_name} is partitioned but no monitored asset is, so there is no telling which partition to run."
        )
        return
    started, waiting, unknown = 0, [], []
    runnable = set(job_partitions.get_partition_keys(dynamic_partitions_store=context.instance))
    for partition, records in sorted(by_partition.items()):
        if partition not in runnable:
            context.advance_cursor(records)
            unknown.append(partition)
            continue
        records = {**for_all, **records}
        updated = {key.to_user_string() for key in records}
        if not met(updated):
            waiting.append(f"{partition} has only {', '.join(sorted(updated))}")
            continue
        ids = sorted(record.storage_id for record in records.values())
        context.advance_cursor(records)
        events = json.dumps({key.to_user_string(): [r.storage_id] for key, r in sorted(records.items(), key=lambda kv: kv[1].storage_id)})
        started += 1
        yield dg.RunRequest(
            run_key=f"{sensor_name}:{partition}:" + ",".join(map(str, ids)),
            job_name=job_name,
            partition_key=partition,
            tags={TRIGGERING_EVENTS_TAG: events, LEGACY_TRIGGERING_EVENTS_TAG: events},
        )
    if not started and (waiting or unknown):
        said = [f"waiting: {'; '.join(waiting)}"] if waiting else []
        if unknown:
            said.append(f"{job_name} has no partition {', '.join(unknown)}")
        yield dg.SkipReason(". ".join(said))


class AssetToJobTriggerSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Monitor an asset selection; fire a `RunRequest` at a named job when
    any matched asset gets a new materialization.

    Example:

        type: dagster_community_components.AssetToJobTriggerSensorComponent
        attributes:
          sensor_name: electricera_pipe_to_dbt_trigger_sensor
          monitored_selection: "group:electricera_snowpipes"
          job_name: fuel_and_trading_electricera_prod_job
          minimum_interval_seconds: 30
    """

    sensor_name: str = Field(description="Unique sensor name.")
    monitored_selection: Union[str, List[str]] = Field(
        description=(
            "Asset selection to monitor: explicit key list, the Dagster selection DSL (tag:/group:/kind:/boolean composition), '*' for everything, or a bare fnmatch glob. Resolved against sibling assets in the same defs folder."
        ),
    )
    job_name: str = Field(description="Name of the job to run via RunRequest when a monitored asset updates.")
    minimum_interval_seconds: int = Field(
        default=30, description="Minimum seconds between sensor evaluations."
    )
    default_status: str = Field(
        default="stopped",
        description="'running' or 'stopped' -- initial status of the sensor.",
    )
    require_all: bool = Field(
        default=False,
        description=(
            "False (default): fire when ANY monitored asset has a new materialization (Airflow "
            "`Dataset1 | Dataset2`). True: fire only once EVERY monitored asset has a new "
            "materialization since the last run request (Airflow `Dataset1 & Dataset2`); assets that "
            "updated early are remembered until the rest catch up."
        ),
    )
    condition: Optional[str] = Field(
        default=None,
        description=(
            "Mixed any/all condition over the monitored assets, like an Airflow dataset condition: "
            "monitored asset keys, slash-delimited (e.g. 'sap/bseg'), '&' (and), '|' (or) and "
            "parentheses, e.g. '(a & b) | c'. Assets that updated since the last run request are "
            "remembered; the sensor fires once the condition is true over them, and then starts "
            "over for every monitored asset. Every key must be one of the monitored assets. Can't "
            "be combined with require_all. Unset (default): any/all per require_all."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Asset To Job Trigger Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.default_status not in ("running", "stopped"):
            raise ValueError(
                f"AssetToJobTriggerSensorComponent: default_status must be 'running' or "
                f"'stopped', got {self.default_status!r}."
            )

        if isinstance(self.monitored_selection, list):
            # Already an explicit key list -- _resolve_selection returns it as-is, so skip
            # discovery entirely (avoids a noisy "Could not discover sibling assets" warning,
            # e.g. a RecursionError, for a config that never needed discovery in the first place).
            discovered_keys, sibling_defs = [], None
        else:
            discovered_keys, sibling_defs = _discover_sibling_assets(context)
        resolved_keys = _resolve_selection(self.monitored_selection, discovered_keys, sibling_defs)
        if not resolved_keys:
            raise ValueError(
                f"AssetToJobTriggerSensorComponent {self.sensor_name!r}: monitored_selection "
                f"{self.monitored_selection!r} matched no assets (discovered {len(discovered_keys)} "
                f"sibling asset(s))."
            )

        condition_tree = None
        if self.condition is not None:
            if self.require_all:
                raise ValueError(
                    f"AssetToJobTriggerSensorComponent {self.sensor_name!r}: set either condition or "
                    "require_all, not both (condition '(a & b)' already says 'all of a and b')."
                )
            try:
                condition_tree = _parse_condition(self.condition)
            except ValueError as exc:
                raise ValueError(f"AssetToJobTriggerSensorComponent {self.sensor_name!r}: {exc}") from None
            unknown = sorted(set(_condition_names(condition_tree)) - set(resolved_keys))
            if unknown:
                raise ValueError(
                    f"AssetToJobTriggerSensorComponent {self.sensor_name!r}: condition names "
                    f"{', '.join(unknown)}, which monitored_selection does not include (monitored: "
                    f"{', '.join(sorted(resolved_keys))})."
                )

        monitored_assets = dg.AssetSelection.assets(
            *[dg.AssetKey(k.split("/")) for k in resolved_keys]
        )
        sensor_name = self.sensor_name
        job_name = self.job_name
        default_status = (
            dg.DefaultSensorStatus.RUNNING
            if self.default_status == "running"
            else dg.DefaultSensorStatus.STOPPED
        )

        require_all = self.require_all
        condition = self.condition

        # job_name on the decorator is the sensor's target: without it Dagster refuses every
        # RunRequest ("RunRequest for a sensor lacking a specified target") at tick time, even
        # though `dg check defs` passes. A job_name string resolves against the job of that name
        # anywhere in the same Definitions / code location.
        @dg.multi_asset_sensor(
            name=sensor_name,
            monitored_assets=monitored_assets,
            job_name=job_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
        )
        def _sensor(context: dg.MultiAssetSensorEvaluationContext):
            job_partitions = _partitions_of_job(context, job_name)
            if job_partitions is not None:
                yield from _start_per_partition(
                    context, sensor_name, job_name, job_partitions,
                    (lambda updated: _eval_condition(condition_tree, updated)) if condition_tree is not None
                    else (lambda updated: updated >= set(resolved_keys)) if require_all else bool,
                )
                return
            asset_events = context.latest_materialization_records_by_key()
            new_records = {key: record for key, record in asset_events.items() if record is not None}
            if not new_records:
                return
            if condition_tree is not None:
                updated = {key.to_user_string() for key in new_records}
                if not _eval_condition(condition_tree, updated):
                    # Leave the cursors alone: the assets that already updated stay in the queue.
                    yield dg.SkipReason(
                        f"condition {condition!r} not met yet; updated since the last run: "
                        f"{', '.join(sorted(updated))}"
                    )
                    return
            elif require_all:
                waiting = [key for key, record in asset_events.items() if record is None]
                if waiting:
                    # Leave the cursors alone so the assets that already updated still count
                    # on the next tick.
                    yield dg.SkipReason(
                        f"require_all: {len(new_records)} of {len(asset_events)} monitored asset(s) updated; "
                        f"waiting on {', '.join(k.to_user_string() for k in sorted(waiting))}"
                    )
                    return
            # The run key names the materializations this run consumes. Keying on the cursor as it
            # was before this tick gave the first run '<sensor>_None', so after a cursor reset (or a
            # recreated sensor with the same name) the key repeated and Dagster silently dropped
            # the run.
            run_key = f"{sensor_name}:" + ",".join(
                str(record.storage_id) for record in sorted(new_records.values(), key=lambda r: r.storage_id)
            )
            context.advance_all_cursors()
            # The materializations this run consumes, for the run to read (task_graph_job's
            # `triggering_asset_events`, Airflow's triggering_dataset_events).
            triggering = {
                key.to_user_string(): [record.storage_id] for key, record in sorted(new_records.items(), key=lambda kv: kv[1].storage_id)
            }
            events = json.dumps(triggering)
            yield dg.RunRequest(
                run_key=run_key,
                job_name=job_name,
                tags={TRIGGERING_EVENTS_TAG: events, LEGACY_TRIGGERING_EVENTS_TAG: events},
            )

        return dg.Definitions(sensors=[_sensor])
