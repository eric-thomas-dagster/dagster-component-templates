"""DynamicPartitionMappingSensorComponent.

Derives a downstream DynamicPartitionsDefinition's partition keys from one or more upstream
DynamicPartitionsDefinition(s) -- the companion sensor half of a dynamic-to-dynamic partition
mapping. Dagster's own `PartitionMapping` base class is explicitly NOT a supported extension
point for user code ("Overriding PartitionMapping outside of Dagster is not supported" --
dagster._core.definitions.partitions.mapping.partition_mapping.PartitionMapping's own
docstring, confirmed against the installed package), so this does not attempt one. Instead it
implements the tractable half: a sensor that reads the CURRENT upstream dynamic partition
key set(s) each tick and issues AddDynamicPartitionsRequest/DeleteDynamicPartitionsRequest for
the downstream definition, via one of five derivation strategies. The actual key-transformation
logic for fan_out/rollup/custom modes is inherently business-specific and must be supplied by
the user as a plain Python callable (same `module.path:function_name` convention this repo's
other components already use for user-supplied logic, e.g. wait_until_asset's `callable_path`)
-- this component owns the generic "diff + request" plumbing, not the mapping logic itself.

Modes:
  identity     -- downstream keys == the single upstream def's keys, verbatim.
  product      -- downstream keys are the cross product of 2+ upstream defs' keys, joined by
                   `product_separator` (Airflow's expand(x=.., y=..) cross-product pattern).
  allowed_keys -- downstream keys are the upstream def's keys filtered by a static
                   `allowed_keys` list and/or a user `allowed_keys_callable_path`.
  fan_out      -- each upstream key expands to 0+ downstream keys via `expand_callable_path`
                   (Callable[[str], Sequence[str]]).
  rollup       -- many upstream keys collapse (via `rollup_callable_path`,
                   Callable[[str], str]) to fewer downstream keys (deduped) -- the fan-in /
                   reduce side of dynamic mapping.
  custom       -- `mapping_callable_path` (Callable[[Sequence[Sequence[str]]], Sequence[str]])
                   receives the full current key list per upstream def and returns the full
                   downstream key list; full escape hatch for anything the other 4 don't fit.
  segments     -- Airflow's `ProductMapper(IdentityMapper(), StartOfDayMapper(), ...)`: each
                   upstream key is split on `segment_separator` and segment i is mapped by
                   `segment_mappers[i]` (identity / start_of_hour|day|week|month|quarter|year /
                   regex), then re-joined -- e.g. "us|2026-06-14T03:00:00" -> "us|2026-06-14".

Optional run triggering (`job_name` + `upstream_asset_key`): for the per-key modes (identity,
allowed_keys, fan_out, rollup, segments) the sensor can also watch the upstream asset's
materializations and launch `job_name` once per newly mapped downstream key per tick -- the
Airflow `PartitionedAssetTimetable(assets=..., default_partition_mapper=...)` shape, where each
upstream partition event schedules a run of the downstream DAG for the mapped key.
"""
import json
import os
from datetime import datetime, timedelta, timezone
from itertools import product as _cartesian_product
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


def _prune_keys_no_longer_derived(state_path, keep_days, now, derived_keys, existing_downstream_keys):
    """Tracks {partition_key: last_seen_iso} in a local JSON file -- any key currently in
    `derived_keys` gets its last_seen refreshed to `now`; any downstream key NOT in
    `derived_keys` keeps its old last_seen and becomes a pruning candidate once it's been
    absent from the derived set for more than `keep_days`. Returns (stale_keys, updated_state)
    -- the caller issues a DeleteDynamicPartitionsRequest for stale_keys and persists
    updated_state. Returns ([], {}) immediately (no file I/O) when keep_days is falsy --
    pruning is opt-in, and without it downstream keys only ever accumulate."""
    if not keep_days:
        return [], {}
    state = {}
    if os.path.exists(state_path):
        try:
            with open(state_path, encoding="utf-8") as f:
                state = json.load(f)
        except Exception:  # noqa: BLE001
            state = {}
    derived_set = set(derived_keys)
    for k in derived_set:
        state[k] = now.isoformat()
    cutoff = now - timedelta(days=keep_days)
    stale = [
        k for k in existing_downstream_keys
        if k not in derived_set and datetime.fromisoformat(state.get(k, now.isoformat())) < cutoff
    ]
    for k in stale:
        state.pop(k, None)
    # don't let state grow forever for keys that have already left both the derived set
    # and the downstream partitions def (e.g. pruned by a previous, unrelated mechanism)
    state = {k: v for k, v in state.items() if k in derived_set or k in existing_downstream_keys}
    return stale, state


def _write_prune_state(state_path, state):
    try:
        with open(state_path, "w", encoding="utf-8") as f:
            json.dump(state, f)
    except Exception:  # noqa: BLE001
        pass


# --- mapping_mode='segments': Airflow ProductMapper-style per-segment key mapping ----------------

# Same names and default output formats as Airflow's own temporal partition mappers
# (airflow.sdk StartOfHourMapper ... StartOfYearMapper; input_format default "%Y-%m-%dT%H:%M:%S").
_TEMPORAL_DEFAULT_OUTPUT = {
    "start_of_hour": "%Y-%m-%dT%H",
    "start_of_day": "%Y-%m-%d",
    "start_of_week": "%Y-%m-%d (W%V)",
    "start_of_month": "%Y-%m",
    "start_of_quarter": "%Y-Q{quarter}",
    "start_of_year": "%Y",
}
_SEGMENT_MAPPER_TYPES = ("identity", "regex") + tuple(_TEMPORAL_DEFAULT_OUTPUT)


def _normalize_segment_mapper(spec: Any) -> Dict[str, Any]:
    """A segment mapper is a string shorthand ('identity', 'start_of_day', 'regex:<pattern>') or a
    dict {type, input_format?, output_format?, pattern?, replacement?}. Returns the dict form."""
    if isinstance(spec, str):
        spec = {"type": "regex", "pattern": spec[len("regex:"):]} if spec.startswith("regex:") else {"type": spec}
    if not isinstance(spec, dict) or "type" not in spec:
        raise ValueError(f"segment_mappers: each entry must be a string or a dict with 'type', got {spec!r}")
    out = dict(spec)
    t = out["type"]
    if t not in _SEGMENT_MAPPER_TYPES:
        raise ValueError(f"segment_mappers: unknown type {t!r}; expected one of {', '.join(_SEGMENT_MAPPER_TYPES)}")
    if t == "regex":
        if not out.get("pattern"):
            raise ValueError("segment_mappers: type 'regex' needs a 'pattern'")
        import re
        try:
            re.compile(out["pattern"])  # fail at load time on a bad pattern
        except re.error as exc:
            raise ValueError(f"segment_mappers: invalid regex {out['pattern']!r}: {exc}") from None
    return out


def _map_segment(spec: Dict[str, Any], segment: str) -> str:
    t = spec["type"]
    if t == "identity":
        return segment
    if t == "regex":
        import re
        m = re.search(spec["pattern"], segment)
        if m is None:
            raise ValueError(f"segment {segment!r} does not match regex {spec['pattern']!r}")
        if spec.get("replacement") is not None:
            return m.expand(spec["replacement"])
        return m.group(1) if m.groups() else m.group(0)
    input_format = spec.get("input_format")
    if input_format:
        dt = datetime.strptime(segment, input_format)
    else:
        # Default: Airflow's "%Y-%m-%dT%H:%M:%S", but accept any ISO-8601 timestamp/date.
        dt = datetime.fromisoformat(segment)
    if t == "start_of_hour":
        dt = dt.replace(minute=0, second=0, microsecond=0)
    elif t == "start_of_day":
        dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    elif t == "start_of_week":  # Monday-start, like Airflow's StartOfWeekMapper
        dt = (dt - timedelta(days=dt.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    elif t == "start_of_month":
        dt = dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    elif t == "start_of_quarter":
        dt = dt.replace(month=3 * ((dt.month - 1) // 3) + 1, day=1, hour=0, minute=0, second=0, microsecond=0)
    elif t == "start_of_year":
        dt = dt.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    fmt = spec.get("output_format") or _TEMPORAL_DEFAULT_OUTPUT[t]
    return dt.strftime(fmt.replace("{quarter}", str((dt.month - 1) // 3 + 1)))


def map_composite_key(key: str, segment_mappers: List[Any], separator: str = "|") -> str:
    """Split `key` on `separator`, map segment i with `segment_mappers[i]`, re-join -- Airflow's
    ProductMapper.to_downstream. Raises ValueError on a segment-count mismatch or a segment that
    a mapper can't parse."""
    specs = [_normalize_segment_mapper(s) for s in segment_mappers]
    segments = key.split(separator)
    if len(segments) != len(specs):
        raise ValueError(f"key {key!r}: expected {len(specs)} {separator!r}-separated segments, got {len(segments)}")
    return separator.join(_map_segment(spec, seg) for spec, seg in zip(specs, segments))


def _resolve_callable(callable_path: str):
    import importlib
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    mod = importlib.import_module(mod_path)
    return getattr(mod, fn_name)


_REQUIRED_FIELDS = {
    "identity": (),
    "product": (),
    "allowed_keys": (),
    "fan_out": ("expand_callable_path",),
    "rollup": ("rollup_callable_path",),
    "custom": ("mapping_callable_path",),
    "segments": ("segment_mappers",),
}
# Modes whose mapping is defined per upstream key -- the only ones run triggering supports.
_PER_KEY_MODES = ("identity", "allowed_keys", "fan_out", "rollup", "segments")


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


class DynamicPartitionMappingSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Populate a downstream DynamicPartitionsDefinition from one or more upstream ones."""

    sensor_name: str = Field(description="Dagster sensor name.")
    upstream_partitions_def_names: List[str] = Field(
        description="Names of the upstream DynamicPartitionsDefinition(s) to read each tick. "
        "Exactly one for identity/allowed_keys/fan_out/rollup/custom (custom may still list "
        "more than one -- its callable receives all of them); 2+ required for product."
    )
    downstream_partitions_def_name: str = Field(description="Name of the downstream DynamicPartitionsDefinition this sensor adds/removes keys from.")
    mapping_mode: Literal["identity", "product", "allowed_keys", "fan_out", "rollup", "custom", "segments"] = Field(
        default="identity",
        description="identity: keys pass through unchanged. product: cross product of 2+ upstream defs. "
        "allowed_keys: filter by an allow-list. fan_out: one upstream key -> many downstream keys "
        "via expand_callable_path. rollup: many upstream keys -> fewer downstream keys via "
        "rollup_callable_path (fan-in/reduce). custom: full escape hatch via mapping_callable_path. "
        "segments: split each composite key on segment_separator and map each segment with "
        "segment_mappers (Airflow ProductMapper), e.g. 'us|2026-06-14T03:00:00' -> 'us|2026-06-14'.",
    )
    product_separator: str = Field(default="|", description="mapping_mode='product' only: join character between each upstream def's contributed key segment.")
    allowed_keys: Optional[List[str]] = Field(default=None, description="mapping_mode='allowed_keys': static allow-list. Combined (AND) with allowed_keys_callable_path if both set.")
    allowed_keys_callable_path: Optional[str] = Field(default=None, description="mapping_mode='allowed_keys': 'module.path:function_name', Callable[[str], bool] called per upstream key.")
    expand_callable_path: Optional[str] = Field(default=None, description="mapping_mode='fan_out' (required): 'module.path:function_name', Callable[[str], Sequence[str]] mapping one upstream key to 0+ downstream keys.")
    rollup_callable_path: Optional[str] = Field(default=None, description="mapping_mode='rollup' (required): 'module.path:function_name', Callable[[str], str] mapping one upstream key to its rollup (downstream) key; results are deduped.")
    mapping_callable_path: Optional[str] = Field(default=None, description="mapping_mode='custom' (required): 'module.path:function_name', Callable[[Sequence[Sequence[str]]], Sequence[str]] -- one key-list per upstream_partitions_def_names entry, in order; returns the full downstream key list.")
    segment_separator: str = Field(default="|", description="mapping_mode='segments' only: the character that separates a composite key's segments (Airflow ProductMapper's delimiter, default '|').")
    segment_mappers: Optional[List[Union[str, Dict[str, Any]]]] = Field(
        default=None,
        description=(
            "mapping_mode='segments' (required): one mapper per key segment, in order (Airflow "
            "ProductMapper's child mappers). Each is 'identity'; a time truncation 'start_of_hour' | "
            "'start_of_day' | 'start_of_week' (Monday) | 'start_of_month' | 'start_of_quarter' | "
            "'start_of_year' (the segment is parsed as ISO-8601, or with `input_format`; output uses "
            "Airflow's default format, e.g. start_of_day -> '%Y-%m-%d', or `output_format`); or "
            "'regex:<pattern>' (keeps capture group 1, else the whole match; or `replacement`, e.g. "
            "'\\1-\\2'). Use the dict form to pass options: {type: start_of_day, input_format: "
            "'%Y-%m-%dT%H:%M:%S', output_format: '%Y%m%d'} / {type: regex, pattern: '^(\\w+)-', "
            "replacement: '\\1'}. A key whose segment count doesn't match, or whose segment a mapper "
            "can't parse, is skipped with a warning."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description=(
            "Optional: also launch this (partitioned) job for mapped keys. Needs `upstream_asset_key` "
            "and a per-key mapping_mode (identity / allowed_keys / fan_out / rollup / segments). Each "
            "tick, every NEW materialization of the upstream asset (tracked in the sensor cursor) has "
            "its partition key mapped; one RunRequest per distinct downstream key is launched with "
            "that partition key (the key is added to downstream_partitions_def_name first if new). "
            "Airflow's PartitionedAssetTimetable: one downstream run per upstream partition event."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="With `job_name` (required then): slash-delimited key of the upstream asset whose partition materializations trigger runs. Its partition keys go through the same mapping_mode as the dynamic partition keys.")
    process_existing: bool = Field(
        default=True,
        description=(
            "With `job_name`: True (default): the first evaluation (empty cursor) treats every upstream "
            "materialization that already exists as new and requests runs for it. False: the first evaluation "
            "only records the newest existing materialization in the cursor and requests no runs, so runs start "
            "only for materializations after the sensor first runs. Dynamic partition keys are added (and pruned) "
            "as usual either way."
        ),
    )

    minimum_interval_seconds: Optional[int] = Field(default=None, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    prune_stale_after_days: Optional[int] = Field(default=None, description="When set, downstream keys this sensor has not seen among the derived set for this many days are removed via DeleteDynamicPartitionsRequest. Unset (default): no pruning, downstream keys only ever accumulate.")
    prune_state_path: Optional[str] = Field(default=None, description="Where prune_stale_after_days persists {partition_key: last_seen} state. Defaults to './{sensor_name}_prune_state.json'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _validate_mode_requirements(self):
        missing = [f for f in _REQUIRED_FIELDS[self.mapping_mode] if not getattr(self, f, None)]
        if missing:
            raise ValueError(f"mapping_mode={self.mapping_mode!r} requires: {', '.join(missing)}")
        if self.segment_mappers:
            for spec in self.segment_mappers:
                _normalize_segment_mapper(spec)
        if self.job_name:
            if not self.upstream_asset_key:
                raise ValueError("job_name requires upstream_asset_key (the asset whose materializations trigger runs)")
            if self.mapping_mode not in _PER_KEY_MODES:
                raise ValueError(f"job_name works with a per-key mapping_mode ({', '.join(_PER_KEY_MODES)}), not {self.mapping_mode!r}")
        if self.mapping_mode == "product" and len(self.upstream_partitions_def_names) < 2:
            raise ValueError("mapping_mode='product' requires at least 2 upstream_partitions_def_names")
        if self.mapping_mode != "custom" and self.mapping_mode != "product" and len(self.upstream_partitions_def_names) != 1:
            raise ValueError(f"mapping_mode={self.mapping_mode!r} requires exactly 1 entry in upstream_partitions_def_names")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dynamic Partition Mapping Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        def _map_one(key: str, log=None) -> List[str]:
            """Downstream key(s) for ONE upstream key under a per-key mapping_mode."""
            mode = _self.mapping_mode
            if mode == "identity":
                return [key]
            if mode == "allowed_keys":
                if _self.allowed_keys is not None and key not in set(_self.allowed_keys):
                    return []
                if _self.allowed_keys_callable_path and not _resolve_callable(_self.allowed_keys_callable_path)(key):
                    return []
                return [key]
            if mode == "fan_out":
                return list(_resolve_callable(_self.expand_callable_path)(key))
            if mode == "rollup":
                return [_resolve_callable(_self.rollup_callable_path)(key)]
            if mode == "segments":
                try:
                    return [map_composite_key(key, _self.segment_mappers, _self.segment_separator)]
                except ValueError as exc:
                    if log is not None:
                        log.warning(f"skipping upstream key {key!r}: {exc}")
                    return []
            raise ValueError(f"mapping_mode={mode!r} is not a per-key mode")  # pragma: no cover

        def _derive(upstream_key_lists: List[List[str]], log=None) -> List[str]:
            mode = _self.mapping_mode
            if mode == "segments":
                out_keys: List[str] = []
                for k in upstream_key_lists[0]:
                    out_keys.extend(_map_one(k, log))
                return out_keys
            if mode == "identity":
                return list(upstream_key_lists[0])
            if mode == "product":
                sep = _self.product_separator
                return [sep.join(combo) for combo in _cartesian_product(*upstream_key_lists)]
            if mode == "allowed_keys":
                keys = list(upstream_key_lists[0])
                if _self.allowed_keys is not None:
                    allow = set(_self.allowed_keys)
                    keys = [k for k in keys if k in allow]
                if _self.allowed_keys_callable_path:
                    fn = _resolve_callable(_self.allowed_keys_callable_path)
                    keys = [k for k in keys if fn(k)]
                return keys
            if mode == "fan_out":
                fn = _resolve_callable(_self.expand_callable_path)
                out: List[str] = []
                for k in upstream_key_lists[0]:
                    out.extend(fn(k))
                return out
            if mode == "rollup":
                fn = _resolve_callable(_self.rollup_callable_path)
                seen: Dict[str, None] = {}
                for k in upstream_key_lists[0]:
                    seen.setdefault(fn(k), None)
                return list(seen.keys())
            if mode == "custom":
                fn = _resolve_callable(_self.mapping_callable_path)
                return list(fn(upstream_key_lists))
            raise ValueError(f"unknown mapping_mode: {mode!r}")  # pragma: no cover — validated above

        @dg.sensor(
            name=self.sensor_name,
            job_name=self.job_name or None,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=(
                dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            ),
        )
        def _the_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
            self = _self
            upstream_key_lists = [
                list(context.instance.get_dynamic_partitions(name))
                for name in self.upstream_partitions_def_names
            ]
            derived = _derive(upstream_key_lists, context.log)

            # Optional run triggering: map the partition key of every NEW upstream
            # materialization (cursor = last seen event storage id).
            run_requests: List[dg.RunRequest] = []
            new_cursor = context.cursor
            if self.job_name and not context.cursor and not self.process_existing:
                # First evaluation with process_existing=False: record where the upstream's
                # materializations stand now (cursor "0" when there are none) and request no runs.
                newest = context.instance.fetch_materializations(
                    dg.AssetKey.from_user_string(self.upstream_asset_key), limit=1, ascending=False,
                ).records
                new_cursor = str(newest[0].storage_id) if newest else "0"
                context.log.info(
                    "first evaluation: existing upstream materializations recorded as handled, not "
                    f"requested (process_existing: false); cursor={new_cursor}"
                )
            elif self.job_name:
                after_id = int(context.cursor) if (context.cursor or "").isdigit() else None
                records = context.instance.fetch_materializations(
                    dg.AssetRecordsFilter(
                        asset_key=dg.AssetKey.from_user_string(self.upstream_asset_key),
                        after_storage_id=after_id,
                    ),
                    limit=1000,
                    ascending=True,
                ).records
                run_keys: Dict[str, int] = {}
                for rec in records:
                    if rec.partition_key is None:
                        continue
                    for dk in _map_one(rec.partition_key, context.log):
                        run_keys[dk] = rec.storage_id
                if records:
                    new_cursor = str(records[-1].storage_id)
                derived = derived + list(run_keys)
                run_requests = [
                    dg.RunRequest(run_key=f"{self.sensor_name}:{dk}:{sid}", partition_key=dk)
                    for dk, sid in run_keys.items()
                ]

            # de-dupe, preserve order
            seen_order: Dict[str, None] = {}
            for k in derived:
                seen_order.setdefault(k, None)
            derived = list(seen_order.keys())

            existing = set(context.instance.get_dynamic_partitions(self.downstream_partitions_def_name))
            to_add = [k for k in derived if k not in existing]

            requests: List[Any] = []
            if to_add:
                requests.append(dg.AddDynamicPartitionsRequest(
                    partitions_def_name=self.downstream_partitions_def_name,
                    partition_keys=to_add,
                ))

            if self.prune_stale_after_days:
                state_path = self.prune_state_path or f"./{self.sensor_name}_prune_state.json"
                now = datetime.now(timezone.utc)
                stale, prune_state = _prune_keys_no_longer_derived(
                    state_path, self.prune_stale_after_days, now, derived, existing,
                )
                if stale:
                    requests.append(dg.DeleteDynamicPartitionsRequest(
                        partitions_def_name=self.downstream_partitions_def_name,
                        partition_keys=stale,
                    ))
                _write_prune_state(state_path, prune_state)

            if not requests and not run_requests:
                return dg.SensorResult(
                    skip_reason="No downstream partition keys to add or prune this tick.",
                    cursor=new_cursor,
                )
            return dg.SensorResult(
                dynamic_partitions_requests=requests,
                run_requests=run_requests or None,
                cursor=new_cursor,
            )

        return dg.Definitions(sensors=[_the_sensor])
