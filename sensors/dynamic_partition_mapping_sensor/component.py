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
"""
import json
import os
from datetime import datetime, timedelta, timezone
from itertools import product as _cartesian_product
from typing import Any, Dict, List, Literal, Optional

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
}


class DynamicPartitionMappingSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Populate a downstream DynamicPartitionsDefinition from one or more upstream ones."""

    sensor_name: str = Field(description="Dagster sensor name.")
    upstream_partitions_def_names: List[str] = Field(
        description="Names of the upstream DynamicPartitionsDefinition(s) to read each tick. "
        "Exactly one for identity/allowed_keys/fan_out/rollup/custom (custom may still list "
        "more than one -- its callable receives all of them); 2+ required for product."
    )
    downstream_partitions_def_name: str = Field(description="Name of the downstream DynamicPartitionsDefinition this sensor adds/removes keys from.")
    mapping_mode: Literal["identity", "product", "allowed_keys", "fan_out", "rollup", "custom"] = Field(
        default="identity",
        description="identity: keys pass through unchanged. product: cross product of 2+ upstream defs. "
        "allowed_keys: filter by an allow-list. fan_out: one upstream key -> many downstream keys "
        "via expand_callable_path. rollup: many upstream keys -> fewer downstream keys via "
        "rollup_callable_path (fan-in/reduce). custom: full escape hatch via mapping_callable_path.",
    )
    product_separator: str = Field(default="|", description="mapping_mode='product' only: join character between each upstream def's contributed key segment.")
    allowed_keys: Optional[List[str]] = Field(default=None, description="mapping_mode='allowed_keys': static allow-list. Combined (AND) with allowed_keys_callable_path if both set.")
    allowed_keys_callable_path: Optional[str] = Field(default=None, description="mapping_mode='allowed_keys': 'module.path:function_name', Callable[[str], bool] called per upstream key.")
    expand_callable_path: Optional[str] = Field(default=None, description="mapping_mode='fan_out' (required): 'module.path:function_name', Callable[[str], Sequence[str]] mapping one upstream key to 0+ downstream keys.")
    rollup_callable_path: Optional[str] = Field(default=None, description="mapping_mode='rollup' (required): 'module.path:function_name', Callable[[str], str] mapping one upstream key to its rollup (downstream) key; results are deduped.")
    mapping_callable_path: Optional[str] = Field(default=None, description="mapping_mode='custom' (required): 'module.path:function_name', Callable[[Sequence[Sequence[str]]], Sequence[str]] -- one key-list per upstream_partitions_def_names entry, in order; returns the full downstream key list.")

    minimum_interval_seconds: Optional[int] = Field(default=None, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    prune_stale_after_days: Optional[int] = Field(default=None, description="When set, downstream keys this sensor has not seen among the derived set for this many days are removed via DeleteDynamicPartitionsRequest. Unset (default): no pruning, downstream keys only ever accumulate.")
    prune_state_path: Optional[str] = Field(default=None, description="Where prune_stale_after_days persists {partition_key: last_seen} state. Defaults to './{sensor_name}_prune_state.json'.")

    @model_validator(mode="after")
    def _validate_mode_requirements(self):
        missing = [f for f in _REQUIRED_FIELDS[self.mapping_mode] if not getattr(self, f, None)]
        if missing:
            raise ValueError(f"mapping_mode={self.mapping_mode!r} requires: {', '.join(missing)}")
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

        def _derive(upstream_key_lists: List[List[str]]) -> List[str]:
            mode = _self.mapping_mode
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
            derived = _derive(upstream_key_lists)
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

            if not requests:
                return dg.SensorResult(skip_reason="No downstream partition keys to add or prune this tick.")
            return dg.SensorResult(dynamic_partitions_requests=requests)

        return dg.Definitions(sensors=[_the_sensor])
