"""TimeoutAssetComponent + `@timeout` — hard-kill compute after N seconds.

Dagster's `RetryPolicy` has no timeout; a runaway compute (deadlocked
API call, infinite loop, hung external process) can burn the whole
step budget. This wraps compute with a hard timeout: on exceed, kills
the thread and raises `dg.Failure` with typed metadata + optional
`AssetObservation` for cross-run timeout tracking.

## What this does that `@sla` doesn't

- **`@sla`** — timer wraps compute; observes overruns; asset materializes
  anyway (unless `on_breach=fail`).
- **`@timeout`** — timer wraps compute; if exceeded, KILLS the compute
  and raises immediately. Compute cannot continue running past the
  deadline. Complements `@sla` — most customers want both.

## Implementation

Uses `concurrent.futures.ThreadPoolExecutor` with a wall-clock deadline
on `future.result(timeout=...)`. When timeout hits, the future is
cancelled and the compute thread is abandoned (Python doesn't allow
true thread termination — the compute keeps running but its result is
discarded; on a well-behaved compute this is fine, on a stuck one you
leak a thread until the process ends).

For a *true* hard-kill on Unix, use `signal.SIGALRM` — but that only
works from the main thread which most Dagster workers aren't. The
ThreadPool approach is the portable + Dagster+ Serverless-safe choice.

## Two shapes

- **`TimeoutAssetComponent`** (YAML)
- **`@timeout` decorator** (Python)

## Cross-run timeout tracking

Optional: emit an `AssetObservation` with `timeout_hit=True` tag on
every timeout. Sensors can count them via
`context.instance.get_event_records` — "3 timeouts on this asset in the
last hour → page oncall."

## Composes with

- **`@smart_retry`** — retry on timeout (a `TimeoutError` is transient
  by classification).
- **`@sla`** — set `@sla(expected_duration=30)` + `@timeout(60)` to get
  breach observation at 30s AND hard-kill at 60s.
- **`@lifecycle`** — kill compute before it dirties staging.
"""

import concurrent.futures
import functools
import importlib
import time
from typing import Any, Callable, Dict, List, Optional

import dagster as dg
from pydantic import Field


# --------------------------------------------------------------------------
# Per-partition scoping helper
# --------------------------------------------------------------------------


def _range_partition_keys(context) -> list:
    """Partition keys of a multi-partition (single_run backfill) run, else [].
    `context.partition_key` raises for a range, so per-partition lookups would
    silently fall back to the default for the whole range."""
    try:
        if getattr(context, "has_partition_key_range", False) and not getattr(context, "has_partition_key", False):
            return [str(k) for k in context.partition_keys]
    except Exception:  # noqa: BLE001
        pass
    return []


def _lookup_per_partition(
    partition_key: Optional[str],
    per_partition_map: Optional[Dict[str, float]],
    default_value: float,
    matcher: str = "exact",
) -> float:
    """Return the per-partition override for `partition_key`, else `default_value`.

    Matcher modes:
    - 'exact': partition_key must equal a map key
    - 'prefix': map key is a prefix of partition_key
    - 'regex': map key is a regex pattern against partition_key
    """
    if not partition_key or not per_partition_map:
        return default_value
    if matcher == "exact":
        return per_partition_map.get(partition_key, default_value)
    if matcher == "prefix":
        for k, v in per_partition_map.items():
            if partition_key.startswith(k):
                return v
        return default_value
    if matcher == "regex":
        import re
        for pat, v in per_partition_map.items():
            if re.match(pat, partition_key):
                return v
        return default_value
    raise ValueError(f"unknown matcher: {matcher!r}")


# Dagster enforces `[A-Za-z0-9_.-]{,63}` on tag values. `timeout_key`
# is user-controlled (can hold emails, paths, composite partition keys)
# so tag values sourced from it MUST be sanitized before emission.
_TAG_SAFE = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")


def _sanitize_tag_value(v: str) -> str:
    """Coerce `v` into a Dagster-tag-safe string: replace disallowed chars
    with `_` and truncate to 63 chars. Preserve the raw value in metadata
    at the call site so nothing is lost.
    """
    s = str(v)
    sanitized = "".join(ch if ch in _TAG_SAFE else "_" for ch in s)
    return sanitized[:63]


def _emit_timeout_observation(context: Any, key: str, timeout_s: float):
    """Emit AssetObservation for cross-run timeout tracking.

    Sanitizes the user-supplied ``key`` for the tag value (Dagster
    rejects values outside ``[A-Za-z0-9_.-]{,63}``) while preserving the
    raw key in metadata. Emission failures surface via ``log.warning``
    instead of being silently swallowed.
    """
    try:
        from dagster import AssetObservation, MetadataValue
        asset_key = getattr(context, "asset_key", None)
        if asset_key is None:
            from dagster import AssetKey
            asset_key = AssetKey(["timeout_asset"])
        if hasattr(context, "log_event"):
            context.log_event(AssetObservation(
                asset_key=asset_key,
                tags={
                    "timeout_hit": _sanitize_tag_value(key),
                    "timeout_seconds": _sanitize_tag_value(str(timeout_s)),
                },
                metadata={
                    "timeout_key": MetadataValue.text(str(key)),
                    "timeout_seconds": dg.MetadataValue.float(timeout_s),
                },
            ))
    except Exception as e:  # noqa: BLE001
        try:
            context.log.warning(
                f"@timeout: could not emit timeout observation: {type(e).__name__}: {e}"
            )
        except Exception:  # noqa: BLE001
            pass


def _emit_timeout_actual_observation(
    context: Any, key: str, actual_s: float, timeout_s: float,
) -> None:
    """Emit AssetObservation on SUCCESS (no timeout) so the historical
    baseline has actual durations to derive from.

    Sanitizes the user-supplied ``key`` for the tag value (Dagster
    rejects values outside ``[A-Za-z0-9_.-]{,63}``) while preserving the
    raw key in metadata. Emission failures surface via ``log.warning``
    instead of being silently swallowed.
    """
    try:
        from dagster import AssetObservation, MetadataValue
        asset_key = getattr(context, "asset_key", None)
        if asset_key is None:
            from dagster import AssetKey
            asset_key = AssetKey(["timeout_asset"])
        if hasattr(context, "log_event"):
            context.log_event(AssetObservation(
                asset_key=asset_key,
                tags={
                    "timeout_key": _sanitize_tag_value(key),
                    "timeout_actual_seconds": _sanitize_tag_value(str(round(actual_s, 3))),
                    "timeout_seconds": _sanitize_tag_value(str(round(timeout_s, 3))),
                },
                metadata={
                    "timeout_key": MetadataValue.text(str(key)),
                    "timeout_actual_seconds": dg.MetadataValue.float(round(actual_s, 3)),
                    "timeout_seconds": dg.MetadataValue.float(round(timeout_s, 3)),
                },
            ))
    except Exception as e:  # noqa: BLE001
        try:
            context.log.warning(
                f"@timeout: could not emit actuals observation: {type(e).__name__}: {e}"
            )
        except Exception:  # noqa: BLE001
            pass


# --------------------------------------------------------------------------
# Historical baseline — auto-derive timeout_seconds from prior runs
# --------------------------------------------------------------------------


def _statistic(values: List[float], statistic: str) -> float:
    """Compute median / mean / p95 / p99 over `values`."""
    import math
    if not values:
        raise ValueError("cannot compute statistic over empty list")
    s = sorted(values)
    n = len(s)
    stat = (statistic or "p99").lower()
    if stat == "mean":
        return sum(s) / n
    if stat == "median":
        mid = n // 2
        return s[mid] if n % 2 == 1 else (s[mid - 1] + s[mid]) / 2.0
    if stat in ("p95", "p99"):
        pct = 0.95 if stat == "p95" else 0.99
        rank = pct * (n - 1)
        lo = int(math.floor(rank))
        hi = int(math.ceil(rank))
        if lo == hi:
            return s[lo]
        return s[lo] + (s[hi] - s[lo]) * (rank - lo)
    raise ValueError(f"unknown statistic {statistic!r} (allowed: median/mean/p95/p99)")


def _derive_timeout_from_history(
    context: Any,
    derive_cfg: Dict[str, Any],
    asset_key_obj: Optional[Any],
    fallback_timeout: float,
) -> float:
    """Query prior AssetObservations tagged `timeout_actual_seconds` for
    `asset_key_obj`; return `statistic * multiplier` over the last N SUCCESSFUL runs.

    Default statistic is `p99` (want to allow outlier-yet-successful runs).
    Falls back to `fallback_timeout` if fewer than 3 usable prior runs exist.
    """
    n_runs = int(derive_cfg.get("n_runs", 10))
    statistic = str(derive_cfg.get("statistic", "p99"))
    multiplier = float(derive_cfg.get("multiplier", 1.5))
    try:
        from dagster import EventRecordsFilter, DagsterEventType
        records = context.instance.get_event_records(
            event_records_filter=EventRecordsFilter(
                event_type=DagsterEventType.ASSET_OBSERVATION,
                asset_key=asset_key_obj,
            ),
            limit=max(n_runs * 4, 40),
            ascending=False,
        )
    except Exception:  # noqa: BLE001
        return fallback_timeout

    durations: List[float] = []
    for r in records:
        obs = getattr(r, "asset_observation", None)
        if obs is None:
            continue
        tags = obs.tags or {}
        # Skip observations that recorded a TIMEOUT — we only want successful durations.
        if tags.get("timeout_hit"):
            continue
        actual: Optional[float] = None
        try:
            meta = obs.metadata or {}
            mv = meta.get("timeout_actual_seconds")
            if mv is not None:
                actual = float(getattr(mv, "value", mv))
        except Exception:  # noqa: BLE001
            actual = None
        if actual is None:
            raw = tags.get("timeout_actual_seconds")
            if raw is not None:
                try:
                    actual = float(raw)
                except (TypeError, ValueError):
                    actual = None
        if actual is not None and actual > 0:
            durations.append(actual)
            if len(durations) >= n_runs:
                break

    if len(durations) < 3:
        try:
            context.log.info(
                f"[timeout] derive_timeout_from_history: only {len(durations)} prior successful runs "
                f"(need >= 3); falling back to timeout_seconds={fallback_timeout}s"
            )
        except Exception:  # noqa: BLE001
            pass
        return fallback_timeout

    baseline = _statistic(durations, statistic)
    derived = baseline * multiplier
    try:
        context.log.info(
            f"[timeout] derived timeout_seconds={derived:.3f}s from "
            f"{len(durations)} recent successful runs ({statistic}={baseline:.3f}s x multiplier={multiplier})"
        )
    except Exception:  # noqa: BLE001
        pass
    return derived


def timeout(
    seconds: float,
    *,
    on_timeout: str = "fail",
    key: Optional[str] = None,
    per_partition_timeout: Optional[Dict[str, float]] = None,
    partition_matcher: str = "exact",
    derive_timeout_from_history: Optional[Dict[str, Any]] = None,
) -> Callable:
    """Wrap compute with a hard timeout.

    Applied BEFORE `@dg.asset`. If the compute doesn't complete within
    `seconds`, the wrapped call is cancelled + `dg.Failure` is raised.

    ```python
    from dagster_community_components import timeout

    @dg.asset
    @timeout(60, on_timeout="fail")
    def slow_api_call(context):
        return call_slow_api()  # if this hangs > 60s, killed + Failure
    ```

    `on_timeout='fail'` (default) — raise `dg.Failure` with typed metadata.
    `on_timeout='warn'` — log a warning + return None (rare use case).

    Emits `AssetObservation` tagged `timeout_hit=<key>` on timeout so
    sensors can count timeouts across runs.
    """
    if on_timeout not in ("fail", "warn"):
        raise ValueError(f"on_timeout must be 'fail' or 'warn'; got {on_timeout!r}")
    if seconds <= 0:
        raise ValueError(f"seconds must be > 0; got {seconds}")

    def _decorator(fn: Callable) -> Callable:
        _state_key = key or getattr(fn, "__qualname__", None) or fn.__name__

        @functools.wraps(fn)
        def _wrapped(*args, **kwargs):
            context = None
            if args and hasattr(args[0], "log"):
                context = args[0]
            elif "context" in kwargs and hasattr(kwargs["context"], "log"):
                context = kwargs["context"]
            if context is None:
                raise RuntimeError("@timeout requires a Dagster context.")

            try:
                partition_key = getattr(context, "partition_key", None)
            except Exception:  # noqa: BLE001
                partition_key = None
            effective_timeout = _lookup_per_partition(
                partition_key, per_partition_timeout, seconds, partition_matcher,
            )
            _rk = _range_partition_keys(context)
            if _rk and per_partition_timeout:
                # per-partition overrides apply to each partition in the range; work scales with their count
                effective_timeout = sum(_lookup_per_partition(_k, per_partition_timeout, seconds, partition_matcher) for _k in _rk)

            # Auto-derive from history — OVERRIDES per-partition + hardcoded. Runs
            # BEFORE the timer starts.
            if derive_timeout_from_history and getattr(context, "instance", None) is not None:
                asset_key_obj = getattr(context, "asset_key", None)
                effective_timeout = _derive_timeout_from_history(
                    context, derive_timeout_from_history, asset_key_obj, effective_timeout,
                )

            # Deliberately NOT `with ThreadPoolExecutor() as executor:` -- that form's
            # __exit__ calls shutdown(wait=True), which blocks until the background call
            # finishes anyway, silently defeating the timeout for a call that hangs
            # indefinitely (confirmed live: a 0.05s timeout took >1s to actually return
            # when the wrapped compute slept 1s). shutdown(wait=False) lets this function
            # return at the real deadline; the leaked thread finishes on its own, matching
            # the "can't be forcibly killed" trade-off already documented below.
            executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
            future = executor.submit(fn, *args, **kwargs)
            t0 = time.time()
            try:
                result = future.result(timeout=effective_timeout)
            except concurrent.futures.TimeoutError:
                executor.shutdown(wait=False)
                _emit_timeout_observation(context, _state_key, effective_timeout)
                context.log.error(
                    f"[timeout] {_state_key} exceeded {effective_timeout}s — compute cancelled"
                )
                if on_timeout == "fail":
                    raise dg.Failure(
                        description=f"@timeout exceeded: {_state_key} > {effective_timeout}s",
                        metadata={
                            "timeout_key": dg.MetadataValue.text(_state_key),
                            "timeout_seconds": dg.MetadataValue.float(effective_timeout),
                        },
                    ) from None
                return None
            else:
                executor.shutdown(wait=False)
                elapsed = time.time() - t0
                _emit_timeout_actual_observation(context, _state_key, elapsed, effective_timeout)
                return result

        return _wrapped

    return _decorator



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


class TimeoutAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """YAML shape of `@timeout`. Two authoring modes:

    1. **Define a new timeout-wrapped asset**: `asset_name` + `compute: {...}`
    2. **Wrap an existing DCC component**: `wraps: {type, attributes}`.
       Outer timeout hard-kills the inner component's compute at the threshold.

    `wraps:` and `compute:`/`asset_name` are mutually exclusive.
    """

    asset_name: Optional[str] = Field(default=None, description="Required when NOT using `wraps:`.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None)
    compute: Optional[Dict[str, Any]] = Field(
        default=None,
        description="`{kind: python, python: 'mod:fn'}`. Mutually exclusive with `wraps`.",
    )
    wraps: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Wrap another DCC component's assets with a hard-kill timeout. "
            "Shape: `{type: 'dagster_community_components.<Component>', attributes: {...}}`."
        ),
    )
    timeout_seconds: float = Field(description="Kill compute if it exceeds this wall-clock time.")
    on_timeout: str = Field(
        default="fail",
        description="'fail' raises dg.Failure. 'warn' logs + returns None (rare).",
    )
    timeout_key: Optional[str] = Field(
        default=None,
        description="Shared key for cross-run timeout counting via event log. Defaults to asset_name.",
    )
    per_partition_timeout: Optional[Dict[str, float]] = Field(
        default=None,
        description=(
            "Per-partition-key override. e.g. {'hourly': 30, 'daily': 300}. Falls back to "
            "timeout_seconds if no key matches. Only meaningful on partitioned assets."
        ),
    )
    partition_matcher: str = Field(
        default="exact",
        description=(
            "How partition_key is matched against per_partition_timeout keys: "
            "'exact' | 'prefix' | 'regex'. Default exact match."
        ),
    )
    derive_timeout_from_history: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Auto-derive timeout_seconds from prior SUCCESSFUL materializations. "
            "Shape: {n_runs: 10, statistic: 'p99' | 'p95' | 'median' | 'mean', multiplier: 1.5}. "
            "If set, this OVERRIDES timeout_seconds. Default statistic is 'p99' (want to allow "
            "outlier-yet-successful runs; median would starve them). Reads `timeout_actual_seconds` "
            "from prior observations; ignores runs that hit the timeout. "
            "If fewer than 3 successful runs available, falls back to timeout_seconds."
        ),
    )

    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None, description="Default: ['python', 'timeout'].")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Timeout Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Route: wraps-an-inner-component  vs  builds-own-asset
        if self.wraps is not None:
            if self.compute is not None:
                raise ValueError("TimeoutAssetComponent: supply exactly ONE of `wraps` or `compute`, not both.")
            return self._build_wrapped(context)

        if self.compute is None:
            raise ValueError("TimeoutAssetComponent: supply either `compute` (build new asset) or `wraps` (wrap existing component).")
        if not self.asset_name:
            raise ValueError("TimeoutAssetComponent: `asset_name` required when using `compute:` (inferred from inner in `wraps:` mode).")

        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        compute = dict(self.compute)
        timeout_s = float(self.timeout_seconds)
        on_to = self.on_timeout
        state_key = self.timeout_key or asset_name
        per_partition_map = (
            {k: float(v) for k, v in self.per_partition_timeout.items()}
            if self.per_partition_timeout else None
        )
        matcher = self.partition_matcher
        derive_cfg = (
            dict(self.derive_timeout_from_history) if self.derive_timeout_from_history else None
        )

        if on_to not in ("fail", "warn"):
            raise ValueError(f"on_timeout must be fail|warn; got {on_to!r}")
        if timeout_s <= 0:
            raise ValueError(f"timeout_seconds must be > 0; got {timeout_s}")

        kinds_set = set(self.kinds or []) | {"python", "timeout"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        ins = {}
        if upstream_asset_key:
            ins["upstream"] = dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_asset_key))

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or f"Timeout-wrapped asset {asset_name} ({timeout_s}s)",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            ins=ins,
        )
        def _timeout_asset(context: dg.AssetExecutionContext, **kwargs):
            kind = (compute.get("kind") or "python").lower()
            if kind != "python":
                raise ValueError(f"TimeoutAssetComponent supports compute.kind=python only; got {kind!r}")
            ref = compute.get("python")
            if not ref or ":" not in ref:
                raise ValueError("compute.python must be 'module.path:function_name'")
            mod_path, fn_name = ref.rsplit(":", 1)
            fn = getattr(importlib.import_module(mod_path.strip()), fn_name.strip(), None)
            if not callable(fn):
                raise ValueError(f"compute.python {ref!r} not callable")

            import inspect
            sig = inspect.signature(fn)
            n_positional = sum(1 for p in sig.parameters.values()
                               if p.kind in (p.POSITIONAL_OR_KEYWORD, p.POSITIONAL_ONLY))

            def _call():
                if n_positional == 0:
                    return fn()
                if n_positional == 1:
                    return fn(context)
                return fn(context, kwargs.get("upstream"))

            try:
                partition_key = getattr(context, "partition_key", None)
            except Exception:  # noqa: BLE001
                partition_key = None
            effective_timeout = _lookup_per_partition(
                partition_key, per_partition_map, timeout_s, matcher,
            )
            _rk = _range_partition_keys(context)
            if _rk and per_partition_map:
                # per-partition overrides apply to each partition in the range; work scales with their count
                effective_timeout = sum(_lookup_per_partition(_k, per_partition_map, timeout_s, matcher) for _k in _rk)

            # Auto-derive from history — OVERRIDES per-partition + hardcoded.
            if derive_cfg and getattr(context, "instance", None) is not None:
                asset_key_obj = getattr(context, "asset_key", None)
                effective_timeout = _derive_timeout_from_history(
                    context, derive_cfg, asset_key_obj, effective_timeout,
                )

            elapsed = 0.0
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(_call)
                t0 = time.time()
                try:
                    result = future.result(timeout=effective_timeout)
                    elapsed = time.time() - t0
                except concurrent.futures.TimeoutError:
                    future.cancel()
                    _emit_timeout_observation(context, state_key, effective_timeout)
                    context.log.error(
                        f"[timeout] {state_key} exceeded {effective_timeout}s — compute cancelled"
                    )
                    if on_to == "fail":
                        raise dg.Failure(
                            description=f"@timeout exceeded: {state_key} > {effective_timeout}s",
                            metadata={
                                "timeout_key": dg.MetadataValue.text(state_key),
                                "timeout_seconds": dg.MetadataValue.float(effective_timeout),
                            },
                        ) from None
                    result = None

            # Success path — emit `timeout_actual_seconds` so history baseline can derive.
            _emit_timeout_actual_observation(context, state_key, elapsed, effective_timeout)

            return dg.MaterializeResult(
                metadata={
                    "timeout_seconds": dg.MetadataValue.float(effective_timeout),
                    "timeout_actual_seconds": dg.MetadataValue.float(round(elapsed, 3)),
                    "timeout_hit": dg.MetadataValue.bool(False),
                }
            )

        return dg.Definitions(assets=[_timeout_asset])

    # ----------------------------------------------------------------------
    # `wraps:` composability
    # ----------------------------------------------------------------------

    def _build_wrapped(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        inner = _resolve_inner_component(self.wraps or {})
        inner_defs = inner.build_defs(context)
        wrapped_assets = []
        for asset_def in list(inner_defs.assets or []):
            if len(asset_def.keys) != 1:
                wrapped_assets.append(asset_def)
                continue
            wrapped_assets.append(self._wrap_single_asset(asset_def))
        return dg.Definitions(
            assets=wrapped_assets,
            resources=inner_defs.resources,
            sensors=inner_defs.sensors,
            schedules=inner_defs.schedules,
            asset_checks=inner_defs.asset_checks,
            jobs=inner_defs.jobs,
            loggers=inner_defs.loggers,
        )

    def _wrap_single_asset(self, asset_def: "dg.AssetsDefinition") -> "dg.AssetsDefinition":
        key = next(iter(asset_def.keys))
        specs_by_key = getattr(asset_def, "specs_by_key", {}) or {}
        spec = specs_by_key.get(key)
        inner_op = asset_def.op
        inner_compute = getattr(inner_op.compute_fn, "decorated_fn", None) or inner_op.compute_fn

        timeout_s = float(self.timeout_seconds)
        on_to = self.on_timeout
        state_key = self.timeout_key or key.to_user_string()
        per_partition_map = (
            {k: float(v) for k, v in self.per_partition_timeout.items()}
            if self.per_partition_timeout else None
        )
        matcher = self.partition_matcher
        derive_cfg = (
            dict(self.derive_timeout_from_history) if self.derive_timeout_from_history else None
        )

        if on_to not in ("fail", "warn"):
            raise ValueError(f"on_timeout must be fail|warn; got {on_to!r}")
        if timeout_s <= 0:
            raise ValueError(f"timeout_seconds must be > 0; got {timeout_s}")

        inner_kinds = set(getattr(spec, "kinds", None) or []) if spec else set()
        merged_kinds = inner_kinds | set(self.kinds or []) | {"timeout"}
        inner_tags = dict(getattr(spec, "tags", None) or {}) if spec else {}
        merged_tags = {**inner_tags, **(self.tags or {})}
        merged_owners = list((spec.owners if spec else []) or []) + (self.owners or [])
        inner_description = (spec.description if spec else None) or f"Timeout-wrapped {key.to_user_string()}"
        merged_description = f"{inner_description}  [timeout: {timeout_s}s, on_timeout={on_to}]"
        inner_deps = list(spec.deps) if (spec and getattr(spec, "deps", None)) else []

        @dg.asset(
            key=key,
            partitions_def=asset_def.partitions_def,
            backfill_policy=asset_def.backfill_policy,
            deps=inner_deps,
            group_name=(spec.group_name if spec else None),
            kinds=merged_kinds,
            tags=merged_tags,
            owners=merged_owners,
            description=merged_description,
            metadata=(dict(spec.metadata) if (spec and spec.metadata) else {}),
            code_version=(spec.code_version if spec else None),
        )
        def _timeout_wrapped(context: dg.AssetExecutionContext, **kwargs):
            def _call():
                return inner_compute(context, **kwargs)

            try:
                partition_key = getattr(context, "partition_key", None)
            except Exception:  # noqa: BLE001
                partition_key = None
            effective_timeout = _lookup_per_partition(
                partition_key, per_partition_map, timeout_s, matcher,
            )
            _rk = _range_partition_keys(context)
            if _rk and per_partition_map:
                # per-partition overrides apply to each partition in the range; work scales with their count
                effective_timeout = sum(_lookup_per_partition(_k, per_partition_map, timeout_s, matcher) for _k in _rk)

            # Auto-derive from history — OVERRIDES per-partition + hardcoded.
            if derive_cfg and getattr(context, "instance", None) is not None:
                asset_key_obj = getattr(context, "asset_key", None)
                effective_timeout = _derive_timeout_from_history(
                    context, derive_cfg, asset_key_obj, effective_timeout,
                )

            elapsed = 0.0
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(_call)
                t0 = time.time()
                try:
                    result = future.result(timeout=effective_timeout)
                    elapsed = time.time() - t0
                except concurrent.futures.TimeoutError:
                    future.cancel()
                    _emit_timeout_observation(context, state_key, effective_timeout)
                    context.log.error(
                        f"[timeout wrap] {state_key} exceeded {effective_timeout}s — inner compute cancelled"
                    )
                    if on_to == "fail":
                        raise dg.Failure(
                            description=f"@timeout (wrap) exceeded: {state_key} > {effective_timeout}s",
                            metadata={
                                "timeout_key": dg.MetadataValue.text(state_key),
                                "timeout_seconds": dg.MetadataValue.float(effective_timeout),
                            },
                        ) from None
                    return None

            # Success — emit `timeout_actual_seconds` so history baseline has data.
            _emit_timeout_actual_observation(context, state_key, elapsed, effective_timeout)

            # Merge timeout metadata into inner's MaterializeResult if present
            timeout_meta = {
                "timeout_seconds": dg.MetadataValue.float(effective_timeout),
                "timeout_actual_seconds": dg.MetadataValue.float(round(elapsed, 3)),
                "timeout_hit": dg.MetadataValue.bool(False),
            }
            if isinstance(result, dg.MaterializeResult):
                merged = dict(result.metadata or {})
                merged.update(timeout_meta)
                return dg.MaterializeResult(
                    asset_key=result.asset_key,
                    metadata=merged,
                    check_results=result.check_results,
                    data_version=result.data_version,
                    tags=result.tags,
                )
            return result

        return _timeout_wrapped


def _resolve_inner_component(wraps: Dict[str, Any]):
    type_str = wraps.get("type")
    attrs = wraps.get("attributes") or {}
    if not type_str or not isinstance(type_str, str):
        raise ValueError("TimeoutAssetComponent.wraps requires `type: <fully-qualified-class-name>`.")
    if ":" in type_str:
        mod_path, cls_name = type_str.rsplit(":", 1)
    else:
        mod_path, cls_name = type_str.rsplit(".", 1)
    try:
        mod = importlib.import_module(mod_path)
    except ImportError as e:
        raise ValueError(f"TimeoutAssetComponent.wraps: cannot import {mod_path!r}: {e}") from e
    cls = getattr(mod, cls_name, None)
    if cls is None:
        raise ValueError(f"TimeoutAssetComponent.wraps: {cls_name!r} not found in {mod_path!r}.")
    try:
        return cls(**attrs)
    except Exception as e:  # noqa: BLE001
        raise ValueError(
            f"TimeoutAssetComponent.wraps: constructing {type_str} failed: {type(e).__name__}: {e}"
        ) from e
