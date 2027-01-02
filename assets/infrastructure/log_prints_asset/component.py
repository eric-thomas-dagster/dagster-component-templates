"""LogPrintsAssetComponent + `@log_prints` — capture print() into Dagster logs.

Stolen from Prefect's `@flow(log_prints=True)`. Redirects `print()` and
`sys.stdout.write()` calls inside the compute function to
`context.log.info` (with optional level routing via `INFO:` / `WARN:` /
`ERROR:` / `DEBUG:` line prefixes), so print-heavy scripts land in the
Dagster event log naturally without rewriting them. Optionally also
captures `sys.stderr`.

## Why this belongs in Dagster

Every captured print line becomes a real Dagster log event — searchable
by run_id, visible in the UI's log panel, respected by the run monitor.
No monkey-patching Dagster; just a stdout redirect scoped to one
compute call.

## What it fixes

- **Porting old scripts** — legacy Python often uses `print()` for
  visibility. `@log_prints` makes them Dagster-native without a rewrite.
- **Third-party libraries that print** — pandas warnings, requests
  redirects, tqdm progress bars — captured instead of going to stderr.

## Two shapes

- **`LogPrintsAssetComponent`** (YAML)
- **`@log_prints` decorator** (Python)

## Behavior

- Wraps compute with `contextlib.redirect_stdout(sink)` (and
  `contextlib.redirect_stderr(sink_err)` when `capture_stderr=True`).
- Each line written to stdout is emitted as `context.log.info(...)`.
  When `route_levels=True` (default), a leading `INFO:` / `WARN:` /
  `WARNING:` / `ERROR:` / `DEBUG:` prefix routes to the matching
  `context.log.<level>()` — case-insensitive, colon-terminated.
- Stderr lines default to `context.log.warning(...)` (or level-routed
  when `route_levels=True`).
- Empty lines are skipped.
- Original stdout/stderr are restored after compute (success or fail).

## Composes with

- **All other decorators** — `@log_prints` is orthogonal.
"""

import contextlib
import functools
import importlib
import io
import re
import sys
from typing import Any, Callable, Dict, List, Optional

import dagster as dg
from pydantic import Field


_LEVEL_PREFIX_RE = re.compile(
    r"^\s*(INFO|WARN|WARNING|ERROR|DEBUG)\s*:\s*(.*)$",
    re.IGNORECASE,
)

_LEVEL_METHOD = {
    "INFO": "info",
    "WARN": "warning",
    "WARNING": "warning",
    "ERROR": "error",
    "DEBUG": "debug",
}


class _LogPrintSink(io.TextIOBase):
    """Buffer + flush-on-newline sink that routes lines to `context.log.<level>`.

    Args:
        context: Dagster execution context (must expose `.log`).
        prefix: Prepended to every emitted line.
        route_levels: If True, parse leading `INFO:` / `WARN:` / `WARNING:` /
            `ERROR:` / `DEBUG:` prefix on each line and dispatch to the
            matching `context.log.<level>` (falling back to `default_level`).
        default_level: Log method name used when no level prefix matches.
            Defaults to `"info"` (stdout). Set to `"warning"` for stderr sinks.
    """

    def __init__(
        self,
        context: Any,
        prefix: str = "",
        *,
        route_levels: bool = True,
        default_level: str = "info",
    ):
        self._context = context
        self._prefix = prefix
        self._buffer = ""
        self._route_levels = route_levels
        self._default_level = default_level

    def write(self, s: str) -> int:  # type: ignore[override]
        if not s:
            return 0
        self._buffer += s
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            self._flush_line(line)
        return len(s)

    def flush(self) -> None:  # type: ignore[override]
        if self._buffer:
            self._flush_line(self._buffer)
            self._buffer = ""

    def _flush_line(self, line: str) -> None:
        line = line.rstrip()
        if not line:
            return
        level = self._default_level
        message = line
        if self._route_levels:
            m = _LEVEL_PREFIX_RE.match(line)
            if m:
                level = _LEVEL_METHOD[m.group(1).upper()]
                message = m.group(2)
        try:
            log_method = getattr(self._context.log, level, None) or self._context.log.info
            log_method(f"{self._prefix}{message}")
        except Exception:  # noqa: BLE001
            pass


def log_prints(
    *,
    prefix: str = "[print] ",
    route_levels: bool = True,
    capture_stderr: bool = False,
) -> Callable:
    """Redirect `print()` inside the decorated compute to `context.log.<level>`.

    ```python
    @dg.asset
    @log_prints()
    def porting_script(context):
        print("Starting job")            # -> context.log.info
        print("WARN: throttled")         # -> context.log.warning (when route_levels=True)
        print("ERROR: timeout")          # -> context.log.error
        return build()
    ```

    All `print()` output (and anything else that goes to `sys.stdout`)
    gets captured line-by-line and emitted as Dagster log events, so
    they show up in the run's log panel + are searchable across runs.

    Args:
        prefix: Prepended to every emitted line.
        route_levels: If True (default), lines that start with
            `INFO:` / `WARN:` / `WARNING:` / `ERROR:` / `DEBUG:` route to
            the matching `context.log.<level>()`; all other lines default
            to `.info` (stdout) / `.warning` (stderr).
        capture_stderr: If True, ALSO redirect `sys.stderr` into
            `context.log`. Stderr lines default to `.warning` (or level
            routed when `route_levels=True`). Default False.

    Original stdout/stderr are restored on completion (success or failure).
    """
    def _decorator(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def _wrapped(*args, **kwargs):
            context = None
            if args and hasattr(args[0], "log"):
                context = args[0]
            elif "context" in kwargs and hasattr(kwargs["context"], "log"):
                context = kwargs["context"]
            if context is None:
                raise RuntimeError("@log_prints requires a Dagster context.")
            sink_out = _LogPrintSink(
                context, prefix, route_levels=route_levels, default_level="info"
            )
            stack = contextlib.ExitStack()
            stack.enter_context(contextlib.redirect_stdout(sink_out))
            sink_err = None
            if capture_stderr:
                sink_err = _LogPrintSink(
                    context, prefix, route_levels=route_levels, default_level="warning"
                )
                stack.enter_context(contextlib.redirect_stderr(sink_err))
            with stack:
                try:
                    return fn(*args, **kwargs)
                finally:
                    sink_out.flush()
                    if sink_err is not None:
                        sink_err.flush()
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


class LogPrintsAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """YAML shape of `@log_prints`. Two authoring modes:

    1. **Define a new asset from scratch** (original shape): supply
       `asset_name` + `compute: {kind: python, python: 'mod:fn'}`. Builds
       a single asset with `print()` calls captured to context.log.info.

    2. **Wrap an existing DCC component** (composability): supply
       `wraps: {type: <component_class>, attributes: {...}}`. The inner
       component's assets are materialized as they would normally, with
       stdout of each compute redirected to context.log.info. Preserves
       inner asset partitions, deps, resources, kinds, tags, group,
       description. Direct YAML analog of `@log_prints @dg.asset` in Python.

    `wraps:` and `compute:` are mutually exclusive.
    """

    asset_name: Optional[str] = Field(
        default=None,
        description="Dagster asset name. Required when NOT using `wraps:` (inherited from inner in wraps mode).",
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None)
    compute: Optional[Dict[str, Any]] = Field(
        default=None,
        description="`{kind: python, python: 'mod:fn'}`. Any return type. Mutually exclusive with `wraps`.",
    )
    wraps: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Wrap another DCC component's assets with stdout-to-context.log capture "
            "instead of defining new compute. Shape: `{type: 'dagster_community_components.<Component>', "
            "attributes: {...}}`. Mutually exclusive with `compute`."
        ),
    )
    prefix: str = Field(
        default="[print] ",
        description="Optional prefix prepended to every captured line before it lands in the log.",
    )
    route_levels: bool = Field(
        default=True,
        description=(
            "If True (default), captured lines starting with `INFO:` / `WARN:` / "
            "`WARNING:` / `ERROR:` / `DEBUG:` route to `context.log.<level>()`. "
            "Case-insensitive; the prefix is stripped from the emitted message. "
            "Unmatched lines fall back to `.info` for stdout and `.warning` for stderr."
        ),
    )
    capture_stderr: bool = Field(
        default=False,
        description=(
            "If True, also redirect `sys.stderr` into `context.log`. Stderr lines "
            "default to `context.log.warning` (or level-routed when `route_levels=True`). "
            "Default False (stdout only)."
        ),
    )

    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None, description="Default: ['python', 'logging'].")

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
        return ComponentFormConfig(label="Log Prints Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Route: wraps-an-inner-component  vs  builds-own-asset
        if self.wraps is not None:
            if self.compute is not None:
                raise ValueError("LogPrintsAssetComponent: `wraps:` and `compute:` are mutually exclusive.")
            return self._build_wrapped(context)
        if self.compute is None:
            raise ValueError("LogPrintsAssetComponent: supply either `compute` (build new asset) or `wraps` (wrap existing component).")
        if not self.asset_name:
            raise ValueError("LogPrintsAssetComponent: `asset_name` required when using `compute:`.")

        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        compute = dict(self.compute)
        prefix = self.prefix
        route_levels = self.route_levels
        capture_stderr = self.capture_stderr

        kinds_set = set(self.kinds or []) | {"python", "logging"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        ins = {}
        if upstream_asset_key:
            ins["upstream"] = dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_asset_key))

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or f"Print-capturing asset {asset_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            ins=ins,
        )
        def _asset(context: dg.AssetExecutionContext, **kwargs):
            kind = (compute.get("kind") or "python").lower()
            if kind != "python":
                raise ValueError(f"LogPrintsAssetComponent supports compute.kind=python only; got {kind!r}")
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

            sink_out = _LogPrintSink(
                context, prefix, route_levels=route_levels, default_level="info"
            )
            stack = contextlib.ExitStack()
            stack.enter_context(contextlib.redirect_stdout(sink_out))
            sink_err = None
            if capture_stderr:
                sink_err = _LogPrintSink(
                    context, prefix, route_levels=route_levels, default_level="warning"
                )
                stack.enter_context(contextlib.redirect_stderr(sink_err))
            with stack:
                try:
                    if n_positional == 0:
                        _ = fn()
                    elif n_positional == 1:
                        _ = fn(context)
                    else:
                        _ = fn(context, kwargs.get("upstream"))
                finally:
                    sink_out.flush()
                    if sink_err is not None:
                        sink_err.flush()

            return dg.MaterializeResult(
                metadata={
                    "log_prints_prefix": dg.MetadataValue.text(prefix),
                    "log_prints_route_levels": dg.MetadataValue.bool(route_levels),
                    "log_prints_capture_stderr": dg.MetadataValue.bool(capture_stderr),
                }
            )

        return dg.Definitions(assets=[_asset])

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

        prefix = self.prefix
        route_levels = self.route_levels
        capture_stderr = self.capture_stderr

        inner_kinds = set(getattr(spec, "kinds", None) or []) if spec else set()
        merged_kinds = inner_kinds | set(self.kinds or []) | {"logging"}
        inner_tags = dict(getattr(spec, "tags", None) or {}) if spec else {}
        merged_tags = {**inner_tags, **(self.tags or {})}
        merged_owners = list((spec.owners if spec else []) or []) + (self.owners or [])
        inner_description = (spec.description if spec else None) or f"Log-prints-wrapped {key.to_user_string()}"
        merged_description = (
            f"{inner_description}  "
            f"[log_prints: prefix={prefix!r}, route_levels={route_levels}, "
            f"capture_stderr={capture_stderr}]"
        )
        inner_deps = list(spec.deps) if (spec and getattr(spec, "deps", None)) else []

        @dg.asset(
            key=key,
            partitions_def=asset_def.partitions_def,
            deps=inner_deps,
            group_name=(spec.group_name if spec else None),
            kinds=merged_kinds,
            tags=merged_tags,
            owners=merged_owners,
            description=merged_description,
            metadata=(dict(spec.metadata) if (spec and spec.metadata) else {}),
            code_version=(spec.code_version if spec else None),
        )
        def _log_prints_wrapped(context: dg.AssetExecutionContext, **kwargs):
            sink_out = _LogPrintSink(
                context, prefix, route_levels=route_levels, default_level="info"
            )
            stack = contextlib.ExitStack()
            stack.enter_context(contextlib.redirect_stdout(sink_out))
            sink_err = None
            if capture_stderr:
                sink_err = _LogPrintSink(
                    context, prefix, route_levels=route_levels, default_level="warning"
                )
                stack.enter_context(contextlib.redirect_stderr(sink_err))
            with stack:
                try:
                    result = inner_compute(context, **kwargs)
                finally:
                    sink_out.flush()
                    if sink_err is not None:
                        sink_err.flush()

            passthrough_meta = {
                "log_prints_prefix": dg.MetadataValue.text(prefix),
                "log_prints_route_levels": dg.MetadataValue.bool(route_levels),
                "log_prints_capture_stderr": dg.MetadataValue.bool(capture_stderr),
            }
            if isinstance(result, dg.MaterializeResult):
                merged = dict(result.metadata or {})
                merged.update(passthrough_meta)
                return dg.MaterializeResult(
                    asset_key=result.asset_key,
                    metadata=merged,
                    check_results=result.check_results,
                    data_version=result.data_version,
                    tags=result.tags,
                )
            return result

        return _log_prints_wrapped


def _resolve_inner_component(wraps: Dict[str, Any]):
    """Resolve `{type: '...', attributes: {...}}` → instantiated component."""
    type_str = wraps.get("type")
    attrs = wraps.get("attributes") or {}
    if not type_str or not isinstance(type_str, str):
        raise ValueError("LogPrintsAssetComponent.wraps requires `type: <fully-qualified-class-name>`.")
    if ":" in type_str:
        mod_path, cls_name = type_str.rsplit(":", 1)
    else:
        mod_path, cls_name = type_str.rsplit(".", 1)
    try:
        mod = importlib.import_module(mod_path)
    except ImportError as e:
        raise ValueError(f"LogPrintsAssetComponent.wraps: cannot import {mod_path!r}: {e}") from e
    cls = getattr(mod, cls_name, None)
    if cls is None:
        raise ValueError(f"LogPrintsAssetComponent.wraps: {cls_name!r} not found in {mod_path!r}.")
    try:
        return cls(**attrs)
    except Exception as e:  # noqa: BLE001
        raise ValueError(
            f"LogPrintsAssetComponent.wraps: constructing {type_str} failed: {type(e).__name__}: {e}"
        ) from e
