"""DynamicFanoutAssetComponent — the asset-lineage sibling of
DynamicFanoutJobComponent.

Same runtime shape as the job version — `discover → .map() → .collect()`
via Dagster's DynamicOut. But instead of producing a `@dg.job`, this
component produces a `@dg.graph_asset` so the fan-out lives in your asset
catalog with proper lineage:

  <upstream_asset_key>  (optional — loaded and passed to discover)
        │
        ▼  @dg.graph_asset  <asset_name>
              <asset>__discover  (@op, DynamicOut)  ← emits N items
                │
                ├── <asset>__process[key1]  ← via .map()  } run in parallel per the
                ├── <asset>__process[key2]  ← via .map()  } run executor's slot count
                └── <asset>__process[keyN]  ← via .map()  }
                │
                <asset>__collect(list_of_results)  ← optional aggregation
        │
        ▼  downstream assets consume the asset's materialized value

Same 3 user-provided callables as the job version:

    discover(upstream=<upstream_value>, **discover_kwargs) → List[item]
    process(item, **process_kwargs)                        → Any   (or process(<item_arg>=item, ...))
    collect(results: List[Any])                            → Any   (optional)

Set `upstream_asset_key` when discovery reads from another Dagster asset —
the graph_asset takes that asset as an @ins param and passes it into
discover via `upstream=<value>`. Leave `upstream_asset_key` unset when
discover fetches items from its own source (a URL list, a queue, a
filesystem scan).

Per-item shell command instead of a Python callable (Airflow's
`BashOperator.partial(...).expand(env=...)` / `.expand(bash_command=...)`): set
`process_command`. It runs once per item with `bash -c`, the item exposed as env vars
(a dict item: one var per key; any item: `ITEM`), and the item's result is the last
non-empty stdout line -- what BashOperator pushes to XCom.

`skip_on_empty: true` mirrors Airflow skipping mapped tasks (and, under the default
trigger rule, everything below them) when the upstream list is empty: no process
steps, no collect step, and the asset is not materialized, so downstream assets skip.

When to reach for this vs DynamicFanoutJobComponent:
  - You want the fan-out to appear in the asset graph (with upstream/
    downstream lineage) → this component.
  - You want a scheduled/on-demand job with no asset semantics → the job
    version.
"""

import inspect
import importlib
import json
import os
import re
import shutil
import subprocess
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, field_validator


def _resolve(callable_path: str):
    module_path, fn_name = callable_path.split(":")
    mod = importlib.import_module(module_path)
    return getattr(mod, fn_name)



def _find_bash() -> str:
    """bash for process_command -- same convention as shell_command_asset: /bin/bash on POSIX
    (Airflow BashOperator's default), Git for Windows' bash on Windows (never System32's WSL
    launcher, which runs inside a Linux distro with a different filesystem and environment)."""
    if os.name != "nt":
        return "/bin/bash" if os.path.exists("/bin/bash") else (shutil.which("bash") or "/bin/bash")
    found = shutil.which("bash")
    system_root = (os.environ.get("SystemRoot") or r"C:\Windows").lower()
    if found and not os.path.abspath(found).lower().startswith(os.path.join(system_root, "system32").lower()):
        return found
    for base in (os.environ.get("ProgramFiles"), os.environ.get("ProgramW6432"), os.environ.get("LOCALAPPDATA")):
        if not base:
            continue
        for rel in (("Git", "bin", "bash.exe"), ("Programs", "Git", "bin", "bash.exe")):
            candidate = os.path.join(base, *rel)
            if os.path.isfile(candidate):
                return candidate
    raise RuntimeError("process_command needs bash; none found (install Git for Windows on Windows).")


def _env_value(value: Any) -> str:
    """Env-var text for an item value: strings verbatim, None empty, everything else JSON
    (true/false, numbers, lists, dicts)."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, default=str)
    except (TypeError, ValueError):
        return str(value)


def _item_env(item: Any) -> Dict[str, str]:
    """Env vars exposing one item: a dict's keys each become a variable (Airflow's
    `.expand(env=[{...}, ...])`); every item is also available whole as ITEM."""
    env: Dict[str, str] = {}
    if isinstance(item, dict):
        for k, v in item.items():
            env[str(k)] = _env_value(v)
    env.setdefault("ITEM", _env_value(item))
    return env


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


# retry_backoff -> dagster Backoff; 'fixed' is backoff=None, which Dagster's calculate_delay()
# turns into the same base delay before every retry.
_RETRY_BACKOFFS = {"exponential": dg.Backoff.EXPONENTIAL, "linear": dg.Backoff.LINEAR, "fixed": None}


# BEGIN connection object (inlined per component; keep copies identical, see tests/test_connection_objects.py)
def _connection_object(context, key):
    """The connection itself, as an asset with a typed parameter gets it. `context.resources.<key>` is the bare client for
    Dagster's own S3, Cloud Storage and BigQuery connections, without `.get_client()`."""
    kept = getattr(context.resources, "original_resource_dict", None) or {}
    return kept[key] if key in kept else getattr(context.resources, key)
# END connection object


class DynamicFanoutAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Generic DynamicOut fan-out AS AN ASSET: discover → map → collect."""

    asset_name: str = Field(description="Name of the emitted @graph_asset.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Defaults to ['fanout', 'transform'].",
    )

    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Optional Dagster asset key to load and pass into the discover "
            "callable as `upstream=<value>`. When None, discover fetches its "
            "items from its own source (URL list, filesystem, queue, etc.)."
        ),
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description=(
            "Optional list of upstream Dagster asset keys as lineage-only "
            "dependencies — declares graph edges without loading data through "
            "the IO manager. Use for assets whose materialization doesn't "
            "write a value to the IO manager (e.g. dbt models writing to "
            "an external warehouse). For value-loading upstreams use "
            "`upstream_asset_key` instead."
        ),
    )

    discover_callable_path: Optional[str] = Field(
        default=None,
        description=(
            "'module:function' that returns an iterable of items. Signature: "
            "discover(upstream=<loaded>, **discover_kwargs) → List[item]. "
            "The upstream kwarg is only passed when upstream_asset_key is set. "
            "Set this OR `items_from`, not both."
        ),
    )
    discover_kwargs: Optional[Dict[str, Any]] = Field(
        default=None, description="Static kwargs passed to discover."
    )
    items_from: Optional[Union[List[Any], str]] = Field(
        default=None,
        description=(
            "Alternative to discover_callable_path when there's no custom discovery logic: "
            "either a literal list of items (used verbatim, known at YAML-authoring time), or "
            "an upstream Dagster asset key (slash-delimited) whose materialized value IS the "
            "items list. A string here is ALWAYS treated as an asset key, never a single "
            "literal item -- wrap a one-item case in a list. Mutually exclusive with "
            "`upstream_asset_key` (set `deps` instead for lineage-only ordering alongside it)."
        ),
    )
    items_from_assets: Optional[Union[List[str], str]] = Field(
        default=None,
        description=(
            "Items from SEVERAL upstream assets, concatenated in the listed order. Each entry "
            "is an asset key (slash-delimited) whose materialized value is a list of items; a "
            "single key works too. A separate field because a list in `items_from` is a literal "
            "items list. Mutually exclusive with `items_from`, `discover_callable_path` and "
            "`upstream_asset_key`."
        ),
    )

    process_callable_path: Optional[str] = Field(
        default=None,
        description=(
            "'module:function' that takes one item and returns a result. Signature: "
            "process(item, **process_kwargs). Set this OR `process_command`."
        ),
    )
    process_command: Optional[str] = Field(
        default=None,
        description=(
            "Shell command run once per item with `bash -c` instead of a Python callable. The item is "
            "exposed as env vars: a dict item sets one variable per key (values that aren't strings are "
            "JSON), and every item is also `ITEM` (so `process_command: 'eval \"$ITEM\"'` runs each item as "
            "a command). The item's result is the last non-empty stdout line (None if no output). A "
            "nonzero exit fails that item's step. Bash is /bin/bash on POSIX, Git Bash on Windows (same "
            "as shell_command_asset). Mutually exclusive with `process_callable_path`."
        ),
    )
    process_env: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Only with process_command: extra static env vars for every item's command, layered over the "
            "worker's environment (item vars win on a name clash)."
        ),
    )
    process_cwd: Optional[str] = Field(
        default=None,
        description="Only with process_command: working directory for the command. Unset: the worker's current directory.",
    )
    skip_on_exit_code: Optional[int] = Field(
        default=None,
        description=(
            "Only with process_command: exit code that skips that item instead of failing it (e.g. 99). "
            "A skipped item yields no result, so it is left out of the collected list; if every item "
            "skips, collect is skipped and the asset is not materialized."
        ),
    )
    process_kwargs: Optional[Dict[str, Any]] = Field(
        default=None, description="Static kwargs merged into each process call."
    )

    collect_callable_path: Optional[str] = Field(
        default=None,
        description=(
            "Optional 'module:function' that takes the list of process results "
            "and returns the asset's final value. If omitted, the asset "
            "materializes as the raw list of process results."
        ),
    )

    resources: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Shared connections for the callables: {argument: resource key}, e.g. {slack: slack_resource}. Each of the "
            "discover, process and collect functions gets the ones it has a parameter for, as the resource object, so "
            "they need no address or password of their own."
        ),
    )

    mapping_key_field: Optional[str] = Field(
        default=None,
        description=(
            "If items are dicts, use this field as the DynamicOutput "
            "mapping_key so per-item retries are stable across runs. None → "
            "the loop index is used (stable within a run, not across)."
        ),
    )

    max_concurrent_tag_value: Optional[str] = Field(
        default=None,
        description=(
            "If set, applies `dagster/concurrency_key=<value>` to the process "
            "op so an instance-level concurrency limit governs fan-out "
            "parallelism."
        ),
    )

    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool for the per-item process op (a fixed number "
            "of slots shared by every op using the same pool name). The slot count is deployment "
            "configuration (`dagster instance concurrency set <pool> <n>`, dagster.yaml's "
            "concurrency: pools:, or the Dagster+ UI). Preferred over `max_concurrent_tag_value`; "
            "both may be set."
        ),
    )

    item_arg: Optional[str] = Field(
        default=None,
        description=(
            "Pass each item to the process callable as this keyword argument instead of as the "
            "first positional argument, e.g. 'guest' calls process(guest=item, "
            "**process_kwargs)."
        ),
    )

    retry_max_retries: Optional[int] = Field(default=None, description="Per-item retry max.")
    retry_delay_seconds: Optional[int] = Field(default=None)
    retry_backoff: str = Field(
        default="exponential",
        description=(
            "Per-item retry backoff: 'exponential' (default), 'linear', or 'fixed' (the same "
            "retry_delay_seconds before every retry). Any other value is rejected at load "
            "time."
        ),
    )

    @field_validator("retry_backoff", mode="before")
    @classmethod
    def _validate_retry_backoff(cls, v):
        name = "exponential" if v is None else str(v).strip().lower()
        if name not in _RETRY_BACKOFFS:
            raise ValueError(
                f"retry_backoff must be one of {sorted(_RETRY_BACKOFFS)}, got {v!r}."
            )
        return name

    fail_on_empty: bool = Field(
        default=False, description="Fail the graph if discover returns no items."
    )
    skip_on_empty: bool = Field(
        default=False,
        description=(
            "When the items list is empty, skip instead of materializing an empty result. No process "
            "steps and no collect step run, the asset is not materialized (Dagster's skipped state), "
            "and downstream assets are skipped too. Default false: an empty list materializes as [] "
            "(or collect([])). Mutually exclusive with `fail_on_empty`."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps', 'items_from_assets'), csv=(), tags=('tags', 'process_env'))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _validate_items_source(self):
        has_discover = bool(self.discover_callable_path)
        has_items = self.items_from is not None
        has_items_assets = bool(self.items_from_assets)
        if sum([has_discover, has_items, has_items_assets]) > 1:
            raise ValueError(
                "DynamicFanoutAssetComponent: set only one of discover_callable_path, items_from, "
                "items_from_assets, not both."
            )
        if not (has_discover or has_items or has_items_assets):
            raise ValueError("DynamicFanoutAssetComponent: set discover_callable_path or items_from (or items_from_assets).")
        if has_items_assets and self.upstream_asset_key:
            raise ValueError(
                "DynamicFanoutAssetComponent: items_from_assets and upstream_asset_key are both set -- "
                "list every items source in items_from_assets (use `deps` for lineage-only ordering)."
            )
        if self.fail_on_empty and self.skip_on_empty:
            raise ValueError(
                "DynamicFanoutAssetComponent: fail_on_empty and skip_on_empty are both true -- an empty "
                "items list can either fail the run or skip the asset, not both. Set one."
            )
        if bool(self.process_callable_path) == bool(self.process_command):
            raise ValueError(
                "DynamicFanoutAssetComponent: set exactly one of process_callable_path (a Python callable) "
                "or process_command (a per-item shell command)."
            )
        if not self.process_command:
            for name in ("process_env", "process_cwd", "skip_on_exit_code"):
                if getattr(self, name) is not None:
                    raise ValueError(f"DynamicFanoutAssetComponent: {name} only applies with process_command.")
        elif self.process_kwargs or self.item_arg:
            raise ValueError(
                "DynamicFanoutAssetComponent: process_kwargs and item_arg are for process_callable_path; "
                "with process_command use process_env (static env vars) -- the item is passed as env vars."
            )
        if isinstance(self.items_from, str) and self.upstream_asset_key:
            raise ValueError(
                "DynamicFanoutAssetComponent: items_from (asset key) and upstream_asset_key are "
                "both set -- redundant/ambiguous. Use `deps` for lineage-only ordering alongside "
                "items_from instead."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dynamic Fanout Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        retry = None
        if self.retry_max_retries is not None:
            retry = dg.RetryPolicy(
                max_retries=self.retry_max_retries,
                delay=self.retry_delay_seconds or 1,
                backoff=_RETRY_BACKOFFS[self.retry_backoff],
            )
        op_tags = {"dagster/concurrency_key": self.max_concurrent_tag_value} if self.max_concurrent_tag_value else None

        # ─── Ops ───────────────────────────────────────────────────────────
        # discover takes optional Nothing-typed ordering ins:
        #   - `upstream` (if upstream_asset_key set) — value is loaded in-op
        #     via load_asset_value; the input itself is Nothing for ordering.
        #   - `_dep_N` for each lineage-only dep (deps field) — pure ordering.
        _upstream_key = self.upstream_asset_key
        _items_literal = self.items_from if isinstance(self.items_from, list) else None
        _items_asset_key = self.items_from if isinstance(self.items_from, str) else None
        # Whichever of upstream_asset_key / items_from(asset key) is in play (mutually
        # exclusive per _validate_items_source) -- the single source the graph_asset's
        # `upstream` @ins loads and `_discover` reads via load_asset_value.
        _upstream_source_key = _upstream_key or _items_asset_key
        _dep_names: List[str] = [f"_dep_{i}" for i, _ in enumerate(self.deps or [])]
        # items_from_assets: several value sources, concatenated in order (XComArg.concat()).
        _items_asset_keys: List[str] = (
            [self.items_from_assets] if isinstance(self.items_from_assets, str) else list(self.items_from_assets or [])
        )
        _items_in_names: List[str] = [f"_items_{i}" for i, _ in enumerate(_items_asset_keys)]

        _discover_ins: Dict[str, Any] = {}
        if _upstream_source_key:
            _discover_ins["upstream"] = dg.In(dg.Nothing)
        for n in _items_in_names:
            _discover_ins[n] = dg.In(dg.Nothing)
        for n in _dep_names:
            _discover_ins[n] = dg.In(dg.Nothing)

        def _get_items(context) -> list:
            if _items_literal is not None:
                return list(_items_literal)
            if _items_asset_key is not None:
                val = context.op_execution_context.load_asset_value(dg.AssetKey.from_user_string(_items_asset_key))
                return list(val)
            if _items_asset_keys:
                combined: list = []
                for key in _items_asset_keys:
                    val = context.op_execution_context.load_asset_value(dg.AssetKey.from_user_string(key))
                    if val is None:
                        continue
                    if isinstance(val, (str, bytes, dict)) or not hasattr(val, "__iter__"):
                        raise TypeError(
                            f"items_from_assets: {key!r} materialized a {type(val).__name__}, not a list of items."
                        )
                    combined.extend(val)
                return combined
            fn = _resolve(_self.discover_callable_path)
            if _upstream_key:
                upstream_val = context.op_execution_context.load_asset_value(dg.AssetKey.from_user_string(_upstream_key))
                return list(fn(upstream=upstream_val, **(_self.discover_kwargs or {}), **_connections(context, fn)))
            return list(fn(**(_self.discover_kwargs or {}), **_connections(context, fn)))

        _resource_keys = set((self.resources or {}).values())

        def _connections(context, fn):
            """The connections this function has a parameter for."""
            wanted = inspect.signature(fn).parameters
            rest = any(p.kind is p.VAR_KEYWORD for p in wanted.values())
            return {name: _connection_object(context, key) for name, key in (_self.resources or {}).items() if rest or name in wanted}

        _skip_on_empty = self.skip_on_empty
        # skip_on_empty: discover gets a second, optional Nothing output that collect depends on.
        # Not yielding it when there are no items skips collect (and so the asset) entirely.
        _discover_out: Any = (
            {"result": dg.DynamicOut(), "nonempty": dg.Out(dg.Nothing, is_required=False)}
            if _skip_on_empty else dg.DynamicOut()
        )

        # Op names are prefixed with the (sanitized) asset name: Dagster requires node
        # definition names to be unique across a code location, so two instances with
        # fixed names ("_discover"/"process"/"collect") clashed in the implicit asset job.
        _op_prefix = re.sub(r"[^A-Za-z0-9_]", "_", self.asset_name) or "fanout"

        @dg.op(name=f"{_op_prefix}__discover", out=_discover_out, ins=_discover_ins, required_resource_keys=_resource_keys)
        def _discover(context, **_ignored):
            items = _get_items(context)
            source = (
                "items_from" if (_items_literal is not None or _items_asset_key is not None)
                else f"items_from_assets {_items_asset_keys}" if _items_asset_keys
                else _self.discover_callable_path
            )
            context.log.info(f"discovered {len(items)} item(s) via {source}")
            if not items and _self.fail_on_empty:
                raise Exception("discover returned no items and fail_on_empty=True")
            if not items and _skip_on_empty:
                context.log.info("no items and skip_on_empty=True -- skipping process, collect and the asset")
            for i, item in enumerate(items):
                if _self.mapping_key_field and isinstance(item, dict) and _self.mapping_key_field in item:
                    key = str(item[_self.mapping_key_field])
                else:
                    key = str(i)
                yield dg.DynamicOutput(item, mapping_key=key, output_name="result")
            if items and _skip_on_empty:
                yield dg.Output(None, output_name="nonempty")

        def _run_command(context, item):
            env = dict(os.environ)
            env.update({str(k): str(v) for k, v in (_self.process_env or {}).items()})
            env.update(_item_env(item))
            proc = subprocess.run(
                [_find_bash(), "-c", _self.process_command],
                env=env, cwd=_self.process_cwd, capture_output=True, text=True,
                encoding="utf-8", errors="replace",
            )
            for line in (proc.stdout or "").splitlines()[-50:]:
                context.log.info(line)
            if proc.stderr and proc.stderr.strip():
                context.log.info("stderr: " + proc.stderr.strip()[-2000:])
            return proc

        _item_out = dg.Out(is_required=False) if self.skip_on_exit_code is not None else dg.Out()

        @dg.op(retry_policy=retry, tags=op_tags, name=f"{_op_prefix}__process", pool=self.pool, out=_item_out, required_resource_keys=_resource_keys)
        def _process(context, item):
            if _self.process_command:
                proc = _run_command(context, item)
                if _self.skip_on_exit_code is not None and proc.returncode == _self.skip_on_exit_code:
                    context.log.info(f"exit code {proc.returncode} == skip_on_exit_code -- item skipped")
                    return  # optional output not yielded: this item is left out of collect
                if proc.returncode != 0:
                    raise dg.Failure(
                        description=f"process_command exited {proc.returncode} for item {str(item)[:200]}",
                        metadata={"exit_code": proc.returncode, "stderr": (proc.stderr or "")[-2000:]},
                    )
                lines = [ln for ln in (proc.stdout or "").splitlines() if ln.strip()]
                result = lines[-1].rstrip() if lines else None
            else:
                fn = _resolve(_self.process_callable_path)
                extra = {**(_self.process_kwargs or {}), **_connections(context, fn)}
                result = fn(**{_self.item_arg: item}, **extra) if _self.item_arg else fn(item, **extra)
            context.log.info(f"processed → {str(result)[:200]}")
            yield dg.Output(result)

        _collect_ins = {"nonempty": dg.In(dg.Nothing)} if _skip_on_empty else {}
        _collect_out = dg.Out(is_required=False) if (_skip_on_empty or self.skip_on_exit_code is not None) else dg.Out()

        @dg.op(name=f"{_op_prefix}__collect", ins=_collect_ins, out=_collect_out, required_resource_keys=_resource_keys)
        def _collect(context, results: list):
            if _self.collect_callable_path:
                fn = _resolve(_self.collect_callable_path)
                final = fn(results, **_connections(context, fn))
                context.log.info(f"collected {len(results)} result(s)")
                yield dg.Output(final)
                return
            yield dg.Output(list(results))

        # ─── Kinds / tags ─────────────────────────────────────────────────
        _kinds = set(self.kinds or []) | {"fanout", "transform"}
        _tags = dict(self.tags or {})
        for k in _kinds:
            _tags[f"dagster/kind/{k}"] = ""

        # ─── The graph_asset ───────────────────────────────────────────────
        _asset_kwargs: Dict[str, Any] = dict(
            name=self.asset_name,
            group_name=self.group_name,
            description=self.description or f"Dynamic fan-out asset: {self.asset_name}",
            owners=list(self.owners or []),
            tags=_tags,
        )
        _ins: Dict[str, Any] = {}
        if _upstream_source_key:
            _ins["upstream"] = dg.AssetIn(key=dg.AssetKey.from_user_string(_upstream_source_key))
        # Lineage-only deps: declared as Nothing-typed AssetIns so Dagster wires
        # the graph edge but the IO manager is never asked to load a value.
        # Used when the upstream asset writes to an external store (dbt models
        # in DuckDB, external warehouses, etc.) instead of the IO manager.
        for name, key in zip(_items_in_names, _items_asset_keys):
            _ins[name] = dg.AssetIn(key=dg.AssetKey.from_user_string(key))
        _dep_names: List[str] = []
        for i, d in enumerate(self.deps or []):
            name = f"_dep_{i}"
            _ins[name] = dg.AssetIn(key=dg.AssetKey.from_user_string(d), dagster_type=dg.Nothing)
            _dep_names.append(name)
        if _ins:
            _asset_kwargs["ins"] = _ins

        # Build graph function whose signature matches @graph_asset's declared
        # ins (upstream first if set, then one param per Nothing-typed dep).
        # Each parameter is routed into _discover as its Nothing-typed input.
        def _wire(discovered):
            # discover → .map(process) → .collect() → collect; with skip_on_empty, collect also
            # waits on discover's optional `nonempty` output, so an empty list skips it.
            if _skip_on_empty:
                items, nonempty = discovered
                return _collect(items.map(_process).collect(), nonempty=nonempty)
            return _collect(discovered.map(_process).collect())

        params = (["upstream"] if _upstream_source_key else []) + _items_in_names + _dep_names
        if params:
            arglist = ", ".join(params)
            discover_kwargs_pass = ", ".join(f"{n}={n}" for n in params)
            src = (
                f"def _fanout_graph_asset({arglist}):\n"
                f"    return _wire(_discover({discover_kwargs_pass}))\n"
            )
            ns: Dict[str, Any] = {"_discover": _discover, "_wire": _wire}
            exec(src, ns)
            _fanout_graph_asset = dg.graph_asset(**_asset_kwargs)(ns["_fanout_graph_asset"])
        else:
            @dg.graph_asset(**_asset_kwargs)
            def _fanout_graph_asset():
                return _wire(_discover())

        return dg.Definitions(assets=[_fanout_graph_asset])
