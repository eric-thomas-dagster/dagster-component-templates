"""LoopGateAssetComponent -- DEPRECATED: use `python_asset` with `callable_path` and `loop_max_iterations`.

Kept so existing defs.yaml files keep loading. `build_defs` warns (DeprecationWarning) and builds
the asset with `PythonAssetComponent` (assets/infrastructure/python_asset, loaded from the sibling
file), mapping the fields one to one:

    callable_path               -> callable_path
    until_callable_path         -> loop_until_callable_path
    max_iterations              -> loop_max_iterations
    feedback_mode: true         -> loop_mode: feedback
    feedback_input / feedback_iteration_output / feedback_output / feedback_on_max_iterations
                                -> loop_feedback_input / loop_feedback_iteration_output /
                                   loop_feedback_output / loop_on_max_iterations
    asset_key                   -> asset_name
    everything else (args, kwargs, inputs, deps, group_name, description, owners, asset_tags,
    kinds, retry_policy_*, pool, timeout_seconds) keeps its name.

The loop runs in-process inside one step: the body callable is called up to `max_iterations`
times; `until_callable_path`, called as until(loop=LoopState) after each iteration, returns bool
or (stop, reason). A retry (retry_policy_*) re-runs the whole loop from its first iteration.
"""
import warnings
from typing import Any, Dict, List, Literal, Optional, Union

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


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


def _python_asset_module():
    """assets/infrastructure/python_asset/component.py, the component this one delegates to.
    Loaded from the sibling file (so the two always match), else from the installed package."""
    import importlib
    import importlib.util
    import pathlib
    import sys

    name = "_dagster_community_python_asset_for_loop_gate"
    cached = sys.modules.get(name)
    if cached is not None:
        return cached
    path = pathlib.Path(__file__).resolve().parents[1] / "python_asset" / "component.py"
    if path.is_file():
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        try:
            spec.loader.exec_module(mod)
        except BaseException:
            sys.modules.pop(name, None)
            raise
        return mod
    try:
        return importlib.import_module("dagster_community_components.assets.infrastructure.python_asset.component")
    except ImportError as exc:
        raise ImportError(
            "loop_gate_asset uses assets/infrastructure/python_asset/component.py from Eric's component library at the same relative path "
            "(the library's folder layout) -- or pip install dagster-community-components."
        ) from exc


class LoopGateAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use `python_asset` with `callable_path` and `loop_max_iterations` (see the module
    docstring for the field mapping). Repeat a callable until a condition is met, as one asset."""

    asset_key: str = Field(description="The asset's key, slash-delimited.")
    callable_path: str = Field(description="'module.path:function_name'. The loop body -- called once per iteration with `args`, `kwargs` and each `inputs` value under its own name (python_asset's callable_path binding).")
    until_callable_path: Optional[str] = Field(
        default=None,
        description="'module.path:function_name'. Called as until_fn(loop=LoopState(...)) after every iteration. Must return bool or (stop: bool, reason). Omit for a fixed-count loop (runs max_iterations times, always succeeds).",
    )
    max_iterations: int = Field(description="Maximum number of times the body runs. Required.")
    args: Optional[List[Any]] = Field(default=None, description="Static positional arguments passed to the body callable on every iteration.")
    kwargs: Optional[Dict[str, Any]] = Field(default=None, description="Static keyword arguments passed to the body callable on every iteration.")
    inputs: Optional[Dict[str, str]] = Field(
        default=None,
        description="{name: upstream_asset_key}. Each entry's value is loaded via the IO manager (once, before the loop starts) and bound to a parameter of that name if the body callable's signature declares one (or takes **kwargs).",
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys -- no value loaded (use `inputs` to load a value).")

    feedback_mode: bool = Field(
        default=False,
        description=(
            "Iterative-macro mode (feedback loop). The starting DataFrame is the `feedback_input` "
            "upstream; each iteration the body callable receives the current frame (bound to "
            "the parameter named like that input; `iteration_number`, 0-based, "
            "is passed too if declared) and returns either "
            "(iteration_df, output_df) or a dict of named DataFrames, one of them named "
            "`feedback_iteration_output`. The iteration frame is fed back as the next input "
            "until it is empty (or None) or max_iterations is hit; every other output is "
            "unioned across iterations. Not combinable with until_callable_path. Default "
            "false: the body is repeated with the same inputs."
        ),
    )
    feedback_input: Optional[str] = Field(
        default=None,
        description=(
            "feedback_mode: name of the `inputs` entry that holds the starting frame and "
            "receives the fed-back iteration frame. May be omitted when `inputs` has one entry."
        ),
    )
    feedback_iteration_output: str = Field(
        default="iteration",
        description="feedback_mode with dict returns: the key of the output fed back as the next input.",
    )
    feedback_output: Optional[str] = Field(
        default=None,
        description=(
            "feedback_mode with dict returns: the unioned output the asset returns. Unset: "
            "the only non-iteration output as a DataFrame, or a dict {name: unioned "
            "DataFrame} when there are several. Ignored for tuple returns."
        ),
    )
    feedback_on_max_iterations: Literal["warn", "fail", "append_remaining"] = Field(
        default="warn",
        description=(
            "feedback_mode: what happens when max_iterations is reached with rows still in "
            "the iteration frame: warn (log a warning, "
            "drop them), fail (fail the run), append_remaining (union them into the "
            "returned output)."
        ),
    )

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Retries the WHOLE loop from its first iteration.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed "
            "number of slots shared across every asset/op using the same pool name). The "
            "pool's own slot count is configured at the deployment level (dagster.yaml's "
            "concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Fail this step if the WHOLE loop (every iteration, not just one) hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying call may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_fields(self):
        if self.max_iterations < 1:
            raise ValueError("LoopGateAssetComponent: max_iterations must be >= 1.")
        for name in (self.inputs or {}):
            if not name.isidentifier():
                raise ValueError(f"LoopGateAssetComponent: inputs key {name!r} must be a valid Python identifier.")
        if self.feedback_mode:
            if self.until_callable_path:
                raise ValueError("LoopGateAssetComponent: feedback_mode stops on an empty iteration frame; drop until_callable_path.")
            names = list(self.inputs or {})
            if self.feedback_input is None:
                if len(names) != 1:
                    raise ValueError("LoopGateAssetComponent: feedback_mode needs feedback_input naming one of `inputs` (the starting frame).")
            elif self.feedback_input not in names:
                raise ValueError(f"LoopGateAssetComponent: feedback_input {self.feedback_input!r} is not a key of `inputs` {names}.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Loop Gate Asset", editable=True)

    def to_python_asset_attributes(self) -> Dict[str, Any]:
        """The equivalent `python_asset` attributes."""
        attrs: Dict[str, Any] = {
            "asset_name": self.asset_key,
            "callable_path": self.callable_path,
            "args": self.args,
            "kwargs": self.kwargs,
            "inputs": self.inputs,
            "deps": self.deps,
            "loop_max_iterations": self.max_iterations,
            "loop_until_callable_path": self.until_callable_path,
            "group_name": self.group_name,
            "description": self.description,
            "owners": self.owners,
            "asset_tags": self.asset_tags,
            "kinds": self.kinds,
            "retry_policy_max_retries": self.retry_policy_max_retries,
            "retry_policy_delay_seconds": self.retry_policy_delay_seconds,
            "retry_policy_backoff": self.retry_policy_backoff,
            "pool": self.pool,
            "timeout_seconds": self.timeout_seconds,
        }
        if self.feedback_mode:
            attrs.update({
                "loop_mode": "feedback",
                "loop_feedback_input": self.feedback_input,
                "loop_feedback_iteration_output": self.feedback_iteration_output,
                "loop_feedback_output": self.feedback_output,
                "loop_on_max_iterations": self.feedback_on_max_iterations,
            })
        return {k: v for k, v in attrs.items() if v is not None}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        warnings.warn(
            "loop_gate_asset is deprecated: use python_asset (callable_path + loop_max_iterations, "
            "loop_until_callable_path / loop_mode: feedback)",
            DeprecationWarning,
            stacklevel=2,
        )
        python_asset = _python_asset_module().PythonAssetComponent(**self.to_python_asset_attributes())
        return python_asset.build_defs(context)
