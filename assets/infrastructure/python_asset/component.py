"""Python Asset.

The general "run Python as a Dagster asset" component. Two shapes, exactly one per asset:

- `code`: UI-authored, inline Python source. `code` IS the asset's whole body, takes zero
  or more named upstream values, and assigns a `result` variable that becomes the asset's
  materialized value. It may also assign a `metadata` dict, which is attached to the
  materialization as output metadata (see `_coerce_metadata`). Runs in a subprocess (below).
- `callable_path`: 'module.path:function_name' of an importable function, called in the
  run's own process with `args`/`kwargs`, each `inputs` value under its own name, and
  (when declared) `params` and `context`. Its return value is the asset's value. With
  `loop_max_iterations` the function is called repeatedly: until `loop_until_callable_path`
  says stop, or (`loop_mode: feedback`) feeding a DataFrame back until it is empty.

`python_callable_asset` is the variant for callables that need an emulated Airflow task
context (`context_mode: airflow`); for everything else use this component. For running a
script per record/batch against one input DataFrame, see `transforms/script_evaluator`.

SECURITY MODEL (`code`) -- read this before pointing this component at untrusted code. This
component executes ARBITRARY Python a user wrote. It is NOT a security sandbox against
a malicious author, and mirrors `transforms/script_evaluator`'s own documented posture
exactly:

  `code` runs in a separate OS subprocess (this same file, invoked with a CLI flag --
  never inside the Dagster run's own process), with a hard wall-clock `timeout_seconds`
  backstop enforced by terminating the subprocess if it doesn't return in time
  (verified: an infinite `while True: pass` loop is interrupted at the configured
  timeout, not just documented-but-unenforced). This gives process isolation and a DoS
  backstop -- it does NOT prevent the code from reading environment variables, the
  filesystem, or network access available to that subprocess's OS user. Treat `code`
  with the same trust level you'd give any other custom code you deploy.

Inputs are passed via `pickle`, not JSON (unlike script_evaluator's per-row JSON
payload) -- `code` often wants a real pandas DataFrame or other non-JSON-safe Python
object loaded straight from an upstream asset's IO manager, not just plain dicts/lists/
scalars. The subprocess is the SAME Python interpreter/venv as the parent (invoked via
`sys.executable`), so classes pickled in the parent unpickle cleanly in the child.

Example:
    ```yaml
    type: dagster_community_components.PythonAssetComponent
    attributes:
      asset_name: enriched_orders
      inputs:
        orders: raw/orders
      params:
        tax_rate: 0.08
      code: |
        total = orders["price"].sum() * (1 + params["tax_rate"])
        result = {"total_with_tax": total}
        metadata = {"row_count": len(orders), "tax_rate": params["tax_rate"]}
      timeout_seconds: 60
    ```
"""
import importlib
import inspect
import json
import os
import pickle
import subprocess
import sys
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


_UNSET = object()


def _coerce_metadata_value(value: Any) -> Any:
    """Make one user-supplied `metadata` value safe to pickle back to the parent and to
    hand to Dagster: str/int/float/bool/None pass through, a Dagster `MetadataValue`
    passes through unchanged, numpy-style scalars are unwrapped via `.item()`,
    dicts/lists/tuples are kept only if JSON-serializable (attached as JSON metadata),
    and anything else becomes `str(value)`."""
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, dg.MetadataValue):
        try:
            pickle.dumps(value)
            return value
        except Exception:  # noqa: BLE001
            return str(value)
    item = getattr(value, "item", None)
    if callable(item) and type(value).__module__.split(".")[0] == "numpy" and getattr(value, "ndim", 0) == 0:
        try:
            return _coerce_metadata_value(item())
        except Exception:  # noqa: BLE001
            return str(value)
    if isinstance(value, (dict, list, tuple)):
        try:
            return json.loads(json.dumps(value))
        except (TypeError, ValueError):
            return str(value)
    return str(value)


def _coerce_metadata(raw: Any) -> Dict[str, Any]:
    """Validate and coerce the `metadata` variable the user code assigned. Anything that
    isn't a dict is ignored (returns {}) -- a pre-existing `metadata` variable used for
    something else must not break code written before this feature existed."""
    if not isinstance(raw, dict):
        return {}
    return {str(k): _coerce_metadata_value(v) for k, v in raw.items()}


def _to_dagster_metadata(metadata: Dict[str, Any]) -> Dict[str, Any]:
    """Map coerced values onto Dagster metadata: dict/list -> MetadataValue.json,
    None -> MetadataValue.null(), everything else as-is (str/int/float/bool and
    MetadataValue instances are all accepted by Dagster directly)."""
    out: Dict[str, Any] = {}
    for k, v in metadata.items():
        if isinstance(v, (dict, list)):
            out[k] = dg.MetadataValue.json(v)
        elif v is None:
            out[k] = dg.MetadataValue.null()
        else:
            out[k] = v
    return out


def _execute_isolated(code: str, inputs: Dict[str, Any], params: Dict[str, Any], timeout_seconds: float, log: Any = None,
                      return_metadata: bool = False):
    """Runs `code` in ONE real OS subprocess -- invokes THIS SAME FILE as a standalone
    script (`python3 <this file> --python-asset-worker`), feeding the payload as pickle
    bytes over stdin and reading the result as pickle bytes from stdout. Mirrors
    transforms/script_evaluator's `_execute_isolated` subprocess-dispatch pattern
    exactly, with pickle in place of JSON so `inputs` can carry arbitrary Python
    objects (DataFrames, etc.), not just JSON-safe values.

    Anything the user code prints (print(), or a library writing to fd 1) goes to the
    worker's stderr, never into the pickled result; on success it is passed to
    `log.info` when a logger is given.

    Returns the code's `result`. With `return_metadata=True`, returns
    `(result, metadata)` where `metadata` is the coerced dict the code assigned to a
    `metadata` variable ({} if it didn't assign one), passed back through the same
    pickled channel as the result."""
    payload = pickle.dumps({"code": code, "inputs": inputs, "params": params})
    try:
        proc = subprocess.run(
            [sys.executable, os.path.abspath(__file__), "--python-asset-worker"],
            input=payload, capture_output=True, timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as e:
        raise TimeoutError(f"python_asset: code execution exceeded timeout_seconds={timeout_seconds}") from e

    if proc.returncode != 0:
        raise RuntimeError(f"python_asset: worker subprocess failed (exit {proc.returncode}): {proc.stderr[-4000:].decode('utf-8', errors='replace')}")
    try:
        out = pickle.loads(proc.stdout)
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(
            f"python_asset: worker subprocess produced unreadable output "
            f"(stderr: {proc.stderr[-2000:].decode('utf-8', errors='replace')})"
        ) from e
    if not out["ok"]:
        raise RuntimeError(f"python_asset: {out['error']}")
    printed = proc.stderr.decode("utf-8", errors="replace").strip()
    if printed and log is not None:
        log.info(f"python_asset: code output:\n{printed[-8000:]}")
    if return_metadata:
        return out["result"], out.get("metadata") or {}
    return out["result"]


def _worker_main():
    """Entry point when this file is invoked directly as a subprocess (see
    `_execute_isolated` above) -- reads the execution payload as pickle bytes from
    stdin, execs `code` against a fresh globals namespace seeded with `inputs` and
    `params`, and writes `{ok, result, metadata}` (or `{ok: False, error}`) as pickle bytes to
    stdout. Never imported for this path; only reached via
    `python3 component.py --python-asset-worker`."""
    payload = pickle.loads(sys.stdin.buffer.read())
    # Keep fd 1 for the pickled result only: anything the user code prints (print(), or C
    # code writing to fd 1) goes to stderr instead, so it can't corrupt the result.
    sys.stdout.flush()
    result_out = os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    try:
        # Each input is also bound under its own name (`copy`, not only `inputs['copy']`), unless that would
        # shadow inputs/params/result.
        globals_ns: Dict[str, Any] = {k: v for k, v in (payload["inputs"] or {}).items() if k not in ("inputs", "params", "result")}
        globals_ns.update({"inputs": payload["inputs"], "params": payload["params"], "result": None})
        bound_metadata_input = globals_ns.get("metadata", _UNSET)  # an input named `metadata` is not output metadata
        exec(compile(payload["code"], "<python_asset>", "exec"), globals_ns)  # noqa: S102 -- see module docstring security model
        raw_metadata = globals_ns.get("metadata")
        if raw_metadata is bound_metadata_input:
            raw_metadata = None
        out = pickle.dumps({"ok": True, "result": globals_ns.get("result"), "metadata": _coerce_metadata(raw_metadata)})
    except Exception as e:  # noqa: BLE001
        out = pickle.dumps({"ok": False, "error": f"{type(e).__name__}: {e}"})
    sys.stderr.flush()
    result_out.write(out)
    result_out.flush()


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


_DEFAULT_CODE_TIMEOUT_SECONDS = 60.0


def _resolve_callable(callable_path: str):
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    return getattr(importlib.import_module(mod_path), fn_name)


def _bind_call(fn, args, kwargs, upstream_kwargs, named=None):
    """Call `fn` with `args`/`kwargs`, plus each upstream value under its own name when `fn`
    declares that parameter (or takes **kwargs), plus each `named` value (context, params) only
    when `fn` declares a parameter of exactly that name."""
    sig_params = inspect.signature(fn).parameters
    has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values())
    call_kwargs = dict(kwargs or {})
    for name, val in upstream_kwargs.items():
        if has_var_kw or name in sig_params:
            call_kwargs.setdefault(name, val)
    for name, val in (named or {}).items():
        if name in sig_params:
            call_kwargs.setdefault(name, val)
    return fn(*(args or []), **call_kwargs)


class LoopState:
    """Passed as `loop=` to `loop_until_callable_path` after every iteration: `.result` (this
    iteration's return value), `.previous` (the immediately preceding iteration's result, None
    on iteration 1), `.index` (1-based iteration number) and `.max_iterations`."""

    def __init__(self, result: Any, previous: Any, index: int, max_iterations: int):
        self.result = result
        self.previous = previous
        self.index = index
        self.max_iterations = max_iterations

    def __repr__(self) -> str:
        return f"LoopState(result={self.result!r}, previous={self.previous!r}, index={self.index}, max_iterations={self.max_iterations})"


def _normalize_until_decision(decision):
    """The until callable must return bool or (stop: bool, reason). Anything else -- including a
    forgotten `return` (None) -- fails the step instead of looping forever or stopping silently."""
    if isinstance(decision, bool):
        return decision, None
    if isinstance(decision, tuple) and len(decision) == 2 and isinstance(decision[0], bool):
        return decision[0], decision[1]
    raise dg.Failure(
        description=f"python_asset loop: loop_until_callable_path must return bool or (stop: bool, reason), got {decision!r}."
    )


def _is_empty_frame(value) -> bool:
    if value is None:
        return True
    return hasattr(value, "__len__") and len(value) == 0


def _run_repeat_loop(context, cfg, body_fn, upstream_kwargs, named):
    """Call the body up to loop_max_iterations times; stop early when the until callable says so."""
    until_fn = _resolve_callable(cfg.loop_until_callable_path) if cfg.loop_until_callable_path else None
    max_iterations = cfg.loop_max_iterations
    previous: Any = None
    final: Any = None
    for i in range(1, max_iterations + 1):
        final = _bind_call(body_fn, cfg.args, cfg.kwargs, upstream_kwargs, named)
        if until_fn is not None:
            stop, reason = _normalize_until_decision(until_fn(loop=LoopState(final, previous, i, max_iterations)))
            context.log.info(f"python_asset loop: iteration {i} until -> stop={stop}" + (f" ({reason})" if reason else ""))
            if stop:
                return dg.Output(final, metadata={"iterations_run": dg.MetadataValue.int(i), "converged": dg.MetadataValue.bool(True)})
        previous = final
    if until_fn is not None:
        raise dg.Failure(
            description=(
                f"python_asset loop: loop_until_callable_path {cfg.loop_until_callable_path!r} did not return "
                f"stop=True within loop_max_iterations={max_iterations}."
            ),
        )
    return dg.Output(final, metadata={"iterations_run": dg.MetadataValue.int(max_iterations)})


def _run_feedback_loop(context, cfg, body_fn, upstream_kwargs, named):
    """Feedback loop: feed the iteration output back as the next input until it is empty, and
    union the other outputs across iterations."""
    import pandas as pd

    def _unwrap(v):
        return v.value if hasattr(v, "value") and hasattr(v, "metadata") else v

    upstream_kwargs = {k: _unwrap(v) for k, v in upstream_kwargs.items()}
    feed_name = cfg.loop_feedback_input or next(iter(cfg.inputs or {}))
    current = upstream_kwargs[feed_name]
    iter_key = cfg.loop_feedback_iteration_output
    max_iterations = cfg.loop_max_iterations
    collected: Dict[str, List[Any]] = {}
    order: List[str] = []
    tuple_form = None
    iterations = 0
    for i in range(max_iterations):
        if _is_empty_frame(current):
            break
        call_kwargs = dict(upstream_kwargs)
        call_kwargs[feed_name] = current
        call_kwargs["iteration_number"] = i
        ret = _bind_call(body_fn, cfg.args, cfg.kwargs, call_kwargs, named)
        iterations += 1
        if isinstance(ret, tuple) and len(ret) == 2:
            tuple_form = True
            nxt, outs = ret[0], {"output": ret[1]}
        elif isinstance(ret, dict):
            tuple_form = False
            if iter_key not in ret:
                raise dg.Failure(
                    description=f"python_asset feedback loop: the body returned keys {list(ret)}; none is loop_feedback_iteration_output={iter_key!r}."
                )
            nxt = ret[iter_key]
            outs = {k: v for k, v in ret.items() if k != iter_key}
        else:
            raise dg.Failure(
                description=(
                    "python_asset feedback loop: the body callable must return (iteration_df, output_df) "
                    f"or a dict of named DataFrames, got {type(ret).__name__}."
                )
            )
        for k, v in outs.items():
            if k not in collected:
                collected[k] = []
                order.append(k)
            if not _is_empty_frame(v):
                collected[k].append(v)
        context.log.info(f"python_asset feedback loop: iteration {i} fed back {0 if nxt is None else len(nxt)} row(s)")
        current = nxt

    leftover = 0 if _is_empty_frame(current) else len(current)
    if leftover:
        how = cfg.loop_on_max_iterations
        msg = f"python_asset feedback loop: loop_max_iterations={max_iterations} reached with {leftover} row(s) still iterating"
        if how == "fail":
            raise dg.Failure(description=msg + ".")
        if how == "warn":
            context.log.warning(msg + "; they are dropped.")

    if tuple_form is not False:
        target = "output"
    else:
        target = cfg.loop_feedback_output or (order[0] if len(order) == 1 else None)
        if cfg.loop_feedback_output and cfg.loop_feedback_output not in collected:
            raise dg.Failure(description=f"python_asset feedback loop: loop_feedback_output {cfg.loop_feedback_output!r} not among outputs {order}.")
    if leftover and cfg.loop_on_max_iterations == "append_remaining":
        key = target or (order[0] if order else "output")
        if key not in collected:
            collected[key] = []
            order.append(key)
        collected[key].append(current)

    def _union(frames):
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    metadata: Dict[str, Any] = {
        "iterations_run": dg.MetadataValue.int(iterations),
        "converged": dg.MetadataValue.bool(not leftover),
        "rows_left_over": dg.MetadataValue.int(leftover),
    }
    if target is not None:
        value = _union(collected.get(target, []))
        metadata["dagster/row_count"] = dg.MetadataValue.int(len(value))
    else:
        value = {k: _union(collected[k]) for k in order}
        metadata["output_rows"] = dg.MetadataValue.json({k: len(v) for k, v in value.items()})
    return dg.Output(value, metadata=metadata)


if __name__ == "__main__":
    if "--python-asset-worker" in sys.argv:
        _worker_main()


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


class PythonAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run Python as a Dagster asset: inline `code` (run in a subprocess) or an importable
    function (`callable_path`, run in-process, optionally in a loop). See the module docstring
    for the security model of `code`."""

    asset_name: str = Field(description="Dagster asset name (or '/' path).")
    code: Optional[str] = Field(
        default=None,
        description="Python source executed as the asset's whole body. Runs with `inputs` "
                    "(dict of named upstream values) and `params` (static dict) already bound "
                    "in scope. Assign a `result` variable -- its value becomes the asset's "
                    "materialized output (defaults to None if never assigned). Optionally assign a "
                    "`metadata` dict -- it's attached to the materialization as output metadata "
                    "(str/int/float/bool pass through, dicts/lists become JSON metadata, Dagster "
                    "MetadataValue objects are kept as-is, anything else is str()-ed; a non-dict "
                    "`metadata` is ignored). Exactly one of `code` / `callable_path` is required."
    )
    callable_path: Optional[str] = Field(
        default=None,
        description="Instead of `code`: 'module.path:function_name' of an importable function to call as the "
                    "asset's body, in the run's own process. It receives `args`, `kwargs`, each `inputs` value "
                    "under its own name (when it declares that parameter or **kwargs), `params` (when it "
                    "declares a `params` parameter) and the asset `context` (when it declares a `context` "
                    "parameter). Its return value becomes the asset's value; a returned dg.Output or "
                    "dg.MaterializeResult is passed through as-is.",
    )
    args: Optional[List[Any]] = Field(default=None, description="callable_path only: static positional arguments passed to the function.")
    kwargs: Optional[Dict[str, Any]] = Field(default=None, description="callable_path only: static keyword arguments passed to the function.")
    inputs: Optional[Dict[str, str]] = Field(
        default=None,
        description="{name: upstream_asset_key} -- loads each upstream's full value via its IO "
                    "manager and binds it to `inputs['name']` and to `name` itself in the code's namespace "
                    "(with callable_path: passed as the keyword argument `name`).",
    )
    deps: Optional[List[str]] = Field(
        default=None, description="Lineage-only upstream asset keys (no value loaded -- use `inputs` for that).",
    )
    params: Optional[Dict[str, Any]] = Field(default=None, description="Static dict bound as `params` in the code's namespace (with callable_path: passed as `params` when the function declares it).")
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="code: hard wall-clock timeout for the whole execution -- the subprocess is terminated "
                    "if `code` doesn't finish in time (60 when unset). callable_path: fail the step if the "
                    "call (every loop iteration included) hasn't returned after this many seconds; the call "
                    "itself can't be killed and may keep running in the background. Unset: no limit.",
    )

    loop_max_iterations: Optional[int] = Field(
        default=None,
        description="callable_path only: call the function repeatedly, at most this many times, and "
                    "materialize the last result (with `iterations_run` metadata). Unset (default): call it once.",
    )
    loop_until_callable_path: Optional[str] = Field(
        default=None,
        description="With loop_max_iterations: 'module.path:function_name' called as until(loop=LoopState) after "
                    "every iteration (`loop.result`, `loop.previous`, `loop.index` (1-based), "
                    "`loop.max_iterations`). Return True or (True, reason) to stop; any other non-bool return "
                    "fails the step. If it never says stop within loop_max_iterations, the step fails. Unset: "
                    "a fixed number of iterations that always succeeds.",
    )
    loop_mode: Literal["repeat", "feedback"] = Field(
        default="repeat",
        description="With loop_max_iterations: 'repeat' (default) calls the function with the same inputs every "
                    "iteration. 'feedback' feeds a DataFrame back: the function receives the current frame under "
                    "the loop_feedback_input name (and `iteration_number`, 0-based, if declared) and returns "
                    "(iteration_df, output_df) or a dict of named DataFrames, one of them named "
                    "loop_feedback_iteration_output; the iteration frame is fed back until it is empty, and the "
                    "other outputs are unioned across iterations. Not combinable with loop_until_callable_path.",
    )
    loop_feedback_input: Optional[str] = Field(
        default=None,
        description="loop_mode 'feedback': the `inputs` entry holding the starting frame (and receiving the "
                    "fed-back frame). May be omitted when `inputs` has one entry.",
    )
    loop_feedback_iteration_output: str = Field(
        default="iteration",
        description="loop_mode 'feedback' with dict returns: the key of the output fed back as the next input.",
    )
    loop_feedback_output: Optional[str] = Field(
        default=None,
        description="loop_mode 'feedback' with dict returns: the unioned output the asset returns. Unset: the "
                    "only non-iteration output, or a dict {name: unioned DataFrame} when there are several.",
    )
    loop_on_max_iterations: Literal["warn", "fail", "append_remaining"] = Field(
        default="warn",
        description="loop_mode 'feedback': what happens when loop_max_iterations is reached with rows still in "
                    "the iteration frame: warn (log a warning, drop them), fail (fail the step), "
                    "append_remaining (union them into the returned output).",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in params, args and kwargs.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Defaults to ['python'].")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. A retry re-runs the whole step (every loop iteration).")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )
    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op "
                    "using the same pool name; slot counts are configured at the deployment level).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, csv=('partition_values',), lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate_inputs(self):
        for name in (self.inputs or {}):
            if not name.isidentifier():
                raise ValueError(f"PythonAssetComponent: inputs key {name!r} must be a valid Python identifier.")
        if (self.code is None) == (self.callable_path is None):
            raise ValueError("PythonAssetComponent: set exactly one of `code` / `callable_path`.")
        if self.callable_path is not None:
            if ":" not in self.callable_path:
                raise ValueError(f"PythonAssetComponent: callable_path must be 'module.path:function_name', got {self.callable_path!r}.")
        else:
            set_fields = self.model_fields_set
            only_callable = ["args", "kwargs", "loop_max_iterations", "loop_until_callable_path", "loop_mode",
                             "loop_feedback_input", "loop_feedback_iteration_output", "loop_feedback_output",
                             "loop_on_max_iterations"]
            used = [f for f in only_callable if f in set_fields and getattr(self, f) != type(self).model_fields[f].default]
            if used:
                raise ValueError(f"PythonAssetComponent: {', '.join(used)} only apply with callable_path, not code.")
        if self.loop_max_iterations is None:
            if self.loop_until_callable_path or self.loop_mode == "feedback" or self.loop_feedback_input:
                raise ValueError("PythonAssetComponent: loop_until_callable_path / loop_mode 'feedback' need loop_max_iterations.")
        else:
            if self.loop_max_iterations < 1:
                raise ValueError("PythonAssetComponent: loop_max_iterations must be >= 1.")
            if self.loop_mode == "feedback":
                if self.loop_until_callable_path:
                    raise ValueError("PythonAssetComponent: loop_mode 'feedback' stops on an empty iteration frame; drop loop_until_callable_path.")
                names = list(self.inputs or {})
                if self.loop_feedback_input is None:
                    if len(names) != 1:
                        raise ValueError("PythonAssetComponent: loop_mode 'feedback' needs loop_feedback_input naming one of `inputs` (the starting frame).")
                elif self.loop_feedback_input not in names:
                    raise ValueError(f"PythonAssetComponent: loop_feedback_input {self.loop_feedback_input!r} is not a key of `inputs` {names}.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Python Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        code = self.code
        params = self.params or {}
        inputs_map = self.inputs or {}

        ins = {name: dg.AssetIn(key=dg.AssetKey.from_user_string(key)) for name, key in inputs_map.items()}
        ins_keys = {ai.key for ai in ins.values()}
        asset_deps = [
            k for d in (self.deps or [])
            if (k := dg.AssetKey.from_user_string(d)) not in ins_keys
        ]

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins=ins or None,
            deps=asset_deps or None,
            group_name=self.group_name,
            description=self.description,
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"python"},
            retry_policy=_retry_policy,
            pool=self.pool,
        )
        # No return annotation on purpose: `-> Any` makes Dagster reject a returned dg.Output.
        def _python_asset(context: dg.AssetExecutionContext, **upstream_kwargs):
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = component.model_copy(update=_substitute_partition(
                {f: getattr(component, f) for f in ('args', 'kwargs')}, _partition_vars(context)))
            run_params = _substitute_partition(params, _partition_vars(context))
            if code is not None:
                timeout_seconds = run_config.timeout_seconds if run_config.timeout_seconds is not None else _DEFAULT_CODE_TIMEOUT_SECONDS
                result, metadata = _execute_isolated(
                    code, upstream_kwargs, run_params, timeout_seconds, log=context.log, return_metadata=True,
                )
                context.log.info("python_asset: code executed successfully")
                if metadata:
                    context.add_output_metadata(_to_dagster_metadata(metadata))
                return result

            body_fn = _resolve_callable(run_config.callable_path)
            named = {"context": context, "params": run_params}

            def _run():
                if run_config.loop_max_iterations is None:
                    return _bind_call(body_fn, run_config.args, run_config.kwargs, upstream_kwargs, named)
                if run_config.loop_mode == "feedback":
                    return _run_feedback_loop(context, run_config, body_fn, dict(upstream_kwargs), named)
                return _run_repeat_loop(context, run_config, body_fn, upstream_kwargs, named)

            context.log.info(f"python_asset: calling {run_config.callable_path}")
            return _run_with_timeout(_run, run_config.timeout_seconds)

        return dg.Definitions(assets=[_python_asset])
