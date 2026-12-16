"""Python Asset.

Run UI-authored, inline Python source as a Dagster asset -- the general "write Python
here" case: no `callable_path` module to point at (that's `python_callable_asset`, for
code that already lives in an importable module) and no upstream-DataFrame-transform
shape (that's `transforms/script_evaluator`, which runs a script per record/batch
against one input DataFrame). This component is the plain case: `code` IS the asset's
whole body, takes zero or more named upstream values, and assigns a `result` variable
that becomes the asset's materialized value. It may also assign a `metadata` dict,
which is attached to the materialization as output metadata (see `_coerce_metadata`).

SECURITY MODEL -- read this before pointing this component at untrusted code. This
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
import json
import os
import pickle
import subprocess
import sys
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


if __name__ == "__main__":
    if "--python-asset-worker" in sys.argv:
        _worker_main()


class PythonAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run inline, UI-authored Python source as a Dagster asset. See the module
    docstring for the full security model."""

    asset_name: str = Field(description="Dagster asset name (or '/' path).")
    code: str = Field(
        description="Python source executed as the asset's whole body. Runs with `inputs` "
                    "(dict of named upstream values) and `params` (static dict) already bound "
                    "in scope. Assign a `result` variable -- its value becomes the asset's "
                    "materialized output (defaults to None if never assigned). Optionally assign a "
                    "`metadata` dict -- it's attached to the materialization as output metadata "
                    "(str/int/float/bool pass through, dicts/lists become JSON metadata, Dagster "
                    "MetadataValue objects are kept as-is, anything else is str()-ed; a non-dict "
                    "`metadata` is ignored)."
    )
    inputs: Optional[Dict[str, str]] = Field(
        default=None,
        description="{name: upstream_asset_key} -- loads each upstream's full value via its IO "
                    "manager and binds it to `inputs['name']` and to `name` itself in the code's namespace.",
    )
    deps: Optional[List[str]] = Field(
        default=None, description="Lineage-only upstream asset keys (no value loaded -- use `inputs` for that).",
    )
    params: Optional[Dict[str, Any]] = Field(default=None, description="Static dict bound as `params` in the code's namespace.")
    timeout_seconds: float = Field(
        default=60.0,
        description="Hard wall-clock timeout for the whole execution -- the subprocess is "
                    "terminated if `code` doesn't finish in time.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Defaults to ['python'].")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate_inputs(self):
        for name in (self.inputs or {}):
            if not name.isidentifier():
                raise ValueError(f"PythonAssetComponent: inputs key {name!r} must be a valid Python identifier.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Python Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        code = self.code
        params = self.params or {}
        timeout_seconds = self.timeout_seconds
        inputs_map = self.inputs or {}

        ins = {name: dg.AssetIn(key=dg.AssetKey.from_user_string(key)) for name, key in inputs_map.items()}
        ins_keys = {ai.key for ai in ins.values()}
        asset_deps = [
            k for d in (self.deps or [])
            if (k := dg.AssetKey.from_user_string(d)) not in ins_keys
        ]

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins=ins or None,
            deps=asset_deps or None,
            group_name=self.group_name,
            description=self.description,
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"python"},
        )
        def _python_asset(context: dg.AssetExecutionContext, **upstream_kwargs) -> Any:
            result, metadata = _execute_isolated(
                code, upstream_kwargs, params, timeout_seconds, log=context.log, return_metadata=True,
            )
            context.log.info("python_asset: code executed successfully")
            if metadata:
                context.add_output_metadata(_to_dagster_metadata(metadata))
            return result

        return dg.Definitions(assets=[_python_asset])
