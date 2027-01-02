"""DataFrame Transform Chain Component.

One asset that runs an ordered list of transform steps on one upstream DataFrame, in memory --
an SSIS data flow (derived column, conditional split, multicast, data conversion, row count,
sort, lookup, union all, aggregate) as ONE asset instead of one asset per transform. Split and
multicast outputs can be emitted as additional assets from the same multi_asset.
"""
import importlib
import re
from typing import Any, Callable, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field

STEP_TYPES = (
    "derived_column", "filter", "conditional_split", "multicast", "convert", "row_count",
    "sort", "lookup", "union", "aggregate", "select", "dedupe", "latest",
)


def resolve_callable(spec: str) -> Callable:
    """'package.module:function' -> the function. The module must be importable in the code location."""
    if not isinstance(spec, str) or ":" not in spec:
        raise ValueError(f"callable must look like 'module:function', got {spec!r}")
    module_name, _, attr = spec.partition(":")
    obj = importlib.import_module(module_name)
    for part in attr.split("."):
        obj = getattr(obj, part)
    if not callable(obj):
        raise ValueError(f"{spec!r} is not callable")
    return obj


def produced_outputs(steps: List[Dict[str, Any]]) -> List[str]:
    """Named outputs a step list writes (conditional_split cases/default, multicast, filter/lookup
    side outputs), in order, without running anything."""
    names: List[str] = []
    for st in steps or []:
        t = st.get("type")
        if t == "conditional_split":
            names += [c["output"] for c in st.get("cases", [])]
            if st.get("default_output"):
                names.append(st["default_output"])
        elif t == "multicast":
            names += list(st.get("outputs") or ([st["output"]] if st.get("output") else []))
        elif t == "filter" and st.get("rejected_output"):
            names.append(st["rejected_output"])
        elif t == "lookup" and st.get("no_match") == "output":
            names.append(st.get("no_match_output") or "no_match")
    return names


class ChainState:
    """What the steps share: named outputs, references (other upstream assets), variables (row
    counts, usable as @name in expressions) and a per-step log."""

    def __init__(self, references: Optional[Dict[str, Any]] = None):
        self.outputs: Dict[str, Any] = {}
        self.references: Dict[str, Any] = dict(references or {})
        self.variables: Dict[str, Any] = {}
        self.log: List[Dict[str, Any]] = []

    def frame(self, name: str):
        if name in self.outputs:
            return self.outputs[name]
        if name in self.references:
            return self.references[name]
        raise KeyError(
            f"no named output or reference called {name!r} (outputs so far: {sorted(self.outputs)}, "
            f"references: {sorted(self.references)})"
        )


# ── expressions ──────────────────────────────────────────────────────────────
# pandas DataFrame.eval first (unchanged behaviour). What it can't do -- string concatenation with a literal
# (`first + ' ' + last`), dict / list literals (`status.map({'A': 'Active'})`) -- falls back to a small,
# restricted evaluator: column names, @variables, literals, arithmetic / comparison / boolean operators, and
# calls of whitelisted Series methods (no builtins, no names starting with '_', no other attributes).

_SAFE_METHODS = frozenset({
    "str", "dt", "astype", "fillna", "map", "replace", "round", "abs", "clip", "isna", "notna", "isnull", "notnull",
    "isin", "where", "mask", "between", "upper", "lower", "strip", "lstrip", "rstrip", "title", "capitalize", "len",
    "slice", "contains", "startswith", "endswith", "cat", "zfill", "pad", "ljust", "rjust", "split", "get", "join",
    "year", "month", "day", "hour", "minute", "second", "date", "dayofweek", "weekday", "quarter", "strftime",
    "normalize", "floor", "ceil", "min", "max", "sum", "mean", "median", "count", "cumsum", "shift", "rank",
    "first", "last", "nunique", "to_numeric",
})


def _safe_eval(df, expression: str, variables: Dict[str, Any]):
    import ast
    import operator

    import pandas as pd

    # @name -> __var__name, outside string literals only ('a' + '@example.com' stays as written)
    src = re.sub(r"""('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|@([A-Za-z_][A-Za-z0-9_]*)""",
                 lambda m: m.group(1) or f"__var__{m.group(2)}", str(expression))
    tree = ast.parse(src.strip(), mode="eval")
    binops = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv,
              ast.FloorDiv: operator.floordiv, ast.Mod: operator.mod, ast.Pow: operator.pow,
              ast.BitAnd: operator.and_, ast.BitOr: operator.or_}
    cmps = {ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt, ast.LtE: operator.le,
            ast.Gt: operator.gt, ast.GtE: operator.ge}

    def ev(n):
        if isinstance(n, ast.Expression):
            return ev(n.body)
        if isinstance(n, ast.Constant):
            return n.value
        if isinstance(n, ast.Name):
            if n.id.startswith("__var__"):
                name = n.id[len("__var__"):]
                if name not in variables:
                    raise NameError(f"unknown variable @{name}")
                return variables[name]
            if n.id in df.columns:
                return df[n.id]
            if n.id in ("True", "False", "None"):
                return {"True": True, "False": False, "None": None}[n.id]
            raise NameError(f"unknown column {n.id!r}")
        if isinstance(n, ast.BinOp) and type(n.op) in binops:
            return binops[type(n.op)](ev(n.left), ev(n.right))
        if isinstance(n, ast.UnaryOp):
            v = ev(n.operand)
            if isinstance(n.op, ast.USub):
                return -v
            if isinstance(n.op, ast.UAdd):
                return +v
            if isinstance(n.op, (ast.Not, ast.Invert)):
                return ~v if isinstance(v, pd.Series) else (not v)
        if isinstance(n, ast.BoolOp):
            vals = [ev(v) for v in n.values]
            out = vals[0]
            for v in vals[1:]:
                out = (out & v) if isinstance(n.op, ast.And) else (out | v)
            return out
        if isinstance(n, ast.Compare):
            left, out = ev(n.left), None
            for op, comp in zip(n.ops, n.comparators):
                right = ev(comp)
                if type(op) in cmps:
                    r = cmps[type(op)](left, right)
                elif isinstance(op, (ast.In, ast.NotIn)) and isinstance(left, pd.Series):
                    r = left.isin(list(right))
                    r = ~r if isinstance(op, ast.NotIn) else r
                else:
                    raise ValueError(f"unsupported comparison {type(op).__name__}")
                out = r if out is None else (out & r)
                left = right
            return out
        if isinstance(n, ast.Dict):
            return {ev(k): ev(v) for k, v in zip(n.keys, n.values)}
        if isinstance(n, (ast.List, ast.Tuple)):
            return [ev(e) for e in n.elts]
        if isinstance(n, ast.Attribute):
            if n.attr.startswith("_") or n.attr not in _SAFE_METHODS:
                raise ValueError(f"attribute {n.attr!r} is not allowed in expressions")
            return getattr(ev(n.value), n.attr)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            return ev(n.func)(*[ev(a) for a in n.args], **{k.arg: ev(k.value) for k in n.keywords if k.arg})
        raise ValueError(f"unsupported expression element {type(n).__name__}")

    return ev(tree)


def _eval_expr(df, expression, variables):
    """`df.eval(expression)` (python engine); on what it can't express, the restricted _safe_eval."""
    import pandas as pd

    try:
        return df.eval(str(expression), local_dict=variables, engine="python")
    except (TypeError, NotImplementedError, ValueError, SyntaxError, pd.errors.UndefinedVariableError) as e:
        try:
            value = _safe_eval(df, expression, variables)
        except Exception:  # noqa: BLE001
            raise e from None
        if not isinstance(value, pd.Series):
            value = pd.Series([value] * len(df), index=df.index)
        return value


def _dedupe(df, step, label):
    """Keep one row per key: the last (default) or first by `order_by` (else by current row order). Kept rows stay
    in their original order."""
    keys = step.get("keys") or step.get("by") or step.get("on")
    keys = [keys] if isinstance(keys, str) else list(keys or [])
    if not keys:
        raise ValueError(f"{label}: needs keys (the column(s) identifying a row)")
    missing = [c for c in keys if c not in df.columns]
    order_by = step.get("order_by")
    order_by = [order_by] if isinstance(order_by, str) else list(order_by or [])
    missing += [c for c in order_by if c not in df.columns]
    if missing:
        raise KeyError(f"{label}: no column(s) {missing}")
    keep = step.get("keep", "last")
    if keep not in ("first", "last"):
        raise ValueError(f"{label}: keep must be first or last")
    pos = "__chain_pos__"
    work = df.assign(**{pos: range(len(df))})
    if order_by:
        asc = step.get("ascending", True)
        asc = (list(asc) + [True]) if isinstance(asc, (list, tuple)) else asc
        work = work.sort_values(order_by + [pos], ascending=asc, kind="stable", na_position="first")
    work = work.drop_duplicates(subset=keys, keep=keep)
    return work.sort_values(pos, kind="stable").drop(columns=pos)


def _expr_mask(df, step, state, label):
    import pandas as pd

    if step.get("callable"):
        mask = resolve_callable(step["callable"])(df, **(step.get("kwargs") or {}))
    elif step.get("condition") is not None:
        mask = _eval_expr(df, step["condition"], state.variables)
    else:
        raise ValueError(f"{label}: needs condition (pandas expression) or callable")
    if not isinstance(mask, pd.Series):
        mask = pd.Series(mask, index=df.index)
    return mask.fillna(False).astype(bool)


def _derived_column(df, step, state, label):
    import pandas as pd

    specs: Dict[str, Any] = dict(step.get("columns") or {})
    if step.get("column"):
        specs[step["column"]] = {k: step[k] for k in ("expression", "callable", "kwargs") if k in step}
    if not specs and step.get("callable"):
        out = resolve_callable(step["callable"])(df.copy(), **(step.get("kwargs") or {}))
        if not isinstance(out, pd.DataFrame):
            raise ValueError(f"{label}: a callable with no column must return a DataFrame")
        return out
    if not specs:
        raise ValueError(f"{label}: set column + expression/callable, or columns: {{name: expression}}")
    df = df.copy()
    for col, spec in specs.items():
        if isinstance(spec, str):
            spec = {"expression": spec}
        if spec.get("callable"):
            value = resolve_callable(spec["callable"])(df, **(spec.get("kwargs") or {}))
            if isinstance(value, pd.DataFrame):
                if value.shape[1] != 1:
                    raise ValueError(f"{label}: callable for column {col!r} returned {value.shape[1]} columns")
                value = value.iloc[:, 0]
        elif spec.get("expression") is not None:
            value = _eval_expr(df, spec["expression"], state.variables)
        else:
            raise ValueError(f"{label}: column {col!r} needs expression or callable")
        df[col] = value
    return df


def _convert(df, step, label):
    import pandas as pd

    errors = step.get("errors", "raise")
    if errors not in ("raise", "coerce"):
        raise ValueError(f"{label}: errors must be raise or coerce")
    df = df.copy()
    for col, dtype in (step.get("dtypes") or {}).items():
        if col not in df.columns:
            raise KeyError(f"{label}: no column {col!r}")
        d = str(dtype)
        if d.startswith("datetime") or d in ("date", "timestamp"):
            df[col] = pd.to_datetime(df[col], errors=errors, format=step.get("datetime_format"))
            if d == "date":
                df[col] = df[col].dt.date
        elif d in ("str", "string", "object"):
            df[col] = df[col].astype("string" if d == "string" else str)
        elif d in ("bool", "boolean"):
            df[col] = df[col].astype("boolean")
        else:
            if errors == "coerce":
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df[col] = df[col].astype(d)
    return df


def _lookup(df, step, state, label):
    ref = state.frame(step["reference"])
    on = step.get("on")
    left_on = [on] if isinstance(on, str) else (on or step.get("left_on"))
    right_on = [on] if isinstance(on, str) else (on or step.get("right_on"))
    if isinstance(left_on, str):
        left_on = [left_on]
    if isinstance(right_on, str):
        right_on = [right_on]
    if not left_on or not right_on or len(left_on) != len(right_on):
        raise ValueError(f"{label}: set on, or left_on + right_on of the same length")
    cols = step.get("columns") or [c for c in ref.columns if c not in right_on]
    ref = ref[list(right_on) + [c for c in cols if c not in right_on]]
    ref = ref.drop_duplicates(subset=right_on, keep=step.get("multiple_match", "first"))
    if step.get("rename"):
        ref = ref.rename(columns=step["rename"])
    renamed = ref.rename(columns=dict(zip(right_on, left_on)))
    merged = df.merge(renamed, on=list(left_on), how="left", indicator="__match__", suffixes=("", "_lookup"))
    merged.index = df.index
    unmatched = merged["__match__"] == "left_only"
    merged = merged.drop(columns="__match__")
    mode = step.get("no_match", "ignore")
    n = int(unmatched.sum())
    if mode == "fail" and n:
        raise ValueError(f"{label}: {n} row(s) have no match in {step['reference']!r} on {list(left_on)}")
    if mode == "output":
        name = step.get("no_match_output") or "no_match"
        state.outputs[name] = df[unmatched.to_numpy()]
        merged = merged[~unmatched.to_numpy()]
    elif mode not in ("ignore", "fail"):
        raise ValueError(f"{label}: no_match must be ignore, fail or output")
    return merged


def _aggregate(df, step, label):
    import pandas as pd

    group_by = step.get("group_by") or []
    if isinstance(group_by, str):
        group_by = [group_by]
    aggs = step.get("aggregations") or {}
    if not aggs:
        raise ValueError(f"{label}: needs aggregations: {{output column: {{column, function}}}}")
    named = {}
    for out, spec in aggs.items():
        if isinstance(spec, (list, tuple)):
            col, fn = spec
        else:
            col, fn = spec.get("column"), spec.get("function", "sum")
        fn = {"avg": "mean", "count_distinct": "nunique", "count_all": "size"}.get(fn, fn)
        if fn not in {"sum", "mean", "min", "max", "count", "size", "nunique", "first", "last", "median", "std"}:
            raise ValueError(f"{label}: unknown aggregate function {fn!r}")
        if fn == "size":
            col = col or (group_by[0] if group_by else df.columns[0])
        named[out] = pd.NamedAgg(column=col, aggfunc=fn)
    if group_by:
        return df.groupby(group_by, dropna=False, sort=step.get("sort", True)).agg(**named).reset_index()
    return pd.DataFrame({out: [df[a.column].agg(a.aggfunc) if a.aggfunc != "size" else len(df)] for out, a in named.items()})


def run_steps(df, steps: List[Dict[str, Any]], state: ChainState, prefix: str = ""):
    """Run `steps` in order on `df`; named outputs land in state.outputs. Returns the main frame."""
    import pandas as pd

    for i, step in enumerate(steps or []):
        t = step.get("type")
        label = f"{prefix}step {i + 1} ({step.get('name') or t})"
        if t not in STEP_TYPES:
            raise ValueError(f"{label}: unknown step type {t!r}; known: {', '.join(STEP_TYPES)}")
        rows_in = len(df)
        if t == "derived_column":
            df = _derived_column(df, step, state, label)
        elif t == "filter":
            mask = _expr_mask(df, step, state, label)
            if step.get("rejected_output"):
                state.outputs[step["rejected_output"]] = df[~mask]
            df = df[mask]
        elif t == "conditional_split":
            remaining = pd.Series(True, index=df.index)
            for case in step.get("cases") or []:
                if "output" not in case:
                    raise ValueError(f"{label}: each case needs output (a name) and condition or callable")
                m = _expr_mask(df, case, state, f"{label} case {case['output']!r}") & remaining
                state.outputs[case["output"]] = df[m]
                remaining &= ~m
            if step.get("default_output"):
                state.outputs[step["default_output"]] = df[remaining]
            cont = step.get("continue_with") or step.get("default_output")
            if not cont:
                raise ValueError(f"{label}: set continue_with (the output the chain carries on with) or default_output")
            df = state.frame(cont)
        elif t == "multicast":
            for name in step.get("outputs") or ([step["output"]] if step.get("output") else []):
                state.outputs[name] = df.copy()
        elif t == "convert":
            df = _convert(df, step, label)
        elif t == "row_count":
            name = step.get("variable") or step.get("name") or f"row_count_{i + 1}"
            state.variables[name] = len(df)
        elif t == "sort":
            by = step.get("by")
            by = [by] if isinstance(by, str) else list(by or [])
            if not by:
                raise ValueError(f"{label}: needs by")
            df = df.sort_values(by=by, ascending=step.get("ascending", True), kind="stable", na_position=step.get("na_position", "last"))
            if step.get("drop_duplicates"):
                df = df.drop_duplicates(subset=by, keep="first")
        elif t == "lookup":
            df = _lookup(df, step, state, label)
        elif t == "union":
            inputs = step.get("inputs") or []
            if isinstance(inputs, str):
                inputs = [inputs]
            frames = ([df] if step.get("include_current", True) else []) + [state.frame(n) for n in inputs]
            df = pd.concat(frames, ignore_index=True, sort=False)
        elif t == "aggregate":
            df = _aggregate(df, step, label)
        elif t in ("dedupe", "latest"):
            df = _dedupe(df, step, label)
        elif t == "select":
            if step.get("columns"):
                missing = [c for c in step["columns"] if c not in df.columns]
                if missing:
                    raise KeyError(f"{label}: no column(s) {missing}")
                df = df[list(step["columns"])]
            if step.get("rename"):
                df = df.rename(columns=step["rename"])
        if step.get("output_as"):
            state.outputs[step["output_as"]] = df
        state.log.append({"step": label, "type": t, "rows_in": rows_in, "rows_out": len(df)})
    return df


def run_chain(df, steps, references=None, branches=None):
    """Run the main steps, then each branch's steps on its named output. Returns (main frame, state)."""
    state = ChainState(references)
    df = run_steps(df, steps, state)
    for name, branch_steps in (branches or {}).items():
        state.outputs[name] = run_steps(state.frame(name), branch_steps, state, prefix=f"branch {name!r} ")
    return df, state


def _to_frame(value):
    import pandas as pd

    if hasattr(value, "value") and hasattr(value, "metadata"):
        value = value.value
    if isinstance(value, dict):
        frames = [v for v in value.values() if isinstance(v, pd.DataFrame)]
        value = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if hasattr(value, "to_pandas") and not isinstance(value, pd.DataFrame):
        value = value.to_pandas()
    return value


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


class DataframeTransformChainComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an ordered list of transform steps on one upstream DataFrame inside one asset.

    Example:
        ```yaml
        type: dagster_community_components.DataframeTransformChainComponent
        attributes:
          asset_name: products_clean
          upstream_asset_key: raw_products
          reference_asset_keys: {categories: dim_category}
          steps:
            - {type: derived_column, column: name_upper, expression: "name.str.upper()"}
            - {type: lookup, reference: categories, "on": [category_id], columns: [category_name], no_match: output, no_match_output: unknown_category}
            - {type: conditional_split, cases: [{output: expensive, condition: "price >= 100"}], default_output: regular, continue_with: regular}
            - {type: row_count, variable: regular_rows}
          outputs: {expensive: products_expensive, unknown_category: products_unknown_category}
        ```
    """

    asset_name: str = Field(description="Main output asset key: the frame the chain ends with.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame the steps run on.")
    reference_asset_keys: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Other upstream DataFrame assets steps can read by alias, {alias: asset_key}: a lookup step's "
            "reference, or a union step's inputs."
        ),
    )
    steps: List[Dict[str, Any]] = Field(
        description=(
            "Ordered steps; each is {type: ..., name: optional label, ...options}. Types: derived_column "
            "(column + expression | callable 'module:function', or columns: {name: expression}), filter "
            "(condition | callable; rejected_output), conditional_split (cases: [{output, condition}], "
            "default_output, continue_with), multicast (outputs: [names]), convert (dtypes: {col: dtype}, "
            "errors: raise|coerce), row_count (variable: name -> metadata, and @name in later expressions), "
            "sort (by, ascending, drop_duplicates), lookup (reference, on | left_on + right_on, columns, "
            "no_match: ignore|fail|output, no_match_output), union (inputs: [output or reference names]), "
            "aggregate (group_by, aggregations: {out: {column, function}}), select (columns, rename), dedupe "
            "/ latest (keys, order_by, keep: last|first -- one row per key, e.g. the latest by updated_at). "
            "Expressions are pandas eval; string concatenation (a + ' ' + b) and dict/list literals fall back "
            "to a restricted evaluator. Any "
            "step can also take output_as: name to keep a copy of its result as a named output."
        ),
    )
    branches: Optional[Dict[str, List[Dict[str, Any]]]] = Field(
        default=None,
        description=(
            "Steps run on a named output after the main steps, {output name: [steps]} -- the transforms on "
            "an SSIS path after a conditional split or multicast. The branch's result replaces that output."
        ),
    )
    outputs: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Named outputs to emit as additional assets, {output name: asset key}. With any set, the "
            "component is a multi_asset (the main asset plus these). Named outputs not listed here are "
            "only counted in metadata."
        ),
    )
    group_name: Optional[str] = Field(default="transforms", description="Asset group name")
    description: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset(s).")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Default ['pandas'].")
    include_preview_metadata: bool = Field(default=False, description="Add a markdown preview of each emitted frame to its metadata.")
    preview_rows: int = Field(default=10, description="Rows in the preview when include_preview_metadata is true.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null is treated as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Transform Chain", editable=True)

    def _validate(self):
        for i, st in enumerate(self.steps):
            if st.get("type") not in STEP_TYPES:
                raise ValueError(f"dataframe_transform_chain: step {i + 1} has unknown type {st.get('type')!r}; known: {', '.join(STEP_TYPES)}")
        produced = set(produced_outputs(self.steps))
        for name, bsteps in (self.branches or {}).items():
            if name not in produced:
                raise ValueError(f"dataframe_transform_chain: branch {name!r} is not an output any step produces ({sorted(produced)})")
            produced |= set(produced_outputs(bsteps))
        output_as = {st["output_as"] for st in self.steps if st.get("output_as")}
        for b in (self.branches or {}).values():
            output_as |= {st["output_as"] for st in b if st.get("output_as")}
        missing = sorted(set(self.outputs or {}) - produced - output_as)
        if missing:
            raise ValueError(f"dataframe_transform_chain: outputs {missing} are not produced by any step")

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import pandas as pd

        self._validate()
        _self = self
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else dg.Backoff[_backoff_name.upper()],
            )
        refs = dict(self.reference_asset_keys or {})
        ins = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))}
        ref_inputs = {}
        for i, (alias, key) in enumerate(refs.items()):
            ins[f"ref_{i}"] = dg.AssetIn(key=dg.AssetKey.from_user_string(key))
            ref_inputs[f"ref_{i}"] = alias
        kinds = set(self.kinds or ["pandas"])
        tags = dict(self.asset_tags or {})
        description = self.description or f"Transform chain of {len(self.steps)} step(s) on {self.upstream_asset_key}"

        def _preview(df):
            if not _self.include_preview_metadata or len(df) == 0:
                return {}
            try:
                return {"preview": dg.MetadataValue.md(df.head(_self.preview_rows).to_markdown(index=False))}
            except ImportError:
                return {"preview": dg.MetadataValue.md("```\n" + df.head(_self.preview_rows).to_string(index=False) + "\n```")}

        def _execute(context, kwargs):
            upstream = _to_frame(kwargs["upstream"])
            references = {alias: _to_frame(kwargs[name]) for name, alias in ref_inputs.items()}
            df, state = run_chain(upstream, _self.steps, references, _self.branches)
            for entry in state.log:
                context.log.info(f"{entry['step']}: {entry['rows_in']} -> {entry['rows_out']} rows")
            log_md = "| step | type | rows in | rows out |\n|---|---|---|---|\n" + "\n".join(
                f"| {e['step']} | {e['type']} | {e['rows_in']} | {e['rows_out']} |" for e in state.log
            )
            md = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "steps": dg.MetadataValue.md(log_md),
                **{f"row_count/{k}": dg.MetadataValue.int(int(v)) for k, v in state.variables.items()},
                **{f"output_rows/{k}": dg.MetadataValue.int(len(v)) for k, v in state.outputs.items()},
                **_preview(df),
            }
            return df, state, md

        out_map = dict(self.outputs or {})
        if not out_map:
            @dg.asset(
                key=dg.AssetKey.from_user_string(self.asset_name),
                ins=ins,
                description=description,
                group_name=self.group_name,
                kinds=kinds,
                deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
                owners=self.owners or None,
                tags=tags or None,
                retry_policy=retry_policy,
            )
            def _chain(context: dg.AssetExecutionContext, **kwargs) -> pd.DataFrame:
                df, _state, md = _execute(context, kwargs)
                context.add_output_metadata(md)
                return df

            return dg.Definitions(assets=[_chain])

        outs = {
            "result": dg.AssetOut(
                key=dg.AssetKey.from_user_string(self.asset_name), description=description,
                group_name=self.group_name, kinds=kinds, owners=self.owners or None, tags=tags or None,
            )
        }
        out_names = {}
        for i, (name, key) in enumerate(out_map.items()):
            outs[f"out_{i}"] = dg.AssetOut(
                key=dg.AssetKey.from_user_string(key), description=f"Output {name!r} of {self.asset_name}",
                group_name=self.group_name, kinds=kinds, owners=self.owners or None, tags=tags or None,
            )
            out_names[f"out_{i}"] = name

        @dg.multi_asset(
            name=self.asset_name.replace("/", "__").replace("-", "_"),
            outs=outs,
            ins=ins,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            retry_policy=retry_policy,
        )
        def _chain_multi(context: dg.AssetExecutionContext, **kwargs):
            df, state, md = _execute(context, kwargs)
            yield dg.Output(df, output_name="result", metadata=md)
            for out_name, name in out_names.items():
                frame = state.frame(name)
                yield dg.Output(frame, output_name=out_name, metadata={
                    "dagster/row_count": dg.MetadataValue.int(len(frame)), **_preview(frame),
                })

        return dg.Definitions(assets=[_chain_multi])
