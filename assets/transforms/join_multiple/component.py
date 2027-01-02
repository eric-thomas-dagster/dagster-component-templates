"""Join Multiple: join N DataFrame assets on key fields in one step (Alteryx Join Multiple).

`dataframe_join` joins two inputs (plus `additional_asset_keys` chained on the same `on`). This component is
Alteryx's Join Multiple tool:

- every input has its own key columns (`join_keys`, one list per input) or all share `on`;
- `how: outer` (default) keeps every record from every input, matched where the keys agree; a record found
  only in input 3 still matches input 4's record with the same key (keys are coalesced as inputs are added);
  `how: inner` keeps only records that join from all inputs ("Output only records that join from all inputs");
- every input's fields are kept, keys included. A field whose name is already in the output is renamed with
  `clash_prefix` (default `Input_#{n}_`, n = the input's 1-based position), as Alteryx names them;
- `on_many_to_many` reports keys repeated on both sides of a join (Alteryx's multidimensional join warning).
"""
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator


def _join_multiple(frames: List["pd.DataFrame"], keys: List[List[str]], how: str = "outer",
                   clash_prefix: str = "Input_#{n}_", on_many_to_many: str = "warn", log: Any = None) -> "pd.DataFrame":
    """The join itself (pure pandas, no Dagster): see the module docstring."""
    if len(frames) < 2:
        raise ValueError("join_multiple: needs at least two inputs.")
    width = len(keys[0])
    if any(len(k) != width for k in keys):
        raise ValueError(f"join_multiple: every input needs the same number of join keys, got {keys}.")
    for n, (df, k) in enumerate(zip(frames, keys), 1):
        missing = [c for c in k if c not in df.columns]
        if missing:
            raise KeyError(f"join_multiple: input #{n} has no key column(s) {missing}.")

    hidden = [f"__jm_key_{j}__" for j in range(width)]
    right_hidden = [f"__jm_rkey_{j}__" for j in range(width)]
    first = frames[0].reset_index(drop=True)
    acc = first.assign(**{h: first[c] for h, c in zip(hidden, keys[0])})
    for n, (df, k) in enumerate(zip(frames[1:], keys[1:]), 2):
        df = df.reset_index(drop=True)
        taken = set(acc.columns)
        renames = {c: f"{clash_prefix.format(n=n)}{c}" for c in df.columns if c in taken}
        right = df.rename(columns=renames)
        right = right.assign(**{h: df[c] for h, c in zip(right_hidden, k)})
        if on_many_to_many != "allow":
            dup_l = acc[hidden].duplicated(keep=False)
            dup_r = right[right_hidden].duplicated(keep=False)
            both = set(map(tuple, acc.loc[dup_l, hidden].values.tolist())) & set(
                map(tuple, right.loc[dup_r, right_hidden].values.tolist()))
            if both:
                msg = (f"join_multiple: {len(both)} key value(s) repeat in both the joined inputs and input #{n} "
                       f"(many-to-many join), e.g. {sorted(both, key=str)[:3]}.")
                if on_many_to_many == "error":
                    raise ValueError(msg)
                if log is not None:
                    log.warning(msg)
        acc = acc.merge(right, how=how, left_on=hidden, right_on=right_hidden)
        for h, rh in zip(hidden, right_hidden):
            acc[h] = acc[h].combine_first(acc[rh])
        acc = acc.drop(columns=right_hidden)
    return acc.drop(columns=hidden).reset_index(drop=True)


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


class JoinMultipleComponent(dg.Component, dg.Model, dg.Resolvable):
    """Join N upstream DataFrames on key fields (Alteryx Join Multiple). See the module docstring."""

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_keys: Union[str, List[str]] = Field(
        description="The inputs, in order (#1, #2, ...): two or more upstream DataFrame asset keys.",
    )
    on: Optional[List[str]] = Field(
        default=None, description="Key column(s) with the same name in every input. Set this or join_keys.",
    )
    join_keys: Optional[List[List[str]]] = Field(
        default=None,
        description="Key column(s) per input, one list per upstream_asset_keys entry, in the same order "
                    "(e.g. [[cust_id], [customer], [id]]). Set this or on.",
    )
    how: Literal["outer", "inner"] = Field(
        default="outer",
        description="'outer' (default): every record from every input. 'inner': only records that join from "
                    "all inputs (Alteryx 'Output only records that join from all inputs').",
    )
    clash_prefix: str = Field(
        default="Input_#{n}_",
        description="Prefix for a field whose name is already in the output; {n} is the input's 1-based "
                    "position (default 'Input_#{n}_', Alteryx's naming).",
    )
    on_many_to_many: Literal["allow", "warn", "error"] = Field(
        default="warn",
        description="A key value repeated on both sides of a join multiplies rows: 'warn' (default) logs it, "
                    "'error' fails the run, 'allow' says nothing.",
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Defaults to ['pandas'].")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="multi", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if len(self.upstream_asset_keys) < 2:
            raise ValueError("JoinMultipleComponent: upstream_asset_keys needs at least two inputs.")
        if bool(self.on) == bool(self.join_keys):
            raise ValueError("JoinMultipleComponent: set exactly one of `on` or `join_keys`.")
        if self.join_keys and len(self.join_keys) != len(self.upstream_asset_keys):
            raise ValueError("JoinMultipleComponent: join_keys needs one key list per upstream_asset_keys entry.")
        if "{n}" not in self.clash_prefix:
            raise ValueError("JoinMultipleComponent: clash_prefix must contain {n} so each input's fields stay distinct.")
        return self

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        keys = [list(self.on)] * len(self.upstream_asset_keys) if self.on else [list(k) for k in self.join_keys]
        how, clash_prefix, m2m = self.how, self.clash_prefix, self.on_many_to_many
        n_inputs = len(self.upstream_asset_keys)
        ins = {f"input_{i}": dg.AssetIn(key=dg.AssetKey.from_user_string(k)) for i, k in enumerate(self.upstream_asset_keys)}

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins=ins,
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])] or None,
            group_name=self.group_name,
            description=self.description or f"Join of {n_inputs} inputs ({how}).",
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"pandas"},
        )
        def _asset(context: dg.AssetExecutionContext, **inputs) -> pd.DataFrame:
            frames = []
            for i in range(n_inputs):
                df = inputs[f"input_{i}"]
                if hasattr(df, "to_pandas") and not isinstance(df, pd.DataFrame):
                    df = df.to_pandas()
                frames.append(df)
            out = _join_multiple(frames, keys, how=how, clash_prefix=clash_prefix, on_many_to_many=m2m, log=context.log)
            context.add_output_metadata({
                "dagster/row_count": dg.MetadataValue.int(len(out)),
                "input_rows": dg.MetadataValue.json([len(f) for f in frames]),
            })
            return out

        return dg.Definitions(assets=[_asset])
