"""Field Info (Alteryx): one row per input column describing it.

Output columns mirror Alteryx's Field Info tool: Name, Type, Size, Scale, Source, Description. Type is the Alteryx
type name pandas' dtype corresponds to (Bool, Byte, Int16, Int32, Int64, Float, Double, FixedDecimal, Date, Time,
DateTime, V_String, V_WString, Blob). Size is Alteryx's byte size for fixed types and the longest value's length
for text; Scale is the digits after the point for FixedDecimal (decimal.Decimal values), else 0. Source and
Description come from the optional `source` and `descriptions` fields (pandas keeps no such metadata).
"""
import datetime as _dt
import decimal as _decimal
from typing import Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field

_FIXED_SIZES = {"Bool": 1, "Byte": 1, "Int16": 2, "Int32": 4, "Int64": 8, "Float": 4, "Double": 8,
                "Date": 10, "Time": 8, "DateTime": 19}
_INT_TYPES = {"int8": "Byte", "uint8": "Byte", "int16": "Int16", "uint16": "Int32", "int32": "Int32",
              "uint32": "Int64", "int64": "Int64", "uint64": "Int64"}


def _text_size(s: "pd.Series") -> int:
    lens = s.dropna().map(lambda v: len(str(v)))
    return int(lens.max()) if len(lens) else 1


def _describe(s: "pd.Series"):
    """(Alteryx type, size, scale) for one column."""
    t = s.dtype
    kind = getattr(t, "kind", "O")
    name = str(t).lower()
    if pd.api.types.is_bool_dtype(t):
        return "Bool", 1, 0
    if pd.api.types.is_integer_dtype(t):
        typ = _INT_TYPES.get(name, "Int64")
        return typ, _FIXED_SIZES[typ], 0
    if pd.api.types.is_float_dtype(t):
        typ = "Float" if "32" in name else "Double"
        return typ, _FIXED_SIZES[typ], 0
    if pd.api.types.is_datetime64_any_dtype(t):
        return "DateTime", 19, 0
    if kind == "m":
        return "V_String", _text_size(s), 0
    vals = s.dropna()
    if len(vals):
        if all(isinstance(v, bool) for v in vals):
            return "Bool", 1, 0
        if all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
            return "Int64", 8, 0
        if all(isinstance(v, float) for v in vals):
            return "Double", 8, 0
        if all(isinstance(v, _decimal.Decimal) for v in vals):
            digits = [v.as_tuple() for v in vals if v.is_finite()]
            scale = max((max(-d.exponent, 0) for d in digits), default=0)
            whole = max((max(len(d.digits) + d.exponent, 1) for d in digits), default=1)
            return "FixedDecimal", whole + scale + (1 if scale else 0) + 1, scale
        if all(isinstance(v, _dt.datetime) for v in vals):
            return "DateTime", 19, 0
        if all(isinstance(v, _dt.date) for v in vals):
            return "Date", 10, 0
        if all(isinstance(v, _dt.time) for v in vals):
            return "Time", 8, 0
        if all(isinstance(v, (bytes, bytearray)) for v in vals):
            return "Blob", int(max(len(v) for v in vals)), 0
    text = [str(v) for v in vals]
    wide = any(not t_.isascii() for t_ in text)
    return ("V_WString" if wide else "V_String"), _text_size(s), 0


def _field_info(df: "pd.DataFrame", source: Optional[str] = None,
                descriptions: Optional[Dict[str, str]] = None, include_pandas_dtype: bool = False) -> "pd.DataFrame":
    """The transform itself (pure pandas, no Dagster): see the module docstring."""
    rows = []
    for col in df.columns:
        typ, size, scale = _describe(df[col])
        row = {"Name": str(col), "Type": typ, "Size": size, "Scale": scale,
               "Source": source, "Description": (descriptions or {}).get(str(col))}
        if include_pandas_dtype:
            row["PandasType"] = str(df[col].dtype)
        rows.append(row)
    cols = ["Name", "Type", "Size", "Scale", "Source", "Description"] + (["PandasType"] if include_pandas_dtype else [])
    out = pd.DataFrame(rows, columns=cols)
    out["Size"] = out["Size"].astype("int64")
    out["Scale"] = out["Scale"].astype("int64")
    return out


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


class FieldInfoComponent(dg.Component, dg.Model, dg.Resolvable):
    """One row per input column: Name, Type, Size, Scale, Source, Description (Alteryx Field Info)."""

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset to describe.")
    source: Optional[str] = Field(
        default=None,
        description="Text for the Source column on every row (Alteryx shows e.g. 'File: orders.csv'). "
                    "Default null.",
    )
    descriptions: Optional[Dict[str, str]] = Field(
        default=None, description="Optional {column: description} for the Description column. Default null.",
    )
    include_pandas_dtype: bool = Field(
        default=False, description="true: add a PandasType column with each column's pandas dtype.",
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Defaults to ['pandas'].")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        opts = dict(source=self.source, descriptions=self.descriptions,
                    include_pandas_dtype=self.include_pandas_dtype)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "One row per column of the upstream asset (Alteryx Field Info).",
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"pandas"},
        )
        def _asset(context: dg.AssetExecutionContext, upstream) -> pd.DataFrame:
            if hasattr(upstream, "to_pandas") and not isinstance(upstream, pd.DataFrame):
                upstream = upstream.to_pandas()
            out = _field_info(upstream, **opts)
            context.add_output_metadata({"dagster/row_count": dg.MetadataValue.int(len(out))})
            return out

        return dg.Definitions(assets=[_asset])
