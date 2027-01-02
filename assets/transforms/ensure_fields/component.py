"""Ensure Fields (CReW macro): add the listed columns that the input lacks.

A listed column that already exists is left untouched (values and dtype). A missing one is added, filled with
`fill_value` (or the field's own `fill_value`), cast to `dtype` when one is given. `reorder: true` puts the listed
fields first, in the listed order, followed by the other columns in input order; by default added columns go at the
end, as the CReW macro appends them.
"""
from typing import Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field


def _ensure(df: "pd.DataFrame", fields: List[Union[str, Dict[str, Any]]], fill_value: Any = None,
            dtype: Optional[str] = None, reorder: bool = False) -> "pd.DataFrame":
    """The transform itself (pure pandas, no Dagster): see the module docstring."""
    out = df.copy()
    names: List[str] = []
    for f in fields:
        if isinstance(f, dict):
            if "name" not in f:
                raise ValueError(f"ensure_fields: a field given as a mapping needs a 'name' key, got {f!r}")
            name, fill, typ = str(f["name"]), f.get("fill_value", fill_value), f.get("dtype", dtype)
        else:
            name, fill, typ = str(f), fill_value, dtype
        if name not in names:
            names.append(name)
        if name in out.columns:
            continue
        col = pd.Series([fill] * len(out), index=out.index, dtype=object)
        if typ:
            try:
                col = col.astype(typ)
            except (TypeError, ValueError) as e:
                raise ValueError(
                    f"ensure_fields: can't make column {name!r} of dtype {typ!r} filled with {fill!r} ({e}). "
                    "Use a nullable dtype (Int64, Float64, boolean, string) for a null fill."
                ) from e
        else:
            col = col.infer_objects()
        out[name] = col
    if reorder:
        out = out[names + [c for c in out.columns if c not in set(names)]]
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


class EnsureFieldsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Add the listed columns that the input lacks (CReW Ensure Fields). See the module docstring."""

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset.")
    fields: List[Union[str, Dict[str, Any]]] = Field(
        description="Columns that must exist. Each entry is a column name, or a mapping {name, dtype, fill_value} "
                    "to give that column its own dtype / fill value.",
    )
    fill_value: Optional[Any] = Field(
        default=None, description="Value for the added columns (default null). Existing columns are never changed.",
    )
    dtype: Optional[str] = Field(
        default=None,
        description="pandas dtype for the added columns (e.g. 'string', 'Int64', 'Float64', 'boolean', "
                    "'datetime64[ns]'). Unset (default): inferred from fill_value.",
    )
    reorder: bool = Field(
        default=False,
        description="true: the listed fields come first, in the listed order, then the other columns in input "
                    "order. false (default): column order is kept and added columns go at the end.",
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
        opts = dict(fields=list(self.fields), fill_value=self.fill_value, dtype=self.dtype, reorder=self.reorder)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Input with every listed field present (missing ones added).",
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"pandas"},
        )
        def _asset(context: dg.AssetExecutionContext, upstream) -> pd.DataFrame:
            if hasattr(upstream, "to_pandas") and not isinstance(upstream, pd.DataFrame):
                upstream = upstream.to_pandas()
            out = _ensure(upstream, **opts)
            added = [c for c in out.columns if c not in upstream.columns]
            if added:
                context.log.info(f"ensure_fields: added {added}")
            context.add_output_metadata({
                "dagster/row_count": dg.MetadataValue.int(len(out)),
                "added_fields": dg.MetadataValue.json(added),
            })
            return out

        return dg.Definitions(assets=[_asset])
