"""JSON Parse, long format: one output row per JSON leaf value (Alteryx JSON Parse).

`json_flatten` and `json_path_extractor` turn JSON into columns. Alteryx's JSON Parse tool instead turns each
JSON document into rows: one row per leaf value, with the leaf's path in `JSON_Name` and its value in
`JSON_ValueString` (or, with `typed_values: true`, in `JSON_ValueString` / `JSON_ValueInt` / `JSON_ValueFloat` /
`JSON_ValueBool` by type, as Alteryx's "Output values into data type specific fields"). The input row's other
columns are repeated on each of its output rows.

Paths join keys with `.` and give array items their 0-based index: `{"a": {"b": [10, 20]}}` gives `a.b.0` and
`a.b.1`. A JSON null is a row with null values; empty objects and arrays give no rows.
"""
import json
from typing import Any, Dict, Iterator, List, Literal, Optional, Tuple

import dagster as dg
import pandas as pd
from pydantic import Field


def _leaves(value: Any, path: str = "") -> Iterator[Tuple[str, Any]]:
    """(path, leaf value) for every scalar in a parsed JSON document, in document order."""
    if isinstance(value, dict):
        for k, v in value.items():
            yield from _leaves(v, f"{path}.{k}" if path else str(k))
    elif isinstance(value, list):
        for i, v in enumerate(value):
            yield from _leaves(v, f"{path}.{i}" if path else str(i))
    else:
        yield path, value


def _parse_long(df: "pd.DataFrame", json_column: str, typed_values: bool = False, drop_json_column: bool = False,
                on_invalid: str = "fail", name_column: str = "JSON_Name") -> "pd.DataFrame":
    """The parse itself (pure pandas, no Dagster): see the module docstring."""
    if json_column not in df.columns:
        raise KeyError(f"json_parse_long: column {json_column!r} not found (have {list(df.columns)[:10]}).")
    keep = [c for c in df.columns if not (drop_json_column and c == json_column)]
    value_cols = (["JSON_ValueString", "JSON_ValueInt", "JSON_ValueFloat", "JSON_ValueBool"]
                  if typed_values else ["JSON_ValueString"])
    rows: List[Dict[str, Any]] = []
    for rec in df.to_dict("records"):
        raw = rec[json_column]
        if raw is None or (isinstance(raw, float) and raw != raw):
            continue
        try:
            doc = raw if isinstance(raw, (dict, list)) else json.loads(raw)
        except (TypeError, ValueError) as e:
            if on_invalid == "fail":
                raise ValueError(f"json_parse_long: invalid JSON in {json_column!r}: {str(raw)[:200]!r} ({e})") from e
            if on_invalid == "skip":
                continue
            rows.append({**{c: rec[c] for c in keep}, name_column: None,
                         **{c: None for c in value_cols}, "JSON_Error": str(e)})
            continue
        base = {c: rec[c] for c in keep}
        for path, v in _leaves(doc):
            out = {**base, name_column: path, **{c: None for c in value_cols}}
            if v is not None:
                if isinstance(v, bool):
                    out["JSON_ValueString"] = "true" if v else "false"
                    if typed_values:
                        out["JSON_ValueBool"] = v
                elif isinstance(v, int):
                    out["JSON_ValueString"] = str(v)
                    if typed_values:
                        out["JSON_ValueInt"] = v
                elif isinstance(v, float):
                    out["JSON_ValueString"] = json.dumps(v)
                    if typed_values:
                        out["JSON_ValueFloat"] = v
                else:
                    out["JSON_ValueString"] = str(v)
            rows.append(out)
    cols = keep + [name_column] + value_cols + (["JSON_Error"] if on_invalid == "error_column" else [])
    out_df = pd.DataFrame(rows, columns=cols)
    if typed_values:
        out_df["JSON_ValueInt"] = out_df["JSON_ValueInt"].astype("Int64")
        out_df["JSON_ValueFloat"] = out_df["JSON_ValueFloat"].astype("Float64")
        out_df["JSON_ValueBool"] = out_df["JSON_ValueBool"].astype("boolean")
    return out_df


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


class JsonParseLongComponent(dg.Component, dg.Model, dg.Resolvable):
    """Parse a JSON string column into one row per leaf value (Alteryx JSON Parse). See the module docstring."""

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset holding the JSON column.")
    json_column: str = Field(description="Column with JSON text (or already-parsed dicts / lists).")
    typed_values: bool = Field(
        default=False,
        description="false (default): every value in JSON_ValueString. true: also JSON_ValueInt / JSON_ValueFloat / "
                    "JSON_ValueBool by type (Alteryx 'Output values into data type specific fields').",
    )
    drop_json_column: bool = Field(
        default=False, description="true: leave the JSON text column out of the output (it is kept by default).",
    )
    on_invalid: Literal["fail", "skip", "error_column"] = Field(
        default="fail",
        description="A value that is not valid JSON: 'fail' (default) fails the run, 'skip' drops the row, "
                    "'error_column' keeps one row with the parse error in a JSON_Error column.",
    )
    name_column: str = Field(default="JSON_Name", description="Name of the path column (default JSON_Name).")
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
        opts = dict(json_column=self.json_column, typed_values=self.typed_values,
                    drop_json_column=self.drop_json_column, on_invalid=self.on_invalid, name_column=self.name_column)

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or f"JSON in {self.json_column!r} parsed to one row per value.",
            owners=self.owners or [],
            tags=self.asset_tags or None,
            kinds=set(self.kinds) if self.kinds else {"pandas"},
        )
        def _asset(context: dg.AssetExecutionContext, upstream) -> pd.DataFrame:
            if hasattr(upstream, "to_pandas") and not isinstance(upstream, pd.DataFrame):
                upstream = upstream.to_pandas()
            out = _parse_long(upstream, **opts)
            context.add_output_metadata({"dagster/row_count": dg.MetadataValue.int(len(out))})
            return out

        return dg.Definitions(assets=[_asset])
