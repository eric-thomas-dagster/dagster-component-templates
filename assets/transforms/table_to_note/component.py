"""Table to Note: write the rows of a table as a short text, without AI. It costs nothing and says the same thing for the same rows."""

import json
import re
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field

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


def _fill(template: str, values: Dict[str, Any]) -> str:
    """Only names in braces that are there are filled in, so other braces stay as they are."""
    return re.sub(r"\{(\w+)\}", lambda m: str(values[m[1]]) if m[1] in values else m[0], template)


def _text(value: Any) -> str:
    return "" if value is None or value != value else str(value)


def write_note(rows: List[Dict[str, Any]], *, line: str, group_by: Optional[str], order: List[str], lines: Dict[str, str], most: int, empty: str) -> str:
    if not rows:
        return empty
    rows = [{k: _text(v) for k, v in r.items()} for r in rows]
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        groups.setdefault(r[group_by] if group_by else "", []).append(r)
    parts = []
    for name in [g for g in order if g in groups] + [g for g in groups if g not in order]:
        some = groups[name]
        text = [f"\u2022 {_fill(lines.get(name, line), r).strip()}" for r in some[:most]]
        if len(some) > most:
            text.append(f"\u2022 and {len(some) - most} more")
        parts.append("\n".join(([name] if name else []) + text))
    return "\n\n".join(parts)


class TableToNoteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Write the rows of a table as a short text to send or read, without AI."""

    asset_name: str = Field(description="Asset key, with / between its parts.")
    upstream_asset_key: Union[str, List[str]] = Field(description="The table to write about.")
    title: str = Field(default="{rows} rows", description="Title of the note. {rows} is how many rows there are.")
    line_template: str = Field(description="What each row becomes, with columns in braces, such as {name}: {amount}.")
    group_by: Optional[str] = Field(default=None, description="Column whose values become headings.")
    group_order: Optional[List[str]] = Field(default=None, description="The headings in the order you want them. Others follow after these.")
    group_line_templates: Optional[Dict[str, str]] = Field(default=None, description="Another line for the rows under a heading, as the heading and its line.")
    max_rows_per_group: int = Field(default=50, description="At most this many rows under each heading. The rest is counted.")
    empty_text: str = Field(default="Nothing to report.", description="The note when the table has no rows.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: team names (team:analytics) or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Key-value tags applied to the asset in the Dagster catalog.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("group_order", "deps", "owners"), tags=("asset_tags",), strs=("group_line_templates",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Table to Note", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), group_name=self.group_name, description=self.description or f"{self.upstream_asset_key} as a short text.",
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []], owners=self.owners, tags=self.asset_tags, kinds={"python", "text"},
        )
        def _note(context: dg.AssetExecutionContext, upstream: Any) -> Dict[str, Any]:
            import pandas as pd

            table = upstream if isinstance(upstream, pd.DataFrame) else pd.DataFrame(upstream)
            wanted = {n for t in [self.line_template, *(self.group_line_templates or {}).values()] for n in re.findall(r"\{(\w+)\}", t)} | ({self.group_by} if self.group_by else set())
            missing = sorted(wanted - set(map(str, table.columns))) if len(table) else []
            if missing:
                raise dg.Failure(f"{self.upstream_asset_key} has no column {', '.join(missing)}. It has: {', '.join(map(str, table.columns))}.")
            title = _fill(self.title, {"rows": len(table)})
            body = write_note(table.to_dict("records"), line=self.line_template, group_by=self.group_by, order=self.group_order or [], lines=self.group_line_templates or {}, most=self.max_rows_per_group, empty=self.empty_text)
            context.add_output_metadata({"title": title, "rows": len(table), "preview": dg.MetadataValue.md(f"**{title}**\n\n" + body.replace("\n", "  \n"))})
            # The shape an agent's answer has, so every step that sends one can send this too.
            answer = {"title": title, "body": body}
            return {"text": json.dumps(answer, ensure_ascii=False), "extracted": answer}

        return dg.Definitions(assets=[_note])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
