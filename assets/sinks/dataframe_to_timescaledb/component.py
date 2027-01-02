"""DataFrame -> TimescaleDB hypertable, auto-converting the destination table on write.

A thin wrapper over the generic dataframe_to_table path: writes via pandas `to_sql()` against a
TimescaleDBResource's SQLAlchemy engine, then calls that resource's own `create_hypertable()` --
idempotent (`if_not_exists => TRUE`), so it's safe to call on every single materialization, not
just the first. Without this component, a hypertable target must be pre-converted by hand (e.g. a
one-off asset calling `create_hypertable` before `dataframe_to_table` ever writes to it) -- this
closes that gap (see vendors/timescaledb.md's own roadmap).

Requires a registered `TimescaleDBResourceComponent` (resources/timescaledb_resource) -- this
component is deliberately thin and has no inline connection fields of its own; it reuses that
resource's connection + `create_hypertable()` rather than duplicating TimescaleDB-specific
connection logic here.
"""
from typing import Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator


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


class DataframeToTimescaleDBComponent(dg.Component, dg.Model, dg.Resolvable):
    """Write a Pandas DataFrame into a TimescaleDB table, auto-converting it to a hypertable.

    Example:
        ```yaml
        type: dagster_community_components.DataframeToTimescaleDBComponent
        attributes:
          asset_name: timescaledb_events_load
          upstream_asset_key: events_clean
          resource_key: timescaledb_resource
          table: events
          time_column: ts
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame.")
    resource_key: str = Field(
        description=(
            "Key of a registered TimescaleDBResourceComponent (resources/timescaledb_resource). "
            "Required -- this sink reuses that resource's SQLAlchemy engine AND its "
            "create_hypertable() helper rather than duplicating TimescaleDB connection logic here."
        ),
    )
    table: str = Field(description="Destination table name.")
    time_column: str = Field(
        default="timestamp",
        description=(
            "Time column the table is partitioned by once converted to a hypertable -- passed "
            "straight to create_hypertable(table, time_column). Must already exist in the "
            "DataFrame's columns (and therefore the destination table) on the first write."
        ),
    )
    if_exists: str = Field(
        default="append",
        description=(
            "Passed to pandas to_sql(): 'append' (default) or 'replace'. 'replace' drops and "
            "recreates the table as a plain (non-hypertable) table on every run -- "
            "create_hypertable() is called again after every write regardless, so the table is "
            "always converted back, but 'replace' means TimescaleDB re-partitions it from empty "
            "each time rather than accumulating chunks. 'append' is almost always what you want."
        ),
    )
    group_name: Optional[str] = Field(default="timescaledb", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'timescaledb').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Write to TimescaleDB", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("timescaledb")

        @dg.asset(
            required_resource_keys={_self.resource_key},
            key=dg.AssetKey.from_user_string(_self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(_self.upstream_asset_key))},
            group_name=_self.group_name,
            kinds=kinds,
            owners=_self.owners,
            tags=_self.tags,
            description=_self.description or (
                f"Write DataFrame into TimescaleDB hypertable {_self.table} (auto-converted via create_hypertable)."
            ),
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> dg.MaterializeResult:
            # partition bridge dict-concat: when an unpartitioned asset consumes a partitioned
            # upstream, Dagster's IO manager loads ALL partitions as a dict; concat to a single
            # DataFrame before any DataFrame ops (same convention as dataframe_to_clickhouse).
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()

            resource = getattr(context.resources, _self.resource_key)
            engine = resource.get_engine()

            context.log.info(f"TimescaleDB write: {_self.table} ({len(upstream)} rows, {len(upstream.columns)} cols)")
            upstream.to_sql(_self.table, engine, if_exists=_self.if_exists, index=False)

            # Idempotent (if_not_exists => TRUE inside the resource method) -- always safe to call,
            # not just on the very first write, so 'replace' re-converting an emptied-then-reloaded
            # table back into a hypertable every run is correct, not wasted work.
            resource.create_hypertable(_self.table, _self.time_column)

            metadata: Dict[str, Any] = {
                "dagster/row_count": dg.MetadataValue.int(len(upstream)),
                "row_count": dg.MetadataValue.int(len(upstream)),
                "column_count": dg.MetadataValue.int(len(upstream.columns)),
                "timescaledb_table": _self.table,
                "timescaledb_time_column": _self.time_column,
            }
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_asset])
