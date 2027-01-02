"""Materialize a literal DataFrame from YAML.

For small reference tables (region codes, fixture data, an inline-table source
ports), where carrying a CSV file alongside the project is overkill.
Rows and column dtypes live entirely in the defs.yaml — the asset has no
external dependency at runtime.

This component exists primarily so the `alteryx-to-dagster` migrator can
emit an inline-table source tools as a `defs.yaml` instead of a custom .py
asset, but it's useful on its own for any inline-data scenario.
"""
from typing import Annotated, Any, Dict, List, Optional, Union

import dagster as dg
from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import BeforeValidator, Field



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

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]



class InlineDataframeComponent(Component, Model, Resolvable):
    """Materialize a small literal DataFrame from inline YAML rows.

    Example:
        ```yaml
        type: dagster_community_components.InlineDataframeComponent
        attributes:
          asset_name: region_codes
          columns: [region_code, region_name]
          rows:
            - [N, North]
            - [S, South]
            - [E, East]
            - [W, West]
          group_name: reference
        ```

    With explicit dtypes (handy when row values arrive as strings — e.g.
    from an an ETL tool's inline-table XML — but downstream filters expect
    numeric comparisons):

        ```yaml
        attributes:
          asset_name: raw_sales
          columns: [region, product, quantity, unit_price]
          dtypes: {quantity: Int64, unit_price: float64}
          rows:
            - [North, Widget, "10", "5.50"]
            - [North, Gadget, "3", "12.00"]
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    # `List[str]` -- not `List[Union[str, int]]`. Alteryx workflows sometimes use
    # literal numeric column names ('1', '2', '3', ...), and YAML parses an unquoted
    # one as int (Dagster's Resolvable templating then coerces a quoted '1' back to
    # int 1 at resolve time too). A `Union[str, int]` element type used to tolerate
    # that, but it also makes the native "add a component" form render this field as
    # a number input, so you can't type a real column name into it. `_coerce_field_shapes`
    # below stringifies any int/float element before Pydantic validates, so the YAML
    # still resolves fine -- the DataFrame columns are always strings either way.
    columns: _StrList = Field(description="Column names, in order.")
    rows: List[List[Any]] = Field(
        default_factory=list,
        description="Each row is a list of values matching `columns` length.",
    )
    dtypes: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Per-column dtype overrides (e.g. {quantity: Int64, unit_price: float64, "
            "is_active: boolean}). Numeric dtypes route through pd.to_numeric so "
            "string-form values from YAML coerce cleanly. Defaults to pandas inference."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Defaults to ['inline', 'reference'].",
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Inline Dataframe', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        # Stringify column names — accept int (template-coerced from YAML
        # numeric-looking strings) but ensure pandas always sees str labels.
        columns = [str(c) for c in self.columns]
        rows = [list(r) for r in self.rows]
        dtypes = dict(self.dtypes or {})
        group_name = self.group_name
        description = self.description
        owners = self.owners or []

        _inferred_kinds = list(self.kinds or ["inline", "reference"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            from dagster import FreshnessPolicy
            _lag = timedelta(minutes=int(self.freshness_max_lag_minutes))
            _freshness_policy = (
                FreshnessPolicy.cron(deadline_cron=self.freshness_cron, lower_bound_delta=_lag)
                if self.freshness_cron
                else FreshnessPolicy.time_window(fail_window=_lag)
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            group_name=group_name,
            description=description,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _inline_asset(context: AssetExecutionContext):
            import pandas as pd

            # Preserve the column schema as declared. an inline-table source often
            # stores a CSV-shaped blob in a single `Field1` column on purpose
            # (downstream TextToColumns does the splitting). Auto-splitting
            # here breaks workflows that reference the single source column.
            df = pd.DataFrame(rows, columns=columns)
            # Coerce dtypes — numeric columns via to_numeric (handles "" / None
            # gracefully); everything else via astype. Catch overflow/cast
            # failures and fall back to string so a single bad value doesn't
            # take down the whole asset.
            for col, dtype in dtypes.items():
                if col not in df.columns:
                    context.log.warning(f"dtype set for unknown column {col!r}; ignoring.")
                    continue
                try:
                    if dtype in ("Int64", "Int32", "Int16", "Int8", "float64", "float32"):
                        df[col] = pd.to_numeric(df[col], errors="coerce").astype(dtype)
                    else:
                        df[col] = df[col].astype(dtype)
                except (ValueError, TypeError, OverflowError) as _cast_err:
                    context.log.warning(
                        f"inline_dataframe: failed to cast {col!r} to {dtype!r} "
                        f"({_cast_err}); leaving as object/string."
                    )
                    df[col] = df[col].astype(str)

            context.add_output_metadata({
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(
                    dg.TableSchema(columns=[
                        dg.TableColumn(name=str(c), type=str(df.dtypes[c]))
                        for c in df.columns
                    ])
                ),
            })
            return df

        return Definitions(assets=[_inline_asset])
