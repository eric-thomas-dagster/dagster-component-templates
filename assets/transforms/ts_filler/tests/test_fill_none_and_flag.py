"""fill_method='none' and flag_column on TsFillerComponent (Alteryx TS Filler inserts the
missing timestamps with Null values)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_none_leaves_nulls_and_flags_inserted_rows(mod):
    comp = mod.TsFillerComponent(asset_name="filled", upstream_asset_key="src", date_column="d",
                                 frequency="D", fill_method="none", flag_column="Filled")
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"d": ["2024-01-01", "2024-01-03", "2024-01-04"], "v": [1.0, 3.0, 4.0]})

    result = dg.materialize([src, asset_def])
    assert result.success
    out = result.output_for_node("filled")
    assert out["d"].dt.strftime("%Y-%m-%d").tolist() == ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"]
    assert pd.isna(out["v"].iloc[1]) and out["v"].iloc[2] == 3.0
    assert out["Filled"].tolist() == [False, True, False, False]
