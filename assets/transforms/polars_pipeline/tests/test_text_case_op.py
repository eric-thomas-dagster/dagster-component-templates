"""The `text_case` op on polars_pipeline: same results as pandas_pipeline."""
import pytest

from .conftest import load_component_module

pl = pytest.importorskip("polars")

import dagster as dg


@pytest.fixture()
def mod():
    return load_component_module()


DF = pl.DataFrame({"name": ["SAM MOORE", "kira evans", None], "n": [1, 2, 3]})


def _run(mod, op):
    @dg.asset
    def src():
        return DF

    comp = mod.PolarsPipelineComponent(asset_name="out_asset", upstream_asset_key="src", operations=[op])
    defs = dg.Definitions.merge(dg.Definitions(assets=[src]), comp.build_defs(None))
    out = dg.materialize([src, defs.get_assets_def(dg.AssetKey("out_asset"))],
                         resources={"io_manager": dg.InMemoryIOManager()}).output_for_node("out_asset")
    return out.collect() if hasattr(out, "collect") else out


@pytest.mark.parametrize("case, expected", [
    ("upper", ["SAM MOORE", "KIRA EVANS", None]),
    ("lower", ["sam moore", "kira evans", None]),
    ("title", ["Sam Moore", "Kira Evans", None]),
    ("sentence", ["Sam moore", "Kira evans", None]),
])
def test_cases_in_place(mod, case, expected):
    out = _run(mod, {"op": "text_case", "columns": ["name"], "case": case})
    assert out["name"].to_list() == expected and out.columns == ["name", "n"]


def test_suffix(mod):
    out = _run(mod, {"op": "text_case", "columns": ["name"], "case": "sentence", "suffix": "_s"})
    assert out["name"][0] == "SAM MOORE" and out["name_s"][0] == "Sam moore"


def test_missing_columns_fails_at_load(mod):
    with pytest.raises(Exception):
        mod.PolarsPipelineComponent(asset_name="x", upstream_asset_key="src",
                                    operations=[{"op": "text_case", "case": "upper"}]).build_defs(None)
