"""The `text_case` op: upper / lower / title / sentence, in place or into <col><suffix>; NULLs stay NULL."""
import dagster as dg
import pandas as pd
import pytest


def _run(mod, df, op):
    @dg.asset
    def src():
        return df

    comp = mod.PandasPipelineComponent(asset_name="out_asset", upstream_asset_key="src", operations=[op])
    defs = dg.Definitions.merge(dg.Definitions(assets=[src]), comp.build_defs(None))
    return dg.materialize([src, defs.get_assets_def(dg.AssetKey("out_asset"))]).output_for_node("out_asset")


DF = pd.DataFrame({"name": ["SAM MOORE", "kira evans", None], "n": [1, 2, 3]})


@pytest.mark.parametrize("case, expected", [
    ("upper", ["SAM MOORE", "KIRA EVANS", None]),
    ("lower", ["sam moore", "kira evans", None]),
    ("title", ["Sam Moore", "Kira Evans", None]),
    ("sentence", ["Sam moore", "Kira evans", None]),
])
def test_cases_in_place(mod, case, expected):
    out = _run(mod, DF, {"op": "text_case", "columns": ["name"], "case": case})
    assert [None if pd.isna(v) else v for v in out["name"]] == expected
    assert list(out.columns) == ["name", "n"]


def test_suffix_keeps_original(mod):
    out = _run(mod, DF, {"op": "text_case", "columns": "name", "case": "title", "suffix": "_clean"})
    assert out["name"].iloc[0] == "SAM MOORE" and out["name_clean"].iloc[0] == "Sam Moore"


@pytest.mark.parametrize("op", [{"op": "text_case", "case": "upper"}, {"op": "text_case", "columns": ["name"], "case": "camel"}])
def test_bad_settings(mod, op):
    with pytest.raises(Exception, match="text_case op"):
        _run(mod, DF, op)
