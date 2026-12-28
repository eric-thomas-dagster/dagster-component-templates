"""test_size=0 and split_labels on CreateSamplesComponent (Alteryx Create Samples:
Estimation / Validation / Holdout percentages, Holdout often 0)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, **kwargs):
    comp = mod.CreateSamplesComponent(asset_name="samples", upstream_asset_key="src", **kwargs)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"id": range(20)})

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("samples")


def test_holdout_zero_estimation_validation(mod):
    out = _run(mod, test_size=0.0, validation_size=0.3, split_labels={"train": "E", "validation": "V", "test": "H"})
    assert out["split"].value_counts().to_dict() == {"E": 14, "V": 6}
    assert out["id"].tolist() == list(range(20))  # input order kept


def test_three_way_with_labels_and_seed(mod):
    a = _run(mod, test_size=0.25, validation_size=0.25, random_state=5,
             split_labels={"train": "E", "validation": "V", "test": "H"})
    b = _run(mod, test_size=0.25, validation_size=0.25, random_state=5,
             split_labels={"train": "E", "validation": "V", "test": "H"})
    assert a["split"].value_counts().to_dict() == {"E": 10, "V": 5, "H": 5}
    assert a["split"].tolist() == b["split"].tolist()


def test_sizes_must_leave_training_rows(mod):
    comp = mod.CreateSamplesComponent(asset_name="samples", upstream_asset_key="src", test_size=0.5,
                                      validation_size=0.5)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"id": range(4)})

    with pytest.raises(Exception, match="leave some rows"):
        dg.materialize([src, asset_def])
