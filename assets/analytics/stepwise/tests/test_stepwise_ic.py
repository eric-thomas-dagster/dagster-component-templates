"""criterion='aic' / 'bic' on StepwiseComponent: R's step() on OLS / binomial logit, as
Alteryx's Stepwise tool runs it. Tiny data; the expected subsets follow from how the data
is built (x3 is unrelated to y)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _data():
    rng = np.random.default_rng(0)
    n = 60
    x1, x2, x3 = rng.normal(size=n), rng.normal(size=n), rng.normal(size=n)
    y = 1.0 + 2.0 * x1 - 3.0 * x2 + rng.normal(scale=0.5, size=n)
    logit = 0.5 + 3.0 * x1
    yb = (rng.uniform(size=n) < 1 / (1 + np.exp(-logit))).astype(int)
    return pd.DataFrame({"x1": x1, "x2": x2, "x3": x3, "y": y, "yb": yb})


def _run(mod, df, **kwargs):
    comp = mod.StepwiseComponent(asset_name="sw", upstream_asset_key="src", **kwargs)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return df

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("sw"), result.asset_materializations_for_node("sw")[0].metadata


@pytest.mark.parametrize("direction", ["backward", "both", "forward"])
def test_aic_ols_drops_the_noise_feature(mod, direction):
    df = _data()
    out, md = _run(mod, df, target_column="y", feature_columns=["x1", "x2", "x3"], task_type="regression",
                   criterion="aic", direction=direction)
    sel = out.set_index("feature")["selected"].to_dict()
    assert sel == {"intercept": True, "x1": True, "x2": True, "x3": False}
    # the final model is plain OLS on the kept features
    X = np.column_stack([np.ones(len(df)), df["x1"], df["x2"]])
    beta = np.linalg.lstsq(X, df["y"].to_numpy(), rcond=None)[0]
    got = out.set_index("feature").loc[["intercept", "x1", "x2"], "coef"].to_numpy()
    assert np.allclose(got, beta, atol=1e-9)
    assert pd.isna(out.set_index("feature").loc["x3", "coef"])
    assert md["selected_features"].value == "x1, x2"


def test_aic_value_matches_extract_aic(mod):
    df = _data()
    out, md = _run(mod, df, target_column="y", feature_columns=["x1", "x2", "x3"], task_type="regression",
                   criterion="aic", direction="backward")
    X = np.column_stack([np.ones(len(df)), df["x1"], df["x2"]])
    resid = df["y"].to_numpy() - X @ np.linalg.lstsq(X, df["y"].to_numpy(), rcond=None)[0]
    n = len(df)
    expected = n * np.log(np.sum(resid ** 2) / n) + 2 * 3  # R: extractAIC(lm)
    assert md["aic"].value == pytest.approx(expected, rel=1e-12)


def test_bic_logit(mod):
    df = _data()
    out, _ = _run(mod, df, target_column="yb", feature_columns=["x1", "x2", "x3"], task_type="classification",
                  criterion="bic", direction="backward")
    sel = out.set_index("feature")["selected"].to_dict()
    assert sel["x1"] is True or sel["x1"] == True  # noqa: E712
    assert bool(sel["x3"]) is False
    assert {"coef", "std_err", "p_value"} <= set(out.columns)


def test_bad_criterion(mod):
    comp = mod.StepwiseComponent(asset_name="sw", upstream_asset_key="src", target_column="y",
                                 feature_columns=["x1"], criterion="r2")
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return _data()

    with pytest.raises(Exception, match="criterion"):
        dg.materialize([src, asset_def])
