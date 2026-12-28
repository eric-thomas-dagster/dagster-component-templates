"""family on CountRegressionComponent: poisson, quasi_poisson (R quasipoisson) and
negative_binomial (R MASS::glm.nb), the Alteryx Count Regression distributions."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _data():
    rng = np.random.default_rng(1)
    x = rng.normal(size=80)
    mu = np.exp(0.5 + 0.4 * x)
    y = rng.negative_binomial(n=2.0, p=2.0 / (2.0 + mu))  # overdispersed counts
    return pd.DataFrame({"x": x, "y": y})


def _coefs(mod, family):
    comp = mod.CountRegressionComponent(asset_name="cr", upstream_asset_key="src", target_column="y",
                                        feature_columns=["x"], output_mode="coefficients", family=family)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return _data()

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("cr").set_index("feature")


def test_quasi_poisson_same_coefficients_scaled_errors(mod):
    import statsmodels.api as sm

    p = _coefs(mod, "poisson")
    q = _coefs(mod, "quasi_poisson")
    assert np.allclose(p["coef"], q["coef"], atol=1e-10)
    df = _data()
    res = sm.GLM(df["y"], sm.add_constant(df[["x"]]), family=sm.families.Poisson()).fit()
    dispersion = float(res.pearson_chi2 / res.df_resid)
    assert np.allclose(q["std_err"], p["std_err"] * np.sqrt(dispersion), rtol=1e-8)


def test_negative_binomial_has_alpha_and_close_coefficients(mod):
    nb = _coefs(mod, "negative_binomial")
    assert "alpha" in nb.index and nb.loc["alpha", "coef"] > 0
    assert nb.loc["x", "coef"] == pytest.approx(0.4, abs=0.25)


def test_predictions_mode_default_poisson(mod):
    comp = mod.CountRegressionComponent(asset_name="cr", upstream_asset_key="src", target_column="y",
                                        feature_columns=["x"])
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return _data()

    out = dg.materialize([src, asset_def]).output_for_node("cr")
    assert (out["predicted_count"] > 0).all()
