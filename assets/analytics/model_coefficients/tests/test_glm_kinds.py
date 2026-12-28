"""model_kind glm_* on ModelCoefficientsComponent: unpenalized GLMs (R glm's estimates)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, df, kind, target="y"):
    comp = mod.ModelCoefficientsComponent(asset_name="mc", upstream_asset_key="src", target_column=target,
                                          feature_columns=["x"], model_kind=kind)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return df

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("mc").set_index("feature")


def test_glm_gamma_log_recovers_exact_coefficients(mod):
    x = np.linspace(0, 2, 9)
    df = pd.DataFrame({"x": x, "y": np.exp(1.0 + 0.5 * x)})
    out = _run(mod, df, "glm_gamma")
    assert out.loc["intercept", "coef"] == pytest.approx(1.0, abs=1e-8)
    assert out.loc["x", "coef"] == pytest.approx(0.5, abs=1e-8)


def test_glm_logistic_matches_unpenalized_logit(mod):
    import statsmodels.api as sm

    rng = np.random.default_rng(2)
    x = rng.normal(size=60)
    y = (rng.uniform(size=60) < 1 / (1 + np.exp(-(0.3 + 1.5 * x)))).astype(int)
    df = pd.DataFrame({"x": x, "y": y})
    out = _run(mod, df, "glm_logistic")
    ref = sm.Logit(df["y"], sm.add_constant(df[["x"]])).fit(disp=0)
    assert np.allclose(out["coef"].to_numpy(), ref.params.to_numpy(), atol=1e-6)
    assert np.allclose(out["std_err"].to_numpy(), ref.bse.to_numpy(), atol=1e-6)
    pen = _run(mod, df, "logistic")  # the old sklearn kind is unchanged: no standard errors
    assert pen["std_err"].isna().all()


def test_unknown_kind_fails(mod):
    comp = mod.ModelCoefficientsComponent(asset_name="mc", upstream_asset_key="src", target_column="y",
                                          feature_columns=["x"], model_kind="glm_tweedie")
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"x": [1.0, 2.0, 3.0], "y": [1.0, 2.0, 2.5]})

    with pytest.raises(Exception, match="model_kind"):
        dg.materialize([src, asset_def])
