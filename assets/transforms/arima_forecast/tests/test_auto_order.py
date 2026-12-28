"""auto_order on ArimaForecastComponent (auto.arima-style: KPSS for d, AICc over p and q).
Tiny series and max_p = max_q = 1 to keep it cheap."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _frame(values):
    return pd.DataFrame({"ts": pd.date_range("2024-01-01", periods=len(values), freq="D"), "value": values})


def test_trend_is_differenced_noise_is_not(mod):
    rng = np.random.default_rng(0)
    trend = pd.Series(np.arange(40) * 2.0 + rng.normal(scale=0.3, size=40))
    noise = pd.Series(rng.normal(size=40))
    (_, d_trend, _), _ = mod._auto_arima_order(trend, 1, 1, (0, 0, 0, 0))
    (_, d_noise, _), trend_noise = mod._auto_arima_order(noise, 1, 1, (0, 0, 0, 0))
    assert d_trend >= 1
    assert d_noise == 0 and trend_noise == "c"


def test_component_forecasts_with_auto_order(mod):
    rng = np.random.default_rng(1)
    comp = mod.ArimaForecastComponent(asset_name="fc", upstream_asset_key="src", date_column="ts",
                                      value_column="value", forecast_periods=3, auto_order=True,
                                      max_p=1, max_q=1)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        return _frame(np.cumsum(rng.normal(size=30)) + 10)

    result = dg.materialize([src, asset_def])
    assert result.success
    out = result.output_for_node("fc")
    assert len(out) == 3 and out["value"].notna().all()
