"""auto_select on EtsForecastComponent (ets()-style choice of trend / damping / seasonality by AICc)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_seasonal_series_picks_a_seasonal_model(mod):
    pattern = np.array([10.0, 20.0, 30.0, 15.0])
    values = pd.Series(np.tile(pattern, 6) + np.linspace(0, 1, 24))
    trend, seasonal, damped = mod._auto_ets_components(values, 4)
    assert seasonal in ("add", "mul")


def test_no_seasonal_periods_means_no_seasonality(mod):
    values = pd.Series(np.linspace(1, 20, 20) + np.random.default_rng(0).normal(scale=0.2, size=20))
    trend, seasonal, damped = mod._auto_ets_components(values, None)
    assert seasonal is None


def test_component_forecasts_with_auto_select(mod):
    comp = mod.EtsForecastComponent(asset_name="fc", upstream_asset_key="src", date_column="ts",
                                    value_column="value", forecast_periods=4, seasonal_periods=4,
                                    auto_select=True)
    asset_def = list(comp.build_defs(None).assets)[0]

    @dg.asset(name="src")
    def src():
        vals = np.tile([10.0, 20.0, 30.0, 15.0], 5)
        return pd.DataFrame({"ts": pd.date_range("2024-01-01", periods=20, freq="D"), "value": vals})

    result = dg.materialize([src, asset_def])
    assert result.success
    assert len(result.output_for_node("fc")) >= 4
