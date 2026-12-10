"""Indicators checked against hand-computed values; patterns on constructed price paths; real Dagster materialization."""
import os

import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import make_bars


def _cfg(mod, **over):
    c = mod.TechnicalIndicatorsComponent(asset_name="sig", upstream_asset_key="bars", **over)
    return c, c._cfg()


def test_sma_rsi_values(mod):
    _, cfg = _cfg(mod, sma_windows=[3, 5])
    df = mod.compute_indicators(make_bars("A", [1, 2, 3, 4, 5, 6]), cfg)
    assert df["sma_3"].iloc[-1] == pytest.approx(5.0) and np.isnan(df["sma_5"].iloc[3])
    up_only = mod.compute_indicators(make_bars("A", range(1, 40)), cfg)
    assert up_only["rsi"].iloc[-1] == 100.0                       # no losses at all


def test_golden_cross_breakout_and_volume_spike_on_the_last_bar(mod):
    closes = [100 - i * 0.5 for i in range(60)] + [80 + i * 3 for i in range(25)]   # long fall, sharp rally
    vols = np.full(len(closes), 1000.0); vols[-1] = 5000
    c, _ = _cfg(mod)
    out = c.transform(make_bars("UP", closes, vols))
    row = out.iloc[0]
    assert "breakout" in row["patterns"] and "volume_spike" in row["patterns"] and "rsi_overbought" in row["patterns"]
    full = c.model_copy(update={"output": "all"}).transform(make_bars("UP", closes, vols))
    assert full["patterns"].str.contains("golden_cross").sum() == 1    # crosses exactly once on the way up


def test_latest_signal_and_column_mapping(mod):
    down = make_bars("DN", [100 - i for i in range(70)]).rename(columns={"close": "adj_close", "symbol": "ticker"})
    c, _ = _cfg(mod, symbol_column="ticker", price_columns={"close": "adj_close"})
    out = c.transform(down)
    assert list(out.columns[:6]) == ["symbol", "timestamp", "close", "change_pct", "signal", "patterns"]
    # a steady fall is both a breakdown (bearish) and RSI oversold (bullish): they cancel out
    assert out.loc[0, "patterns"] == "breakdown, rsi_oversold" and out.loc[0, "signal"] == "neutral"
    bear_only = c.model_copy(update={"patterns": ["breakdown", "death_cross"]}).transform(down)
    assert bear_only.loc[0, "signal"] == "bearish"


def test_pattern_subset_and_validation(mod):
    c, _ = _cfg(mod, patterns=["breakout"])
    out = c.transform(make_bars("DN", [100 - i for i in range(70)]))
    assert out.loc[0, "patterns"] == "" and out.loc[0, "signal"] == "neutral"
    with pytest.raises(Exception, match="unknown pattern"):
        mod.TechnicalIndicatorsComponent(asset_name="a", upstream_asset_key="b", patterns=["cup_and_handle"])
    with pytest.raises(Exception, match="missing column"):
        c.transform(pd.DataFrame({"symbol": ["A"], "close": [1.0]}))


def test_materializes_with_charts(mod, tmp_path):
    bars = pd.concat([make_bars("AAA", 100 + np.sin(np.arange(80) / 5) * 5), make_bars("BBB", np.linspace(50, 80, 80))])

    @dg.asset(name="bars")
    def bars_asset():
        return bars

    c = mod.TechnicalIndicatorsComponent(asset_name="signals", upstream_asset_key="bars", chart_dir=str(tmp_path))
    result = dg.materialize([bars_asset, *c.build_defs(None).assets])
    assert result.success
    out = result.output_for_node("signals")
    assert out["symbol"].tolist() == ["AAA", "BBB"]
    assert all(os.path.getsize(p) > 5000 for p in out["chart_path"])
    assert out["chart_path"][1].endswith("BBB_" + out["timestamp"][1].strftime("%Y-%m-%d") + ".png")
    md = result.asset_materializations_for_node("signals")[0].metadata
    assert set(md["signals"].value) == {"AAA", "BBB"}
