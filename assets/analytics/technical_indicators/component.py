"""TechnicalIndicatorsComponent -- technical indicators, pattern detection and (optionally) one chart per symbol
for OHLCV bars, e.g. from market_data_ingestion.

Input: a long DataFrame with symbol, timestamp, open, high, low, close, volume (market_data_ingestion's shape;
other column names can be mapped).

Indicators (each optional): SMA and EMA windows, RSI (Wilder), MACD, Bollinger Bands, ATR, average volume.
Patterns, detected on each bar:
  golden_cross / death_cross          fast SMA crosses above / below slow SMA (first two sma_windows)
  rsi_overbought / rsi_oversold       RSI above / below the thresholds
  breakout / breakdown                close above the highest high / below the lowest low of the previous N bars
  macd_bullish_cross / macd_bearish_cross
  bollinger_upper_break / bollinger_lower_break
  volume_spike                        volume above volume_spike_multiple x its moving average

output: "latest" (default) -- one row per symbol with the last bar's values, its `patterns`, and a
`signal` (bullish / bearish / neutral, by counting bullish vs bearish patterns). "all" -- every bar with
every indicator and a `patterns` column.

chart_dir, if set, writes one PNG per symbol (close + SMAs + Bollinger band, RSI panel underneath) and adds a
`chart_path` column -- ready for report_tools_server's make_pptx / make_pdf, or a Slack/Teams post.
"""
import os
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
import numpy as np
import pandas as pd
from pydantic import Field, model_validator

BULLISH = {"golden_cross", "rsi_oversold", "breakout", "macd_bullish_cross", "bollinger_lower_break"}
BEARISH = {"death_cross", "rsi_overbought", "breakdown", "macd_bearish_cross", "bollinger_upper_break"}
ALL_PATTERNS = sorted(BULLISH | BEARISH | {"volume_spike"})


def _rsi(close: pd.Series, period: int) -> pd.Series:
    """Wilder's RSI (smoothed with alpha = 1/period, as charting platforms compute it)."""
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    rs = gain / loss.replace(0, np.nan)
    rsi = 100 - 100 / (1 + rs)
    return rsi.where(loss != 0, 100.0).where(gain.notna())


def compute_indicators(bars: pd.DataFrame, cfg: Dict[str, Any]) -> pd.DataFrame:
    """Indicators + per-bar pattern list for ONE symbol's bars (sorted by timestamp)."""
    df = bars.sort_values("timestamp").reset_index(drop=True).copy()
    close, high, low = df["close"].astype(float), df["high"].astype(float), df["low"].astype(float)

    for w in cfg["sma_windows"]:
        df[f"sma_{w}"] = close.rolling(w, min_periods=w).mean()
    for w in cfg["ema_windows"]:
        df[f"ema_{w}"] = close.ewm(span=w, adjust=False, min_periods=w).mean()
    if cfg["rsi_period"]:
        df["rsi"] = _rsi(close, cfg["rsi_period"])
    if cfg["macd"]:
        fast, slow, sig = cfg["macd"]
        df["macd"] = close.ewm(span=fast, adjust=False, min_periods=slow).mean() - close.ewm(span=slow, adjust=False, min_periods=slow).mean()
        df["macd_signal"] = df["macd"].ewm(span=sig, adjust=False, min_periods=sig).mean()
        df["macd_hist"] = df["macd"] - df["macd_signal"]
    if cfg["bollinger_window"]:
        w, k = cfg["bollinger_window"], cfg["bollinger_std"]
        mid, sd = close.rolling(w, min_periods=w).mean(), close.rolling(w, min_periods=w).std(ddof=0)
        df["bb_middle"], df["bb_upper"], df["bb_lower"] = mid, mid + k * sd, mid - k * sd
    if cfg["atr_period"]:
        prev_close = close.shift()
        tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
        df["atr"] = tr.ewm(alpha=1 / cfg["atr_period"], adjust=False, min_periods=cfg["atr_period"]).mean()
    if cfg["volume_window"] and "volume" in df:
        df["volume_avg"] = df["volume"].astype(float).rolling(cfg["volume_window"], min_periods=cfg["volume_window"]).mean()
    df["change_pct"] = close.pct_change() * 100

    flags: Dict[str, pd.Series] = {}
    if len(cfg["sma_windows"]) >= 2:
        f, s = df[f"sma_{cfg['sma_windows'][0]}"], df[f"sma_{cfg['sma_windows'][1]}"]
        flags["golden_cross"] = (f.shift() <= s.shift()) & (f > s)
        flags["death_cross"] = (f.shift() >= s.shift()) & (f < s)
    if "rsi" in df:
        flags["rsi_overbought"] = df["rsi"] > cfg["rsi_overbought"]
        flags["rsi_oversold"] = df["rsi"] < cfg["rsi_oversold"]
    if cfg["breakout_lookback"]:
        n = cfg["breakout_lookback"]
        flags["breakout"] = close > high.shift().rolling(n, min_periods=n).max()
        flags["breakdown"] = close < low.shift().rolling(n, min_periods=n).min()
    if "macd" in df:
        m, sg = df["macd"], df["macd_signal"]
        flags["macd_bullish_cross"] = (m.shift() <= sg.shift()) & (m > sg)
        flags["macd_bearish_cross"] = (m.shift() >= sg.shift()) & (m < sg)
    if "bb_upper" in df:
        flags["bollinger_upper_break"] = close > df["bb_upper"]
        flags["bollinger_lower_break"] = close < df["bb_lower"]
    if "volume_avg" in df:
        flags["volume_spike"] = df["volume"].astype(float) > cfg["volume_spike_multiple"] * df["volume_avg"].shift()

    enabled = [p for p in ALL_PATTERNS if p in flags and p in cfg["patterns"]]
    df["patterns"] = [", ".join(p for p in enabled if bool(flags[p].iloc[i])) for i in range(len(df))]
    return df


def _signal(patterns: str) -> str:
    found = {p.strip() for p in patterns.split(",") if p.strip()}
    bull, bear = len(found & BULLISH), len(found & BEARISH)
    return "bullish" if bull > bear else "bearish" if bear > bull else "neutral"


def render_chart(df: pd.DataFrame, symbol: str, path: str, sma_windows: List[int]) -> str:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    has_rsi = "rsi" in df and df["rsi"].notna().any()
    fig, axes = plt.subplots(2 if has_rsi else 1, 1, figsize=(10, 5.5 if has_rsi else 4), sharex=True,
                             gridspec_kw={"height_ratios": [3, 1]} if has_rsi else None)
    ax = axes[0] if has_rsi else axes
    ax.plot(df["timestamp"], df["close"], label="close", color="#0072B2", linewidth=1.6)
    for color, w in zip(["#E69F00", "#009E73", "#CC79A7"], sma_windows):
        ax.plot(df["timestamp"], df[f"sma_{w}"], label=f"SMA {w}", color=color, linewidth=1)
    if "bb_upper" in df:
        ax.fill_between(df["timestamp"], df["bb_lower"], df["bb_upper"], color="#56B4E9", alpha=0.15, label="Bollinger")
    last = df.iloc[-1]
    ax.set_title(f"{symbol}  {float(last['close']):,.2f}" + (f"  ({last['patterns']})" if last["patterns"] else ""), loc="left")
    ax.legend(loc="upper left", fontsize=8, frameon=False)
    ax.grid(alpha=0.25)
    if has_rsi:
        axes[1].plot(df["timestamp"], df["rsi"], color="#D55E00", linewidth=1)
        for y in (30, 70):
            axes[1].axhline(y, color="grey", linewidth=0.6, linestyle="--")
        axes[1].set_ylim(0, 100)
        axes[1].set_ylabel("RSI")
        axes[1].grid(alpha=0.25)
    fig.autofmt_xdate()
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return path


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


class TechnicalIndicatorsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Technical indicators, pattern detection and per-symbol charts for OHLCV bars."""

    asset_name: str = Field(description="Name of the asset this component creates.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Asset with OHLCV bars, one row per (symbol, bar), e.g. market_data_ingestion.")
    output: Literal["latest", "all"] = Field(
        default="latest", description="'latest': one row per symbol (last bar, its patterns and a bullish/bearish/neutral signal). 'all': every bar with every indicator.")
    symbol_column: str = Field(default="symbol", description="Column identifying the instrument.")
    timestamp_column: str = Field(default="timestamp", description="Bar time column.")
    price_columns: Optional[Dict[str, str]] = Field(
        default=None, description="Map open/high/low/close/volume to your column names if they differ, e.g. {close: adj_close}.")
    sma_windows: List[int] = Field(default_factory=lambda: [20, 50], description="Simple moving averages. The first two drive golden/death cross (fast, slow).")
    ema_windows: List[int] = Field(default_factory=list, description="Exponential moving averages to add.")
    rsi_period: Optional[int] = Field(default=14, description="RSI period (Wilder smoothing). null to skip.")
    rsi_overbought: float = Field(default=70, description="RSI above this flags rsi_overbought.")
    rsi_oversold: float = Field(default=30, description="RSI below this flags rsi_oversold.")
    macd: Optional[List[int]] = Field(default_factory=lambda: [12, 26, 9], description="MACD [fast, slow, signal]. null to skip.")
    bollinger_window: Optional[int] = Field(default=20, description="Bollinger Bands window. null to skip.")
    bollinger_std: float = Field(default=2.0, description="Bollinger Bands width in standard deviations.")
    atr_period: Optional[int] = Field(default=14, description="Average True Range period. null to skip.")
    breakout_lookback: Optional[int] = Field(default=20, description="breakout / breakdown: close beyond the previous N bars' high / low. null to skip.")
    volume_window: Optional[int] = Field(default=20, description="Window for average volume (volume_spike). null to skip.")
    volume_spike_multiple: float = Field(default=2.0, description="volume_spike: volume above this multiple of its average.")
    patterns: List[str] = Field(default_factory=lambda: list(ALL_PATTERNS), description=f"Patterns to detect. Valid: {', '.join(ALL_PATTERNS)}.")
    chart_dir: Optional[str] = Field(default=None, description="If set, write one PNG chart per symbol here and add a chart_path column.")
    chart_filename_template: str = Field(default="{symbol}_{date}.png", description="Chart file name; {symbol} and {date} (last bar's date) are filled in.")
    chart_bars: int = Field(default=120, description="How many of the most recent bars each chart shows.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("sma_windows", "ema_windows", "macd", "patterns"):
                if isinstance(data.get(k), str):
                    data[k] = [s.strip() for s in data[k].split(",") if s.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        bad = sorted(set(self.patterns) - set(ALL_PATTERNS))
        if bad:
            raise ValueError(f"unknown pattern(s) {bad}; valid: {ALL_PATTERNS}")
        if self.macd is not None and len(self.macd) != 3:
            raise ValueError("macd must be [fast, slow, signal], e.g. [12, 26, 9]")
        if any(w < 2 for w in self.sma_windows + self.ema_windows):
            raise ValueError("moving-average windows must be at least 2")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Technical Indicators", editable=True)

    def _cfg(self) -> Dict[str, Any]:
        return {"sma_windows": [int(w) for w in self.sma_windows], "ema_windows": [int(w) for w in self.ema_windows],
                "rsi_period": self.rsi_period, "rsi_overbought": self.rsi_overbought, "rsi_oversold": self.rsi_oversold,
                "macd": [int(x) for x in self.macd] if self.macd else None, "bollinger_window": self.bollinger_window,
                "bollinger_std": self.bollinger_std, "atr_period": self.atr_period, "breakout_lookback": self.breakout_lookback,
                "volume_window": self.volume_window, "volume_spike_multiple": self.volume_spike_multiple, "patterns": set(self.patterns)}

    def transform(self, bars: pd.DataFrame, log=None) -> pd.DataFrame:
        mapping = {v: k for k, v in (self.price_columns or {}).items()}
        df = bars.rename(columns={**mapping, self.symbol_column: "symbol", self.timestamp_column: "timestamp"})
        missing = [c for c in ("symbol", "timestamp", "high", "low", "close") if c not in df.columns]
        if missing:
            raise ValueError(f"upstream is missing column(s) {missing}; map them with symbol_column / timestamp_column / price_columns")
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        cfg, need = self._cfg(), max(self.sma_windows[:2] or [2]) + 1
        out = []
        for sym, g in df.groupby("symbol", sort=True):
            ind = compute_indicators(g, cfg)
            if len(ind) < need and log is not None:
                log.warning(f"{sym}: only {len(ind)} bars; slow-window indicators need {need}. Fetch more history (e.g. market_data_ingestion lookback_days).")
            if self.chart_dir:
                date = ind["timestamp"].iloc[-1].strftime("%Y-%m-%d")
                path = os.path.join(self.chart_dir, self.chart_filename_template.format(symbol=sym, date=date))
                ind["chart_path"] = render_chart(ind.tail(self.chart_bars), sym, path, cfg["sma_windows"][:3])
            ind["bars_available"] = len(ind)
            out.append(ind if self.output == "all" else ind.tail(1))
        result = pd.concat(out, ignore_index=True) if out else pd.DataFrame()
        if self.output == "latest" and len(result):
            result["signal"] = result["patterns"].map(_signal)
            lead = ["symbol", "timestamp", "close", "change_pct", "signal", "patterns"]
            result = result[lead + [c for c in result.columns if c not in lead]]
        return result

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"bars": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Technical indicators and detected patterns per symbol.",
            kinds={"python", "pandas"},
        )
        def _indicators(context: dg.AssetExecutionContext, bars: Any):
            if hasattr(bars, "value") and hasattr(bars, "metadata"):
                bars = bars.value
            if isinstance(bars, dict):  # all partitions of a partitioned upstream
                bars = pd.concat([v for v in bars.values() if isinstance(v, pd.DataFrame)], ignore_index=True)
            result = component.transform(bars, log=context.log)
            md: Dict[str, Any] = {"dagster/row_count": len(result), "row_count": len(result), "symbols": int(result["symbol"].nunique()) if len(result) else 0}
            if len(result) and component.output == "latest":
                md["signals"] = dg.MetadataValue.json(result.set_index("symbol")["signal"].to_dict())
                md["patterns"] = dg.MetadataValue.json({s: p for s, p in zip(result["symbol"], result["patterns"]) if p})
                cols = [c for c in ("symbol", "close", "change_pct", "signal", "patterns", "rsi") if c in result]
                md["preview"] = dg.MetadataValue.md(result[cols].round(2).to_markdown(index=False))
            context.add_output_metadata(md)
            return result

        return dg.Definitions(assets=[_indicators])
