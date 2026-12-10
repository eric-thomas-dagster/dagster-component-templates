import importlib.util
import pathlib

import numpy as np
import pandas as pd
import pytest


@pytest.fixture
def mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("technical_indicators_component", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def make_bars(symbol, closes, volumes=None, start="2026-01-01"):
    closes = np.asarray(closes, dtype=float)
    ts = pd.date_range(start, periods=len(closes), freq="B", tz="UTC")
    return pd.DataFrame({"symbol": symbol, "timestamp": ts, "open": closes, "high": closes + 0.5, "low": closes - 0.5,
                         "close": closes, "volume": volumes if volumes is not None else np.full(len(closes), 1000.0)})
