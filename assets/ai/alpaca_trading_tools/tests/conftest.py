"""Loads component.py directly via importlib so tests don't need the parent package pip-installed, plus a fake
Alpaca HTTP layer: route (METHOD, path) -> canned JSON, recording every request."""
import importlib.util
import pathlib
from datetime import datetime, timezone

import pytest


def load_component_module():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("alpaca_trading_tools_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Resp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body
        self.content = b"x" if body is not None else b""
        self.text = str(body)

    def json(self):
        return self._body


class FakeAlpaca:
    """Defaults: $100k paper account flat on the day, no positions, AAPL at $200, no orders today."""

    def __init__(self):
        self.calls = []
        self.account = {"status": "ACTIVE", "currency": "USD", "equity": "100000", "last_equity": "100000",
                        "cash": "100000", "buying_power": "200000", "trading_blocked": False, "pattern_day_trader": False}
        self.positions = []
        self.prices = {"AAPL": 200.0, "MSFT": 400.0}
        self.orders_today = []

    def __call__(self, method, url, headers=None, params=None, json=None, timeout=None):
        self.calls.append({"method": method, "url": url, "headers": headers, "params": params, "json": json})
        path = url.split(".markets", 1)[1]
        if method == "GET" and path == "/v2/account":
            return _Resp(200, self.account)
        if method == "GET" and path == "/v2/positions":
            return _Resp(200, self.positions)
        if method == "GET" and path.endswith("/trades/latest"):
            sym = path.split("/")[3]
            return _Resp(200, {"symbol": sym, "trade": {"p": self.prices[sym], "t": "2026-03-04T15:00:00Z"}})
        if method == "GET" and path == "/v2/orders":
            return _Resp(200, self.orders_today)
        if method == "POST" and path == "/v2/orders":
            return _Resp(200, {"id": "ord-1", "status": "accepted", **json})
        if method == "DELETE" and path.startswith("/v2/orders/"):
            return _Resp(204, None)
        return _Resp(404, {"message": f"no fake route for {method} {path}"})

    def posts(self):
        return [c for c in self.calls if c["method"] == "POST"]


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def fake():
    return FakeAlpaca()


@pytest.fixture
def make_tools(mod, fake, tmp_path):
    def _make(**kw):
        kw.setdefault("order_log_path", str(tmp_path / "orders.jsonl"))
        return mod.AlpacaTradingTools(key_id="kid", secret_key="sec", http=fake,
                                      now=lambda: datetime(2026, 3, 4, 16, 0, tzinfo=timezone.utc), **kw)
    return _make
