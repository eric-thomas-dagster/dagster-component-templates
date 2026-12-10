"""AlpacaTradingTools risk limits, against a fake Alpaca HTTP layer: every limit must refuse BEFORE any order is
POSTed, every outcome must land in the order log, and refusals must come back as {"error": ...}, never a crash."""
import json

import pytest


def log_entries(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def test_buy_within_limits_is_submitted_to_paper_with_a_client_order_id(make_tools, fake, tmp_path):
    t = make_tools()
    out = t.call("place_order", {"symbol": "aapl", "side": "buy", "qty": 2, "reason": "earnings beat"})

    assert "error" not in out, out
    (post,) = fake.posts()
    assert post["url"] == "https://paper-api.alpaca.markets/v2/orders"
    assert post["headers"]["APCA-API-KEY-ID"] == "kid"
    body = post["json"]
    assert (body["symbol"], body["side"], body["type"], body["qty"]) == ("AAPL", "buy", "market", "2")
    assert body["client_order_id"].startswith("dcc-")
    assert out["checks"]["est_notional"] == 400.0

    (entry,) = log_entries(tmp_path / "orders.jsonl")
    assert entry["status"] == "submitted" and entry["order_id"] == "ord-1"
    assert entry["reason"] == "earnings beat" and entry["paper"] is True


@pytest.mark.parametrize("args, fragment", [
    ({"symbol": "AAPL", "side": "buy", "qty": 10}, "max_order_notional_usd"),        # 10 x $200 = $2,000 > $1,000
    ({"symbol": "AAPL", "side": "hold", "qty": 1}, "side must be"),
    ({"symbol": "AAPL", "side": "buy", "qty": 1, "notional": 50}, "exactly one of"),
    ({"symbol": "AAPL", "side": "buy"}, "exactly one of"),
    ({"symbol": "AAPL", "side": "buy", "qty": -1}, "must be positive"),
    ({"symbol": "AAPL", "side": "buy", "qty": 1, "order_type": "limit"}, "needs limit_price"),
    ({"symbol": "AAPL", "side": "buy", "qty": 1, "order_type": "stop"}, "not allowed"),
    ({"symbol": "AAPL", "side": "buy", "notional": 50, "order_type": "limit", "limit_price": 1}, "must be market"),
])
def test_bad_or_oversized_orders_are_refused_and_logged_without_posting(make_tools, fake, tmp_path, args, fragment):
    out = make_tools().call("place_order", args)
    assert fragment in out["error"]
    assert fake.posts() == []
    assert log_entries(tmp_path / "orders.jsonl")[-1]["status"] == "refused"


def test_symbol_allowlist(make_tools, fake):
    out = make_tools(allowed_symbols=["spy"]).call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})
    assert "not in allowed_symbols" in out["error"] and fake.posts() == []


def test_position_cap_counts_what_is_already_held(make_tools, fake):
    fake.positions = [{"symbol": "AAPL", "qty": "20", "market_value": "4800"}]
    out = make_tools().call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 2})   # 4,800 + 400 > 5,000
    assert "max_position_notional_usd" in out["error"] and fake.posts() == []


def test_daily_loss_limit_blocks_buys_but_still_allows_risk_reducing_sells(make_tools, fake):
    fake.account.update(equity="96000", last_equity="100000")                            # down 4% > 3%
    fake.positions = [{"symbol": "AAPL", "qty": "5", "market_value": "1000"}]
    t = make_tools()
    assert "no new buys today" in t.call("place_order", {"symbol": "MSFT", "side": "buy", "qty": 1})["error"]
    assert "error" not in t.call("place_order", {"symbol": "AAPL", "side": "sell", "qty": 5})
    assert len(fake.posts()) == 1


def test_no_shorting_unless_allowed(make_tools, fake):
    fake.positions = [{"symbol": "AAPL", "qty": "1", "market_value": "200"}]
    assert "short selling is off" in make_tools().call("place_order", {"symbol": "AAPL", "side": "sell", "qty": 2})["error"]
    assert "error" not in make_tools(allow_short=True).call("place_order", {"symbol": "AAPL", "side": "sell", "qty": 2})


def test_orders_per_day_cap_counts_from_the_us_eastern_day_start(make_tools, fake):
    fake.orders_today = [{"id": str(i)} for i in range(3)]
    out = make_tools(max_orders_per_day=3).call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})
    assert "max_orders_per_day" in out["error"]
    q = [c for c in fake.calls if c["method"] == "GET" and c["url"].endswith("/v2/orders")][-1]
    assert q["params"]["after"] == "2026-03-04T05:00:00Z"                                # midnight EST = 05:00 UTC


def test_practice_mode_checks_everything_but_submits_nothing(make_tools, fake, monkeypatch, tmp_path):
    monkeypatch.setenv("TRADING_PRACTICE", "1")
    t = make_tools(practice_mode_env_var="TRADING_PRACTICE")
    out = t.call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})
    assert out["practice_mode"] is True and out["would_submit"]["symbol"] == "AAPL"
    assert fake.posts() == []
    assert log_entries(tmp_path / "orders.jsonl")[-1]["status"] == "practice"
    # practice still enforces limits
    assert "max_order_notional_usd" in t.call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 100})["error"]

    monkeypatch.setenv("TRADING_PRACTICE", "false")
    assert "submitted" in t.call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})


def test_live_mode_uses_the_live_host(make_tools, fake):
    make_tools(paper=False).call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})
    assert fake.posts()[0]["url"] == "https://api.alpaca.markets/v2/orders"


def test_read_tools_shape(make_tools, fake):
    fake.account.update(equity="101000", last_equity="100000")
    fake.positions = [{"symbol": "AAPL", "side": "long", "qty": "3", "avg_entry_price": "190", "current_price": "200",
                       "market_value": "600", "unrealized_pl": "30", "unrealized_plpc": "0.0526"}]
    t = make_tools()
    acct = t.call("get_account")
    assert acct["day_pnl"] == 1000 and acct["day_pnl_pct"] == 1.0 and acct["paper"] is True
    assert t.call("get_positions")["positions"][0]["unrealized_pl"] == 30.0
    assert t.call("get_quote", {"symbol": "msft"}) == {"symbol": "MSFT", "price": 400.0, "at": "2026-03-04T15:00:00Z",
                                                       "feed": "iex"}
    assert t.call("get_limits")["max_daily_loss_pct"] == 3.0


def test_allow_list_hides_tools(make_tools, fake):
    t = make_tools(allow=["get_account", "get_positions"])
    assert t.tool_names() == ["get_account", "get_positions"]
    assert "not allowed" in t.call("place_order", {"symbol": "AAPL", "side": "buy", "qty": 1})["error"]


def test_api_errors_come_back_as_error_dicts(make_tools, fake):
    assert make_tools().call("cancel_order", {"order_id": ""})["error"] == "order_id is required"
    assert "bad arguments" in make_tools().call("get_quote", {"ticker": "AAPL"})["error"]
    out = make_tools().call("get_bars", {"symbol": "AAPL"})                              # no fake route -> 404
    assert "HTTP 404" in out["error"]


# ── component ────────────────────────────────────────────────────────────────────────────────────────────────────

def test_component_registers_resource_and_mcp_server_with_settings_and_key_passthrough(mod, monkeypatch):
    monkeypatch.setenv("ALPACA_API_KEY_ID", "kid")
    monkeypatch.setenv("ALPACA_API_SECRET_KEY", "sec")
    c = mod.AlpacaTradingToolsComponent(allowed_symbols="aapl, spy", max_order_notional_usd=250,
                                        mcp_server_resource_key="broker_paper_mcp")
    defs = c.build_defs(None)
    mcp_res = defs.resources["broker_paper_mcp"]
    dumped = mcp_res.model_dump()
    assert dumped["type"] == "stdio" and dumped["command"][1] == "-m"
    settings = json.loads(dumped["env"]["ALPACA_TRADING_TOOLS_SETTINGS"])
    assert settings["max_order_notional_usd"] == 250 and settings["paper"] is True
    assert dumped["env"]["ALPACA_API_KEY_ID"] == "kid"                                   # live passthrough, not in YAML
    assert "alpaca_trading_tools" in defs.resources


def test_component_rejects_unknown_tools(mod):
    with pytest.raises(Exception, match="unknown tool"):
        mod.AlpacaTradingToolsComponent(allow=["get_account", "withdraw_funds"])
