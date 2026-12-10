"""AlpacaTradingToolsComponent -- brokerage tools for a trading agent (Alpaca), with the risk limits enforced in
code, not in the prompt. Paper trading by default.

Same dual-mode shape as github_pr_tools / agentic_pipeline_authoring_tools:
  1. An importable toolset (`AlpacaTradingTools`), registered as a Dagster resource under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>` (or `python component.py`).
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource, so agentic_pipeline's
`tool_use_loop` / `mcp_call` (or any mcp_servers-aware component) can reference it via `server_resource_key`.

Tools:
  get_account()                     -- equity, cash, buying power, today's P&L (vs. last close), paper or live.
  get_positions()                   -- open positions with cost basis, market value and unrealized P&L.
  get_quote(symbol)                 -- latest trade price.
  get_bars(symbol, days=30)         -- daily OHLCV bars for the last `days` days.
  list_orders(status="open")        -- open / closed / all orders.
  get_recent_fills(days=7)          -- executions (fills) in the last `days` days: what actually traded, at what price.
  place_order(symbol, side, qty=None, notional=None, order_type="market", limit_price=None,
              time_in_force="day", reason="")
                                    -- submits an order only if EVERY limit passes (see below); otherwise refuses with
                                       the reason. Never raises a limit on its own.
  cancel_order(order_id)            -- cancels one open order.

Limits place_order enforces (the model can read them via get_limits() but cannot change them):
  allowed_symbols, max_order_notional_usd, max_position_notional_usd, max_orders_per_day (US/Eastern trading day),
  max_daily_loss_pct (new BUYS are refused once equity is down this much vs. the last close; sells that reduce risk
  are still allowed), allow_short (selling more than you hold is refused unless true), allowed_order_types.
Practice mode (practice_mode_env_var) runs every check but submits nothing.
Every place_order outcome (submitted / refused / practice) is appended to order_log_path as JSON lines, if set --
the record a learning loop (agent_memory_store, a daily review step) reads back.

This is engineering tooling, not financial advice. Start in paper mode.
"""
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

PAPER_URL = "https://paper-api.alpaca.markets"
LIVE_URL = "https://api.alpaca.markets"
DATA_URL = "https://data.alpaca.markets"

ALL_TOOLS = ("get_account", "get_positions", "get_quote", "get_bars", "list_orders", "get_recent_fills",
             "get_limits", "place_order", "cancel_order")
_FALSY = {"", "0", "false", "no", "off"}


class AlpacaToolError(Exception):
    """A refused or failed tool call -- returned to the agent as {"error": message}, never a crash."""


def _f(x: Any) -> Optional[float]:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _eastern_day_start(now: datetime) -> datetime:
    try:
        from zoneinfo import ZoneInfo
        et = now.astimezone(ZoneInfo("America/New_York"))
    except Exception:  # no tz database (bare Windows without tzdata): fall back to a fixed UTC-5
        et = now.astimezone(timezone(timedelta(hours=-5)))
    return et.replace(hour=0, minute=0, second=0, microsecond=0)


class AlpacaTradingTools:
    """The toolset. `http` is injectable (tests); by default it is requests.request."""

    def __init__(
        self, *, key_id: str, secret_key: str, paper: bool = True,
        allowed_symbols: Optional[List[str]] = None,
        max_order_notional_usd: float = 1000.0, max_position_notional_usd: float = 5000.0,
        max_orders_per_day: int = 10, max_daily_loss_pct: float = 3.0, allow_short: bool = False,
        allowed_order_types: Optional[List[str]] = None, data_feed: str = "iex",
        practice_mode_env_var: Optional[str] = None, order_log_path: Optional[str] = None,
        allow: Optional[List[str]] = None, max_result_chars: int = 20000,
        http: Optional[Callable[..., Any]] = None, now: Optional[Callable[[], datetime]] = None,
    ):
        self.key_id, self.secret_key, self.paper = key_id, secret_key, paper
        self.trading_url = PAPER_URL if paper else LIVE_URL
        self.allowed_symbols = [s.upper() for s in allowed_symbols] if allowed_symbols else None
        self.max_order_notional_usd = float(max_order_notional_usd)
        self.max_position_notional_usd = float(max_position_notional_usd)
        self.max_orders_per_day = int(max_orders_per_day)
        self.max_daily_loss_pct = float(max_daily_loss_pct)
        self.allow_short = allow_short
        self.allowed_order_types = [t.lower() for t in (allowed_order_types or ["market", "limit"])]
        self.data_feed = data_feed
        self.practice_mode_env_var = practice_mode_env_var
        self.order_log_path = order_log_path
        self.allow = set(allow) if allow else set(ALL_TOOLS)
        self.max_result_chars = max_result_chars
        if http is None:
            import requests
            http = requests.request
        self._http = http
        self._now = now or (lambda: datetime.now(timezone.utc))

    # ── plumbing ──────────────────────────────────────────────────────────────────────────────────────────────────
    def tool_names(self) -> List[str]:
        return [t for t in ALL_TOOLS if t in self.allow]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Dispatch one tool call. Never raises: a refusal or failure comes back as {"error": message}."""
        if tool not in self.allow:
            return {"error": f"tool {tool!r} is not allowed here; allowed: {self.tool_names()}"}
        fn = getattr(self, f"t_{tool}", None)
        if fn is None:
            return {"error": f"unknown tool {tool!r}"}
        try:
            return self._fit(fn(**(args or {})))
        except AlpacaToolError as e:
            return {"error": str(e)}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {e}"}
        except Exception as e:  # network / API errors: report, don't crash the agent loop
            return {"error": f"{tool} failed: {type(e).__name__}: {e}"}

    def _fit(self, result: Dict[str, Any]) -> Dict[str, Any]:
        text = json.dumps(result, default=str)
        if len(text) <= self.max_result_chars:
            return result
        return {"truncated": True, "max_result_chars": self.max_result_chars, "partial": text[: self.max_result_chars]}

    def _req(self, method: str, base: str, path: str, *, params=None, body=None) -> Any:
        headers = {"APCA-API-KEY-ID": self.key_id, "APCA-API-SECRET-KEY": self.secret_key, "Accept": "application/json"}
        resp = self._http(method, f"{base}{path}", headers=headers, params=params, json=body, timeout=30)
        if resp.status_code >= 400:
            try:
                msg = resp.json().get("message") or resp.text
            except Exception:
                msg = getattr(resp, "text", "")
            raise AlpacaToolError(f"Alpaca {method} {path} -> HTTP {resp.status_code}: {msg}")
        if resp.status_code == 204 or not getattr(resp, "content", b"x"):
            return {}
        return resp.json()

    def _practice(self) -> bool:
        if not self.practice_mode_env_var:
            return False
        return os.environ.get(self.practice_mode_env_var, "").strip().lower() not in _FALSY

    def _log(self, entry: Dict[str, Any]) -> None:
        if not self.order_log_path:
            return
        os.makedirs(os.path.dirname(os.path.abspath(self.order_log_path)), exist_ok=True)
        with open(self.order_log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"at": self._now().isoformat(), "paper": self.paper, **entry}, default=str) + "\n")

    def _check_symbol(self, symbol: str) -> str:
        sym = (symbol or "").strip().upper()
        if not sym:
            raise AlpacaToolError("symbol is required")
        if self.allowed_symbols is not None and sym not in self.allowed_symbols:
            raise AlpacaToolError(f"{sym} is not in allowed_symbols {self.allowed_symbols}")
        return sym

    # ── read tools ────────────────────────────────────────────────────────────────────────────────────────────────
    def t_get_account(self) -> Dict[str, Any]:
        a = self._req("GET", self.trading_url, "/v2/account")
        equity, last = _f(a.get("equity")), _f(a.get("last_equity"))
        day_pnl = (equity - last) if equity is not None and last else None
        return {
            "paper": self.paper, "status": a.get("status"), "currency": a.get("currency"),
            "equity": equity, "last_equity": last, "cash": _f(a.get("cash")), "buying_power": _f(a.get("buying_power")),
            "day_pnl": day_pnl, "day_pnl_pct": (day_pnl / last * 100) if day_pnl is not None else None,
            "trading_blocked": a.get("trading_blocked"), "pattern_day_trader": a.get("pattern_day_trader"),
        }

    def t_get_positions(self) -> Dict[str, Any]:
        rows = self._req("GET", self.trading_url, "/v2/positions") or []
        return {"positions": [{
            "symbol": p.get("symbol"), "side": p.get("side"), "qty": _f(p.get("qty")),
            "avg_entry_price": _f(p.get("avg_entry_price")), "current_price": _f(p.get("current_price")),
            "market_value": _f(p.get("market_value")), "unrealized_pl": _f(p.get("unrealized_pl")),
            "unrealized_plpc": _f(p.get("unrealized_plpc")),
        } for p in rows]}

    def t_get_quote(self, symbol: str) -> Dict[str, Any]:
        sym = (symbol or "").strip().upper()
        body = self._req("GET", DATA_URL, f"/v2/stocks/{sym}/trades/latest", params={"feed": self.data_feed})
        trade = body.get("trade") or {}
        if trade.get("p") is None:
            raise AlpacaToolError(f"no recent trade for {sym}")
        return {"symbol": sym, "price": float(trade["p"]), "at": trade.get("t"), "feed": self.data_feed}

    def t_get_bars(self, symbol: str, days: int = 30) -> Dict[str, Any]:
        sym = (symbol or "").strip().upper()
        days = max(1, min(int(days), 365))
        end = self._now()
        params = {"timeframe": "1Day", "start": (end - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                  "feed": self.data_feed, "adjustment": "all", "limit": 1000}
        body = self._req("GET", DATA_URL, f"/v2/stocks/{sym}/bars", params=params)
        return {"symbol": sym, "bars": [{"t": b.get("t"), "o": b.get("o"), "h": b.get("h"), "l": b.get("l"),
                                         "c": b.get("c"), "v": b.get("v")} for b in body.get("bars") or []]}

    def t_list_orders(self, status: str = "open", limit: int = 50) -> Dict[str, Any]:
        if status not in ("open", "closed", "all"):
            raise AlpacaToolError("status must be open, closed or all")
        rows = self._req("GET", self.trading_url, "/v2/orders",
                         params={"status": status, "limit": max(1, min(int(limit), 500)), "direction": "desc"}) or []
        return {"orders": [self._order_view(o) for o in rows]}

    def t_get_recent_fills(self, days: int = 7) -> Dict[str, Any]:
        after = (self._now() - timedelta(days=max(1, min(int(days), 90)))).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows = self._req("GET", self.trading_url, "/v2/account/activities/FILL",
                         params={"after": after, "direction": "desc", "page_size": 100}) or []
        return {"fills": [{
            "symbol": r.get("symbol"), "side": r.get("side"), "qty": _f(r.get("qty")), "price": _f(r.get("price")),
            "at": r.get("transaction_time"), "order_id": r.get("order_id"), "type": r.get("type"),
        } for r in rows]}

    def t_get_limits(self) -> Dict[str, Any]:
        return {
            "paper": self.paper, "practice_mode": self._practice(), "allowed_symbols": self.allowed_symbols,
            "max_order_notional_usd": self.max_order_notional_usd,
            "max_position_notional_usd": self.max_position_notional_usd,
            "max_orders_per_day": self.max_orders_per_day, "max_daily_loss_pct": self.max_daily_loss_pct,
            "allow_short": self.allow_short, "allowed_order_types": self.allowed_order_types,
        }

    @staticmethod
    def _order_view(o: Dict[str, Any]) -> Dict[str, Any]:
        return {k: o.get(k) for k in ("id", "client_order_id", "symbol", "side", "type", "qty", "notional",
                                      "limit_price", "status", "filled_qty", "filled_avg_price", "submitted_at")}

    # ── write tools ───────────────────────────────────────────────────────────────────────────────────────────────
    def t_cancel_order(self, order_id: str) -> Dict[str, Any]:
        if not order_id:
            raise AlpacaToolError("order_id is required")
        self._req("DELETE", self.trading_url, f"/v2/orders/{order_id}")
        self._log({"tool": "cancel_order", "status": "cancelled", "order_id": order_id})
        return {"cancelled": order_id}

    def t_place_order(self, symbol: str, side: str, qty: Optional[float] = None, notional: Optional[float] = None,
                      order_type: str = "market", limit_price: Optional[float] = None, time_in_force: str = "day",
                      reason: str = "") -> Dict[str, Any]:
        request = {"symbol": symbol, "side": side, "qty": qty, "notional": notional, "order_type": order_type,
                   "limit_price": limit_price, "time_in_force": time_in_force, "reason": reason}
        try:
            body, checks = self._validate_order(symbol, side, qty, notional, order_type, limit_price, time_in_force)
        except AlpacaToolError as e:
            self._log({"tool": "place_order", "status": "refused", "refusal": str(e), **request})
            raise
        if self._practice():
            self._log({"tool": "place_order", "status": "practice", **request, **checks})
            return {"practice_mode": True, "would_submit": body, "checks": checks}
        order = self._req("POST", self.trading_url, "/v2/orders", body=body)
        self._log({"tool": "place_order", "status": "submitted", "order_id": order.get("id"), **request, **checks})
        return {"submitted": self._order_view(order), "checks": checks}

    def _validate_order(self, symbol, side, qty, notional, order_type, limit_price, time_in_force):
        sym = self._check_symbol(symbol)
        side = (side or "").lower()
        if side not in ("buy", "sell"):
            raise AlpacaToolError("side must be 'buy' or 'sell'")
        order_type = (order_type or "").lower()
        if order_type not in self.allowed_order_types:
            raise AlpacaToolError(f"order_type {order_type!r} not allowed; allowed: {self.allowed_order_types}")
        if (qty is None) == (notional is None):
            raise AlpacaToolError("give exactly one of qty (shares) or notional (dollars)")
        if (qty is not None and float(qty) <= 0) or (notional is not None and float(notional) <= 0):
            raise AlpacaToolError("qty / notional must be positive")
        if order_type == "limit" and limit_price is None:
            raise AlpacaToolError("a limit order needs limit_price")
        if notional is not None and order_type != "market":
            raise AlpacaToolError("notional (dollar) orders must be market orders")
        if time_in_force not in ("day", "gtc", "ioc", "fok", "opg", "cls"):
            raise AlpacaToolError("time_in_force must be one of day, gtc, ioc, fok, opg, cls")

        price = float(limit_price) if limit_price is not None else self.t_get_quote(sym)["price"]
        est_notional = float(notional) if notional is not None else float(qty) * price
        est_qty = float(qty) if qty is not None else est_notional / price
        if est_notional > self.max_order_notional_usd:
            raise AlpacaToolError(f"order is about ${est_notional:,.2f}, over max_order_notional_usd "
                                  f"${self.max_order_notional_usd:,.2f}")

        held = next((p for p in self.t_get_positions()["positions"] if p["symbol"] == sym), None)
        held_qty = (held or {}).get("qty") or 0.0
        held_value = abs((held or {}).get("market_value") or 0.0)
        if side == "buy":
            if held_value + est_notional > self.max_position_notional_usd:
                raise AlpacaToolError(f"{sym} position would be about ${held_value + est_notional:,.2f}, over "
                                      f"max_position_notional_usd ${self.max_position_notional_usd:,.2f}")
            acct = self.t_get_account()
            if acct["day_pnl_pct"] is not None and acct["day_pnl_pct"] <= -self.max_daily_loss_pct:
                raise AlpacaToolError(f"account is down {acct['day_pnl_pct']:.2f}% today, at or past max_daily_loss_pct "
                                      f"{self.max_daily_loss_pct}%: no new buys today (sells are still allowed)")
        elif not self.allow_short and est_qty > held_qty + 1e-9:
            raise AlpacaToolError(f"selling about {est_qty:g} {sym} but holding {held_qty:g}; short selling is off "
                                  "(allow_short: false)")

        since = _eastern_day_start(self._now()).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        today = self._req("GET", self.trading_url, "/v2/orders", params={"status": "all", "after": since, "limit": 500}) or []
        if len(today) >= self.max_orders_per_day:
            raise AlpacaToolError(f"{len(today)} orders already today, max_orders_per_day is {self.max_orders_per_day}")

        body: Dict[str, Any] = {"symbol": sym, "side": side, "type": order_type, "time_in_force": time_in_force,
                                "client_order_id": f"dcc-{uuid.uuid4().hex[:20]}"}
        if qty is not None:
            body["qty"] = str(qty)
        else:
            body["notional"] = str(round(float(notional), 2))
        if limit_price is not None:
            body["limit_price"] = str(limit_price)
        checks = {"est_price": price, "est_notional": round(est_notional, 2), "held_qty": held_qty,
                  "orders_today": len(today)}
        return body, checks


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError("alpaca_trading_tools's mcp_server_resource_key path must be run as `python -m <module>`; "
                       "see README.md.")


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined (not imported from resources/mcp_server_resource), the same
    copy github_pr_tools / agentic_pipeline_authoring_tools each carry."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


class AlpacaTradingToolsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Alpaca brokerage tools (paper by default, risk limits enforced in code) as a resource, and optionally
    as a stdio MCP server resource for agentic_pipeline's tool_use_loop / mcp_call."""

    resource_key: str = Field(default="alpaca_trading_tools", description="Resource key the toolset is registered under.")
    paper: bool = Field(
        default=True,
        description="Trade against Alpaca's paper (simulated) account. Set false only for real money, after a paper track record.",
    )
    key_id_env_var: str = Field(default="ALPACA_API_KEY_ID", description="Env var holding the Alpaca API key id (paper and live keys differ).",
                                json_schema_extra={"ui:widget": "env_var"})
    secret_key_env_var: str = Field(default="ALPACA_API_SECRET_KEY", description="Env var holding the Alpaca API secret key.",
                                    json_schema_extra={"ui:widget": "env_var"})
    allowed_symbols: Optional[List[str]] = Field(default=None, description="If set, place_order refuses any other symbol.")
    max_order_notional_usd: float = Field(default=1000.0, description="place_order refuses an order worth more than this (estimated from the latest price or limit price).")
    max_position_notional_usd: float = Field(default=5000.0, description="place_order refuses a buy that would take one symbol's position over this value.")
    max_orders_per_day: int = Field(default=10, description="place_order refuses once this many orders were placed in the current US/Eastern trading day.")
    max_daily_loss_pct: float = Field(default=3.0, description="Once equity is down this many percent vs. the last close, new buys are refused for the day. Sells are still allowed.")
    allow_short: bool = Field(default=False, description="Allow selling more shares than held (short selling).")
    allowed_order_types: List[str] = Field(default_factory=lambda: ["market", "limit"], description="Order types place_order accepts.")
    data_feed: Literal["iex", "sip"] = Field(default="iex", description="Market data feed for quotes and bars: iex (free) or sip (paid plan).")
    practice_mode_env_var: Optional[str] = Field(
        default=None,
        description="Env var NAME read at call time; when it holds any value except '', 0, false, no or off, place_order runs every check but submits nothing.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    order_log_path: Optional[str] = Field(default=None, description="JSON-lines file every place_order / cancel_order outcome is appended to (submitted, refused, practice).")
    allow: Optional[List[str]] = Field(default=None, description=f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}.")
    max_result_chars: int = Field(default=20000, description="Upper bound on the serialized size of any tool result.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description="If set, ALSO registers a stdio MCP-server resource under this key (python -m this module), so a tool_use_loop / mcp_call can use it via server_resource_key.",
    )
    mcp_extra_env_vars: Optional[List[str]] = Field(default=None, description="mcp_server_resource_key only: extra env var names to pass through to the MCP server process.")

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("allowed_symbols", "allowed_order_types", "allow", "mcp_extra_env_vars"):
                if isinstance(data.get(k), str):
                    data[k] = [s.strip() for s in data[k].split(",") if s.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        if self.allow:
            bad = sorted(set(self.allow) - set(ALL_TOOLS))
            if bad:
                raise ValueError(f"unknown tool(s) in allow: {bad}; valid: {list(ALL_TOOLS)}")
        bad_types = sorted({t.lower() for t in self.allowed_order_types} - {"market", "limit", "stop", "stop_limit"})
        if bad_types:
            raise ValueError(f"unknown order type(s) {bad_types}")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Alpaca Trading Tools", editable=True)

    def _settings(self) -> Dict[str, Any]:
        return dict(paper=self.paper, allowed_symbols=self.allowed_symbols,
                    max_order_notional_usd=self.max_order_notional_usd,
                    max_position_notional_usd=self.max_position_notional_usd,
                    max_orders_per_day=self.max_orders_per_day, max_daily_loss_pct=self.max_daily_loss_pct,
                    allow_short=self.allow_short, allowed_order_types=list(self.allowed_order_types),
                    data_feed=self.data_feed, practice_mode_env_var=self.practice_mode_env_var,
                    order_log_path=self.order_log_path, allow=list(self.allow) if self.allow else None,
                    max_result_chars=self.max_result_chars)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        settings = self._settings()
        key_env, secret_env = self.key_id_env_var, self.secret_key_env_var

        def _init(init_context):
            key_id, secret = os.environ.get(key_env), os.environ.get(secret_env)
            if not key_id or not secret:
                raise RuntimeError(f"alpaca_trading_tools needs env vars {key_env} and {secret_env}")
            return AlpacaTradingTools(key_id=key_id, secret_key=secret, **settings)

        mode = "paper" if self.paper else "LIVE"
        resources: Dict[str, Any] = {self.resource_key: dg.ResourceDefinition(
            resource_fn=_init, description=f"Alpaca trading tools ({mode}), risk limits enforced in code.")}

        if self.mcp_server_resource_key:
            env = {"ALPACA_TRADING_TOOLS_SETTINGS": json.dumps(settings),
                   "ALPACA_TRADING_TOOLS_KEY_ID_ENV_VAR": key_env, "ALPACA_TRADING_TOOLS_SECRET_KEY_ENV_VAR": secret_env}
            passthrough = [key_env, secret_env] + ([self.practice_mode_env_var] if self.practice_mode_env_var else []) \
                + list(self.mcp_extra_env_vars or [])
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio", command=[sys.executable, "-m", _this_module_name()],
                env=env, live_env_passthrough=passthrough)

        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint:  python -m <this module>  (or  python component.py) ────────────────────────────────
def build_mcp_server(tools: AlpacaTradingTools):
    """MCP server (official `mcp` package) exposing exactly the allowed tools. Works on mcp 1.x and 2.x."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server
    try:  # must be the SDK's own ToolError, or the SDK replaces the message with a generic one (see github_pr_tools)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError

    mcp = _Server("alpaca-trading-tools")
    allowed = set(tools.tool_names())

    def _tool(fn):
        if fn.__name__ in allowed:
            mcp.tool()(fn)
        return fn

    def _call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])  # a real isError result the agent loop counts as a failed call
        return result

    @_tool
    def get_account() -> dict:
        """Account equity, cash, buying power and today's P&L vs. the last close. Says whether this is paper or live."""
        return _call("get_account", {})

    @_tool
    def get_positions() -> dict:
        """Open positions with quantity, average cost, current price, market value and unrealized P&L."""
        return _call("get_positions", {})

    @_tool
    def get_quote(symbol: str) -> dict:
        """Latest trade price for a symbol."""
        return _call("get_quote", {"symbol": symbol})

    @_tool
    def get_bars(symbol: str, days: int = 30) -> dict:
        """Daily OHLCV bars for a symbol over the last `days` days (max 365)."""
        return _call("get_bars", {"symbol": symbol, "days": days})

    @_tool
    def list_orders(status: str = "open", limit: int = 50) -> dict:
        """Orders by status: open, closed or all (newest first)."""
        return _call("list_orders", {"status": status, "limit": limit})

    @_tool
    def get_recent_fills(days: int = 7) -> dict:
        """Executions in the last `days` days: symbol, side, quantity and fill price. Use this to review what worked."""
        return _call("get_recent_fills", {"days": days})

    @_tool
    def get_limits() -> dict:
        """The risk limits place_order enforces. Check these before planning orders; they cannot be changed from here."""
        return _call("get_limits", {})

    @_tool
    def place_order(symbol: str, side: str, qty: float = None, notional: float = None, order_type: str = "market",
                    limit_price: float = None, time_in_force: str = "day", reason: str = "") -> dict:
        """Place an order. side is buy or sell. Give EITHER qty (shares) OR notional (dollars, market orders only).
        order_type is market or limit (limit needs limit_price). Put your thesis in `reason`: it is logged.
        Refused, with the reason, if it breaks any risk limit (see get_limits)."""
        return _call("place_order", {"symbol": symbol, "side": side, "qty": qty, "notional": notional,
                                     "order_type": order_type, "limit_price": limit_price,
                                     "time_in_force": time_in_force, "reason": reason})

    @_tool
    def cancel_order(order_id: str) -> dict:
        """Cancel one open order by id."""
        return _call("cancel_order", {"order_id": order_id})

    return mcp


def main() -> None:
    """Env: ALPACA_TRADING_TOOLS_SETTINGS (JSON of the component's settings; optional -- defaults apply),
    ALPACA_TRADING_TOOLS_KEY_ID_ENV_VAR / _SECRET_KEY_ENV_VAR (names of the env vars holding the key pair;
    default ALPACA_API_KEY_ID / ALPACA_API_SECRET_KEY)."""
    import logging
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    settings = json.loads(os.environ.get("ALPACA_TRADING_TOOLS_SETTINGS") or "{}")
    key_env = os.environ.get("ALPACA_TRADING_TOOLS_KEY_ID_ENV_VAR", "ALPACA_API_KEY_ID")
    secret_env = os.environ.get("ALPACA_TRADING_TOOLS_SECRET_KEY_ENV_VAR", "ALPACA_API_SECRET_KEY")
    tools = AlpacaTradingTools(key_id=os.environ.get(key_env, ""), secret_key=os.environ.get(secret_env, ""), **settings)
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()
