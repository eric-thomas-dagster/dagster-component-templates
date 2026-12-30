# AlpacaTradingToolsComponent

Brokerage tools for a trading agent, backed by [Alpaca](https://alpaca.markets). It's **paper trading by default**, and the risk limits are enforced in code, not in the prompt: the model can read the limits but can't change or argue past them.

It works in two ways, like `github_pr_tools`:

1. **A Dagster resource** (`resource_key`, default `alpaca_trading_tools`) for your own assets and ops.
2. **A stdio MCP server**: set `mcp_server_resource_key`, and `agentic_pipeline`'s `tool_use_loop` / `mcp_call` can use the tools through `server_resource_key`. Or run `python -m <module>` (or `python component.py`) for Claude Code and other MCP clients.

> This is engineering tooling, not financial advice. Run in paper mode, then practice mode, and build a track record before you set `paper: false`.

## Tools

| Tool | What it does |
|---|---|
| `get_account()` | Equity, cash, buying power, today's P&L vs. the last close, and whether this is paper or live. |
| `get_positions()` | Open positions: quantity, average cost, current price, market value, unrealized P&L. |
| `get_quote(symbol)` | Latest trade price. |
| `get_bars(symbol, days=30)` | Daily OHLCV bars, up to 365 days. |
| `list_orders(status="open")` | `open`, `closed` or `all`, newest first. |
| `get_recent_fills(days=7)` | What actually executed, at what price. This is the input for a review or learning step. |
| `get_limits()` | The limits `place_order` enforces. |
| `place_order(symbol, side, qty \| notional, order_type, limit_price, time_in_force, reason)` | Submits only if every limit passes; otherwise it is refused with the reason. `reason` is logged. |
| `cancel_order(order_id)` | Cancels one open order. |

`allow:` hides tools entirely. For example, a research step can get only the read tools.

## Limits `place_order` enforces

Each check runs before anything is sent to Alpaca. A refusal comes back as an error the agent can read and act on, and is written to the order log.

| Field | Default | Refuses when |
|---|---|---|
| `allowed_symbols` | any | the symbol isn't on the list |
| `max_order_notional_usd` | `1000` | the order is worth more than this, estimated from the limit price or the latest trade |
| `max_position_notional_usd` | `5000` | a buy would take that symbol's position over this value |
| `max_orders_per_day` | `10` | this many orders were already placed today (US/Eastern day) |
| `max_daily_loss_pct` | `3.0` | equity is down this much vs. the last close. Only new **buys** are refused; sells that cut risk still go through. |
| `allow_short` | `false` | a sell is larger than the shares held |
| `allowed_order_types` | `[market, limit]` | another order type is used |

It also refuses malformed orders: both or neither of `qty`/`notional`, a non-positive size, a limit order without `limit_price`, or a dollar (`notional`) order that isn't a market order.

**Practice mode.** Set `practice_mode_env_var: TRADING_PRACTICE`. While that env var is set to anything except `''`, `0`, `false`, `no` or `off`, `place_order` runs every check and returns `would_submit` without sending the order. Because it's read at call time, you can switch it per deployment (on in a branch deployment, off in production) without changing the YAML.

**Order log.** With `order_log_path`, every `place_order` and `cancel_order` outcome (`submitted`, `refused`, `practice`, `cancelled`) is appended as one JSON line, including the agent's `reason`. That log, together with `get_recent_fills`, is what a learning loop reads.

## Example

```yaml
type: dagster_community_components.AlpacaTradingToolsComponent
attributes:
  paper: true
  key_id_env_var: ALPACA_API_KEY_ID
  secret_key_env_var: ALPACA_API_SECRET_KEY
  allowed_symbols: [SPY, QQQ, AAPL, MSFT, NVDA]
  max_order_notional_usd: 1000
  max_position_notional_usd: 5000
  max_orders_per_day: 5
  max_daily_loss_pct: 2
  practice_mode_env_var: TRADING_PRACTICE
  order_log_path: data/trading/orders.jsonl
  mcp_server_resource_key: broker_paper_mcp
```

Get paper keys from the Alpaca dashboard (Paper Trading → API Keys). Paper and live accounts have different keys.

## Recipe: a daily trading agent with a goal you edit in a file

Four definitions: the goal as a document, prices, the broker tools above, and the agent.

**`briefs/trading_goal.md`**: owned by you, edited without touching YAML:

```markdown
Goal: grow the paper portfolio 2% per month with max drawdown 5%.
Universe: SPY, QQQ, AAPL, MSFT, NVDA. Swing trades held days to weeks, no day trading.
Cut any position down 8% from entry. Keep at least 30% in cash.
```

**Prices** (`market_data_ingestion`):

```yaml
type: dagster_community_components.MarketDataIngestionComponent
attributes:
  asset_name: daily_prices
  symbols: [SPY, QQQ, AAPL, MSFT, NVDA]
  partition_type: daily
  partition_start: "2026-01-01"
```

**The agent** (`agentic_pipeline`):

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: trader
  group_name: trading_agent
  partition_type: daily
  partition_start: "2026-01-01"
  source:
    kind: file
    path: briefs/trading_goal.md
    full_read_per_partition: true          # one standing goal, read by every day's run
  steps:
    - id: research                         # read-only: account, positions, fills, prices
      op: tool_use_loop
      model: gpt-4o
      api_key_env_var: OPENAI_API_KEY
      mcp_servers:
        - server_resource_key: broker_paper_mcp
      allowed_tools: [get_account, get_positions, get_recent_fills, get_quote, get_bars, get_limits]
      prompt_template: |
        Today is {partition_key}. Goal and rules:
        {text}
        Review the account, open positions and the last week's fills (what worked, what didn't),
        then research the universe. End with today's proposed trades and the reasoning for each.
    - id: trade_plan
      op: extract
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
      source: research
      output_schema:
        type: object
        properties:
          orders:
            type: array
            items:
              type: object
              properties:
                symbol: {type: string}
                side: {type: string, enum: [buy, sell]}
                qty: {type: number}
                thesis: {type: string}
    - id: signoff                          # a person approves today's plan before anything is sent
      op: approve
      source: trade_plan
      approval_dir: data/trading/approvals
      mode: park                           # keyed by the partition; the reviewer sees the plan itself
    - id: execute
      op: tool_use_loop
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
      source: trade_plan
      mcp_servers:
        - server_resource_key: broker_paper_mcp
      allowed_tools: [place_order, get_limits]
      prompt_template: |
        Place exactly these approved orders, one place_order call each, with the thesis as `reason`.
        If one is refused, do not work around it; report the refusal.
        {text}
  outputs:
    assets: [research, trade_plan, execute]
  policy:
    budget: {max_cost_usd: 1.0, max_llm_calls: 40}
```

The safety comes from several independent layers:
- The research step can't trade at all (`allowed_tools`).
- Nothing executes until a person approves the day's plan (`approve`).
- The broker tools refuse anything outside the limits, whatever the model says.
- Practice mode can stop orders being sent at all.

**The learning loop.** The next day's `research` step reads `get_recent_fills` and the positions' P&L, so it sees what its earlier decisions did. For lessons that persist longer than the fills window, turn the order log (`order_log_path`) into `agent_memory_store` turns, and give `research` the memory server as a second `mcp_servers` entry.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"alpaca_trading_tools"` | Resource key the toolset is registered under. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `paper` | `bool` | `true` | Trade against Alpaca's paper (simulated) account. Set false only for real money, after a paper track record. |
| `key_id_env_var` | `str` | `"ALPACA_API_KEY_ID"` | Env var holding the Alpaca API key id (paper and live keys differ). |
| `secret_key_env_var` | `str` | `"ALPACA_API_SECRET_KEY"` | Env var holding the Alpaca API secret key. |
| `allowed_symbols` | `List[str]` | — | If set, place_order refuses any other symbol. |
| `max_order_notional_usd` | `float` | `1000.0` | place_order refuses an order worth more than this (estimated from the latest price or limit price). |
| `max_position_notional_usd` | `float` | `5000.0` | place_order refuses a buy that would take one symbol's position over this value. |
| `max_orders_per_day` | `int` | `10` | place_order refuses once this many orders were placed in the current US/Eastern trading day. |
| `max_daily_loss_pct` | `float` | `3.0` | Once equity is down this many percent vs. the last close, new buys are refused for the day. Sells are still allowed. |
| `allow_short` | `bool` | `false` | Allow selling more shares than held (short selling). |
| `allowed_order_types` | `List[str]` | `lambda: ['market', 'limit']()` | Order types place_order accepts. |
| `data_feed` | `Literal['iex', 'sip']` | `"iex"` | Market data feed for quotes and bars: iex (free) or sip (paid plan). |
| `practice_mode_env_var` | `str` | — | Env var NAME read at call time; when it holds any value except '', 0, false, no or off, place_order runs every check but submits nothing. |
| `order_log_path` | `str` | — | JSON-lines file every place_order / cancel_order outcome is appended to (submitted, refused, practice). |
| `allow` | `List[str]` | — | `f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}."` |
| `max_result_chars` | `int` | `20000` | Upper bound on the serialized size of any tool result. |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server resource under this key (python -m this module), so a tool_use_loop / mcp_call can use it via server_resource_key. |
| `mcp_extra_env_vars` | `List[str]` | — | mcp_server_resource_key only: extra env var names to pass through to the MCP server process. |

[//]: # (FIELDS:END)

## Requirements

`dagster`, `pydantic`, `requests`. `mcp>=1.30,<3` is needed only for the MCP server. `tzdata` is needed on Windows, which has no system time-zone database.
