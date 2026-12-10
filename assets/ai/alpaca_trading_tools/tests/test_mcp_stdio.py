"""Launch component.py as a real stdio MCP server and call it through a real MCP client -- the way agentic_pipeline
spawns it. Uses only paths that are refused before any Alpaca API call, so no account or network is needed."""
import asyncio
import json
import os
import sys

import pytest

mcp = pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

SERVER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py")


def _run(coro_fn, env, timeout=60):
    params = StdioServerParameters(command=sys.executable, args=[SERVER], env=env)

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await coro_fn(s)

    return asyncio.run(asyncio.wait_for(go(), timeout))


def _env(**settings):
    return {**os.environ, "ALPACA_API_KEY_ID": "kid", "ALPACA_API_SECRET_KEY": "sec",
            "ALPACA_TRADING_TOOLS_SETTINGS": json.dumps(settings)}


def test_refused_order_is_a_real_isError_result_with_the_reason():
    async def body(s):
        return await s.call_tool("place_order", {"symbol": "TSLA", "side": "buy", "qty": 1})

    result = _run(body, _env(allowed_symbols=["SPY"]))
    assert getattr(result, "is_error", None) or getattr(result, "isError", None)
    assert "not in allowed_symbols" in result.content[0].text


def test_allow_list_controls_which_tools_are_exposed_and_limits_are_readable():
    async def body(s):
        names = sorted(t.name for t in (await s.list_tools()).tools)
        limits = await s.call_tool("get_limits", {})
        return names, limits

    names, limits = _run(body, _env(allow=["get_account", "get_limits"], max_order_notional_usd=123))
    assert names == ["get_account", "get_limits"]
    assert '"max_order_notional_usd": 123' in limits.content[0].text.replace("123.0", "123")
