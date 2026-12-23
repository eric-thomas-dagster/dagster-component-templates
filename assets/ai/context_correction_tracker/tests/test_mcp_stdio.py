"""Launch component.py as a real stdio MCP server and call it with the real `mcp` client
library -- not a mock. Required for every MCP-importing component (see
tests/test_mcp_components_inventory.py)."""
import asyncio
import json
import os
import sys

import pytest

mcp = pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

HERE = __import__("pathlib").Path(__file__).resolve().parent
SERVER = str(HERE.parent / "component.py")


def _run(coro_fn, env_extra):
    env = {**os.environ, **env_extra}
    params = StdioServerParameters(command=sys.executable, args=[SERVER], env=env)

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await coro_fn(s)
    return asyncio.run(asyncio.wait_for(go(), 90))


def _json(res):
    return json.loads(res.content[0].text)


def test_stdio_server_lists_and_serves_record_correction(tmp_path):
    ledger = str(tmp_path / "ledger")

    async def body(s):
        names = sorted(t.name for t in (await s.list_tools()).tools)
        result = _json(await s.call_tool("record_correction", {
            "topic": "Monthly recurring revenue", "incorrect_understanding": "MRR includes one-time fees.",
            "correct_understanding": "MRR excludes one-time fees.", "thread_id": "t1", "user_id": "u1",
        }))
        return names, result

    names, result = _run(body, {"CONTEXT_CORRECTION_TRACKER_LEDGER": ledger})
    assert names == ["record_correction"]
    assert result["recorded"] is True
    assert "correction_id" in result

    # confirm it was actually persisted, not just returned
    files = list((tmp_path / "ledger").glob("*.json"))
    assert len(files) == 1
    entry = json.loads(files[0].read_text(encoding="utf-8"))
    assert entry["topic"] == "Monthly recurring revenue"
    assert entry["status"] == "pending"


def test_stdio_server_missing_field_is_a_real_isError_result(tmp_path):
    ledger = str(tmp_path / "ledger")

    async def body(s):
        return await s.call_tool("record_correction", {
            "topic": "", "incorrect_understanding": "x", "correct_understanding": "y",
            "thread_id": "t1", "user_id": "u1",
        })

    res = _run(body, {"CONTEXT_CORRECTION_TRACKER_LEDGER": ledger})
    assert getattr(res, "is_error", None) or getattr(res, "isError", None)
    assert "topic" in res.content[0].text


def test_standalone_server_requires_ledger_env_var():
    with pytest.raises(RuntimeError, match="CONTEXT_CORRECTION_TRACKER_LEDGER"):
        import importlib.util
        spec = importlib.util.spec_from_file_location("context_correction_tracker_main_check", SERVER)
        mod = importlib.util.module_from_spec(spec)
        old = os.environ.pop("CONTEXT_CORRECTION_TRACKER_LEDGER", None)
        try:
            spec.loader.exec_module(mod)
            mod.main([])
        finally:
            if old is not None:
                os.environ["CONTEXT_CORRECTION_TRACKER_LEDGER"] = old
