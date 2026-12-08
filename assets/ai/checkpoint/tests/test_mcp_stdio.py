"""Launch component.py as a real stdio MCP server and call submit_artifact through a real MCP
client -- exactly how litellm_agent spawns a stdio server in production. Confirms the run_id
mechanism end-to-end: `session.call_tool(..., meta={"dagster_run_id": run_id})` is the ONLY way
the real run_id reaches `submit_artifact` -- it is never a tool argument a prompt could set."""
import asyncio
import json
import os
import sys

import pytest

mcp = pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

from .conftest import load_component_module

mod = load_component_module()

SERVER = str(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py"))


def _run(coro_fn, env, timeout=60):
    params = StdioServerParameters(command=sys.executable, args=[SERVER], env=env)

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await coro_fn(s)

    return asyncio.run(asyncio.wait_for(go(), timeout))


def test_stdio_server_requires_no_run_id_argument_but_rejects_without_one(tmp_path):
    """A model calling submit_artifact with no out-of-band meta at all (e.g. a bare `claude mcp
    add` session, outside any Dagster run) gets a real isError result naming the reason -- not a
    silently-written ledger entry with run_id=None."""
    env = {**os.environ, "CHECKPOINT_LEDGER": str(tmp_path)}

    async def body(s):
        return await s.call_tool(
            "submit_artifact",
            {"question": "q", "answer": "a", "no_definition_reason": "demo"},
        )

    result = _run(body, env=env)
    assert getattr(result, "is_error", None) or getattr(result, "isError", None)
    assert "run_id" in result.content[0].text
    assert mod._CheckpointLedger(str(tmp_path)).list_ids() == []


def test_stdio_server_submit_artifact_via_real_meta_threaded_run_id(tmp_path):
    """The real mechanism: session.call_tool(..., meta={"dagster_run_id": run_id}) -- the SAME
    call shape litellm_agent's own agent loop uses. The written ledger entry's run_id must equal
    exactly what was threaded through meta, never a tool argument."""
    env = {**os.environ, "CHECKPOINT_LEDGER": str(tmp_path)}

    async def body(s):
        return await s.call_tool(
            "submit_artifact",
            {
                "question": "What was WAU last week?", "answer": "WAU was 1000.",
                "no_definition_reason": "demo, no metric registry configured", "numbers_cited": [1000.0],
            },
            meta={"dagster_run_id": "real-run-id-123"},
        )

    result = _run(body, env=env)
    assert not (getattr(result, "is_error", None) or getattr(result, "isError", None))
    payload = json.loads(result.content[0].text)
    assert payload["accepted"] is True
    assert payload["feedback"] == "Accepted."

    ledger = mod._CheckpointLedger(str(tmp_path))
    (artifact_id,) = ledger.list_ids()
    assert artifact_id == payload["artifact_id"]
    entry = ledger.get(artifact_id)
    assert entry["run_id"] == "real-run-id-123"


def test_stdio_server_rejected_submission_is_still_a_normal_result_not_an_error(tmp_path):
    """A rejected artifact (failing verifiers) is a normal, successful tool call -- it is data for
    the agent to read and react to, not a transport-level error."""
    env = {**os.environ, "CHECKPOINT_LEDGER": str(tmp_path)}

    async def body(s):
        return await s.call_tool(
            "submit_artifact", {"question": "q", "answer": "no numbers here"},
            meta={"dagster_run_id": "run-rejected"},
        )

    result = _run(body, env=env)
    assert not (getattr(result, "is_error", None) or getattr(result, "isError", None))
    payload = json.loads(result.content[0].text)
    assert payload["accepted"] is False
    assert "Rejected" in payload["feedback"]
