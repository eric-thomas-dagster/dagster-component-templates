import json
import os
import shutil
import sys

import pytest


def test_thinking_flow_revisions_branches_and_limit(mod, tmp_path):
    t = mod.SequentialThinkingTools(max_thoughts=4, thoughts_dir=str(tmp_path), session_name="s")
    r = t.call("sequentialthinking", {"thought": "Plan", "nextThoughtNeeded": True, "thoughtNumber": 1, "totalThoughts": 2})
    assert {k: v for k, v in r.items() if k != "note"} == {"thoughtNumber": 1, "totalThoughts": 2, "nextThoughtNeeded": True, "branches": [], "thoughtHistoryLength": 1}
    r = t.call("sequentialthinking", {"thought": "Actually step 1 was wrong", "nextThoughtNeeded": True, "thoughtNumber": 3,
                                      "totalThoughts": 2, "isRevision": True, "revisesThought": 1})
    assert r["totalThoughts"] == 3                      # raised to the thought number, like the reference server
    r = t.call("sequentialthinking", {"thought": "Try B", "nextThoughtNeeded": False, "thoughtNumber": 4, "totalThoughts": 4,
                                      "branchFromThought": 2, "branchId": "b"})
    assert r["branches"] == ["b"] and "left before the limit" in r["note"]
    t.call("sequentialthinking", {"thought": "x", "nextThoughtNeeded": False, "thoughtNumber": 5, "totalThoughts": 5})
    assert "limit reached" in t.call("sequentialthinking", {"thought": "y", "nextThoughtNeeded": False, "thoughtNumber": 6,
                                                            "totalThoughts": 6})["error"]
    lines = [json.loads(line) for line in open(tmp_path / "s.jsonl", encoding="utf-8")]
    assert [x["thoughtNumber"] for x in lines] == [1, 3, 4, 5] and lines[1]["isRevision"] is True


@pytest.mark.parametrize("args, fragment", [
    ({"thought": "", "nextThoughtNeeded": True, "thoughtNumber": 1, "totalThoughts": 1}, "non-empty"),
    ({"thought": "a", "nextThoughtNeeded": True, "thoughtNumber": 0, "totalThoughts": 1}, "thoughtNumber"),
    ({"thought": "a", "nextThoughtNeeded": True, "thoughtNumber": 1, "totalThoughts": 1, "isRevision": True}, "revisesThought"),
    ({"thought": "a", "nextThoughtNeeded": True, "thoughtNumber": 1, "totalThoughts": 1, "branchFromThought": 1}, "branchId"),
    ({"thought": "a"}, "bad arguments"),
])
def test_bad_input_is_an_error_not_an_exception(mod, args, fragment):
    assert fragment in mod.SequentialThinkingTools().call("sequentialthinking", args)["error"]


def test_component_resources(mod):
    defs = mod.SequentialThinkingServerComponent(mcp_server_resource_key="thinking_mcp").build_defs(None)
    r = defs.resources["thinking_mcp"]
    assert r.command[:2] == [sys.executable, "-m"] and "max_thoughts" in r.env["SEQUENTIAL_THINKING_SETTINGS"]
    official = mod.SequentialThinkingServerComponent(mcp_server_resource_key="t", implementation="official").build_defs(None).resources["t"]
    assert official.command[-1] == "@modelcontextprotocol/server-sequential-thinking@latest"
    assert official.env == {"DISABLE_THOUGHT_LOGGING": "true"}


def _list_and_call(command, env=None):
    import anyio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def run():
        params = StdioServerParameters(command=command[0], args=command[1:], env={**os.environ, **(env or {})})
        async with stdio_client(params) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            names = {t.name for t in (await s.list_tools()).tools}
            res = await s.call_tool("sequentialthinking", {"thought": "step one", "nextThoughtNeeded": False,
                                                           "thoughtNumber": 1, "totalThoughts": 1})
            bad = await s.call_tool("sequentialthinking", {"thought": "", "nextThoughtNeeded": False,
                                                           "thoughtNumber": 1, "totalThoughts": 1})
            return names, res, bad
    return anyio.run(run)


def test_python_stdio_server_end_to_end(mod):
    script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py")
    names, res, bad = _list_and_call([sys.executable, script])
    assert names == {"sequentialthinking"}
    assert not getattr(res, "is_error", getattr(res, "isError", None)) and '"thoughtHistoryLength": 1' in res.content[0].text.replace(":1", ": 1")
    assert getattr(bad, "is_error", getattr(bad, "isError", None)) and "non-empty" in bad.content[0].text


@pytest.mark.skipif(not shutil.which("npx") or os.environ.get("SEQUENTIAL_THINKING_LIVE") != "1",
                    reason="set SEQUENTIAL_THINKING_LIVE=1 (needs Node + network) to start the reference server")
def test_official_server_same_contract(mod):
    cmd = mod.SequentialThinkingServerComponent(implementation="official").mcp_command()
    names, res, _ = _list_and_call(cmd, {"DISABLE_THOUGHT_LOGGING": "true"})
    assert "sequentialthinking" in names and not getattr(res, "is_error", getattr(res, "isError", None))


def test_history_survives_a_fresh_server_per_call_keyed_on_run_id(mod, tmp_path):
    """agentic_pipeline starts a stdio server per tool call and sends dagster_run_id in _meta: the second process
    must resume the first one's thoughts for the same run, and another run must start clean."""
    import json as _json

    import anyio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py")
    env = {**os.environ, "SEQUENTIAL_THINKING_SETTINGS": _json.dumps({"thoughts_dir": str(tmp_path)})}

    async def one_call(run_id, n):
        params = StdioServerParameters(command=sys.executable, args=[script], env=env)
        async with stdio_client(params) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            res = await s.call_tool("sequentialthinking", {"thought": f"step {n}", "nextThoughtNeeded": True,
                                                           "thoughtNumber": n, "totalThoughts": 3},
                                    meta={"dagster_run_id": run_id})
            return _json.loads(res.content[0].text)["thoughtHistoryLength"]

    assert anyio.run(one_call, "run-a", 1) == 1
    assert anyio.run(one_call, "run-a", 2) == 2
    assert anyio.run(one_call, "run-b", 1) == 1
    assert sorted(p.name for p in tmp_path.iterdir()) == ["run-a.jsonl", "run-b.jsonl"]
