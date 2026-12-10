"""Server spec construction, env_from resolution, and a live start."""
import os
import pathlib
import re

import pytest  # noqa: F401

def test_read_only_and_connection_string(mod, monkeypatch):
    r = mod.MongodbMcpServerComponent(connection_string_env_var="MONGODB_URI", npx_command="npx").build_defs(None).resources["mongodb_mcp"]
    assert r.command == ["npx", "-y", "mongodb-mcp-server@latest", "--readOnly"]
    monkeypatch.setenv("MONGODB_URI", "mongodb://localhost:27017/app")
    assert r.model_dump()["env"] == {"MDB_MCP_CONNECTION_STRING": "mongodb://localhost:27017/app"}


def test_instructions_and_extra_env(mod, monkeypatch):
    c = mod.MongodbMcpServerComponent(instructions="be careful", env={"A": "1"}, env_from={"B": "SRC_B"})
    r = c.build_defs(None).resources['mongodb_mcp']
    assert r.instructions == "be careful"
    monkeypatch.setenv("SRC_B", "2")
    dumped = r.model_dump()
    if dumped["type"] == "stdio":
        assert dumped["env"]["A"] == "1" and dumped["env"]["B"] == "2"
    assert "env_from" not in dumped


def test_wrapper_block_matches_the_other_copies():
    here = pathlib.Path(__file__).resolve().parents[1] / "component.py"
    block = re.compile(r"# BEGIN mcp server wrapper.*?# END mcp server wrapper", re.S)
    mine = block.search(here.read_text(encoding="utf-8")).group(0)
    for other in here.parents[1].glob("*/component.py"):
        text = other.read_text(encoding="utf-8")
        if "# BEGIN mcp server wrapper" in text:
            assert block.search(text).group(0) == mine, f"wrapper block drifted in {other.parent.name}"


@pytest.mark.skipif(os.environ.get("MCP_WRAPPERS_LIVE") != "1", reason="set MCP_WRAPPERS_LIVE=1 (needs the runner + network) to start the real server")
def test_live_server_lists_tools(mod):
    import anyio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    r = mod.MongodbMcpServerComponent(**{}).build_defs(None).resources['mongodb_mcp'].model_dump()

    async def run():
        params = StdioServerParameters(command=r["command"][0], args=r["command"][1:], env={**os.environ, **(r.get("env") or {})})
        async with stdio_client(params) as (rd, wr), ClientSession(rd, wr) as session:
            await session.initialize()
            return {t.name for t in (await session.list_tools()).tools}
    names = anyio.run(run)
    assert set(['find', 'aggregate']) <= names, sorted(names)
