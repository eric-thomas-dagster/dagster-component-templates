"""Real stdio subprocess round trip (same transport knowledge_search_server/agentic_pipeline/
slack_chat_tools etc. use) -- not just calling compare_schemas in-process -- against two real
local DuckDB files. Only the LLM narration call is skipped (the diff is empty, so narrate_diff
is never invoked -- no litellm/API key needed in CI, same convention this component's other
tests already use)."""
import asyncio
import os
import sys

import pytest
from sqlalchemy import create_engine, text


def _make_db(path, ddl_statements):
    engine = create_engine(f"duckdb:///{path}")
    with engine.connect() as conn:
        for stmt in ddl_statements:
            conn.execute(text(stmt))
        conn.commit()
    engine.dispose()


def test_stdio_server_compare_schemas_round_trip(tmp_path):
    pytest.importorskip("mcp")
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    server = str(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py"))
    source_path = tmp_path / "source.duckdb"
    target_path = tmp_path / "target.duckdb"
    _make_db(source_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR)"])
    _make_db(target_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR)"])

    params = StdioServerParameters(
        command=sys.executable,
        args=[server],
        env={
            **os.environ,
            "SCHEMA_DRIFT_SOURCE_CONNECTION_STRING_ENV_VAR": "SCHEMA_DRIFT_TEST_SOURCE_URL",
            "SCHEMA_DRIFT_TEST_SOURCE_URL": f"duckdb:///{source_path}",
            "SCHEMA_DRIFT_SOURCE_DIALECT": "duckdb",
            "SCHEMA_DRIFT_TARGET_CONNECTION_STRING_ENV_VAR": "SCHEMA_DRIFT_TEST_TARGET_URL",
            "SCHEMA_DRIFT_TEST_TARGET_URL": f"duckdb:///{target_path}",
            "SCHEMA_DRIFT_TARGET_DIALECT": "duckdb",
        },
    )

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                names = sorted(t.name for t in (await s.list_tools()).tools)
                result = await s.call_tool("compare_schemas", {})
                return names, result

    names, result = asyncio.run(asyncio.wait_for(go(), 60))
    assert names == ["compare_schemas"]
    assert not (getattr(result, "is_error", None) or getattr(result, "isError", None))
    # Identical schemas -> an empty diff, surfaced through the real stdio/JSON-RPC round trip.
    assert "tables_added" in result.content[0].text
    assert "tables_removed" in result.content[0].text
