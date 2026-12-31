"""Launch component.py as a real stdio MCP server and call it through a real MCP client -- exactly how
an mcp_servers-aware component spawns one in production. Same convention as
assets/ai/github_pr_tools/tests/test_mcp_stdio.py. Uses context_local_dir + duckdb_path against a tiny
real fixture -- no network, no live warehouse. (`warehouse` is main()'s OTHER standalone-capable backend,
but every one of its 8 drivers needs a live/credentialed server to actually connect -- its env-var
validation is covered directly in test_main_warehouse_env_var_validation below instead.)"""
import asyncio
import os
import subprocess
import sys

import duckdb
import pytest

mcp = pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

SERVER = str(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "component.py"))


def _run(coro_fn, env, timeout=60):
    params = StdioServerParameters(command=sys.executable, args=[SERVER], env=env)

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await coro_fn(s)

    return asyncio.run(asyncio.wait_for(go(), timeout))


@pytest.fixture()
def fixture_env(tmp_path):
    context_dir = tmp_path / "context"
    (context_dir / "tables").mkdir(parents=True)
    (context_dir / "tables" / "orders.yaml").write_text("table: orders\ndescription: orders\n", encoding="utf-8")
    db_path = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER, status VARCHAR)")
    con.execute("INSERT INTO orders VALUES (1, 'open')")
    con.close()
    return {
        **os.environ,
        "CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR": str(context_dir),
        "CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH": str(db_path),
    }


def test_stdio_server_runs_a_real_query(fixture_env):
    async def body(s):
        return await s.call_tool("run_query", {"sql": "select id, status from orders"})

    result = _run(body, env=fixture_env)
    assert not (getattr(result, "is_error", None) or getattr(result, "isError", None))
    assert "open" in result.content[0].text


def test_every_tool_says_it_only_reads(fixture_env):
    async def body(s):
        return (await s.list_tools()).tools

    tools = {t.name: t.model_dump(by_alias=True)["annotations"]["readOnlyHint"] for t in _run(body, env=fixture_env)}
    assert tools == dict.fromkeys(("context_status", "list_metrics", "list_tables", "describe_table", "run_metric", "run_query"), True)


def test_stdio_server_rejected_sql_is_a_real_isError_result(fixture_env):
    """A refused query (an undefined table) must come back as a REAL isError result, not a quiet
    non-error {"error": ...} dict an agent loop's failed-call accounting would miss -- see _mcp_call
    in component.py."""
    async def body(s):
        return await s.call_tool("run_query", {"sql": "select * from nonexistent_table"})

    result = _run(body, env=fixture_env)
    assert getattr(result, "is_error", None) or getattr(result, "isError", None)
    assert "not defined in context" in result.content[0].text


def test_main_warehouse_env_var_validation(tmp_path):
    """main() must refuse to start (fail fast, before ever touching stdio) when neither or both of
    DUCKDB_PATH / WAREHOUSE_CFG_JSON are set -- run as a real subprocess (not an in-process call,
    since main() otherwise blocks forever on stdio) and confirmed via its exit code + stderr, not a
    live MCP handshake (no credentialed warehouse is available in this test environment)."""
    context_dir = tmp_path / "context"
    (context_dir / "tables").mkdir(parents=True)
    base_env = {**os.environ, "CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR": str(context_dir)}

    neither = subprocess.run([sys.executable, SERVER], env=base_env, capture_output=True, text=True, timeout=15, encoding="utf-8", errors="replace")
    assert neither.returncode != 0
    assert "exactly one" in neither.stderr

    both_env = {**base_env, "CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH": str(tmp_path / "x.db"),
                "CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON": '{"warehouse": "motherduck"}'}
    both = subprocess.run([sys.executable, SERVER], env=both_env, capture_output=True, text=True, timeout=15, encoding="utf-8", errors="replace")
    assert both.returncode != 0
    assert "exactly one" in both.stderr
