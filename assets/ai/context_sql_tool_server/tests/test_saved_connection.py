"""Tables written in the step itself, and a connection the project already has: what an agent needs, with no GitHub
repository and nothing typed twice. The server is its own process, as an agent starts it."""
import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from .conftest import load_component_module

SERVER = str(Path(__file__).resolve().parent.parent / "component.py")
TABLES = [{"table": "sales.orders", "description": "One row per order.", "hidden_columns": ["card"], "required_filter": "status <> 'test'",
           "columns": {"id": {"type": "integer"}, "status": {}, "Total Paid": {"type": "double"}, "card": {}}}]


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def server(mod, tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "_this_module_name", lambda: "server")

    def build(kind, tables=TABLES, **attributes):
        folder = tmp_path / "defs" / "db"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "defs.yaml").write_text(yaml.safe_dump({"type": f"x.{kind}", "attributes": {"resource_key": "db", **attributes}}), encoding="utf-8")
        here = tmp_path / "defs" / "tool"
        here.mkdir(exist_ok=True)
        step = mod.ContextSqlToolServerComponent(sql_resource_key="db", mcp_server_resource_key="shop_data", tables=tables)
        return step.build_defs(SimpleNamespace(path=here)).resources["shop_data"]
    return build


def ask(env, *calls):
    pytest.importorskip("mcp")
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def go():
        async with stdio_client(StdioServerParameters(command=sys.executable, args=[SERVER], env={**os.environ, **env})) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return [(await s.call_tool(n, a)).content[0].text for n, a in calls]
    return asyncio.run(asyncio.wait_for(go(), 60))


def test_an_agent_reads_a_saved_duckdb_connection(server, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("sqlglot")
    con = duckdb.connect(str(tmp_path / "shop.duckdb"))
    con.execute("CREATE SCHEMA sales; CREATE TABLE sales.orders (id INT, status VARCHAR, \"Total Paid\" DOUBLE, card VARCHAR); CREATE TABLE sales.staff (pay INT)")
    con.execute("INSERT INTO sales.orders VALUES (1, 'open', 9.5, '4242'), (2, 'test', 1, '4242')")
    con.close()
    table, rows, hidden, other, write = ask(
        server("DuckDBResourceComponent", database=str(tmp_path / "shop.duckdb")).model_dump()["env"],
        ("describe_table", {"table": "sales.orders"}), ("run_query", {"sql": "SELECT id, \"Total Paid\" FROM sales.orders"}),
        ("run_query", {"sql": "SELECT card FROM sales.orders"}), ("run_query", {"sql": "SELECT pay FROM sales.staff"}),
        ("run_query", {"sql": "DELETE FROM sales.orders"}))
    table = json.loads(table)
    assert [c["column"] for c in table["columns"]] == ["id", "status", "Total Paid"] and table["sample"]["rows"] == [[1, "open", 9.5]]
    assert json.loads(rows)["rows"] == [[1, 9.5]]  # the filter keeps the table's schema
    assert "hidden" in hidden and "Defined: sales.orders" in other and "not allowed" in write


def test_the_agent_is_told_what_there_is_before_it_asks(mod):
    pytest.importorskip("sqlglot")
    told = mod.ContextSqlTools(tables=TABLES, sql_dialect="postgres").told_up_front()
    assert "PostgreSQL" in told
    assert told.endswith('- sales.orders: One row per order. Columns: id integer, status, "Total Paid" double') and "card" not in told
    many = mod.ContextSqlTools(tables=[{"table": f"t{n}", "columns": {f"column_{c}": {} for c in range(30)}} for n in range(100)]).told_up_front()
    assert len(many) < 6100 and "list_tables" in many
    assert mod.ContextSqlTools(context_local_dir="x").told_up_front() == ""


def test_postgres_settings_travel_and_the_password_does_not(server, monkeypatch):
    monkeypatch.setenv("SHOP_PG_PASSWORD", "made-up")
    resource = server("PostgresResourceComponent", host="db.example.com", port=5433, database="shop", username="reader", password_env_var="SHOP_PG_PASSWORD", sslmode="require")
    said = json.loads(resource.env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"])
    assert said == {"warehouse": "postgresql", "postgresql_host": "db.example.com", "postgresql_port": 5433, "postgresql_database": "shop",
                    "postgresql_user": "reader", "postgresql_password_env_var": "SHOP_PG_PASSWORD", "postgresql_sslmode": "require"}
    assert "made-up" not in json.dumps(resource.env) and resource.model_dump()["env"]["SHOP_PG_PASSWORD"] == "made-up"


def test_snowflake_and_databricks_are_opened_as_the_connection_says(mod, server, monkeypatch):
    import types
    asked = {}
    connector = types.ModuleType("snowflake.connector")
    connector.connect = lambda **kw: asked.update(kw)
    package = types.ModuleType("snowflake")
    package.connector = connector
    monkeypatch.setitem(sys.modules, "snowflake", package)
    monkeypatch.setitem(sys.modules, "snowflake.connector", connector)
    monkeypatch.setenv("SF_TOKEN", "made-up")
    env = server("SnowflakeResourceComponent", account="ab1", user="me", pat_env_var="SF_TOKEN", database="SHOP", schema_name="SALES", warehouse="WH", role="READER").env
    mod._build_warehouse_connection(json.loads(env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"]))
    assert asked == {"account": "ab1", "user": "me", "password": "made-up", "database": "SHOP", "schema": "SALES", "warehouse": "WH", "role": "READER"}
    said = json.loads(server("DatabricksSqlResourceComponent", server_hostname="https://x.cloud/", http_path="/sql/1", access_token_env_var="T", catalog="main")
                      .env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"])
    assert said == {"warehouse": "databricks", "databricks_host": "https://x.cloud/", "databricks_http_path": "/sql/1", "databricks_token_env_var": "T", "databricks_catalog": "main"}


def test_other_connections_are_refused_in_words(server):
    with pytest.raises(ValueError, match="has to name a DuckDB, Postgres"):
        server("MySQLResourceComponent", host="h")
    with pytest.raises(ValueError, match="isn't a DuckDB file"):
        server("DuckDBResourceComponent", database=":memory:")


def test_a_hundred_tables_fit_in_one_variable(mod):
    many = {"tables": [{"table": f"sales.table_{n}", "columns": {f"column_{c}_{n}": {"type": "character varying"} for c in range(40)}} for n in range(100)], "metrics": []}
    assert mod._unpack(mod._pack(many)) == many and len(mod._pack(many)) < 32_000


def test_postgres_calls_its_default_schema_public(mod):
    pytest.importorskip("sqlglot")
    tools = mod.ContextSqlTools(tables=[{"table": "public.orders"}, {"table": "Mixed.Case"}], warehouse_cfg={"warehouse": "postgresql"})
    tools._ensure_fresh()
    check = lambda sql, d: mod._sql_validate_and_rewrite(sql, tools._tables, dialect=d)["error"]  # noqa: E731
    assert check("SELECT 1 FROM orders", "postgres") is None and check("SELECT 1 FROM orders", "duckdb")
    assert tools._name("Mixed.Case") == '"Mixed"."Case"' and tools._name("public.orders") == "public.orders" and tools._column("a.b") == '"a.b"'


def test_filter_values_are_escaped_where_the_driver_takes_no_question_mark(mod, monkeypatch):
    pytest.importorskip("sqlglot")
    ran = []
    monkeypatch.setattr(mod, "_run_sql", lambda sql, params, **kw: ran.append((sql, params)) or (["value"], [[1]], False))
    tools = mod.ContextSqlTools(tables=[{"table": "orders"}], metrics=[{"name": "n", "kind": "expression", "table": "orders", "expression": "COUNT(*)"}], warehouse_cfg={"warehouse": "postgresql"})
    out = tools.call("run_metric", {"metric": "n", "filters": [{"column": "name", "op": "in", "value": ["O'Hara?", "x"]}, {"column": "n", "op": ">", "value": 3}]})
    assert "error" not in out and not ran[0][1] and "name IN ('O''Hara?', 'x') AND n > 3" in ran[0][0]


def test_run_query_says_which_numbers_have_a_definition(mod):
    metric = {"name": "Revenue", "description": "Add up euros, only sent orders.", "kind": "expression", "table": "orders", "expression": "SUM(euros)"}
    told = mod.ContextSqlTools(tables=TABLES, metrics=[metric], sql_dialect="duckdb").told_up_front()
    assert "- Revenue: Add up euros, only sent orders." in told and "run_metric" in told
    assert told.index("Revenue") < told.index("Tables:")
    assert "run_metric" not in mod.ContextSqlTools(tables=TABLES, sql_dialect="duckdb").told_up_front()
    tools = mod.ContextSqlTools(tables=TABLES, metrics=[metric])
    assert "- Revenue:" in tools.instructions() and "Today is" in tools.instructions()
    assert mod.build_mcp_server(tools).instructions == tools.instructions()


def test_definitions_in_a_repository_are_told_up_front_too(mod, monkeypatch):
    files = {"context/tables/orders.yaml": "table: orders\ndescription: One row for each order\ncolumns: {euros: {type: INTEGER}, card: {}}\nhidden_columns: [card]",
             "context/metrics/revenue.yaml": "name: Revenue\ndescription: Only sent orders.\nkind: expression\ntable: orders\nexpression: SUM(euros)"}
    monkeypatch.setattr(mod, "_ctx_branch_head_sha", lambda *a, **k: "abc")
    monkeypatch.setattr(mod, "_ctx_fetch_tree", lambda *a, **k: [{"path": p, "type": "blob"} for p in files])
    monkeypatch.setattr(mod, "_ctx_fetch_file", lambda repo, path, sha, token: files[path])
    tools = mod.ContextSqlTools(context_repo="a/b")
    assert "- Revenue: Only sent orders." in tools.instructions()
    assert "One row for each order. Columns: " in tools.told_up_front() and "card" not in tools.told_up_front()

    def away(*a, **k):
        raise mod.ContextSqlToolError("GitHub is out of reach")
    monkeypatch.setattr(mod, "_ctx_branch_head_sha", away)
    unreachable = mod.ContextSqlTools(context_repo="a/b")
    assert unreachable.told_up_front() == "" and unreachable.instructions().startswith("Today is")


def test_the_server_gets_the_database_file_in_full(mod, monkeypatch, tmp_path):
    """Claude Code and the like start it from a folder of their own."""
    monkeypatch.chdir(tmp_path)
    part = mod.ContextSqlToolServerComponent(resource_key="r", mcp_server_resource_key="s", duckdb_path="data/shop.duckdb", tables=TABLES)
    env = part.build_defs(None).resources["s"].env
    assert env["CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH"] == str(tmp_path / "data" / "shop.duckdb")


def test_run_query_says_what_day_it_is(mod):
    import datetime
    told = mod._calendar(datetime.date(2026, 12, 30))
    assert "Today is Wednesday 2026-12-30." in told and "This week began on Monday 2026-12-28; last week was 2026-12-21 to 2026-12-27." in told
    assert "last month was 2026-11-01 to 2026-11-30" in told
    assert "last month was 2025-12-01 to 2025-12-31" in mod._calendar(datetime.date(2026, 1, 1))
    assert str(datetime.date.today()) in mod.ContextSqlTools(tables=TABLES).told_up_front()
