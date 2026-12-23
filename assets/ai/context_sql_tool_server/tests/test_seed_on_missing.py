"""Committed, real tests for _ensure_duckdb_seeded and seed_on_missing: proves a missing
duckdb_path file gets built with literal rows rather than crashing (the Hybrid-run-pod gap
reported against 0.10.209), that an EXISTING file is never rebuilt even if seed_on_missing is
still configured, and that the field threads through both the resource-mode _init and the
standalone-MCP-server main() entrypoint (env var CONTEXT_SQL_TOOL_SERVER_SEED_ON_MISSING_JSON)."""
import json
import os

import duckdb
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_ensure_duckdb_seeded_builds_file_when_missing(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    assert not os.path.exists(path)
    seed = {"orders": [{"id": 1, "status": "open"}, {"id": 2, "status": "closed"}]}

    mod._ensure_duckdb_seeded(path, seed)

    assert os.path.exists(path)
    con = duckdb.connect(path, read_only=True)
    try:
        rows = con.execute("SELECT id, status FROM orders ORDER BY id").fetchall()
    finally:
        con.close()
    assert rows == [(1, "open"), (2, "closed")]


def test_ensure_duckdb_seeded_builds_multiple_tables(mod, tmp_path):
    path = str(tmp_path / "warehouse.duckdb")
    seed = {
        "orders": [{"id": 1, "amount": 10.0}],
        "customers": [{"id": 1, "name": "Acme"}],
    }

    mod._ensure_duckdb_seeded(path, seed)

    con = duckdb.connect(path, read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM customers").fetchone()[0] == 1
    finally:
        con.close()


def test_ensure_duckdb_seeded_never_rebuilds_existing_file(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    con = duckdb.connect(path)
    con.execute("CREATE TABLE orders (id INTEGER)")
    con.execute("INSERT INTO orders VALUES (999)")
    con.close()

    # Even with seed_on_missing configured, an already-existing file must never be overwritten --
    # this is a crash-prevention fallback, not a destructive reset.
    mod._ensure_duckdb_seeded(path, {"orders": [{"id": 1}, {"id": 2}]})

    con = duckdb.connect(path, read_only=True)
    try:
        rows = con.execute("SELECT id FROM orders").fetchall()
    finally:
        con.close()
    assert rows == [(999,)]


def test_ensure_duckdb_seeded_noop_when_not_configured(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    mod._ensure_duckdb_seeded(path, None)
    assert not os.path.exists(path)


def test_ensure_duckdb_seeded_creates_parent_directories(mod, tmp_path):
    path = str(tmp_path / "nested" / "dir" / "orders.duckdb")
    mod._ensure_duckdb_seeded(path, {"orders": [{"id": 1}]})
    assert os.path.exists(path)


def test_resource_init_self_heals_missing_file_then_tool_works(mod, tmp_path):
    """End-to-end through the real resource path: a context_sql_tool_server pointed at a
    duckdb_path that doesn't exist yet, with seed_on_missing configured, builds the file lazily
    at resource-init time and the tool server can immediately query it."""
    path = str(tmp_path / "orders.duckdb")
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text("table: orders\ndescription: Orders.\n", encoding="utf-8")

    component = mod.ContextSqlToolServerComponent(
        context_local_dir=str(root), duckdb_path=path,
        seed_on_missing={"orders": [{"id": 1, "status": "open"}]},
    )
    defs = component.build_defs(context=None)
    res = defs.resources["context_sql_tool_server"]

    import dagster as dg

    with dg.build_resources({"context_sql_tool_server": res}) as resources:
        tools = resources.context_sql_tool_server
        result = tools.call("run_query", {"sql": "SELECT id, status FROM orders"})
        assert result["rows"] == [[1, "open"]]
    assert os.path.exists(path)


def test_resource_init_does_not_seed_when_file_already_exists(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    con = duckdb.connect(path)
    con.execute("CREATE TABLE orders (id INTEGER)")
    con.execute("INSERT INTO orders VALUES (42)")
    con.close()
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text("table: orders\ndescription: Orders.\n", encoding="utf-8")

    component = mod.ContextSqlToolServerComponent(
        context_local_dir=str(root), duckdb_path=path,
        seed_on_missing={"orders": [{"id": 1}, {"id": 2}]},
    )
    defs = component.build_defs(context=None)
    res = defs.resources["context_sql_tool_server"]

    import dagster as dg

    with dg.build_resources({"context_sql_tool_server": res}) as resources:
        result = resources.context_sql_tool_server.call("run_query", {"sql": "SELECT id FROM orders"})
    assert result["rows"] == [[42]]


def test_mcp_env_carries_seed_on_missing_as_json(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text("table: orders\n", encoding="utf-8")

    seed = {"orders": [{"id": 1}]}
    component = mod.ContextSqlToolServerComponent(
        context_local_dir=str(root), duckdb_path=path, seed_on_missing=seed,
        mcp_server_resource_key="context_sql_mcp",
    )
    defs = component.build_defs(context=None)
    mcp_resource = defs.resources["context_sql_mcp"]
    env = mcp_resource.model_dump()["env"]
    assert json.loads(env["CONTEXT_SQL_TOOL_SERVER_SEED_ON_MISSING_JSON"]) == seed


def test_mcp_env_omits_seed_on_missing_when_unset(mod, tmp_path):
    path = str(tmp_path / "orders.duckdb")
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text("table: orders\n", encoding="utf-8")

    component = mod.ContextSqlToolServerComponent(
        context_local_dir=str(root), duckdb_path=path, mcp_server_resource_key="context_sql_mcp",
    )
    defs = component.build_defs(context=None)
    env = defs.resources["context_sql_mcp"].model_dump()["env"]
    assert "CONTEXT_SQL_TOOL_SERVER_SEED_ON_MISSING_JSON" not in env
