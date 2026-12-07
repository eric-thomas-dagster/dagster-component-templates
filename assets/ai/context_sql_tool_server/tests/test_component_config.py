"""Committed tests for ContextSqlToolServerComponent's own pydantic-level config validators and
build_defs' resource wiring -- exactly-one-of checks for context source / warehouse backend, the
mcp_server_resource_key + sql_resource_key incompatibility, and required_resource_keys being set only
when sql_resource_key is the active backend. build_defs doesn't read its `context` argument at all
(unlike an asset component, this resource component's config is fully known at component-construction
time), so these tests pass None for it rather than building a real ComponentLoadContext."""
import pytest
from pydantic import ValidationError

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class TestContextSourceValidation:
    def test_requires_exactly_one_context_source(self, mod):
        with pytest.raises(ValidationError):
            mod.ContextSqlToolServerComponent(duckdb_path="x.db")

    def test_rejects_both_context_sources(self, mod):
        with pytest.raises(ValidationError):
            mod.ContextSqlToolServerComponent(context_repo="a/b", context_local_dir="/tmp", duckdb_path="x.db")

    def test_context_repo_alone_is_valid(self, mod):
        mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path="x.db")

    def test_context_local_dir_alone_is_valid(self, mod):
        mod.ContextSqlToolServerComponent(context_local_dir="/tmp", duckdb_path="x.db")


class TestWarehouseBackendValidation:
    def test_requires_exactly_one_backend(self, mod):
        with pytest.raises(ValidationError):
            mod.ContextSqlToolServerComponent(context_repo="a/b")

    def test_rejects_both_backends(self, mod):
        with pytest.raises(ValidationError):
            mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path="x.db", sql_resource_key="y")

    def test_sql_resource_key_alone_is_valid(self, mod):
        mod.ContextSqlToolServerComponent(context_repo="a/b", sql_resource_key="y")


class TestMcpServerBackendValidation:
    def test_mcp_server_requires_duckdb_path_not_sql_resource_key(self, mod):
        with pytest.raises(ValidationError):
            mod.ContextSqlToolServerComponent(context_repo="a/b", sql_resource_key="y", mcp_server_resource_key="mcp")

    def test_mcp_server_with_duckdb_path_is_valid(self, mod):
        mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path="x.db", mcp_server_resource_key="mcp")


class TestBuildDefs:
    def test_duckdb_backend_registers_one_resource_no_required_keys(self, mod):
        c = mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path=":memory:")
        defs = c.build_defs(None)
        assert set(defs.resources.keys()) == {"context_sql_tool_server"}
        assert defs.resources["context_sql_tool_server"].required_resource_keys == frozenset()

    def test_sql_resource_key_backend_requires_that_resource_key(self, mod):
        c = mod.ContextSqlToolServerComponent(context_repo="a/b", sql_resource_key="my_sql")
        defs = c.build_defs(None)
        assert defs.resources["context_sql_tool_server"].required_resource_keys == {"my_sql"}

    def test_mcp_server_resource_key_registers_second_resource(self, mod):
        c = mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path="/data/warehouse.duckdb", mcp_server_resource_key="context_sql_mcp")
        defs = c.build_defs(None)
        assert set(defs.resources.keys()) == {"context_sql_tool_server", "context_sql_mcp"}
        mcp_resource = defs.resources["context_sql_mcp"]
        assert mcp_resource.type == "stdio"
        assert mcp_resource.env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO"] == "a/b"
        assert mcp_resource.env["CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH"] == "/data/warehouse.duckdb"

    def test_custom_resource_key_is_honored(self, mod):
        c = mod.ContextSqlToolServerComponent(resource_key="my_tools", context_repo="a/b", duckdb_path=":memory:")
        defs = c.build_defs(None)
        assert "my_tools" in defs.resources

    def test_allow_list_rejects_unknown_tool_at_build_defs_time(self, mod):
        c = mod.ContextSqlToolServerComponent(context_repo="a/b", duckdb_path=":memory:", allow=["run_query", "not_a_real_tool"])
        with pytest.raises(ValueError):
            c.build_defs(None)
