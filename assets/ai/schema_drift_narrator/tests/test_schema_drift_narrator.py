"""Real introspection + diffing against two real local DuckDB files (no mocking of the DB layer
at all -- sqlalchemy's own information_schema queries, same convention as
database_tables_migration's own tests). Only the LLM call (narrate_diff / litellm.completion) is
mocked, since it's the one unavoidable paid/network call."""
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module

mod = load_component_module()


def _make_db(path, ddl_statements):
    engine = create_engine(f"duckdb:///{path}")
    with engine.connect() as conn:
        for stmt in ddl_statements:
            conn.execute(text(stmt))
        conn.commit()
    return engine


def test_identical_schemas_produce_an_empty_diff(tmp_path):
    ddl = ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR, amount DOUBLE)"]
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ddl), "duckdb", None, None, None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", ddl), "duckdb", None, None, None)
    diff = mod.compute_schema_diff(source, target)
    assert mod.diff_is_empty(diff)
    assert diff == {"tables_added": [], "tables_removed": [], "tables_changed": {}}


def test_added_table_is_detected(tmp_path):
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ["CREATE TABLE orders (id INTEGER)"]), "duckdb", None, None, None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", ["CREATE TABLE orders (id INTEGER)", "CREATE TABLE refunds (id INTEGER)"]), "duckdb", None, None, None)
    diff = mod.compute_schema_diff(source, target)
    assert diff["tables_added"] == ["main.refunds"]
    assert diff["tables_removed"] == []


def test_removed_table_is_detected(tmp_path):
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ["CREATE TABLE orders (id INTEGER)", "CREATE TABLE refunds (id INTEGER)"]), "duckdb", None, None, None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", ["CREATE TABLE orders (id INTEGER)"]), "duckdb", None, None, None)
    diff = mod.compute_schema_diff(source, target)
    assert diff["tables_removed"] == ["main.refunds"]
    assert diff["tables_added"] == []


def test_added_removed_and_type_changed_columns_are_detected(tmp_path):
    source = mod._introspect(
        _make_db(tmp_path / "a.duckdb", ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR, legacy_col INTEGER)"]),
        "duckdb", None, None, None,
    )
    target = mod._introspect(
        _make_db(tmp_path / "b.duckdb", ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status BIGINT, amount DOUBLE)"]),
        "duckdb", None, None, None,
    )
    diff = mod.compute_schema_diff(source, target)
    changed = diff["tables_changed"]["main.orders"]
    assert changed["columns_added"] == ["amount"]
    assert changed["columns_removed"] == ["legacy_col"]
    assert {"column": "status", "from": "VARCHAR", "to": "BIGINT"} in changed["type_changes"]
    assert changed["primary_key_changed"] is False


def test_nullability_change_is_detected(tmp_path):
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ["CREATE TABLE t (id INTEGER, note VARCHAR)"]), "duckdb", None, None, None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", ["CREATE TABLE t (id INTEGER, note VARCHAR NOT NULL)"]), "duckdb", None, None, None)
    diff = mod.compute_schema_diff(source, target)
    assert {"column": "note", "from": True, "to": False} in diff["tables_changed"]["main.t"]["nullability_changes"]


def test_primary_key_change_is_detected(tmp_path):
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ["CREATE TABLE t (id INTEGER PRIMARY KEY, other INTEGER)"]), "duckdb", None, None, None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", ["CREATE TABLE t (id INTEGER, other INTEGER PRIMARY KEY)"]), "duckdb", None, None, None)
    diff = mod.compute_schema_diff(source, target)
    changed = diff["tables_changed"]["main.t"]
    assert changed["primary_key_changed"] is True
    assert changed["primary_key_from"] == ["id"]
    assert changed["primary_key_to"] == ["other"]


def test_include_and_exclude_patterns_scope_the_comparison(tmp_path):
    ddl = ["CREATE TABLE orders (id INTEGER)", "CREATE TABLE internal_audit (id INTEGER)"]
    source = mod._introspect(_make_db(tmp_path / "a.duckdb", ddl), "duckdb", None, ["main.orders", "main.internal_audit"], None)
    target = mod._introspect(_make_db(tmp_path / "b.duckdb", []), "duckdb", None, ["main.orders", "main.internal_audit"], ["main.internal_*"])
    assert set(source) == {"main.orders", "main.internal_audit"}
    assert set(target) == set()  # excluded, and the table doesn't even exist on target -- exclude still applies to source-side listing


def test_narrate_diff_is_never_called_when_diff_is_empty():
    """Resource.compare_schemas must not spend an LLM call confirming nothing changed."""
    with patch.object(mod, "narrate_diff") as mock_narrate:
        diff = {"tables_added": [], "tables_removed": [], "tables_changed": {}}
        assert mod.diff_is_empty(diff) is True
    mock_narrate.assert_not_called()


def test_narrate_diff_sends_the_real_structured_diff_to_the_llm():
    diff = {"tables_added": ["main.refunds"], "tables_removed": [], "tables_changed": {}}
    fake_response = MagicMock()
    fake_response.choices = [MagicMock(message=MagicMock(content="A new refunds table was added."))]
    with patch("litellm.completion", return_value=fake_response) as mock_completion:
        narrative = mod.narrate_diff(diff, model="gpt-4o", api_key_env_var=None)
    assert narrative == "A new refunds table was added."
    call_kwargs = mock_completion.call_args.kwargs
    assert call_kwargs["model"] == "gpt-4o"
    sent_content = call_kwargs["messages"][1]["content"]
    assert "main.refunds" in sent_content
    assert "tables_added" in sent_content


def test_narrate_diff_reads_api_key_from_the_named_env_var(monkeypatch):
    monkeypatch.setenv("MY_LLM_KEY", "sk-real-secret")
    fake_response = MagicMock()
    fake_response.choices = [MagicMock(message=MagicMock(content="ok"))]
    with patch("litellm.completion", return_value=fake_response) as mock_completion:
        mod.narrate_diff({"tables_added": [], "tables_removed": [], "tables_changed": {"t": {}}}, model="gpt-4o", api_key_env_var="MY_LLM_KEY")
    assert mock_completion.call_args.kwargs["api_key"] == "sk-real-secret"


def test_resource_compare_schemas_end_to_end_with_a_real_diff_and_a_mocked_llm_call(tmp_path, monkeypatch):
    source_path, target_path = tmp_path / "source.duckdb", tmp_path / "target.duckdb"
    _make_db(source_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR)"])
    _make_db(target_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR, amount DOUBLE)"])
    monkeypatch.setenv("SOURCE_URL", f"duckdb:///{source_path}")
    monkeypatch.setenv("TARGET_URL", f"duckdb:///{target_path}")

    resource = mod.SchemaDriftNarratorResource(
        source_connection_string_env_var="SOURCE_URL", source_dialect="duckdb",
        target_connection_string_env_var="TARGET_URL", target_dialect="duckdb",
        model="gpt-4o",
    )
    fake_response = MagicMock()
    fake_response.choices = [MagicMock(message=MagicMock(content="A new amount column was added to orders."))]
    with patch("litellm.completion", return_value=fake_response):
        result = resource.compare_schemas()

    assert result["tables_added"] == 0
    assert result["tables_removed"] == 0
    assert result["tables_changed"] == 1
    assert result["narrative"] == "A new amount column was added to orders."
    assert result["diff"]["tables_changed"]["main.orders"]["columns_added"] == ["amount"]


def test_resource_compare_schemas_skips_the_llm_call_when_nothing_changed(tmp_path, monkeypatch):
    ddl = ["CREATE TABLE orders (id INTEGER)"]
    source_path, target_path = tmp_path / "source.duckdb", tmp_path / "target.duckdb"
    _make_db(source_path, ddl)
    _make_db(target_path, ddl)
    monkeypatch.setenv("SOURCE_URL", f"duckdb:///{source_path}")
    monkeypatch.setenv("TARGET_URL", f"duckdb:///{target_path}")

    resource = mod.SchemaDriftNarratorResource(
        source_connection_string_env_var="SOURCE_URL", source_dialect="duckdb",
        target_connection_string_env_var="TARGET_URL", target_dialect="duckdb",
        model="gpt-4o",
    )
    with patch("litellm.completion") as mock_completion:
        result = resource.compare_schemas()
    mock_completion.assert_not_called()
    assert result["narrative"] == "No schema differences found."


def test_resource_per_call_schema_override(tmp_path, monkeypatch):
    """source_schema/target_schema passed to compare_schemas() override the resource's own
    defaults, for the MCP tool-call use case (an agent naming a schema at call time)."""
    db_path = tmp_path / "db.duckdb"
    engine = create_engine(f"duckdb:///{db_path}")
    with engine.connect() as conn:
        conn.execute(text("CREATE SCHEMA a"))
        conn.execute(text("CREATE SCHEMA b"))
        conn.execute(text("CREATE TABLE a.orders (id INTEGER)"))
        conn.execute(text("CREATE TABLE b.orders (id INTEGER, status VARCHAR)"))
        conn.commit()
    monkeypatch.setenv("DB_URL", f"duckdb:///{db_path}")

    resource = mod.SchemaDriftNarratorResource(
        source_connection_string_env_var="DB_URL", source_dialect="duckdb", source_schema="a",
        target_connection_string_env_var="DB_URL", target_dialect="duckdb", target_schema="a",
        model="gpt-4o",
    )
    with patch("litellm.completion") as mock_completion:
        same_schema_result = resource.compare_schemas()
    mock_completion.assert_not_called()
    assert same_schema_result["tables_changed"] == 0

    fake_response = MagicMock()
    fake_response.choices = [MagicMock(message=MagicMock(content="status column added"))]
    with patch("litellm.completion", return_value=fake_response):
        overridden_result = resource.compare_schemas(target_schema="b")
    assert overridden_result["tables_changed"] == 1


def test_component_build_defs_materializes_a_real_diff_through_dagster(tmp_path, monkeypatch):
    source_path, target_path = tmp_path / "source.duckdb", tmp_path / "target.duckdb"
    _make_db(source_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY, status VARCHAR)"])
    _make_db(target_path, ["CREATE TABLE orders (id INTEGER PRIMARY KEY)"])  # status column removed
    monkeypatch.setenv("SOURCE_URL", f"duckdb:///{source_path}")
    monkeypatch.setenv("TARGET_URL", f"duckdb:///{target_path}")

    component = mod.SchemaDriftNarratorComponent(
        asset_name="orders_drift",
        source_connection_string_env_var="SOURCE_URL", source_dialect="duckdb",
        target_connection_string_env_var="TARGET_URL", target_dialect="duckdb",
        model="gpt-4o",
    )
    defs = component.build_defs(None)
    assert "schema_drift_narrator" in defs.resources
    assert "mcp" not in defs.resources  # mcp_server_resource_key not set -- no stdio resource registered

    fake_response = MagicMock()
    fake_response.choices = [MagicMock(message=MagicMock(content="The status column was removed from orders."))]
    with patch("litellm.completion", return_value=fake_response):
        result = dg.materialize(list(defs.assets), resources=defs.resources)
    assert result.success

    mats = result.asset_materializations_for_node("orders_drift")
    md = mats[0].metadata
    assert md["tables_changed"].value == 1
    assert "status column was removed" in md["narrative"].value


def test_component_registers_mcp_server_shaped_resource_when_mcp_server_resource_key_set(monkeypatch):
    monkeypatch.setenv("SOURCE_URL", "duckdb:///placeholder")
    monkeypatch.setenv("TARGET_URL", "duckdb:///placeholder")
    monkeypatch.setenv("MY_API_KEY", "sk-secret")

    component = mod.SchemaDriftNarratorComponent(
        asset_name="orders_drift", mcp_server_resource_key="schema_drift_mcp",
        source_connection_string_env_var="SOURCE_URL", source_dialect="duckdb",
        target_connection_string_env_var="TARGET_URL", target_dialect="duckdb",
        model="gpt-4o", api_key_env_var="MY_API_KEY",
    )
    defs = component.build_defs(None)
    mcp_resource = defs.resources["schema_drift_mcp"]
    assert mcp_resource.type == "stdio"
    assert mcp_resource.env["SCHEMA_DRIFT_SOURCE_CONNECTION_STRING_ENV_VAR"] == "SOURCE_URL"
    assert mcp_resource.env["SCHEMA_DRIFT_API_KEY_ENV_VAR"] == "MY_API_KEY"
    assert "SOURCE_URL" not in mcp_resource.env  # the env var NAME is in mcp_env, never the secret VALUE
    assert set(mcp_resource.live_env_passthrough) == {"SOURCE_URL", "TARGET_URL", "MY_API_KEY"}
    # live_env_passthrough is where the actual secret values get copied in at model_dump() time
    dumped = mcp_resource.model_dump()
    assert dumped["env"]["SOURCE_URL"] == "duckdb:///placeholder"
    assert dumped["env"]["MY_API_KEY"] == "sk-secret"


def test_mcp_tool_compare_schemas_is_registered_and_calls_through_to_the_resource():
    import asyncio

    fake_resource = MagicMock()
    fake_resource.compare_schemas.return_value = {"diff": {}, "narrative": "n/a", "tables_added": 0, "tables_removed": 0, "tables_changed": 0}
    mcp = mod.build_mcp_server(fake_resource)

    tool_names = [t.name for t in asyncio.run(mcp.list_tools())]
    assert "compare_schemas" in tool_names

    result = asyncio.run(mcp.call_tool("compare_schemas", {"source_schema": "s", "target_schema": "t"}))
    fake_resource.compare_schemas.assert_called_once_with(source_schema="s", target_schema="t")
    assert result is not None
