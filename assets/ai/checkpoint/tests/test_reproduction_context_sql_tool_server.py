"""reproduction_source kind='context_sql_tool_server' (new-feedback item 3): spawns the REAL
context_sql_tool_server module as its own standalone stdio MCP server and calls its real
run_metric tool -- against a real local DuckDB warehouse + a real context_local_dir, no mocking of
the guardrail/execution path itself. Confirms numbers_reproduce actually reproduces a cited number
through this path, end to end via CheckpointTools.submit_artifact.

Note on `command`: the default command (_default_context_sql_tool_server_command) spawns the
dotted module path `dagster_community_components.assets.ai.context_sql_tool_server.component` --
real and correct ONLY once this package is pip-installed as a wheel (hatchling's force-include
nests assets/ under dagster_community_components/ only at build time; a plain source checkout, like
this repo's own CI, has no such nested package). These tests therefore pass an explicit `command`
override pointing straight at the sibling component.py file, same convention
context_sql_tool_server's own test_mcp_stdio.py already uses for spawning itself."""
import os
import sys

import duckdb
import pytest

from .conftest import load_component_module

mod = load_component_module()

pytest.importorskip("mcp")

_CONTEXT_SQL_TOOL_SERVER_PATH = str(
    __import__("pathlib").Path(__file__).resolve().parents[3]
    / "ai" / "context_sql_tool_server" / "component.py"
)


@pytest.fixture()
def warehouse_and_context(tmp_path):
    db_path = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER, status VARCHAR, amount DOUBLE)")
    con.execute("INSERT INTO orders VALUES (1, 'active', 100.0), (2, 'active', 150.0), (3, 'cancelled', 999.0)")
    con.close()

    context_dir = tmp_path / "context"
    (context_dir / "tables").mkdir(parents=True)
    (context_dir / "tables" / "orders.yaml").write_text("table: orders\ndescription: orders\n")
    (context_dir / "metrics").mkdir()
    (context_dir / "metrics" / "active_order_count.yaml").write_text(
        "name: active_order_count\nkind: query\nsql: \"select count(*) as value from orders where status = 'active'\"\n"
    )
    return {"db_path": str(db_path), "context_dir": str(context_dir)}


def _reproduction_source(warehouse_and_context, metric="active_order_count", **extra):
    return {
        "kind": "context_sql_tool_server",
        "command": [sys.executable, _CONTEXT_SQL_TOOL_SERVER_PATH],
        "duckdb_path": warehouse_and_context["db_path"],
        "context_local_dir": warehouse_and_context["context_dir"],
        "metric": metric,
        **extra,
    }


def test_run_context_sql_tool_server_metric_returns_real_numbers(warehouse_and_context):
    numbers, columns = mod._run_context_sql_tool_server_metric(_reproduction_source(warehouse_and_context))
    assert columns == ["value"]
    assert numbers == [2.0]  # 2 active orders


def test_dispatcher_routes_context_sql_tool_server_kind(warehouse_and_context):
    numbers, columns = mod._run_reproduction(_reproduction_source(warehouse_and_context), artifact={})
    assert numbers == [2.0]


def test_dispatcher_still_defaults_to_sql_kind_when_kind_omitted():
    """Back-compat: the existing {database_url_env_var, sql} shape with no `kind` key at all must
    keep going through the original SQL path, unchanged."""
    env_var = "CHECKPOINT_TEST_DB_URL_XYZ"
    os.environ[env_var] = "sqlite:///:memory:"
    try:
        numbers, columns = mod._run_reproduction({"database_url_env_var": env_var, "sql": "select 1 as value"}, artifact={})
        assert numbers == [1.0]
        assert columns == ["value"]
    finally:
        os.environ.pop(env_var, None)


def test_unknown_kind_raises_a_clear_error():
    with pytest.raises(ValueError, match="unknown reproduction_source kind"):
        mod._run_reproduction({"kind": "nonsense"}, artifact={})


def test_missing_metric_raises_a_clear_error(warehouse_and_context):
    cfg = _reproduction_source(warehouse_and_context)
    del cfg["metric"]
    with pytest.raises(ValueError, match="reproduction_source.metric is required"):
        mod._run_context_sql_tool_server_metric(cfg)


def test_missing_duckdb_path_raises_a_clear_error(warehouse_and_context):
    cfg = _reproduction_source(warehouse_and_context)
    del cfg["duckdb_path"]
    with pytest.raises(ValueError, match="duckdb_path is required"):
        mod._run_context_sql_tool_server_metric(cfg)


def test_numbers_reproduce_verifier_passes_through_real_subprocess(warehouse_and_context):
    artifact = {
        "metric": "active_order_count", "numbers_cited": [2],
        "answer": "There were 2 active orders.", "no_definition_reason": "demo",
    }
    verdict, columns = mod._verify_numbers_reproduce(artifact, _reproduction_source(warehouse_and_context))
    assert verdict["passed"] is True
    assert columns == ["value"]


def test_numbers_reproduce_verifier_fails_on_a_wrong_cited_number(warehouse_and_context):
    artifact = {"metric": "active_order_count", "numbers_cited": [999], "answer": "999 active orders."}
    verdict, _ = mod._verify_numbers_reproduce(artifact, _reproduction_source(warehouse_and_context))
    assert verdict["passed"] is False


def test_submit_artifact_end_to_end_through_real_context_sql_tool_server(tmp_path, warehouse_and_context):
    tools = mod.CheckpointTools(
        ledger=str(tmp_path / "ledger"),
        reproduction_source=_reproduction_source(warehouse_and_context),
    )
    result = tools.submit_artifact(
        question="How many active orders are there?",
        answer="There are 2 active orders.",
        no_definition_reason="demo, no metric registry configured for this artifact",
        numbers_cited=[2], run_id="real-run-1",
    )
    assert result["accepted"] is True
    assert result["checks"]["numbers_reproduce"] is True
