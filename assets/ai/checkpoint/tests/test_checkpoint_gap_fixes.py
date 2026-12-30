"""Regression tests for gaps found by agents building real projects on CheckpointComponent:

1. A deployment-level CHECKPOINT_JUDGE_ENABLED=false never reached submit_artifact: build_defs wrote
   CHECKPOINT_JUDGE_ENABLED="true" into the MCP server's env, which mcp_servers-aware components let
   override the inherited process env.
2. upstream_asset_key was typed Union[str, List[str]] but a list was rejected.
3. JudgeVerifierSpec's derived form ui:order listed `model_id` while the property is `model`.
4. reproduction kind='context_sql_tool_server' only accepted duckdb_path, not a `warehouse:` backend.
5. reproduction kind='sql' str.format()-ed agent-submitted values into SQL (injection).
"""
import json
import os
import sqlite3
import sys

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


def _component(**overrides):
    kwargs = dict(asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset", ledger="/tmp/x")
    kwargs.update(overrides)
    return mod.CheckpointComponent(**kwargs)


# ── 1. judge off switch reaches the MCP submit_artifact server ────────────────────────────────
def _mcp_env(component):
    defs = component.build_defs(None)
    return dict(defs.resources["checkpoint_tools"].env)


def test_mcp_env_does_not_shadow_an_inherited_judge_off_switch(monkeypatch):
    env = _mcp_env(_component(mcp_server_resource_key="checkpoint_tools", judge_verifiers=[{"name": "j", "criterion": "c"}]))
    assert "CHECKPOINT_JUDGE_ENABLED" not in env

    # What an mcp_servers-aware component hands the subprocess: inherited env, resource env on top.
    monkeypatch.setenv("CHECKPOINT_JUDGE_ENABLED", "false")
    merged = {**os.environ, **env}
    monkeypatch.setattr(os, "environ", merged)
    assert mod._effective_judge_enabled(True) is False


def test_mcp_env_still_writes_yaml_judge_enabled_false():
    env = _mcp_env(_component(mcp_server_resource_key="checkpoint_tools", judge_enabled=False))
    assert env["CHECKPOINT_JUDGE_ENABLED"] == "false"


def test_env_var_cannot_re_enable_judges_turned_off_in_yaml(monkeypatch):
    monkeypatch.setenv("CHECKPOINT_JUDGE_ENABLED", "true")
    assert mod._effective_judge_enabled(False) is False


# ── 2. upstream_asset_key accepts a list ─────────────────────────────────────────────────────
def _artifact_deps(component):
    defs = component.build_defs(None)
    artifact = next(a for a in defs.assets if dg.AssetKey("answer_artifact") in a.keys)
    return {dep.asset_key for dep in artifact.specs_by_key[dg.AssetKey("answer_artifact")].deps}


def test_upstream_asset_key_list_becomes_one_dep_per_key():
    assert _artifact_deps(_component(upstream_asset_key=["corpus", "metrics/registry"])) == {
        dg.AssetKey("corpus"), dg.AssetKey(["metrics", "registry"]),
    }


def test_upstream_asset_keys_plural_spelling_and_single_string_still_work():
    assert _artifact_deps(_component(upstream_asset_key=None, upstream_asset_keys=["a", "b"])) == {dg.AssetKey("a"), dg.AssetKey("b")}
    assert _artifact_deps(_component()) == {dg.AssetKey("corpus")}


def test_an_upstream_asset_is_still_required():
    with pytest.raises(ValueError, match="needs at least one asset"):
        mod.CheckpointComponent(asset_name="answer", gated_asset_key="agent_asset", ledger="/tmp/x")


# ── 3. JudgeVerifierSpec form ui:order matches its properties ──────────────────────────────────
def test_judge_verifier_spec_form_ui_order_matches_properties():
    from dagster.components.resolved.base import derive_model_type

    schema = derive_model_type(mod.CheckpointComponent).model_json_schema()
    (judge_def,) = [v for k, v in schema.get("$defs", {}).items() if k.startswith("JudgeVerifierSpec")]
    assert set(judge_def["ui:order"]) == set(judge_def["properties"])
    assert "model" in judge_def["ui:order"] and "model_id" not in judge_def["ui:order"]


def test_judge_verifier_spec_model_key_round_trips():
    spec = mod.JudgeVerifierSpec(name="j", criterion="c", model="gpt-4o")
    assert spec.model_dump(by_alias=True)["model"] == "gpt-4o"
    assert mod.JudgeVerifierSpec(name="j", criterion="c").model == "gpt-5.4-mini"


# ── 4. context_sql_tool_server reproduction against a `warehouse:` backend ────────────────────
def test_context_sql_tool_server_env_forwards_a_warehouse_backend(monkeypatch):
    monkeypatch.setenv("CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH", "/inherited/should/be/dropped.duckdb")
    env = mod._context_sql_tool_server_env({
        "kind": "context_sql_tool_server", "context_repo": "org/ctx",
        "warehouse": "snowflake", "snowflake_account_env_var": "MY_ACCT", "snowflake_database": "ANALYTICS",
        "postgresql_database": "ignored_for_snowflake",
    })
    assert env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE"] == "snowflake"
    assert json.loads(env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"]) == {
        "warehouse": "snowflake", "snowflake_account_env_var": "MY_ACCT", "snowflake_database": "ANALYTICS",
    }
    assert "CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH" not in env


@pytest.mark.parametrize("cfg", [
    {"context_repo": "org/ctx"},
    {"context_repo": "org/ctx", "duckdb_path": "x.duckdb", "warehouse": "snowflake"},
])
def test_context_sql_tool_server_env_needs_exactly_one_backend(cfg):
    with pytest.raises(ValueError, match="exactly one of duckdb_path or warehouse"):
        mod._context_sql_tool_server_env(cfg)


def test_warehouse_reproduction_reaches_the_real_subprocess_warehouse_backend(tmp_path, monkeypatch):
    """End to end through the real context_sql_tool_server subprocess: with warehouse=motherduck and
    no token set, the failure comes from that server's own warehouse connection builder -- proof
    the warehouse config (not duckdb_path) is what the subprocess ran the metric against."""
    pytest.importorskip("mcp")
    pytest.importorskip("duckdb")
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("CP_TEST_MD_TOKEN", raising=False)
    context_dir = tmp_path / "context"
    (context_dir / "tables").mkdir(parents=True)
    (context_dir / "tables" / "orders.yaml").write_text("table: orders\ndescription: orders\n", encoding="utf-8")
    (context_dir / "metrics").mkdir()
    (context_dir / "metrics" / "order_count.yaml").write_text(
        "name: order_count\nkind: query\nsql: \"select count(*) as value from orders\"\n", encoding="utf-8"
    )
    server = str(__import__("pathlib").Path(__file__).resolve().parents[2] / "context_sql_tool_server" / "component.py")
    verdict, _ = mod._verify_numbers_reproduce(
        {"metric": "order_count", "numbers_cited": [2]},
        {
            "kind": "context_sql_tool_server", "command": [sys.executable, server],
            "context_local_dir": str(context_dir),
            "warehouse": "motherduck", "motherduck_token_env_var": "CP_TEST_MD_TOKEN",
        },
    )
    assert verdict["passed"] is False
    assert "motherduck_token_env_var" in verdict["detail"]


# ── 5. kind='sql' binds agent-submitted values instead of formatting them into SQL ─────────────
@pytest.fixture()
def sqlite_url(tmp_path, monkeypatch):
    db = tmp_path / "w.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE metric_values (metric_name TEXT, region TEXT, value REAL)")
    con.executemany("INSERT INTO metric_values VALUES (?, ?, ?)", [("wau", "west", 1000.0), ("secret_metric", "west", 4242.0)])
    con.commit()
    con.close()
    monkeypatch.setenv("CP_TEST_DB_URL", f"sqlite:///{db.as_posix()}")
    return "CP_TEST_DB_URL"


_QUOTED_TEMPLATE = "SELECT value FROM metric_values WHERE metric_name = '{metric}' AND region = '{region}'"


def test_quoted_placeholders_are_bound_so_an_injection_matches_nothing(sqlite_url):
    src = {"database_url_env_var": sqlite_url, "sql": _QUOTED_TEMPLATE}
    injected = {"metric": "x' OR '1'='1", "group_by_filters": {"region": "west"}}
    numbers, _ = mod._run_reproduction_query(src, injected)
    assert numbers == []  # str.format() would have returned every row, including secret_metric


def test_quoted_template_still_reproduces_a_real_number(sqlite_url):
    src = {"database_url_env_var": sqlite_url, "sql": _QUOTED_TEMPLATE}
    numbers, columns = mod._run_reproduction_query(src, {"metric": "wau", "group_by_filters": {"region": "west"}})
    assert numbers == [1000.0]
    assert columns == ["value"]


def test_unquoted_placeholder_rejects_a_non_identifier_value(sqlite_url):
    src = {"database_url_env_var": sqlite_url, "sql": "SELECT value FROM metric_values WHERE metric_name = {metric}"}
    verdict, _ = mod._verify_numbers_reproduce(
        {"metric": "1 OR 1=1", "numbers_cited": [4242]}, src,
    )
    assert verdict["passed"] is False
    assert "refusing to splice" in verdict["detail"]


def test_unquoted_identifier_and_number_placeholders_still_render(sqlite_url):
    src = {"database_url_env_var": sqlite_url, "sql": "SELECT {col} FROM metric_values WHERE value > {floor} AND metric_name = '{metric}'"}
    numbers, _ = mod._run_reproduction_query(src, {"metric": "wau", "group_by_filters": {"col": "value", "floor": 10}})
    assert numbers == [1000.0]


def test_bind_helper_escapes_literal_colons_and_keeps_doubled_braces():
    sql, params = mod._bind_reproduction_sql("SELECT '{{x}}' AS a, '10:30' AS t, :lit WHERE m = '{metric}'", {"metric": "wau"})
    assert sql == "SELECT '{x}' AS a, '10:30' AS t, \\:lit WHERE m = :cp_0"
    assert params == {"cp_0": "wau"}
