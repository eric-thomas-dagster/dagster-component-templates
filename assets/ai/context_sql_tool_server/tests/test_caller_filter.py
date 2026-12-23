"""Per-user rows: required_filter's {caller} placeholder, against a real DuckDB file."""
import inspect

import duckdb
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def duckdb_path(tmp_path):
    path = str(tmp_path / "w.duckdb")
    con = duckdb.connect(path)
    con.execute("CREATE TABLE notes (id INTEGER, owner_email VARCHAR, body VARCHAR)")
    con.execute("INSERT INTO notes VALUES (1, 'ann@acme.com', 'ann private'), (2, 'bob@acme.com', 'bob private'), "
                "(3, NULL, 'shared'), (4, 'o''brien@acme.com', 'quote name')")
    con.execute("CREATE TABLE revenue (region VARCHAR, amount DOUBLE)")
    con.execute("INSERT INTO revenue VALUES ('east', 10), ('west', 20)")
    con.close()
    return path


@pytest.fixture()
def context_dir(tmp_path):
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "notes.yaml").write_text(
        "table: notes\nrequired_filter: \"owner_email = {caller} OR owner_email IS NULL\"\n", encoding="utf-8")
    (root / "tables" / "revenue.yaml").write_text("table: revenue\n", encoding="utf-8")
    (root / "metrics" / "note_count.yaml").write_text(
        "name: note_count\nkind: simple\ntable: notes\nexpression: COUNT(*)\n", encoding="utf-8")
    return str(root)


def _tools(mod, duckdb_path, context_dir, **kw):
    return mod.ContextSqlTools(context_local_dir=context_dir, duckdb_path=duckdb_path, **kw)


def _bodies(res):
    assert "error" not in res, res
    return sorted(r[res["columns"].index("body")] for r in res["rows"])


def test_caller_sees_own_and_shared_rows(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir, caller="Ann@Acme.com ")
    res = t.call("run_query", {"sql": "SELECT body FROM notes"})
    assert _bodies(res) == ["ann private", "shared"]
    assert any("for the caller" in a for a in res["context_applied"])


def test_no_caller_gets_shared_rows_only(mod, duckdb_path, context_dir):
    for caller in (None, "", "   ", "{tag.requester_email}"):
        t = _tools(mod, duckdb_path, context_dir, caller=caller)
        res = t.call("run_query", {"sql": "SELECT body FROM notes"})
        assert _bodies(res) == ["shared"], caller
        assert any("no caller identity" in a for a in res["context_applied"])


def test_tables_without_caller_filter_unaffected(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir)  # no identity at all
    res = t.call("run_query", {"sql": "SELECT SUM(amount) AS s FROM revenue"})
    assert res["rows"] == [[30.0]]


def test_caller_value_is_quoted_not_injected(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir, caller="o'brien@acme.com")
    assert _bodies(t.call("run_query", {"sql": "SELECT body FROM notes"})) == ["quote name", "shared"]
    evil = _tools(mod, duckdb_path, context_dir, caller="x' OR '1'='1")
    assert _bodies(evil.call("run_query", {"sql": "SELECT body FROM notes"})) == ["shared"]


def test_metric_and_aliases_and_joins_are_filtered(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir, caller="bob@acme.com")
    assert t.call("run_metric", {"metric": "note_count"})["rows"] == [[2]]
    res = t.call("run_query", {"sql": "SELECT n.body FROM notes n JOIN notes m ON n.id = m.id"})
    assert _bodies(res) == ["bob private", "shared"]
    res = t.call("run_query", {"sql": "WITH x AS (SELECT * FROM notes) SELECT body FROM x"})
    assert _bodies(res) == ["bob private", "shared"]


def test_per_call_caller_overrides_and_resets(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir, caller="ann@acme.com")
    assert _bodies(t.call("run_query", {"sql": "SELECT body FROM notes"}, caller="bob@acme.com")) == ["bob private", "shared"]
    assert _bodies(t.call("run_query", {"sql": "SELECT body FROM notes"})) == ["ann private", "shared"]


def test_agent_cannot_pass_a_caller(mod, duckdb_path, context_dir):
    t = _tools(mod, duckdb_path, context_dir)
    res = t.call("run_query", {"sql": "SELECT body FROM notes", "caller": "bob@acme.com"})
    assert "error" in res
    src = inspect.getsource(mod.build_mcp_server)
    assert "caller" not in src


def test_component_passes_caller_template_to_mcp_env(mod, duckdb_path, context_dir):
    c = mod.ContextSqlToolServerComponent(context_local_dir=context_dir, duckdb_path=duckdb_path,
                                          mcp_server_resource_key="sql_mcp", caller_template="{tag.requester_email}")
    defs = c.build_defs(None)
    res = defs.resources["sql_mcp"]
    assert res.env["CONTEXT_SQL_TOOL_SERVER_CALLER"] == "{tag.requester_email}"
    c2 = mod.ContextSqlToolServerComponent(context_local_dir=context_dir, duckdb_path=duckdb_path,
                                           mcp_server_resource_key="sql_mcp")
    assert "CONTEXT_SQL_TOOL_SERVER_CALLER" not in c2.build_defs(None).resources["sql_mcp"].env


def test_main_reads_caller_env(mod, duckdb_path, context_dir, monkeypatch):
    seen = {}

    class _Srv:
        def run(self, transport):
            seen["ran"] = transport

    monkeypatch.setattr(mod, "build_mcp_server", lambda tools: (seen.setdefault("tools", tools), _Srv())[1])
    monkeypatch.setenv("CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH", duckdb_path)
    monkeypatch.setenv("CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR", context_dir)
    monkeypatch.setenv("CONTEXT_SQL_TOOL_SERVER_CALLER", "ann@acme.com")
    mod.main([])
    assert _bodies(seen["tools"].call("run_query", {"sql": "SELECT body FROM notes"})) == ["ann private", "shared"]
