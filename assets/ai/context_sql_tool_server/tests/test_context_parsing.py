"""Committed tests for context-repo YAML parsing/classification, and the context_local_dir dev-mode
escape hatch end to end (real files on disk, no GitHub involved)."""
import pathlib

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _write_context_fixture(root: pathlib.Path) -> None:
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text(
        "table: orders\n"
        "description: Customer orders.\n"
        "grain: order_id\n"
        "hidden_columns: [internal_notes]\n"
        "masked_columns: [customer_email]\n"
        "columns:\n"
        "  order_id: {type: bigint, description: Primary key.}\n"
        "  customer_email: {type: varchar}\n"
        "  status: {type: varchar}\n"
        "known_issues: [\"pre-2023 rows missing tax_amount\"]\n", encoding="utf-8"
    )
    (root / "tables" / "malformed.yaml").write_text("table: [this is not a mapping\n", encoding="utf-8")
    (root / "tables" / "no_table_key.yaml").write_text("description: oops, forgot the table key\n", encoding="utf-8")
    (root / "metrics" / "order_count.yaml").write_text(
        "name: order_count\n"
        "kind: query\n"
        "sql: \"SELECT count(*) AS value FROM orders\"\n"
        "description: Total orders.\n"
        "owner: data-team\n", encoding="utf-8"
    )
    (root / "metrics" / "no_sql.yaml").write_text("name: broken_metric\nkind: query\n", encoding="utf-8")
    (root / "README.md").write_text("not a yaml file, ignored", encoding="utf-8")


def test_classify_table_doc(mod):
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("tables/orders.yaml", "table: orders\nhidden_columns: [a]\n", tables, metrics, problems)
    assert "main.orders" in tables
    assert tables["main.orders"]["_source"] == "tables/orders.yaml"
    assert tables["main.orders"]["hidden_columns"] == ["a"]
    assert problems == []


def test_classify_metric_doc(mod):
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("metrics/m.yaml", "name: m\nsql: select 1\n", tables, metrics, problems)
    assert "m" in metrics
    assert metrics["m"]["kind"] == "query"
    assert metrics["m"]["_source"] == "metrics/m.yaml"


def test_classify_malformed_yaml_is_a_problem_not_a_crash(mod):
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("tables/bad.yaml", "table: [unterminated\n", tables, metrics, problems)
    assert tables == {} and metrics == {}
    assert len(problems) == 1 and problems[0]["path"] == "tables/bad.yaml"


def test_classify_missing_required_key_is_a_problem(mod):
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("tables/no_key.yaml", "description: no table key here\n", tables, metrics, problems)
    assert tables == {}
    assert len(problems) == 1


def test_classify_metric_query_kind_requires_sql(mod):
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("metrics/broken.yaml", "name: broken\nkind: query\n", tables, metrics, problems)
    assert metrics == {}
    assert len(problems) == 1
    assert "sql" in problems[0]["error"]


def test_classify_file_outside_tables_or_metrics_dir_is_silently_ignored(mod):
    # a valid YAML mapping, but not under a tables/ or metrics/ parent directory -- e.g. a shared
    # docs/intro.yaml alongside the real context definitions. Only the extension (.yaml/.yml) gates
    # which files _load_local/_load_github even hand to this function in the first place; a non-YAML
    # file like README.md never reaches it at all.
    tables, metrics, problems = {}, {}, []
    mod._ctx_classify_doc("docs/intro.yaml", "title: Welcome\n", tables, metrics, problems)
    assert tables == {} and metrics == {} and problems == []


@pytest.mark.parametrize("name,expected", [
    ("orders", "main.orders"),
    ("Orders", "main.orders"),
    ("finance.orders", "finance.orders"),
    (" orders ", "main.orders"),
])
def test_table_key_normalization(mod, name, expected):
    assert mod._ctx_table_key(name) == expected


class TestLocalDirMode:
    def test_load_local_populates_tables_metrics_and_problems(self, mod, tmp_path):
        _write_context_fixture(tmp_path)
        tools = mod.ContextSqlTools(context_local_dir=str(tmp_path))
        status = tools.call("context_status", {})
        assert status["commit"] == "local"
        assert status["tables"] == ["orders"]
        assert status["metrics"] == ["order_count"]
        # two bad files: tables/malformed.yaml and tables/no_table_key.yaml, plus metrics/no_sql.yaml
        assert len(status["problems"]) == 3

    def test_ttl_caching_avoids_rereading_within_window(self, mod, tmp_path, monkeypatch):
        _write_context_fixture(tmp_path)
        tools = mod.ContextSqlTools(context_local_dir=str(tmp_path), context_ttl_seconds=9999)
        tools.call("context_status", {})
        calls = []
        orig = mod.ContextSqlTools._load_local

        def spy(self):
            calls.append(1)
            return orig(self)

        monkeypatch.setattr(mod.ContextSqlTools, "_load_local", spy)
        tools.call("context_status", {})  # within the TTL window -- must not re-load
        assert calls == []

    def test_describe_table_excludes_hidden_and_flags_masked(self, mod, tmp_path):
        _write_context_fixture(tmp_path)
        tools = mod.ContextSqlTools(context_local_dir=str(tmp_path))
        result = tools.call("describe_table", {"table": "orders"})
        assert "error" not in result
        col_names = {c["column"] for c in result["columns"]}
        assert "internal_notes" not in col_names  # hidden -- never appears
        assert any(c["column"] == "customer_email" and c["masked"] for c in result["columns"])
        assert result["defined_in"] == "tables/orders.yaml"
        assert result["known_issues"] == ["pre-2023 rows missing tax_amount"]

    def test_describe_unknown_table_errors(self, mod, tmp_path):
        _write_context_fixture(tmp_path)
        tools = mod.ContextSqlTools(context_local_dir=str(tmp_path))
        result = tools.call("describe_table", {"table": "nope"})
        assert "error" in result
