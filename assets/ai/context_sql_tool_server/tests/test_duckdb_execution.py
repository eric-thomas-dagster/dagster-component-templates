"""Committed, real DuckDB execution tests: a temp DuckDB file + a local-dir context fixture, every one of
the 5 tools run against it end to end -- no mocking of DuckDB or sqlglot at all."""
import duckdb
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def duckdb_path(tmp_path):
    path = str(tmp_path / "warehouse.duckdb")
    con = duckdb.connect(path)
    con.execute("CREATE TABLE orders (id INTEGER, status VARCHAR, customer_email VARCHAR, internal_notes VARCHAR, amount DOUBLE, tenant_id INTEGER)")
    con.execute(
        "INSERT INTO orders VALUES "
        "(1, 'open', 'a@example.com', 'vip', 10.0, 1), "
        "(2, 'closed', 'b@example.com', 'flagged', 20.0, 1), "
        "(3, 'open', 'c@example.com', 'none', 5.0, 2)"
    )
    con.execute("CREATE TABLE secure_orders (id INTEGER, tenant_id INTEGER, amount DOUBLE)")
    con.execute("INSERT INTO secure_orders VALUES (1, 1, 100.0), (2, 2, 200.0), (3, 1, 50.0)")
    con.close()
    return path


@pytest.fixture()
def context_dir(tmp_path):
    root = tmp_path / "context"
    (root / "tables").mkdir(parents=True)
    (root / "metrics").mkdir(parents=True)
    (root / "tables" / "orders.yaml").write_text(
        "table: orders\n"
        "description: Customer orders.\n"
        "grain: id\n"
        "hidden_columns: [internal_notes]\n"
        "masked_columns: [customer_email]\n"
        "columns:\n"
        "  id: {type: integer}\n"
        "  status: {type: varchar}\n"
        "  customer_email: {type: varchar}\n"
        "  amount: {type: double}\n", encoding="utf-8"
    )
    (root / "tables" / "secure_orders.yaml").write_text(
        "table: secure_orders\n"
        "description: Tenant-scoped orders.\n"
        "required_filter: \"tenant_id = 1\"\n", encoding="utf-8"
    )
    (root / "metrics" / "orders_by_status.yaml").write_text(
        "name: orders_by_status\n"
        "kind: query\n"
        "sql: \"SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status\"\n"
        "dimensions: [status]\n"
        "description: Order count by status.\n", encoding="utf-8"
    )
    (root / "metrics" / "avg_amount.yaml").write_text(
        "name: avg_amount\n"
        "kind: expression\n"
        "table: orders\n"
        "expression: \"AVG(amount)\"\n"
        "dimensions: [status]\n", encoding="utf-8"
    )
    return str(root)


@pytest.fixture()
def tools(mod, duckdb_path, context_dir):
    return mod.ContextSqlTools(context_local_dir=context_dir, duckdb_path=duckdb_path, warehouse_max_rows=200)


class TestContextStatus:
    def test_context_status(self, tools):
        result = tools.call("context_status", {})
        assert result["commit"] == "local"
        assert sorted(result["tables"]) == ["orders", "secure_orders"]
        assert result["metrics"] == ["avg_amount", "orders_by_status"]
        assert result["problems"] == []


class TestListTools:
    def test_list_tables(self, tools):
        result = tools.call("list_tables", {})
        names = {t["table"] for t in result}
        assert names == {"orders", "secure_orders"}

    def test_list_metrics(self, tools):
        result = tools.call("list_metrics", {})
        names = {m["name"] for m in result}
        assert names == {"avg_amount", "orders_by_status"}


class TestRunQuery:
    def test_plain_select_runs_for_real(self, tools):
        result = tools.call("run_query", {"sql": "select id, status from orders order by id"})
        assert "error" not in result
        assert result["columns"] == ["id", "status"]
        assert result["rows"] == [[1, "open"], [2, "closed"], [3, "open"]]
        assert result["truncated"] is False
        assert result["context_sha"] == "local"

    def test_masked_column_redacted_in_real_rows(self, tools):
        result = tools.call("run_query", {"sql": "select id, customer_email from orders order by id"})
        assert "error" not in result
        assert all(row[1] == "***" for row in result["rows"])
        assert any("customer_email" in a for a in result["context_applied"])

    def test_hidden_column_rejected(self, tools):
        result = tools.call("run_query", {"sql": "select internal_notes from orders"})
        assert "error" in result

    def test_undefined_table_rejected(self, tools):
        result = tools.call("run_query", {"sql": "select * from shipments"})
        assert "error" in result

    def test_non_select_rejected(self, tools):
        result = tools.call("run_query", {"sql": "delete from orders"})
        assert "error" in result

    def test_required_filter_actually_restricts_rows(self, tools):
        # secure_orders has 3 rows total (tenant_id 1,2,1) but required_filter restricts to tenant_id = 1 --
        # real proof the AST rewrite, not just a cosmetic string, changes what DuckDB actually returns.
        result = tools.call("run_query", {"sql": "select id from secure_orders order by id"})
        assert "error" not in result
        assert result["rows"] == [[1], [3]]
        assert "tenant_id = 1" in result["sql"]

    def test_truncation_detected(self, mod, duckdb_path, context_dir):
        tools = mod.ContextSqlTools(context_local_dir=context_dir, duckdb_path=duckdb_path, warehouse_max_rows=2)
        result = tools.call("run_query", {"sql": "select id from orders order by id"})
        assert "error" not in result
        assert result["truncated"] is True
        assert len(result["rows"]) == 2


class TestDescribeTable:
    def test_describe_table_real_sample(self, tools):
        result = tools.call("describe_table", {"table": "orders"})
        assert "error" not in result
        col_names = {c["column"] for c in result["columns"]}
        assert "internal_notes" not in col_names
        masked_cols = {c["column"] for c in result["columns"] if c["masked"]}
        assert masked_cols == {"customer_email"}
        assert result["sample"]["columns"] == ["id", "status", "customer_email", "amount"]
        assert all(row[2] == "***" for row in result["sample"]["rows"])
        assert result["defined_in"] == "tables/orders.yaml"


class TestRunMetric:
    def test_query_kind_metric_runs(self, tools):
        result = tools.call("run_metric", {"metric": "orders_by_status"})
        assert "error" not in result
        assert result["definition_from"] == "metrics/orders_by_status.yaml"
        rows_by_status = {r[0]: r[1] for r in result["rows"]}
        assert rows_by_status == {"open": 2, "closed": 1}

    def test_query_kind_metric_with_filters(self, tools):
        result = tools.call("run_metric", {"metric": "orders_by_status", "filters": [{"column": "status", "op": "=", "value": "open"}]})
        assert "error" not in result
        assert [list(r) for r in result["rows"]] == [["open", 2]]

    def test_table_expression_kind_metric_runs(self, tools):
        result = tools.call("run_metric", {"metric": "avg_amount", "group_by": ["status"]})
        assert "error" not in result
        assert result["definition_from"] == "metrics/avg_amount.yaml"
        values = {r[0]: r[1] for r in result["rows"]}
        assert values["open"] == pytest.approx(7.5)
        assert values["closed"] == pytest.approx(20.0)

    def test_undefined_metric_errors(self, tools):
        result = tools.call("run_metric", {"metric": "nope"})
        assert "error" in result

    def test_filter_in_op(self, tools):
        result = tools.call("run_metric", {"metric": "orders_by_status", "filters": [{"column": "status", "op": "in", "value": ["open", "closed"]}]})
        assert "error" not in result
        assert len(result["rows"]) == 2

    def test_filter_invalid_column_rejected(self, tools):
        result = tools.call("run_metric", {"metric": "orders_by_status", "filters": [{"column": "status; drop table orders", "op": "=", "value": "x"}]})
        assert "error" in result

    def test_filter_invalid_op_rejected(self, tools):
        result = tools.call("run_metric", {"metric": "orders_by_status", "filters": [{"column": "status", "op": "DROP TABLE", "value": "x"}]})
        assert "error" in result


class TestAllowlist:
    def test_allow_restricts_tool_names(self, mod, duckdb_path, context_dir):
        tools = mod.ContextSqlTools(context_local_dir=context_dir, duckdb_path=duckdb_path, allow=["run_query"])
        result = tools.call("list_tables", {})
        assert "error" in result
        result = tools.call("run_query", {"sql": "select id from orders"})
        assert "error" not in result
