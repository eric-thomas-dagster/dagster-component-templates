"""Committed tests for `_sql_validate_and_rewrite` -- the sqlglot guardrail core -- against the real,
pinned sqlglot (>=30.38.0,<31), not a mock. Every case the component's own docstring/README promises."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def tables():
    return {
        "main.orders": {
            "table": "orders", "hidden_columns": ["internal_notes"], "masked_columns": ["customer_email"],
            "required_filter": None, "description": "orders", "grain": "order_id", "columns": {}, "known_issues": [],
            "_source": "tables/orders.yaml",
        },
        "main.customers": {
            "table": "customers", "hidden_columns": [], "masked_columns": [],
            "required_filter": None, "description": "customers", "grain": "customer_id", "columns": {}, "known_issues": [],
            "_source": "tables/customers.yaml",
        },
        "main.secure_orders": {
            "table": "secure_orders", "hidden_columns": [], "masked_columns": [],
            "required_filter": "tenant_id = 1", "description": "tenant-scoped orders", "grain": "order_id",
            "columns": {}, "known_issues": [], "_source": "tables/secure_orders.yaml",
        },
    }


def validate(mod, sql, tables):
    return mod._sql_validate_and_rewrite(sql, tables)


class TestStatementShape:
    def test_single_select_allowed(self, mod, tables):
        r = validate(mod, "select order_id from orders", tables)
        assert r["error"] is None
        assert r["sql"] == "SELECT order_id FROM orders"

    def test_multiple_statements_rejected(self, mod, tables):
        r = validate(mod, "select order_id from orders; select customer_id from customers", tables)
        assert r["error"] == "Send exactly one statement."

    def test_cte_allowed(self, mod, tables):
        r = validate(mod, "with recent as (select order_id from orders) select * from recent", tables)
        assert r["error"] is None

    def test_union_allowed(self, mod, tables):
        r = validate(mod, "select order_id from orders union select customer_id from customers", tables)
        assert r["error"] is None

    def test_parenthesized_subquery_allowed(self, mod, tables):
        r = validate(mod, "(select order_id from orders)", tables)
        assert r["error"] is None

    @pytest.mark.parametrize("sql", [
        "insert into orders values (1)",
        "update orders set order_id = 1",
        "delete from orders",
        "create table foo as select order_id from orders",
        "drop table orders",
        "alter table orders add column x int",
        "explain select order_id from orders",
        "vacuum",
    ])
    def test_non_select_statements_rejected(self, mod, tables, sql):
        r = validate(mod, sql, tables)
        assert r["error"] is not None
        assert r["sql"] is None

    def test_unparseable_sql_rejected(self, mod, tables):
        r = validate(mod, "select order_id frooom orders", tables)
        assert r["error"] is not None


class TestTableAllowlist:
    def test_undefined_table_rejected(self, mod, tables):
        r = validate(mod, "select * from shipments", tables)
        assert "shipments" in r["error"]
        assert "not defined" in r["error"]

    def test_schema_qualified_table_allowed(self, mod, tables):
        r = validate(mod, "select order_id from main.orders", tables)
        assert r["error"] is None

    def test_join_requires_both_tables_defined(self, mod, tables):
        r = validate(mod, "select o.order_id from orders o join shipments s on o.order_id = s.order_id", tables)
        assert r["error"] is not None
        assert "shipments" in r["error"]

    def test_cte_name_not_checked_against_allowlist(self, mod, tables):
        # "recent" is a CTE alias, not a real table -- it must never be checked against the context's
        # own table definitions (it isn't one, and never will be).
        r = validate(mod, "with recent as (select order_id from orders) select order_id from recent", tables)
        assert r["error"] is None


class TestStarAndHiddenColumns:
    def test_select_star_allowed_when_no_hidden_or_masked(self, mod, tables):
        r = validate(mod, "select * from customers", tables)
        assert r["error"] is None

    def test_select_star_rejected_when_hidden_columns_exist(self, mod, tables):
        r = validate(mod, "select * from orders", tables)
        assert r["error"] is not None
        assert "select *" in r["error"]

    def test_count_star_exempt_from_star_ban(self, mod, tables):
        r = validate(mod, "select count(*) from orders", tables)
        assert r["error"] is None

    def test_hidden_column_rejected_even_when_named_explicitly(self, mod, tables):
        r = validate(mod, "select internal_notes from orders", tables)
        assert r["error"] is not None
        assert "hidden" in r["error"]

    def test_hidden_column_rejected_in_where_clause(self, mod, tables):
        r = validate(mod, "select order_id from orders where internal_notes = 'x'", tables)
        assert r["error"] is not None
        assert "hidden" in r["error"]

    def test_non_hidden_explicit_columns_allowed_despite_hidden_column_existing(self, mod, tables):
        r = validate(mod, "select order_id, customer_email from orders", tables)
        assert r["error"] is None

    def test_star_over_cte_of_sensitive_table_is_allowed(self, mod, tables):
        # run_metric's own composition wraps a metric's SQL in `WITH _metric AS (...) SELECT * FROM _metric` --
        # the outer star is over the CTE, not directly over `orders`, so it must not be banned just because
        # `orders` (referenced several scopes down) happens to have hidden/masked columns.
        r = validate(mod, "with _metric as (select order_id from orders) select * from _metric", tables)
        assert r["error"] is None

    def test_star_over_nested_subquery_of_sensitive_table_still_rejected(self, mod, tables):
        # nesting one more subquery layer must not be a way to bypass hidden/masked-column protection --
        # the INNER scope's own star is still directly over the sensitive table.
        r = validate(mod, "select * from (select * from orders) sub", tables)
        assert r["error"] is not None
        assert "select *" in r["error"]


class TestMaskedColumns:
    def test_masked_column_not_rejected(self, mod, tables):
        r = validate(mod, "select customer_email from orders", tables)
        assert r["error"] is None

    def test_masked_column_flagged_in_applied(self, mod, tables):
        r = validate(mod, "select customer_email from orders", tables)
        assert any("customer_email" in a for a in r["applied"])
        assert "customer_email" in r["masked_columns"]

    def test_masked_set_empty_when_not_referenced(self, mod, tables):
        r = validate(mod, "select order_id from main.customers", tables)
        assert r["masked_columns"] == set()


class TestRequiredFilterRewrite:
    def test_required_filter_rewrites_table_reference(self, mod, tables):
        r = validate(mod, "select * from secure_orders", tables)
        assert r["error"] is None
        assert "tenant_id = 1" in r["sql"]
        assert "secure_orders" in r["sql"]
        assert any("required_filter applied" in a for a in r["applied"])

    def test_required_filter_preserves_alias_for_column_refs(self, mod, tables):
        r = validate(mod, "select s.order_id from secure_orders s", tables)
        assert r["error"] is None
        assert " AS s" in r["sql"] or "AS s " in r["sql"] or r["sql"].rstrip().endswith("AS s")

    def test_required_filter_applies_inside_cte(self, mod, tables):
        r = validate(mod, "with x as (select * from secure_orders) select * from x", tables)
        assert r["error"] is None
        assert "tenant_id = 1" in r["sql"]

    def test_table_without_required_filter_not_rewritten(self, mod, tables):
        r = validate(mod, "select order_id from orders", tables)
        assert r["error"] is None
        assert "WHERE" not in r["sql"]


class TestDialectAwareGuardrail:
    """`_sql_validate_and_rewrite(..., dialect=...)` exercised against each REAL sqlglot dialect the
    `warehouse` field now supports -- not just the default 'duckdb' every earlier test above implicitly
    uses. Confirms the guardrail's own logic (hidden-column rejection, select-* ban, required_filter
    rewrite) isn't accidentally duckdb-syntax-specific."""

    @pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "databricks", "redshift", "postgres", "trino", "duckdb"])
    def test_hidden_column_rejected_under_every_dialect(self, mod, tables, dialect):
        r = mod._sql_validate_and_rewrite("select internal_notes from orders", tables, dialect=dialect)
        assert r["error"] is not None
        assert "hidden" in r["error"]

    @pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "databricks", "redshift", "postgres", "trino", "duckdb"])
    def test_non_select_statement_rejected_under_every_dialect(self, mod, tables, dialect):
        r = mod._sql_validate_and_rewrite("delete from orders", tables, dialect=dialect)
        assert r["error"] is not None

    @pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "databricks", "redshift", "postgres", "trino", "duckdb"])
    def test_required_filter_rewrite_applies_under_every_dialect(self, mod, tables, dialect):
        r = mod._sql_validate_and_rewrite("select * from secure_orders", tables, dialect=dialect)
        assert r["error"] is None
        assert "tenant_id = 1" in r["sql"]

    def test_warehouse_sqlglot_dialect_map_matches_real_sqlglot_dialects(self, mod):
        import sqlglot
        for warehouse, dialect in mod._WAREHOUSE_SQLGLOT_DIALECT.items():
            # Every mapped dialect name must actually be one sqlglot accepts -- this would raise if a
            # name were mistyped (e.g. 'postgresql' instead of 'postgres').
            sqlglot.parse_one("SELECT 1", dialect=dialect)
