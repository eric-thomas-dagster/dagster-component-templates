"""Real SQLite file via a sqlite:/// URL -- no mocking of the SQLAlchemy engine,
matching sql_to_database_asset's own test convention."""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db_url(tmp_path):
    path = tmp_path / "test.db"
    return f"sqlite:///{path}"


def _seed(resource, mod):
    resource.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, active BOOLEAN)"
    )
    resource.execute(
        "INSERT INTO users (id, name, active) VALUES (:id, :name, :active)",
        {"id": 1, "name": "Ada", "active": True},
    )
    resource.execute(
        "INSERT INTO users (id, name, active) VALUES (:id, :name, :active)",
        {"id": 2, "name": "Bea", "active": False},
    )


def test_execute_select_returns_rows_as_dicts(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.execute("SELECT id, name FROM users ORDER BY id")

    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bea"}]


def test_execute_parameterized_query(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.execute("SELECT name FROM users WHERE active = :active", {"active": True})

    assert rows == [{"name": "Ada"}]


def test_execute_ddl_commits_and_returns_none(mod, db_url):
    """A statement with no result set (DDL/DML) returns None, not [] -- distinguishing
    it from a real SELECT that matched zero rows (see test below)."""
    resource = mod.SQLUrlResource(connection_url=db_url)

    result = resource.execute("CREATE TABLE t (id INTEGER)")
    assert result is None

    # A second, separate resource instance (fresh connection) sees the committed DDL --
    # proves commit() actually happened, not just that the first connection saw its own write.
    resource2 = mod.SQLUrlResource(connection_url=db_url)
    insert_result = resource2.execute("INSERT INTO t (id) VALUES (:id)", {"id": 7})
    assert insert_result is None
    rows = resource2.execute("SELECT id FROM t")
    assert rows == [{"id": 7}]


def test_execute_select_matching_zero_rows_returns_empty_list_not_none(mod, db_url):
    """A real query that matches nothing returns [] -- distinct from the None a
    no-result-set statement (DDL/DML) returns above. This is the gap being closed:
    a caller can now tell "ran fine, wasn't a query" apart from "was a query, found
    nothing"."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t (id INTEGER)")

    rows = resource.execute("SELECT id FROM t WHERE id = 999")

    assert rows == []
    assert rows is not None


def test_get_engine_escape_hatch_is_a_real_sqlalchemy_engine(mod, db_url):
    from sqlalchemy.engine import Engine

    resource = mod.SQLUrlResource(connection_url=db_url)
    engine = resource.get_engine()

    assert isinstance(engine, Engine)
    with engine.connect() as conn:
        from sqlalchemy import text
        assert conn.execute(text("SELECT 1")).scalar() == 1


def test_component_requires_one_of_url_or_env_var(mod):
    component = mod.SQLUrlResourceComponent()
    with pytest.raises(ValueError, match="connection_url"):
        component.build_defs(context=None)


def test_component_literal_connection_url(mod, db_url):
    component = mod.SQLUrlResourceComponent(connection_url=db_url)
    defs = component.build_defs(context=None)
    resource = defs.resources["sql_url_resource"]

    assert isinstance(resource, mod.SQLUrlResource)
    assert resource.connection_url == db_url


def test_component_custom_resource_key(mod, db_url):
    component = mod.SQLUrlResourceComponent(resource_key="my_db", connection_url=db_url)
    defs = component.build_defs(context=None)

    assert "my_db" in defs.resources
    assert "sql_url_resource" not in defs.resources


def test_component_env_var_connection_url_resolves_in_a_real_run(mod, db_url, monkeypatch):
    """EnvVar-wrapped fields only resolve to real values once bound into an actual
    Dagster run, so this drives the resource through a materialized asset rather than
    inspecting the resource object directly (same convention as http_resource's tests)."""
    monkeypatch.setenv("TEST_DATABASE_URL", db_url)
    component = mod.SQLUrlResourceComponent(connection_url_env_var="TEST_DATABASE_URL")
    defs = component.build_defs(context=None)
    resource = defs.resources["sql_url_resource"]

    box = {}

    @dg.asset
    def _probe(sql_url_resource: mod.SQLUrlResource):
        box["rows"] = sql_url_resource.execute("SELECT 1 AS one")
        return dg.MaterializeResult()

    result = dg.materialize([_probe], resources={"sql_url_resource": resource})

    assert result.success
    assert box["rows"] == [{"one": 1}]


def test_execute_literal_colon_in_string_with_no_params_does_not_raise(mod, db_url):
    """A `:name`-shaped substring inside a string literal, with no params supplied,
    must not be mistaken for an unfilled bind parameter (regression -- previously
    always went through text(), which parses `:ab` as a placeholder regardless)."""
    resource = mod.SQLUrlResource(connection_url=db_url)

    rows = resource.execute("SELECT ':ab' AS x")

    assert rows == [{"x": ":ab"}]


def test_execute_real_named_params_still_work_after_the_fix(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.execute("SELECT name FROM users WHERE id = :id", {"id": 2})

    assert rows == [{"name": "Bea"}]


def test_execute_positional_params(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.execute("SELECT name FROM users WHERE id = ?", [2])

    assert rows == [{"name": "Bea"}]


def test_execute_max_rows_caps_returned_rows(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)
    resource.execute("INSERT INTO users (id, name, active) VALUES (3, 'Cleo', 1)")

    rows = resource.execute("SELECT id FROM users ORDER BY id", max_rows=2)

    assert rows == [{"id": 1}, {"id": 2}]


def test_execute_autocommit_false_does_not_persist(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t2 (id INTEGER)")

    resource.execute("INSERT INTO t2 (id) VALUES (99)", autocommit=False)

    resource2 = mod.SQLUrlResource(connection_url=db_url)
    rows = resource2.execute("SELECT id FROM t2")
    assert rows == []


def test_execute_many_commits_all_statements_together(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    results = resource.execute_many([
        "CREATE TABLE t3 (id INTEGER, name TEXT)",
        "INSERT INTO t3 (id, name) VALUES (:id, :name)",
        "SELECT id, name FROM t3",
    ], [None, {"id": 1, "name": "Ada"}, None])

    # Non-row-returning statements (DDL/INSERT) report None, not [], same distinction
    # as execute().
    assert results[0] is None
    assert results[1] is None
    assert results[2] == [{"id": 1, "name": "Ada"}]

    # A second, separate resource instance sees the committed rows.
    resource2 = mod.SQLUrlResource(connection_url=db_url)
    assert resource2.execute("SELECT id FROM t3") == [{"id": 1}]


def test_execute_many_rolls_back_all_statements_on_failure(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t4 (id INTEGER PRIMARY KEY, name TEXT)")

    with pytest.raises(Exception):
        resource.execute_many([
            "INSERT INTO t4 (id, name) VALUES (1, 'Ada')",
            "INSERT INTO t4 (id, name) VALUES (1, 'Duplicate PK fails')",
        ])

    resource2 = mod.SQLUrlResource(connection_url=db_url)
    assert resource2.execute("SELECT id FROM t4") == []


def test_execute_many_requires_matching_length_params_list(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    with pytest.raises(ValueError, match="same length"):
        resource.execute_many(["SELECT 1", "SELECT 2"], [None])


def test_execute_literal_colon_alongside_real_params_is_a_known_limitation(mod, db_url):
    """When params ARE supplied, text() parsing is unavoidable (that's how the real
    substitution happens), so an unrelated literal colon in the same query string can
    still collide with the `:name` syntax. This is a documented SQLAlchemy/DBAPI
    limitation, not something this resource silently papers over -- assert it still
    raises rather than silently returning a wrong result."""
    from sqlalchemy.exc import StatementError

    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    with pytest.raises(StatementError):
        resource.execute("SELECT ':unbound', name FROM users WHERE id = :id", {"id": 1})


def test_connection_uri_env_var_is_an_alias_for_connection_url_env_var(mod, db_url, monkeypatch):
    monkeypatch.setenv("TEST_SQL_CONN_URI", db_url)
    component = mod.SQLUrlResourceComponent(connection_uri_env_var="TEST_SQL_CONN_URI")
    defs = component.build_defs(context=None)
    resource = defs.resources["sql_url_resource"]

    box = {}

    @dg.asset
    def _probe(sql_url_resource: mod.SQLUrlResource):
        box["rows"] = sql_url_resource.execute("SELECT 1 AS one")
        return dg.MaterializeResult()

    result = dg.materialize([_probe], resources={"sql_url_resource": resource})
    assert result.success
    assert box["rows"] == [{"one": 1}]


def test_missing_all_url_options_raises(mod):
    import pytest
    with pytest.raises(ValueError, match="connection_url"):
        mod.SQLUrlResourceComponent().build_defs(context=None)


# --- hook-shaped return methods (Airflow DbApiHook parity) ------------------

def test_get_records_returns_tuples(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.get_records("SELECT id, name FROM users ORDER BY id")

    assert rows == [(1, "Ada"), (2, "Bea")]


def test_get_records_max_rows(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.get_records("SELECT id FROM users ORDER BY id", max_rows=1)

    assert rows == [(1,)]


def test_get_first_returns_first_row_or_none(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    assert resource.get_first("SELECT id, name FROM users ORDER BY id") == (1, "Ada")
    assert resource.get_first("SELECT id FROM users WHERE id = 999") is None


def test_get_pandas_df_returns_dataframe(mod, db_url):
    pd = pytest.importorskip("pandas")
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    df = resource.get_pandas_df("SELECT id, name FROM users ORDER BY id")

    assert isinstance(df, pd.DataFrame)
    assert list(df["name"]) == ["Ada", "Bea"]


def test_get_pandas_df_with_positional_params(mod, db_url):
    pytest.importorskip("pandas")
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    df = resource.get_pandas_df("SELECT name FROM users WHERE id = ?", [1])

    assert list(df["name"]) == ["Ada"]


def test_insert_rows_bulk_inserts(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    n = resource.insert_rows("users", [(3, "Cy", True), (4, "Di", False)], target_fields=["id", "name", "active"])

    assert n == 2
    rows = resource.get_records("SELECT id, name FROM users ORDER BY id")
    assert rows == [(1, "Ada"), (2, "Bea"), (3, "Cy"), (4, "Di")]


def test_insert_rows_empty_list_is_noop(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    assert resource.insert_rows("users", []) == 0


def test_insert_rows_replace_sqlite(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    n = resource.insert_rows("users", [(1, "Ada-updated", True)], target_fields=["id", "name", "active"], replace=True)

    assert n == 1
    assert resource.get_first("SELECT name FROM users WHERE id = 1") == ("Ada-updated",)


def test_insert_rows_replace_unsupported_dialect_raises(mod, db_url, monkeypatch):
    """Exercise the dialect gate without needing a real non-sqlite driver installed --
    monkeypatch get_engine() to report a non-sqlite dialect name, same engine otherwise."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    real_engine = resource.get_engine()

    class _FakeDialect:
        name = "postgresql"

    class _FakeEngine:
        dialect = _FakeDialect()

        def begin(self):
            return real_engine.begin()

    monkeypatch.setattr(mod.SQLUrlResource, "get_engine", lambda self: _FakeEngine())

    with pytest.raises(NotImplementedError, match="sqlite"):
        resource.insert_rows("users", [(1, "x")], replace=True)


def test_run_single_statement_returns_rows(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.run("SELECT id, name FROM users ORDER BY id")

    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bea"}]


def test_run_multi_statement_return_last_true(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    result = resource.run(
        "CREATE TABLE t2 (id INTEGER); INSERT INTO t2 (id) VALUES (1); SELECT id FROM t2"
    )

    assert result == [{"id": 1}]


def test_run_multi_statement_return_last_false(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    result = resource.run(
        "CREATE TABLE t3 (id INTEGER); INSERT INTO t3 (id) VALUES (1); SELECT id FROM t3",
        return_last=False,
    )

    assert len(result) == 3
    assert result[-1] == [{"id": 1}]


def test_run_single_ddl_statement_returns_none(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    result = resource.run("CREATE TABLE t5 (id INTEGER)")

    assert result is None


def test_run_multi_statement_return_last_false_reports_none_for_non_row_statements(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    result = resource.run(
        "CREATE TABLE t6 (id INTEGER); INSERT INTO t6 (id) VALUES (1); SELECT id FROM t6",
        return_last=False,
    )

    assert result[0] is None
    assert result[1] is None
    assert result[2] == [{"id": 1}]


def test_execute_pyformat_dict_params(mod, db_url):
    """psycopg2/pyformat-style %(name)s placeholders work with a dict params value,
    in addition to the existing SQLAlchemy :name style."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.execute("SELECT name FROM users WHERE id = %(id)s", {"id": 2})

    assert rows == [{"name": "Bea"}]


def test_execute_pyformat_dict_params_insert(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t7 (id INTEGER, name TEXT)")

    result = resource.execute("INSERT INTO t7 (id, name) VALUES (%(id)s, %(name)s)", {"id": 1, "name": "Cy"})

    assert result is None
    rows = resource.execute("SELECT id, name FROM t7")
    assert rows == [{"id": 1, "name": "Cy"}]


def test_execute_pyformat_params_does_not_corrupt_literal_percent_in_like_pattern(mod, db_url):
    """A literal '%' inside a LIKE pattern (not a %(name)s placeholder) must survive
    the pyformat-to-named translation untouched, even when a real %(name)s
    placeholder is present elsewhere in the same query."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t8 (id INTEGER, name TEXT)")
    resource.execute("INSERT INTO t8 (id, name) VALUES (:id, :name)", {"id": 1, "name": "foobar"})
    resource.execute("INSERT INTO t8 (id, name) VALUES (:id, :name)", {"id": 2, "name": "nomatch"})

    rows = resource.execute(
        "SELECT name FROM t8 WHERE id = %(id)s AND name LIKE '%foo%'",
        {"id": 1},
    )

    assert rows == [{"name": "foobar"}]


def test_run_explicit_statement_list(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    result = resource.run(["SELECT id FROM users ORDER BY id"])

    assert result == [{"id": 1}, {"id": 2}]


def test_run_handler_fetchall_returns_tuples_not_dicts(mod, db_url):
    """handler=lambda cur: cur.fetchall() matches Airflow's DbApiHook.run(handler=
    fetch_all_handler) -- a raw DBAPI cursor's fetchall() returns tuples."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.run(
        "SELECT id, name FROM users ORDER BY id",
        handler=lambda cur: cur.fetchall(),
    )

    assert rows == [(1, "Ada"), (2, "Bea")]
    assert all(isinstance(r, tuple) for r in rows)


def test_run_handler_fetchone(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    row = resource.run(
        "SELECT id, name FROM users ORDER BY id",
        handler=lambda cur: cur.fetchone(),
    )

    assert row == (1, "Ada")


def test_run_handler_multi_statement_return_last_false(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    results = resource.run(
        [
            "SELECT id FROM users WHERE id = 1",
            "SELECT id FROM users WHERE id = 2",
        ],
        handler=lambda cur: cur.fetchall(),
        return_last=False,
    )

    assert results == [[(1,)], [(2,)]]


def test_run_handler_with_positional_params(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    row = resource.run(
        "SELECT id, name FROM users WHERE id = ?",
        parameters=(2,),
        handler=lambda cur: cur.fetchone(),
    )

    assert row == (2, "Bea")


def test_run_handler_ddl_commits_by_default(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)

    resource.run("CREATE TABLE t9 (id INTEGER)", handler=lambda cur: None)
    resource.execute("INSERT INTO t9 (id) VALUES (1)")
    rows = resource.execute("SELECT id FROM t9")

    assert rows == [{"id": 1}]


def test_run_handler_autocommit_false_does_not_persist(mod, db_url):
    resource = mod.SQLUrlResource(connection_url=db_url)
    resource.execute("CREATE TABLE t10 (id INTEGER)")

    resource.run(
        "INSERT INTO t10 (id) VALUES (1)",
        handler=lambda cur: None,
        autocommit=False,
    )

    rows = resource.execute("SELECT id FROM t10")
    assert rows == []


def test_run_no_handler_is_unchanged_dict_rows(mod, db_url):
    """handler=None (the default) must stay byte-identical to pre-existing behavior."""
    resource = mod.SQLUrlResource(connection_url=db_url)
    _seed(resource, mod)

    rows = resource.run("SELECT id, name FROM users ORDER BY id")

    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bea"}]
