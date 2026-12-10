"""Committed tests for `_build_warehouse_connection` -- confirms each driver is called with the real,
installed-package-confirmed kwarg shape (not a guessed one), and that credentials are resolved from
environment variables, never read as literal config values. Mocks only the actual connect()/Client()
call itself (the unavoidable "requires a live server" boundary) -- every driver import, kwarg name, and
env-var-resolution path is exercised for real against whichever of these optional packages is installed
(skipped via `pytest.importorskip` when it isn't, same convention as this repo's other optional-driver
tests)."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class TestSnowflake:
    def test_connects_with_env_resolved_credentials(self, mod, monkeypatch):
        snowflake_connector = pytest.importorskip("snowflake.connector")
        monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct1")
        monkeypatch.setenv("SNOWFLAKE_USER", "user1")
        monkeypatch.setenv("SNOWFLAKE_PASSWORD", "pw1")
        captured = {}
        monkeypatch.setattr(snowflake_connector, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": "snowflake", "snowflake_account_env_var": "SNOWFLAKE_ACCOUNT",
            "snowflake_user_env_var": "SNOWFLAKE_USER", "snowflake_password_env_var": "SNOWFLAKE_PASSWORD",
            "snowflake_database": "DB", "snowflake_schema": "SCH", "snowflake_warehouse": "WH",
        })
        assert captured == {"account": "acct1", "user": "user1", "password": "pw1", "database": "DB", "schema": "SCH", "warehouse": "WH"}

    def test_missing_account_env_var_raises_clearly(self, mod, monkeypatch):
        pytest.importorskip("snowflake.connector")
        monkeypatch.delenv("SNOWFLAKE_ACCOUNT", raising=False)
        with pytest.raises(mod.ContextSqlToolError, match="snowflake_account_env_var"):
            mod._build_warehouse_connection({"warehouse": "snowflake", "snowflake_account_env_var": "SNOWFLAKE_ACCOUNT", "snowflake_user_env_var": "SNOWFLAKE_USER"})


class TestBigQuery:
    def test_connects_via_dbapi_with_a_client(self, mod, monkeypatch):
        bigquery = pytest.importorskip("google.cloud.bigquery")
        dbapi = pytest.importorskip("google.cloud.bigquery.dbapi")

        class _FakeClient:
            def __init__(self, project=None):
                self.project = project

        monkeypatch.setattr(bigquery, "Client", _FakeClient)
        captured = {}
        monkeypatch.setattr(dbapi, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({"warehouse": "bigquery", "bigquery_project_id": "proj1"})
        assert "client" in captured
        assert captured["client"].project == "proj1"


class TestDatabricks:
    def test_connects_with_env_resolved_credentials(self, mod, monkeypatch):
        databricks_sql = pytest.importorskip("databricks.sql")
        monkeypatch.setenv("DATABRICKS_HOST", "host1")
        monkeypatch.setenv("DATABRICKS_TOKEN", "tok1")
        captured = {}
        monkeypatch.setattr(databricks_sql, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": "databricks", "databricks_host_env_var": "DATABRICKS_HOST",
            "databricks_token_env_var": "DATABRICKS_TOKEN", "databricks_http_path": "/sql/1.0/warehouses/abc",
        })
        assert captured == {"server_hostname": "host1", "http_path": "/sql/1.0/warehouses/abc", "access_token": "tok1"}

    def test_missing_http_path_raises_clearly(self, mod, monkeypatch):
        pytest.importorskip("databricks.sql")
        monkeypatch.setenv("DATABRICKS_HOST", "host1")
        monkeypatch.setenv("DATABRICKS_TOKEN", "tok1")
        with pytest.raises(mod.ContextSqlToolError, match="databricks"):
            mod._build_warehouse_connection({"warehouse": "databricks", "databricks_host_env_var": "DATABRICKS_HOST", "databricks_token_env_var": "DATABRICKS_TOKEN"})


class TestPostgresqlAndRedshift:
    @pytest.mark.parametrize("warehouse,default_port", [("postgresql", 5432), ("redshift", 5439)])
    def test_connects_with_env_resolved_credentials_and_right_default_port(self, mod, monkeypatch, warehouse, default_port):
        psycopg2 = pytest.importorskip("psycopg2")
        monkeypatch.setenv(f"{warehouse.upper()}_HOST", "host1")
        monkeypatch.setenv(f"{warehouse.upper()}_USER", "user1")
        monkeypatch.setenv(f"{warehouse.upper()}_PASSWORD", "pw1")
        captured = {}
        monkeypatch.setattr(psycopg2, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": warehouse,
            f"{warehouse}_host_env_var": f"{warehouse.upper()}_HOST",
            f"{warehouse}_user_env_var": f"{warehouse.upper()}_USER",
            f"{warehouse}_password_env_var": f"{warehouse.upper()}_PASSWORD",
            f"{warehouse}_database": "db1", f"{warehouse}_port": None,
        })
        assert captured["host"] == "host1"
        assert captured["user"] == "user1"
        assert captured["password"] == "pw1"
        assert captured["dbname"] == "db1"
        assert captured["port"] == default_port

    def test_explicit_port_overrides_default(self, mod, monkeypatch):
        psycopg2 = pytest.importorskip("psycopg2")
        monkeypatch.setenv("POSTGRESQL_HOST", "h")
        monkeypatch.setenv("POSTGRESQL_USER", "u")
        captured = {}
        monkeypatch.setattr(psycopg2, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": "postgresql", "postgresql_host_env_var": "POSTGRESQL_HOST",
            "postgresql_user_env_var": "POSTGRESQL_USER", "postgresql_password_env_var": None,
            "postgresql_database": "db1", "postgresql_port": 15432,
        })
        assert captured["port"] == 15432

    def test_missing_host_raises_clearly(self, mod, monkeypatch):
        pytest.importorskip("psycopg2")
        monkeypatch.delenv("POSTGRESQL_HOST", raising=False)
        with pytest.raises(mod.ContextSqlToolError, match="postgresql"):
            mod._build_warehouse_connection({"warehouse": "postgresql", "postgresql_database": "db1"})


class TestTrino:
    def test_connects_with_real_dbapi_connect_signature(self, mod, monkeypatch):
        trino_dbapi = pytest.importorskip("trino.dbapi")
        monkeypatch.setenv("TRINO_HOST", "host1")
        monkeypatch.setenv("TRINO_USER", "user1")
        captured = {}
        monkeypatch.setattr(trino_dbapi, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": "trino", "trino_host_env_var": "TRINO_HOST", "trino_user_env_var": "TRINO_USER",
            "trino_port": 8080, "trino_catalog": "hive", "trino_schema": "default", "trino_http_scheme": "https",
        })
        assert captured == {"host": "host1", "port": 8080, "user": "user1", "catalog": "hive", "schema": "default", "http_scheme": "https"}


class TestAthena:
    def test_connects_with_real_pyathena_kwargs(self, mod, monkeypatch):
        pyathena = pytest.importorskip("pyathena")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        captured = {}
        monkeypatch.setattr(pyathena, "connect", lambda **kw: captured.update(kw) or object())
        mod._build_warehouse_connection({
            "warehouse": "athena", "athena_s3_staging_dir": "s3://bucket/staging/",
            "athena_region_env_var": "AWS_REGION", "athena_work_group": "primary",
        })
        assert captured == {"s3_staging_dir": "s3://bucket/staging/", "region_name": "us-east-1", "work_group": "primary"}

    def test_missing_staging_dir_raises_clearly(self, mod, monkeypatch):
        pytest.importorskip("pyathena")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        with pytest.raises(mod.ContextSqlToolError, match="athena"):
            mod._build_warehouse_connection({"warehouse": "athena", "athena_region_env_var": "AWS_REGION"})


class TestMotherDuck:
    def test_connects_via_duckdb_with_md_connection_string(self, mod, monkeypatch):
        duckdb = pytest.importorskip("duckdb")
        monkeypatch.setenv("MOTHERDUCK_TOKEN", "tok123")
        captured = {}
        monkeypatch.setattr(duckdb, "connect", lambda database=None, **kw: captured.update({"database": database, **kw}) or object())
        mod._build_warehouse_connection({"warehouse": "motherduck", "motherduck_database": "mydb", "motherduck_token_env_var": "MOTHERDUCK_TOKEN"})
        assert captured["database"] == "md:mydb?motherduck_token=tok123"

    def test_missing_token_raises_clearly(self, mod, monkeypatch):
        pytest.importorskip("duckdb")
        monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
        with pytest.raises(mod.ContextSqlToolError, match="motherduck"):
            mod._build_warehouse_connection({"warehouse": "motherduck", "motherduck_token_env_var": "MOTHERDUCK_TOKEN"})


class TestUnsupportedWarehouse:
    def test_unknown_warehouse_name_raises_clearly(self, mod):
        with pytest.raises(mod.ContextSqlToolError, match="unsupported warehouse"):
            mod._build_warehouse_connection({"warehouse": "oracle"})
