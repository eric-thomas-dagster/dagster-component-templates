"""sql_asset on snowflake_resource (num_statements, pre_sql session setup) and the deprecated
connection_env_var / connection_env names of connection_string_env_var."""
import warnings

from contextlib import contextmanager

import dagster as dg
import pytest

from .conftest import load_component_module


class SfCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = 5
        self.description = None

    def execute(self, sql, parameters=None, num_statements=None):
        self.conn.executed.append({"sql": sql, "parameters": parameters, "num_statements": num_statements})

    def close(self):
        pass


class SfConn:
    def __init__(self):
        self.executed = []
        self.commit_calls = 0

    def cursor(self):
        return SfCursor(self)

    def commit(self):
        self.commit_calls += 1

    def close(self):
        pass


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def sf(monkeypatch):
    """Real dagster_snowflake.SnowflakeResource (what snowflake_resource registers), with only
    snowflake.connector.connect faked."""
    snowflake_connector = pytest.importorskip("snowflake.connector")
    pytest.importorskip("dagster_snowflake")
    conns = []

    def fake_connect(**kwargs):
        c = SfConn()
        c.kwargs = kwargs
        conns.append(c)
        return c

    monkeypatch.setattr(snowflake_connector, "connect", fake_connect)
    return conns


def _snow():
    from dagster_snowflake import SnowflakeResource
    return SnowflakeResource(account="acct", user="u", password="pw")


class FakeSnowflakeResource(dg.ConfigurableResource):
    """snowflake_resource's shape without the Snowflake SDK: get_connection() is a context manager."""

    def get_connection(self):
        @contextmanager
        def _cm():
            yield FAKE_CONNS[-1]
        return _cm()


FAKE_CONNS = []


def test_num_statements_on_a_context_manager_resource_without_the_sdk(mod):
    FAKE_CONNS.append(SfConn())
    asset_def = mod.SqlAssetComponent(
        asset_key="x", resource_key="snowflake", pre_sql=["USE SCHEMA S"], sql="A; B", num_statements=0,
    ).build_defs(None).assets[0]
    assert dg.materialize([asset_def], resources={"snowflake": FakeSnowflakeResource()}).success
    conn = FAKE_CONNS[-1]
    assert [(e["sql"], e["num_statements"]) for e in conn.executed] == [("USE SCHEMA S", None), ("A; B", 0)]


def test_runs_on_snowflake_resource_with_num_statements_and_pre_sql(mod, sf):
    asset_def = mod.SqlAssetComponent(
        asset_key="snowflake/transforms/rollup", resource_key="snowflake",
        pre_sql=["USE WAREHOUSE WH", "USE ROLE R"],
        sql="CREATE TABLE a (x INT); INSERT INTO a VALUES (1);", num_statements=0,
    ).build_defs(None).assets[0]
    result = dg.materialize([asset_def], resources={"snowflake": _snow()})
    assert result.success
    (conn,) = sf
    assert conn.kwargs["account"] == "acct"
    assert [e["sql"] for e in conn.executed] == [
        "USE WAREHOUSE WH", "USE ROLE R", "CREATE TABLE a (x INT); INSERT INTO a VALUES (1);",
    ]
    # session statements get no keyword; the main text gets the driver's multi-statement switch
    assert [e["num_statements"] for e in conn.executed] == [None, None, 0]
    assert conn.commit_calls >= 1  # sql_asset commits; SnowflakeResource's own context manager commits again on exit


def test_num_statements_with_parameters(mod, sf):
    asset_def = mod.SqlAssetComponent(
        asset_key="x", resource_key="snowflake", sql="DELETE FROM a WHERE d < %(cutoff)s",
        parameters={"cutoff": "2026-01-01"}, num_statements=1,
    ).build_defs(None).assets[0]
    assert dg.materialize([asset_def], resources={"snowflake": _snow()}).success
    (conn,) = sf
    assert conn.executed[0]["parameters"] == {"cutoff": "2026-01-01"}
    assert conn.executed[0]["num_statements"] == 1


def test_num_statements_unset_passes_no_keyword(mod):
    class StrictCursor:
        rowcount = 1
        description = None

        def __init__(self, log):
            self.log = log

        def execute(self, sql, *args, **kwargs):
            assert not kwargs, "no keyword arguments expected"
            self.log.append(sql)

        def close(self):
            pass

    class StrictConn:
        def __init__(self):
            self.log = []

        def cursor(self):
            return StrictCursor(self.log)

        def commit(self):
            pass

        def close(self):
            pass

    conn = StrictConn()

    class Res(dg.ConfigurableResource):
        def get_connection(self):
            return conn

    asset_def = mod.SqlAssetComponent(asset_key="x", resource_key="db", sql="SELECT 1").build_defs(None).assets[0]
    assert dg.materialize([asset_def], resources={"db": Res()}).success
    assert conn.log == ["SELECT 1"]


def test_num_statements_validation(mod):
    with pytest.raises(Exception, match="sql_statements"):
        mod.SqlAssetComponent(asset_key="x", resource_key="db", sql_statements=["A"], num_statements=0)
    with pytest.raises(Exception, match="split_statements"):
        mod.SqlAssetComponent(asset_key="x", resource_key="db", sql="A; B", split_statements=True, num_statements=0)
    with pytest.raises(Exception, match="0 or more"):
        mod.SqlAssetComponent(asset_key="x", resource_key="db", sql="A", num_statements=-1)


@pytest.mark.parametrize("old", ["connection_env_var", "connection_env"])
def test_deprecated_connection_field_names_still_work(mod, monkeypatch, old):
    monkeypatch.setenv("SQL_ASSET_TEST_DEPRECATED_URL", "sqlite:///:memory:")
    comp = mod.SqlAssetComponent(asset_key="x", sql="SELECT 1", **{old: "SQL_ASSET_TEST_DEPRECATED_URL"})
    assert comp.connection_string_env_var == "SQL_ASSET_TEST_DEPRECATED_URL"
    with pytest.warns(DeprecationWarning, match="connection_string_env_var"):
        asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    md = result.asset_materializations_for_node(asset_def.op.name)[0].metadata
    assert md["connection_string_env_var"].value == "SQL_ASSET_TEST_DEPRECATED_URL"


def test_deprecated_connection_field_same_value_as_canonical_is_fine(mod):
    comp = mod.SqlAssetComponent(
        asset_key="x", sql="SELECT 1", connection_string_env_var="A_URL", connection_env_var="A_URL",
    )
    assert comp.connection_string_env_var == "A_URL"


def test_deprecated_connection_field_conflict_rejected(mod):
    with pytest.raises(Exception, match="different env vars"):
        mod.SqlAssetComponent(asset_key="x", sql="SELECT 1", connection_string_env_var="A_URL", connection_env="B_URL")


def test_deprecated_connection_field_with_resource_key_rejected(mod):
    with pytest.raises(Exception, match="exactly one"):
        mod.SqlAssetComponent(asset_key="x", sql="SELECT 1", resource_key="db", connection_env_var="A_URL")


def test_canonical_connection_field_does_not_warn(mod):
    comp = mod.SqlAssetComponent(asset_key="x", sql="SELECT 1", connection_string_env_var="A_URL")
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        comp.build_defs(None)
