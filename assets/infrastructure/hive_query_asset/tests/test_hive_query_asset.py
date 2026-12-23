"""HiveServer2 is faked: stub `pyhive.hive` and `impala.dbapi` modules whose connections record the statements."""
import sys
import types

import dagster as dg
import pytest

from .conftest import materialize, metadata_of


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = None

    def execute(self, statement):
        if "BOOM" in statement:
            raise RuntimeError("ParseException line 1:0")
        self.conn.executed.append(statement)
        self.description = [("t.id", "INT_TYPE"), ("t.name", "STRING_TYPE")] if statement.upper().startswith("SELECT") else None

    def fetchall(self):
        return [(1, "a"), (2, "b"), (3, "c")]

    def fetchmany(self, n):
        return self.fetchall()[:n]

    def close(self):
        pass


class FakeConn:
    last = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.executed = []
        self.closed = False
        FakeConn.last = self

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def fake_drivers(monkeypatch):
    pyhive, hive = types.ModuleType("pyhive"), types.ModuleType("pyhive.hive")
    hive.Connection = lambda **kw: FakeConn(driver="pyhive", **kw)
    pyhive.hive = hive
    impala, dbapi = types.ModuleType("impala"), types.ModuleType("impala.dbapi")
    dbapi.connect = lambda **kw: FakeConn(driver="impyla", **kw)
    impala.dbapi = dbapi
    for name, m in {"pyhive": pyhive, "pyhive.hive": hive, "impala": impala, "impala.dbapi": dbapi}.items():
        monkeypatch.setitem(sys.modules, name, m)
    FakeConn.last = None


def test_split_statements_respects_quotes_and_comments(mod):
    hql = "SET a=1; -- a comment; with semicolon\nSELECT ';' AS x FROM t;\n\nINSERT INTO t VALUES ('a\\'b;c');"
    assert mod.split_statements(hql) == ["SET a=1", "SELECT ';' AS x FROM t", "INSERT INTO t VALUES ('a\\'b;c')"]


def test_statements_run_in_order_with_params_and_hiveconf(mod, monkeypatch):
    monkeypatch.setenv("HIVE_PW", "s3cret")
    comp = mod.HiveQueryAssetComponent(
        asset_name="h", host="hs2", database="analytics", auth="ldap", username="etl", password_env_var="HIVE_PW",
        hql="INSERT OVERWRITE TABLE r PARTITION (ds='${ds}') SELECT * FROM e WHERE ds='${hivevar:ds}';\nANALYZE TABLE r COMPUTE STATISTICS",
        params={"ds": "2026-12-12"}, hiveconf={"hive.exec.dynamic.partition.mode": "nonstrict"},
    )
    md = metadata_of(materialize(comp))
    conn = FakeConn.last
    assert conn.kwargs == {"driver": "pyhive", "host": "hs2", "port": 10000, "database": "analytics", "auth": "LDAP", "username": "etl", "password": "s3cret"}
    assert conn.executed == [
        "SET hive.exec.dynamic.partition.mode=nonstrict",
        "INSERT OVERWRITE TABLE r PARTITION (ds='2026-12-12') SELECT * FROM e WHERE ds='2026-12-12'",
        "ANALYZE TABLE r COMPUTE STATISTICS",
    ]
    assert conn.closed and md["statement_count"].value == 3


def test_fetch_results_returns_dataframe(mod):
    comp = mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql="SELECT id, name FROM t", fetch_results=True, max_rows=2)
    asset = comp.build_defs(None).assets[0]
    io = dg.InMemoryIOManager()
    result = dg.materialize([asset], resources={"io_manager": io})
    df = result.output_for_node(asset.node_def.name)
    assert list(df.columns) == ["id", "name"] and len(df) == 2
    assert metadata_of(result)["row_count"].value == 2


def test_hql_file_and_impyla_kerberos(mod, tmp_path):
    f = tmp_path / "q.hql"
    f.write_text("SELECT 1;\nSELECT ${hiveconf:x};", encoding="utf-8")
    comp = mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql_file=str(f), driver="impyla", auth="KERBEROS", use_ssl=True, hiveconf={"x": 5})
    materialize(comp)
    conn = FakeConn.last
    assert conn.kwargs["driver"] == "impyla" and conn.kwargs["auth_mechanism"] == "GSSAPI" and conn.kwargs["kerberos_service_name"] == "hive"
    assert conn.kwargs["use_ssl"] is True
    assert conn.executed == ["SET x=5", "SELECT 1", "SELECT 5"]


def test_failing_statement_fails_asset(mod):
    result = materialize(mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql="SELECT 1; BOOM"), raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "statement 2 of 2" in failure.event_specific_data.error.message


def test_dry_run_does_not_connect(mod):
    md = metadata_of(materialize(mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql="SELECT 1; SELECT 2", dry_run=True)))
    assert FakeConn.last is None and md["statement_count"].value == 2


def test_missing_password_env_var_fails(mod, monkeypatch):
    monkeypatch.delenv("NOPE_PW", raising=False)
    result = materialize(mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql="SELECT 1", auth="LDAP", password_env_var="NOPE_PW"), raise_on_error=False)
    assert not result.success and FakeConn.last is None


def test_validation(mod):
    with pytest.raises(Exception, match="exactly one of hql or hql_file"):
        mod.HiveQueryAssetComponent(asset_name="h", host="hs2")
    with pytest.raises(Exception, match="auth must be one of"):
        mod.HiveQueryAssetComponent(asset_name="h", host="hs2", hql="SELECT 1", auth="OAUTH")
