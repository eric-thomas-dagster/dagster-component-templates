"""TeradataResource against a fake `teradatasql` module (no live Teradata)."""
import sys
import types

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


class _Error(Exception):
    pass


class _DatabaseError(_Error):
    pass


class _OperationalError(_DatabaseError):
    pass


class _Cursor:
    def __init__(self, con):
        self.con, self.rowcount, self.description, self._rows = con, -1, None, []
        self.closed = False

    def execute(self, sql, params=None):
        self.con.log.append((sql, params))
        handler = self.con.db.handler
        out = handler(sql, params)
        if isinstance(out, Exception):
            raise out
        self.rowcount, self.description, self._rows = out

    def fetchall(self):
        return list(self._rows)

    def close(self):
        self.closed = True


class _Connection:
    def __init__(self, db, kwargs):
        self.db, self.kwargs, self.log = db, kwargs, []
        self.autocommit = True
        self.committed = self.rolled_back = self.closed = False
        db.connections.append(self)

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class _FakeDb:
    def __init__(self):
        self.connections = []
        self.handler = lambda sql, params: (0, None, [])


@pytest.fixture()
def db(monkeypatch):
    fake = _FakeDb()
    td = types.ModuleType("teradatasql")
    td.Error, td.DatabaseError, td.OperationalError = _Error, _DatabaseError, _OperationalError
    td.connect = lambda **kw: _Connection(fake, kw)
    monkeypatch.setitem(sys.modules, "teradatasql", td)
    return fake


@pytest.fixture()
def mod():
    return load_component_module()


def _resource(mod, monkeypatch, **kw):
    monkeypatch.setenv("TD_PW", "s3cret")
    base = dict(resource_key="td", host="tdhost", username="etl", password_env_var="TD_PW", database="stage")
    base.update(kw)
    defs = mod.TeradataResourceComponent(**base).build_defs(None)
    res = defs.resources["td"]
    # Resolve EnvVar the way Dagster does at run time.
    return res.process_config_and_initialize()


def test_execute_returns_zero_and_activity_count(mod, db, monkeypatch):
    db.handler = lambda sql, params: (3, None, [])
    r = _resource(mod, monkeypatch, tmode="TERA", connect_params={"sslmode": "VERIFY-FULL"})
    assert r.execute("UPDATE t SET a = 1 WHERE b = ?", [2]) == (0, 3)
    con = db.connections[0]
    assert con.kwargs == {
        "host": "tdhost", "dbs_port": "1025", "user": "etl", "encryptdata": "true",
        "password": "s3cret", "database": "stage", "tmode": "TERA", "sslmode": "VERIFY-FULL",
    }
    assert con.log == [("UPDATE t SET a = 1 WHERE b = ?", [2])]
    assert con.closed


def test_execute_returns_error_code_without_raising(mod, db, monkeypatch):
    db.handler = lambda sql, params: _OperationalError(
        "[Version 20.0.0.1] [Session 77] [Teradata Database] [Error 3807] Object 'nope' does not exist."
    )
    r = _resource(mod, monkeypatch)
    assert r.execute("SELECT * FROM nope") == (3807, 0)
    with pytest.raises(_OperationalError):
        r.execute("SELECT * FROM nope", raise_on_error=True)


def test_execute_statements_stops_on_error(mod, db, monkeypatch):
    def handler(sql, params):
        if "bad" in sql:
            return _DatabaseError("[Teradata Database] [Error 2801] Duplicate unique prime key error")
        return (1, None, [])
    db.handler = handler
    r = _resource(mod, monkeypatch)
    assert r.execute_statements(["INSERT a", "INSERT bad", "INSERT c"]) == [(0, 1), (2801, 0)]
    assert r.execute_statements(["INSERT a", "INSERT bad", "INSERT c"], stop_on_error=False) == [
        (0, 1), (2801, 0), (0, 1)
    ]


def test_query_and_query_df(mod, db, monkeypatch):
    db.handler = lambda sql, params: (2, [("id",), ("name",)], [(1, "a"), (2, "b")])
    r = _resource(mod, monkeypatch)
    assert r.query("SELECT id, name FROM t") == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert list(r.query_df("SELECT id, name FROM t")["name"]) == ["a", "b"]


def test_bulk_load_fastload_batches_and_commits(mod, db, monkeypatch):
    db.handler = lambda sql, params: (len(params) if params else 0, [("msg",)], [])
    r = _resource(mod, monkeypatch)
    df = pd.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    out = r.bulk_load("stage.t", df, batch_size=2)
    assert out == {"rows": 3, "batches": 2, "errors": [], "warnings": []}
    con = db.connections[0]
    assert con.autocommit is False and con.committed and not con.rolled_back
    sqls = [s for s, _ in con.log]
    ins = "INSERT INTO stage.t (id, name) VALUES (?, ?)"
    assert sqls == [
        "{fn teradata_try_fastload}" + ins,
        "{fn teradata_try_fastload}" + ins,
        "{fn teradata_nativesql}{fn teradata_get_errors}" + ins,
        "{fn teradata_nativesql}{fn teradata_get_warnings}" + ins,
    ]
    assert con.log[0][1] == [[1, "a"], [2, "b"]] and con.log[1][1] == [[3, "c"]]


def test_bulk_load_errors_roll_back(mod, db, monkeypatch):
    def handler(sql, params):
        if "teradata_get_errors" in sql:
            return (1, [("e",)], [("Row 2: [Error 2673] source parcel length mismatch",)])
        return (0, None, [])
    db.handler = handler
    r = _resource(mod, monkeypatch)
    with pytest.raises(RuntimeError, match="2673"):
        r.bulk_load("t", [[1, "a"], [2, "b"]], columns=["id", "name"])
    con = db.connections[0]
    assert con.rolled_back and not con.committed
    out = r.bulk_load("t", [[1, "a"]], columns=["id", "name"], raise_on_error=False)
    assert out["errors"] == ["Row 2: [Error 2673] source parcel length mismatch"]


def test_bulk_load_without_fastload(mod, db, monkeypatch):
    r = _resource(mod, monkeypatch)
    r.bulk_load("t", [[1], [2]], fastload=False)
    sqls = [s for s, _ in db.connections[0].log]
    assert sqls == ["INSERT INTO t VALUES (?)"]


def test_bulk_export_to_dataframe_and_csv(mod, db, monkeypatch, tmp_path):
    db.handler = lambda sql, params: (2, [("id",), ("v",)], [(1, "x"), (2, "y")])
    r = _resource(mod, monkeypatch)
    df = r.bulk_export("SELECT id, v FROM t")
    assert list(df["v"]) == ["x", "y"]
    assert db.connections[0].log[0][0] == "{fn teradata_try_fastexport}SELECT id, v FROM t"
    out = tmp_path / "t.csv"
    assert r.bulk_export("SELECT id, v FROM t", path=str(out)) == 2
    assert out.read_text(encoding="utf-8").splitlines() == ["id,v", "1,x", "2,y"]
    assert r.bulk_export("SELECT 1", fastexport=False, as_dataframe=False) == [
        {"id": 1, "v": "x"}, {"id": 2, "v": "y"}
    ]


def test_component_loads_without_teradatasql(mod, monkeypatch):
    monkeypatch.setitem(sys.modules, "teradatasql", None)
    r = _resource(mod, monkeypatch)
    assert r.connection_string.startswith("teradatasql://etl:s3cret@tdhost/?")
    with pytest.raises(ImportError, match="pip install teradatasql"):
        r.execute("SELECT 1")


def test_resource_is_registered_under_key(mod, monkeypatch):
    monkeypatch.setenv("TD_PW", "x")
    defs = mod.TeradataResourceComponent(host="h", username="u", password_env_var="TD_PW").build_defs(None)
    assert "teradata_resource" in defs.resources


def test_session_runs_every_statement_on_one_connection(mod, db, monkeypatch):
    def handler(sql, params):
        if sql.startswith("SELECT"):
            return (1, [("n",)], [(7,)])
        if "bad" in sql:
            return _DatabaseError("[Teradata Database] [Error 3807] Object 'bad' does not exist.")
        return (2, None, [])
    db.handler = handler
    r = _resource(mod, monkeypatch, tmode="TERA")
    with r.session(setup=["SET SESSION DATEFORM = ANSIDATE"]) as s:
        assert s.execute("CREATE VOLATILE TABLE vt AS (SELECT 1 AS n) WITH DATA ON COMMIT PRESERVE ROWS") == (0, 2)
        assert s.activity_count == 2 and s.error_code == 0
        s.execute("BT")
        assert s.execute("UPDATE bad SET a = 1") == (3807, 0)
        assert s.error_code == 3807 and "3807" in s.error_message
        s.execute("ET")
        assert s.query("SELECT n FROM vt") == [{"n": 7}] and s.activity_count == 1
        assert list(s.query_df("SELECT n FROM vt")["n"]) == [7]
        assert s.execute_statements(["INSERT a", "INSERT bad", "INSERT c"]) == [(0, 2), (3807, 0)]
    assert len(db.connections) == 1
    con = db.connections[0]
    assert con.closed and con.autocommit is True
    assert [sql for sql, _ in con.log][:3] == [
        "SET SESSION DATEFORM = ANSIDATE",
        "CREATE VOLATILE TABLE vt AS (SELECT 1 AS n) WITH DATA ON COMMIT PRESERVE ROWS", "BT"]


def test_session_setup_failure_raises(mod, db, monkeypatch):
    db.handler = lambda sql, params: _DatabaseError("[Error 3706] Syntax error")
    r = _resource(mod, monkeypatch)
    with pytest.raises(_DatabaseError):
        with r.session(setup=["SET SESSION NOPE"]):
            pass
    assert db.connections[0].closed


def test_session_without_autocommit_commits_or_rolls_back(mod, db, monkeypatch):
    r = _resource(mod, monkeypatch)
    with r.session(autocommit=False) as s:
        s.execute("DELETE FROM t")
    assert db.connections[0].autocommit is False and db.connections[0].committed
    with pytest.raises(RuntimeError):
        with r.session(autocommit=False) as s:
            s.execute("DELETE FROM t")
            raise RuntimeError("boom")
    assert db.connections[1].rolled_back and not db.connections[1].committed
