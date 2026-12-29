"""execute() and insert_rows() with a recording driver connection."""
import importlib.util
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("_mssql_component", Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class _Cursor:
    """`results` is one entry per result: None (no result set), (columns, rows), or an exception raised on reaching it."""

    def __init__(self, results):
        self.results, self.at, self.calls = results, 0, []

    def _reach(self):
        if isinstance(self.results[self.at], Exception):
            raise self.results[self.at]

    def execute(self, sql, *params):
        self.calls.append((sql, *params))
        self._reach()

    def executemany(self, sql, rows):
        self.calls.append((sql, rows))

    @property
    def description(self):
        r = self.results[self.at]
        return None if r is None else [(c,) for c in r[0]]

    def fetchall(self):
        return self.results[self.at][1]

    def nextset(self):
        if self.at + 1 >= len(self.results):
            return False
        self.at += 1
        self._reach()
        return True

    def close(self):
        pass


def _resource(monkeypatch, results=(None,), driver="pymssql"):
    cur, state = _Cursor(list(results)), {"commits": 0, "closed": False}

    class Conn:
        cursor = lambda self: cur
        commit = lambda self: state.update(commits=state["commits"] + 1)
        close = lambda self: state.update(closed=True)

    monkeypatch.setattr(mod.MssqlResource, "get_connection", lambda self: Conn())
    return mod.MssqlResource(host="h", database="d", username="u", password="p", driver=driver), cur, state


def test_execute_returns_the_first_result_set(monkeypatch):
    res, cur, state = _resource(monkeypatch, [None, (["Id", "Name"], [(1, "a")]), (["x"], [(9,)])])
    assert res.execute("EXEC p %s", [3]) == [{"Id": 1, "Name": "a"}]
    assert cur.calls == [("EXEC p %s", (3,))] and state == {"commits": 1, "closed": True}


def test_execute_no_rows_and_no_result_set(monkeypatch):
    assert _resource(monkeypatch, [(["a"], [])])[0].execute("SELECT 1", none_if_no_result_set=True) == []
    assert _resource(monkeypatch)[0].execute("DELETE FROM t") == []
    assert _resource(monkeypatch)[0].execute("DELETE FROM t", none_if_no_result_set=True) is None


def test_execute_raises_an_error_of_a_later_statement(monkeypatch):
    res, _, state = _resource(monkeypatch, [(["a"], [(1,)]), RuntimeError("divide by zero")])
    with pytest.raises(RuntimeError, match="divide by zero"):
        res.execute("EXEC p")
    assert state == {"commits": 0, "closed": True}


@pytest.mark.parametrize("driver, marker, col", [("pymssql", "%s", "[50%% off]"), ("pyodbc", "?", "[50% off]")])
def test_insert_rows(monkeypatch, driver, marker, col):
    res, cur, state = _resource(monkeypatch, driver=driver)
    rows = [{"Id": 1, "Meta": {"a": 1}}, {"Id": 2, "50% off": "O'Brien"}]
    assert res.insert_rows("dbo", "Order]s", rows, create_table=True) == 2
    assert cur.calls[0][0] == ("IF OBJECT_ID(N'[dbo].[Order]]s]', N'U') IS NULL CREATE TABLE [dbo].[Order]]s] "
                               "([Id] BIGINT, [Meta] NVARCHAR(MAX), [50% off] NVARCHAR(MAX))")
    assert cur.calls[1] == (f"INSERT INTO [dbo].[Order]]s] ([Id], [Meta], {col}) VALUES ({marker}, {marker}, {marker})",
                            [(1, '{"a": 1}', None), (2, None, "O'Brien")])
    assert state["commits"] == 1 and res.insert_rows("dbo", "t", []) == 0
