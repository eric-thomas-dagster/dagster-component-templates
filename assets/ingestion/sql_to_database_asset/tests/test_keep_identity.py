"""destination_options.keep_identity on SQL Server: SET IDENTITY_INSERT only for a table that has an
identity column (error 8106 otherwise). SQLite stands in for the server: the SQL Server statements are
recorded and answered here, everything else really runs."""
import importlib.util
import pathlib

import pandas as pd
import pytest
import sqlalchemy

_spec = importlib.util.spec_from_file_location("s2d_keep_identity", pathlib.Path(__file__).resolve().parents[1] / "component.py")
s2d = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(s2d)


def _server(tmp_path, has_identity):
    engine = sqlalchemy.create_engine(f"sqlite:///{tmp_path / 'd.db'}")
    engine.dialect.name = "mssql"
    seen = []

    @sqlalchemy.event.listens_for(engine, "before_cursor_execute", retval=True)
    def _answer(conn, cursor, statement, parameters, context, executemany):
        if "sys.identity_columns" in statement:
            seen.append(("check", parameters[0]))
            return f"SELECT {int(has_identity)}", ()
        if statement.startswith("SET IDENTITY_INSERT"):
            seen.append(("set", statement))
            return "SELECT 1", ()
        if statement.startswith("INSERT"):
            seen.append(("insert", None))
        return statement, parameters

    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE orders (id INTEGER, name TEXT)")
    return engine, seen


def _rows(engine):
    with engine.connect() as conn:
        return conn.exec_driver_sql("SELECT id, name FROM orders ORDER BY id").fetchall()


DF = pd.DataFrame({"id": [7, 9], "name": ["a", "b"]})


def test_table_with_an_identity_column_gets_identity_insert_around_the_rows(tmp_path):
    engine, seen = _server(tmp_path, True)
    applied, na = s2d.write_with_destination_options(DF, "orders", engine, None, "append", 100, {"keep_identity": True})
    assert seen == [("check", "orders"), ("set", "SET IDENTITY_INSERT orders ON"), ("insert", None), ("set", "SET IDENTITY_INSERT orders OFF")]
    assert applied == ["keep_identity"] and na == []
    assert _rows(engine) == [(7, "a"), (9, "b")]


@pytest.mark.parametrize("if_exists", ["append", "replace"])
def test_table_without_one_is_loaded_and_the_option_reported(tmp_path, if_exists):
    engine, seen = _server(tmp_path, False)
    applied, na = s2d.write_with_destination_options(DF, "orders", engine, None, if_exists, 100, {"keep_identity": True})
    assert [k for k, _ in seen] == ["check", "insert"]
    assert applied == [] and "no identity column" in na[0]
    assert _rows(engine) == [(7, "a"), (9, "b")]
