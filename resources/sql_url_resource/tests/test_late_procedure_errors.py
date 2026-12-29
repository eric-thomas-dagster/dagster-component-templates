"""SQL Server drivers raise an error in a later statement of a procedure only when the cursor is read past the results before
it. No SQL Server here: a cursor stands in for pyodbc's. Every component that runs procedures carries the same reader."""
import importlib.util
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine

ROOT = Path(__file__).resolve().parents[3]
FILES = ["resources/sql_url_resource", "resources/mssql_resource", "integrations/sql_server_stored_procedure_workspace", "assets/ingestion/sql_to_database_asset",
         "assets/infrastructure/object_store_copy_asset"]


def _load(rel):
    name = "late_" + rel.replace("/", "_")
    spec = importlib.util.spec_from_file_location(name, ROOT / rel / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class Cursor:
    """results: a list of None (a row count), a column list (a result set) or an exception."""

    def __init__(self, *results):
        self.rest, self.rowcount = list(results), 5
        self.description = self.rest.pop(0)

    def nextset(self):
        if not self.rest:
            return False
        self.description = self.rest.pop(0)
        self.rowcount = -1
        if isinstance(self.description, Exception):
            raise self.description
        return True


def _listener(module, dialect):
    engine = create_engine("sqlite://")
    engine.dialect.name = dialect
    module._raise_late_errors(engine)
    return list(engine.dispatch.after_cursor_execute)


@pytest.mark.parametrize("rel", FILES)
def test_reads_on_to_the_error_or_the_first_result_set(rel):
    module = _load(rel)
    assert _listener(module, "sqlite") == []
    (read,) = _listener(module, "mssql")
    with pytest.raises(RuntimeError, match="half-way"):
        read(None, Cursor(None, None, RuntimeError("half-way")), "EXEC p", None, None, False)
    rows = Cursor(None, ["seven"], None)
    read(None, rows, "EXEC p", None, None, False)
    assert rows.description == ["seven"] and len(rows.rest) == 1
    context = type("C", (), {"_rowcount": None})()
    read(None, Cursor(None, None), "EXEC p", None, context, False)
    assert context._rowcount == 5


@pytest.mark.parametrize("to_result_set,left", [(True, 1), (False, 0)])
def test_sql_asset_reads_on_too(to_result_set, left):
    module = _load("assets/data-warehouse/sql_asset")
    fake = type("Cursor", (Cursor,), {"__module__": "pyodbc"})
    c = fake(None, ["seven"], None)
    module._read_past_results(c, to_result_set=to_result_set)
    assert len(c.rest) == left
    with pytest.raises(RuntimeError):
        module._read_past_results(fake(["seven"], RuntimeError("late")))
    other = Cursor(None, RuntimeError("not read"))
    module._read_past_results(other)
