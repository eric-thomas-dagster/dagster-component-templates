"""SL1: mysql.connector is imported on first use, not at module import."""
import builtins
import importlib.util
import sys
import types
from pathlib import Path

import pytest

_COMPONENT = Path(__file__).resolve().parent.parent / "component.py"


def _load():
    spec = importlib.util.spec_from_file_location("_mysql_component", _COMPONENT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def no_mysql(monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *a, **k):
        if name == "mysql" or name.startswith("mysql."):
            raise ImportError("No module named 'mysql'")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake_import)


def test_module_loads_and_builds_defs_without_the_driver(no_mysql, monkeypatch):
    monkeypatch.setenv("MYSQL_PW", "pw")
    mod = _load()
    comp = mod.MySQLResourceComponent(host="h", database="d", username="u", password_env_var="MYSQL_PW")
    resource = comp.build_defs(context=None).resources["mysql_resource"]
    with pytest.raises(ImportError, match="pip install mysql-connector-python"):
        resource.get_connection()


def test_get_connection_uses_the_driver_when_installed(monkeypatch):
    calls = []
    connector = types.ModuleType("mysql.connector")
    connector.connect = lambda **kw: calls.append(kw) or "conn"
    pkg = types.ModuleType("mysql")
    pkg.connector = connector
    monkeypatch.setitem(sys.modules, "mysql", pkg)
    monkeypatch.setitem(sys.modules, "mysql.connector", connector)
    mod = _load()
    assert mod.MySQLResource(host="h", database="d", username="u", password="pw").get_connection() == "conn"
    assert calls[0]["host"] == "h" and calls[0]["user"] == "u"
