"""dlt's verified sources are not in the dlt package: `dlt init zendesk duckdb` copies the source into
./zendesk/. The component loads it from dlt.sources.zendesk or ./zendesk, and says how to install it
when neither exists."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("_zendesk_component", Path(__file__).parents[1] / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
load = _mod._import_dlt_verified_source


def _clear(monkeypatch):
    for name in ("dlt.sources.zendesk", "zendesk"):
        monkeypatch.delitem(sys.modules, name, raising=False)


def test_missing_source_says_to_run_dlt_init(monkeypatch, tmp_path):
    _clear(monkeypatch)
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ModuleNotFoundError, match=r"dlt init zendesk duckdb"):
        load("zendesk", "zendesk_support")


def test_dlt_init_layout_in_project_root_is_used(monkeypatch, tmp_path):
    _clear(monkeypatch)
    (tmp_path / "zendesk").mkdir()
    (tmp_path / "zendesk" / "__init__.py").write_text("def zendesk_support(**kw):\n    return 'from ./zendesk'\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    assert load("zendesk", "zendesk_support")() == "from ./zendesk"


def test_dlt_sources_module_wins_and_multiple_names(monkeypatch):
    _clear(monkeypatch)
    fake = types.ModuleType("dlt.sources.zendesk")
    fake.zendesk_support = lambda: "a"
    fake.other = lambda: "b"
    monkeypatch.setitem(sys.modules, "dlt.sources.zendesk", fake)
    one, two = load("zendesk", "zendesk_support", "other")
    assert (one(), two()) == ("a", "b")


def test_missing_dependency_inside_the_source_is_not_hidden(monkeypatch, tmp_path):
    _clear(monkeypatch)
    (tmp_path / "zendesk").mkdir()
    (tmp_path / "zendesk" / "__init__.py").write_text("import zenpy_not_installed_xyz\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    with pytest.raises(ModuleNotFoundError, match="zenpy_not_installed_xyz"):
        load("zendesk", "zendesk_support")
