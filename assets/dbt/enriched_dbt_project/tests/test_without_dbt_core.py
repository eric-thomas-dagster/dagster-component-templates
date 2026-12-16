"""dagster-dbt installed without dbt-core: the selector patch must not turn that into a
'requires dagster-dbt' stub (dbt-core's absence was reported as dagster-dbt's)."""
import importlib.util
import pathlib
import sys


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("edp_no_dbt_core", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_selector_patch_is_a_noop_without_dbt_core(monkeypatch):
    mod = _load()
    monkeypatch.setitem(sys.modules, "dbt.graph.selector", None)  # import raises ImportError
    mod._patch_dbt_selector_for_missing_config()  # must not raise


def test_stub_message_names_the_real_import_error():
    src = (pathlib.Path(__file__).resolve().parent.parent / "component.py").read_text(encoding="utf-8")
    assert "Import failed with: {_DAGSTER_DBT_IMPORT_ERROR}" in src
    assert "dbt-<adapter>" in src
