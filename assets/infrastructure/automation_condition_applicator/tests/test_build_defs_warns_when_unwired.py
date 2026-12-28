"""Real, committed test for a discoverability gap a real user hit: declared
rules, called `.build_defs()` (the normal Dagster component-loading path),
got nothing applied, and nothing anywhere explained why -- because this
component is a no-op by itself unless `defs_with_automation_rules(__file__)`
(or `.apply()`) is separately wired into `definitions.py`. Fixed with a
loud warning (not an error -- build_defs() cannot see definitions.py) whenever
rules are configured, except while defs_with_automation_rules() itself loads
the project (the rules are applied then, so the warning would be false).
"""
import importlib.util
import logging
import pathlib

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("aca_warns_unwired", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

AutomationConditionApplicatorComponent = _mod.AutomationConditionApplicatorComponent


def test_warns_when_rules_are_configured(caplog):
    comp = AutomationConditionApplicatorComponent(rules=[{"selection": "*", "preset": "eager"}])
    with caplog.at_level(logging.WARNING):
        comp.build_defs(None)
    assert any("does nothing by itself" in r.getMessage() for r in caplog.records)
    assert any("defs_with_automation_rules" in r.getMessage() for r in caplog.records)


def test_no_warning_when_rules_is_empty(caplog):
    comp = AutomationConditionApplicatorComponent(rules=[])
    with caplog.at_level(logging.WARNING):
        comp.build_defs(None)
    assert caplog.records == []


def test_build_defs_is_still_a_no_op_definitions():
    """The warning is observability only -- behavior is unchanged."""
    comp = AutomationConditionApplicatorComponent(rules=[{"selection": "*", "preset": "eager"}])
    defs = comp.build_defs(None)
    assert list(defs.assets) == []


def test_no_warning_while_defs_with_automation_rules_loads_the_project(caplog, monkeypatch, tmp_path):
    """In a correctly wired project the rules ARE applied, so the warning is a
    false alarm. defs_with_automation_rules() marks its own load of the defs
    folder; build_defs() called during that load stays quiet, and the rules
    are still applied to the loaded assets."""
    import dagster as dg

    @dg.asset
    def a():
        return 1

    comp = AutomationConditionApplicatorComponent(rules=[{"selection": "*", "preset": "eager"}])

    def fake_load(path_within_project):
        # Stands in for Dagster's loader: it builds every component's defs.
        comp.build_defs(None)
        return dg.Definitions(assets=[a])

    monkeypatch.setattr(_mod.dg, "load_from_defs_folder", fake_load)
    (tmp_path / "defs").mkdir()
    (tmp_path / "defs" / "defs.yaml").write_text(
        "type: dagster_community_components.AutomationConditionApplicatorComponent\n"
        "attributes:\n  rules:\n    - selection: '*'\n      preset: eager\n",
        encoding="utf-8",
    )
    with caplog.at_level(logging.WARNING):
        defs = _mod.defs_with_automation_rules(str(tmp_path / "definitions.py"))
    assert not any("does nothing by itself" in r.getMessage() for r in caplog.records)
    (spec,) = [s for s in defs.resolve_all_asset_specs() if s.key == dg.AssetKey("a")]
    assert spec.automation_condition is not None


def test_warning_comes_back_after_defs_with_automation_rules_returns(caplog, monkeypatch, tmp_path):
    """The quiet flag is scoped to the helper's own load, not left set."""
    import dagster as dg

    monkeypatch.setattr(_mod.dg, "load_from_defs_folder", lambda path_within_project: dg.Definitions())
    _mod.defs_with_automation_rules(str(tmp_path / "definitions.py"))
    comp = AutomationConditionApplicatorComponent(rules=[{"selection": "*", "preset": "eager"}])
    with caplog.at_level(logging.WARNING):
        comp.build_defs(None)
    assert any("does nothing by itself" in r.getMessage() for r in caplog.records)
