"""Batch H (0.10.230):

H1. `allow_selection` / `ignore_selection` on `preset` rules (before, only the
    `cron` shape applied them). The migration converters need
    `eager().allow(<upstream pipeline assets>)`: an asset that also depends on
    a never-materialized external source asset is otherwise never requested by
    bare `eager()`, because `any_deps_missing()` stays true for that source.

H2. `_find_applicator_yaml_configs` read each defs.yaml with `yaml.safe_load`,
    so a multi-document (`---`) file raised, was skipped silently, and the
    applicator applied nothing. It now uses `safe_load_all`.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("aca_preset_allow", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

apply_rules = _mod.apply_rules
_build_condition_for_rule = _mod._build_condition_for_rule
_find_applicator_yaml_configs = _mod._find_applicator_yaml_configs

_STUB_SPEC = dg.AssetSpec(key=dg.AssetKey(["stub"]))
_STUB_DEFS = dg.Definitions(assets=[_STUB_SPEC])

_UP = dg.AssetKey(["upstream_pipeline"])
_EXT = dg.AssetKey(["external_source"])
_DOWN = dg.AssetKey(["downstream"])


# --------------------------------------------------------------------- H1 --


def _graph_defs():
    """upstream_pipeline (materializable) + external_source (a never-materialized
    external AssetSpec) -> downstream. No conditions set; the rule applies one."""

    @dg.asset(key=_UP)
    def upstream_pipeline():
        return 1

    @dg.asset(key=_DOWN, deps=[_UP, _EXT])
    def downstream():
        return 2

    return dg.Definitions(assets=[upstream_pipeline, dg.AssetSpec(key=_EXT), downstream])


def _requested_after_upstream_update(rule: dict) -> int:
    defs = apply_rules(_graph_defs(), [rule], preserve_existing=True)
    instance = dg.DagsterInstance.ephemeral()
    # First tick: establish the cursor (upstream not yet built).
    first = dg.evaluate_automation_conditions(defs=defs, instance=instance)
    assert first.get_num_requested(_DOWN) == 0
    # The upstream pipeline updates; the external source never does.
    upstream_def = defs.resolve_assets_def(_UP)
    dg.materialize([upstream_def], instance=instance)
    second = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=first.cursor)
    return second.get_num_requested(_DOWN)


def test_eager_with_allow_selection_requests_after_upstream_update():
    rule = {"selection": "key:downstream", "preset": "eager", "allow_selection": "key:upstream_pipeline"}
    assert _requested_after_upstream_update(rule) == 1


def test_eager_without_allow_selection_does_not_request():
    """Control: the never-materialized external dep keeps bare eager() blocked."""
    rule = {"selection": "key:downstream", "preset": "eager"}
    assert _requested_after_upstream_update(rule) == 0


def test_eager_with_ignore_selection_requests_after_upstream_update():
    rule = {"selection": "key:downstream", "preset": "eager", "ignore_selection": "key:external_source"}
    assert _requested_after_upstream_update(rule) == 1


@pytest.mark.parametrize("preset", ["eager", "on_missing", "eager_fill_missing", "any_of_updated"])
def test_allow_and_ignore_build_for_dep_based_presets(preset):
    for field in ("allow_selection", "ignore_selection"):
        cond = _build_condition_for_rule({"preset": preset, field: "key:stub"}, _STUB_SPEC, _STUB_DEFS)
        assert isinstance(cond, dg.AutomationCondition)


def test_preset_allow_selection_changes_the_condition():
    plain = _build_condition_for_rule({"preset": "eager"}, _STUB_SPEC, _STUB_DEFS)
    allowed = _build_condition_for_rule(
        {"preset": "eager", "allow_selection": "key:stub"}, _STUB_SPEC, _STUB_DEFS
    )
    assert repr(plain) != repr(allowed)


def test_preset_without_allow_support_errors_clearly():
    with pytest.raises(ValueError, match="allow_selection is not supported"):
        _build_condition_for_rule(
            {"preset": "any_downstream_conditions", "allow_selection": "key:stub"}, _STUB_SPEC, _STUB_DEFS
        )


def test_cron_allow_ignore_still_works():
    cond = _build_condition_for_rule(
        {"cron": "0 9 * * *", "ignore_selection": "key:a", "allow_selection": "key:b"}, _STUB_SPEC, _STUB_DEFS
    )
    assert isinstance(cond, dg.AutomationCondition)


# --------------------------------------------------------------------- H2 --

_APPLICATOR_DOC = """\
type: dagster_community_components.AutomationConditionApplicatorComponent
attributes:
  rules:
    - selection: "{sel}"
      preset: eager
"""


def test_multi_document_defs_yaml_yields_every_applicator_document(tmp_path):
    folder = tmp_path / "defs" / "pipelines"
    folder.mkdir(parents=True)
    (folder / "defs.yaml").write_text(
        "type: dagster.DefsFolderComponent\nattributes: {}\n"
        "---\n" + _APPLICATOR_DOC.format(sel="group:a") + "---\n" + _APPLICATOR_DOC.format(sel="group:b"),
        encoding="utf-8",
    )
    configs = list(_find_applicator_yaml_configs(tmp_path))
    assert [c["rules"][0]["selection"] for c in configs] == ["group:a", "group:b"]


def test_single_document_defs_yaml_still_found(tmp_path):
    (tmp_path / "defs.yaml").write_text(_APPLICATOR_DOC.format(sel="*"), encoding="utf-8")
    configs = list(_find_applicator_yaml_configs(tmp_path))
    assert len(configs) == 1 and configs[0]["rules"][0]["selection"] == "*"


def test_multi_document_without_applicator_yields_nothing(tmp_path):
    (tmp_path / "defs.yaml").write_text(
        "type: a.B\nattributes: {}\n---\ntype: c.D\nattributes: {}\n", encoding="utf-8"
    )
    assert list(_find_applicator_yaml_configs(tmp_path)) == []
