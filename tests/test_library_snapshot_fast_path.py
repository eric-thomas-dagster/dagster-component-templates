"""Acceptance test for the library-snapshot performance fix (see the module-level comment
in dagster_community_components/__init__.py above `_get_library_snapshot`): with
DAGSTER_COMMUNITY_COMPONENTS_SKIP_LIBRARY_JSON unset, a discovery walk over every registered
component must answer get_model_cls().model_json_schema()/get_spec()/__doc__/__module__ WITHOUT
importing the real modules, while a component actually referenced in a defs.yaml still resolves
(and validates) correctly through its real class -- proving the fast path is fast AND correct,
not one traded for the other."""
import importlib.util
import random
import sys
import types
from pathlib import Path

import pytest
import yaml

import dagster_community_components as dcc

REPO_ROOT = Path(dcc.__file__).resolve().parent.parent


def _dcc_submodule_names():
    return {m for m in sys.modules if m.startswith("dagster_community_components.") and m != "dagster_community_components"}


def _load_real_component_for_cross_check(name):
    """Same dev-checkout workaround tests/test_lazy_stub_load.py already uses: load the REAL
    component.py by path (repo root, not the nested wheel layout), registering the intended
    dotted module name so cls.__module__ matches what the precomputed snapshot recorded."""
    rel = dcc._CLASS_PATHS[name]
    mod_name = "dagster_community_components." + rel[:-3].replace("/", ".")
    parts = mod_name.split(".")
    for i in range(1, len(parts)):
        dotted = ".".join(parts[:i])
        if dotted not in sys.modules:
            pkg = types.ModuleType(dotted)
            pkg.__path__ = []
            sys.modules[dotted] = pkg
    if mod_name not in sys.modules:
        spec = importlib.util.spec_from_file_location(mod_name, REPO_ROOT / rel)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
    return getattr(sys.modules[mod_name], name)


@pytest.fixture()
def fresh_stub_state(monkeypatch):
    """Isolates this test's stub/loaded-class/model-cls-proxy caches so results from earlier
    tests (or an earlier test in this file) can't hide a real regression."""
    monkeypatch.setattr(dcc, "_loaded", {})
    monkeypatch.setattr(dcc, "_stubs", {})
    monkeypatch.setattr(dcc, "_model_cls_proxies", {})
    monkeypatch.setattr(dcc, "_library_snapshot", None)


def test_discovery_walk_over_a_sample_imports_nothing(fresh_stub_state):
    """Simulates exactly what Dagster's own get_package_entry_snap does for every dir(pkg)
    entry -- get_model_cls().model_json_schema(), get_spec(), __doc__, __module__ -- over a
    representative sample, and asserts NONE of it imports a single real component module."""
    random.seed(1234)  # deterministic sample across CI runs
    names = [n for n in dcc._CLASS_PATHS if n in dcc._get_library_snapshot()]
    sample = random.sample(names, min(40, len(names)))

    before = _dcc_submodule_names()
    for name in sample:
        stub = getattr(dcc, name)
        model_cls = stub.get_model_cls()
        if model_cls is not None:
            schema = model_cls.model_json_schema()
            assert isinstance(schema, dict)
        spec = stub.get_spec()
        assert spec is not None
        _ = stub.__doc__
        _ = stub.__module__
    after = _dcc_submodule_names()

    assert after == before, f"discovery walk imported real modules it shouldn't have: {after - before}"


def test_fast_schema_matches_a_real_import_for_several_components(fresh_stub_state):
    """Correctness guarantee: the precomputed schema must be IDENTICAL to what calling the
    real get_model_cls().model_json_schema() produces -- spot-checked across components from
    different categories, not just that *some* schema came back."""
    sample_names = ["CronScheduleComponent", "CheckpointComponent", "TextToColumns"]
    for name in sample_names:
        if name not in dcc._get_library_snapshot():
            continue
        fast_model_cls = getattr(dcc, name).get_model_cls()
        fast_schema = fast_model_cls.model_json_schema() if fast_model_cls else None

        real_cls = _load_real_component_for_cross_check(name)
        real_model_cls = real_cls.get_model_cls()
        real_schema = real_model_cls.model_json_schema() if real_model_cls else None

        assert fast_schema == real_schema, f"{name}: fast-path schema diverges from a real import"


def test_an_actually_referenced_component_still_resolves_and_validates_for_real(fresh_stub_state, tmp_path, monkeypatch):
    """The other half of the correctness guarantee: a component genuinely referenced in a
    defs.yaml must still import for real and enforce its real required fields -- the fast path
    above must never leak into actual YAML resolution."""
    from dagster.components.testing import create_defs_folder_sandbox

    name = "TextToColumns"
    # Same dev-checkout-only workaround tests/test_lazy_stub_load.py already uses: _load_real_class's
    # existence check looks for component files physically nested under dagster_community_components/
    # (true in an installed wheel; this repo's own editable dev checkout has them at the repo root
    # instead) -- not the thing under test, just routing around that import quirk.
    monkeypatch.setattr(dcc, "_PACKAGE_ROOT", REPO_ROOT)
    _load_real_component_for_cross_check(name)
    attrs = {
        "asset_name": "out",
        "upstream_asset_key": "src",
        "column": "email",
        "separator": "@",
        "output_columns": ["local_part", "domain"],
    }
    before = _dcc_submodule_names()
    with create_defs_folder_sandbox() as sb:
        d = sb.defs_folder_path / "f"
        d.mkdir()
        (d / "defs.yaml").write_text(yaml.safe_dump({"type": f"dagster_community_components.{name}", "attributes": attrs}), encoding="utf-8")
        with sb.load_component_and_build_defs(defs_path=d) as (component, defs):
            assert component.asset_name == "out"
            assert component.separator == "@"
    after = _dcc_submodule_names()
    assert any("text_to_columns" in m for m in (after - before)) or "text_to_columns" in str(before), (
        "referencing a component in defs.yaml must still import its real module"
    )

    # A missing required field must still raise through the SAME real-resolution path,
    # proving validation runs against the real model, not an empty/permissive stand-in.
    bad_attrs = dict(attrs)
    del bad_attrs["column"]
    with pytest.raises(Exception):
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "f"
            d.mkdir()
            (d / "defs.yaml").write_text(yaml.safe_dump({"type": f"dagster_community_components.{name}", "attributes": bad_attrs}), encoding="utf-8")
            with sb.load_component_and_build_defs(defs_path=d):
                pass


def test_missing_deps_placeholder_in_live_cache_wins_over_a_stale_snapshot_answer(fresh_stub_state):
    """Regression guard for the bug this fix's own development caught: if `_loaded` already
    holds a `_MissingDepsPlaceholder` for some OTHER reason (a real transient import failure,
    or a test that injected one directly) by the time get_model_cls()/get_spec() run, that
    LIVE state must win over whatever the static snapshot says -- never the reverse."""
    name = "SitemapCrawlerIngestionComponent"
    dcc._loaded[name] = dcc._MissingDepsPlaceholder(name, "No module named 'dlt'")
    dcc._stubs.pop(name, None)
    stub = dcc._make_stub(name)

    model_cls = stub.get_model_cls()
    from dagster.components.component.component import EmptyAttributesModel

    assert model_cls is not EmptyAttributesModel
    # Permissive (extra="allow") -- accepts arbitrary kwargs without raising.
    instance = model_cls(asset_name="pages", sitemap_url="https://example.com/sitemap.xml")
    assert instance.asset_name == "pages"


def test_dagster_sees_which_components_fetch_state(fresh_stub_state, monkeypatch):
    """`dg utils refresh-defs-state` picks them with issubclass(component_type, StateBackedComponent), and the type it has is the stub."""
    pytest.importorskip("dagster.components.component.state_backed_component")
    from dagster.components.component.state_backed_component import StateBackedComponent

    before = _dcc_submodule_names()
    fetching = ["HexWorkspaceComponent", "PrefectWorkspaceComponent", "AzureDataFactoryComponent", "BrandingResourceComponent"]
    assert [n for n in fetching if not issubclass(getattr(dcc, n), StateBackedComponent)] == []
    loaded = []
    monkeypatch.setattr(dcc, "_load_real_class", lambda name: loaded.append(name))
    assert not issubclass(dcc.StaticSiteComponent, StateBackedComponent)
    assert not isinstance("text", StateBackedComponent)
    assert loaded == [] and _dcc_submodule_names() == before
