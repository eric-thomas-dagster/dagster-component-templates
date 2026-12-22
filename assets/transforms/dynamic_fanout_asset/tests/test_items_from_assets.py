"""items_from_assets: items from several upstream assets, concatenated in the listed order
(Airflow's XComArg.concat()). Real dg.materialize() with an on-disk IO manager, since the
items are read back with load_asset_value()."""
import importlib

import dagster as dg
import pytest

FIXTURES_PATH = "assets.transforms.dynamic_fanout_asset.tests.fixture_callables"


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _src(key, value):
    @dg.asset(key=dg.AssetKey.from_user_string(key))
    def _a():
        return value
    return _a


def _materialize(tmp_path, *assets):
    return dg.materialize(list(assets), resources={"io_manager": dg.FilesystemIOManager(base_dir=str(tmp_path))})


def test_items_from_assets_concatenates_in_listed_order(mod, fx, tmp_path):
    a, b, c = _src("src/a", [1, 2]), _src("src/b", [30]), _src("src/c", [400, 500])
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from_assets=["src/c", "src/a", "src/b"],
        process_callable_path=f"{FIXTURES_PATH}:double",
    )
    asset_def = component.build_defs(context=None).assets[0]
    # every listed asset is a real upstream of the fan-out asset (lineage + run ordering)
    assert set(asset_def.dependency_keys) >= {dg.AssetKey(["src", "a"]), dg.AssetKey(["src", "b"]), dg.AssetKey(["src", "c"])}
    result = _materialize(tmp_path, a, b, c, asset_def)
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == [800, 1000, 2, 4, 60]
    assert sorted(fx.CALLS["processed"]) == [1, 2, 30, 400, 500]


def test_items_from_assets_accepts_a_single_key(mod, fx, tmp_path):
    a = _src("src_a", ["x", "y"])
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from_assets="src_a",
        process_callable_path=f"{FIXTURES_PATH}:greet", item_arg="guest",
    )
    result = _materialize(tmp_path, a, component.build_defs(context=None).assets[0])
    assert result.success
    assert result.output_for_node("fanout", output_name="result") == ["hi x", "hi y"]


def test_items_from_assets_rejects_a_non_list_value(mod, tmp_path):
    a = _src("src_a", "not-a-list")
    component = mod.DynamicFanoutAssetComponent(
        asset_name="fanout", items_from_assets=["src_a"], process_callable_path=f"{FIXTURES_PATH}:double",
    )
    result = dg.materialize(
        [a, component.build_defs(context=None).assets[0]],
        resources={"io_manager": dg.FilesystemIOManager(base_dir=str(tmp_path))}, raise_on_error=False,
    )
    assert not result.success


@pytest.mark.parametrize(
    "extra",
    [
        {"items_from": [1]},
        {"items_from": "src_a"},
        {"discover_callable_path": f"{FIXTURES_PATH}:discover_static"},
        {"upstream_asset_key": "src_b"},
    ],
)
def test_items_from_assets_is_exclusive_with_other_sources(mod, extra):
    with pytest.raises(Exception):
        mod.DynamicFanoutAssetComponent(
            asset_name="fanout", items_from_assets=["src_a"], process_callable_path=f"{FIXTURES_PATH}:double", **extra,
        )
