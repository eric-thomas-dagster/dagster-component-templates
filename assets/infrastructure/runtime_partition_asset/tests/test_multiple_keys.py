"""One run may record SEVERAL runtime-chosen partition keys (Airflow's ingest_regional_sales,
which calls outlet_events[asset].add_partitions(...) once per region) -- real dg.materialize() on
a real ephemeral instance."""
import importlib

import dagster as dg
import pytest

from .conftest import materialize

FIXTURES_PATH = "assets.infrastructure.runtime_partition_asset.tests.fixture_callables"
TARGET = dg.AssetKey.from_user_string("sales/regional")
KEYS = {"us|2026-06-14T03:00:00", "eu|2026-06-14T03:00:00", "apac|2026-06-14T03:00:00"}


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _comp(mod, **kw):
    kw.setdefault("asset_key", "sales/regional")
    kw.setdefault("dynamic_partitions_name", "regional_sales")
    return mod.RuntimePartitionAssetComponent(**kw)


def _values_by_partition(instance):
    out = {}
    for rec in instance.fetch_materializations(TARGET, limit=100).records:
        md = rec.asset_materialization.metadata
        out[rec.partition_key] = md["value"].value if "value" in md else None
    return out


def test_list_of_keys_records_each(mod, fx, instance):
    result = materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:emit_regions_list"), instance)
    assert result.success
    assert set(instance.get_dynamic_partitions("regional_sales")) == KEYS
    assert instance.get_materialized_partitions(TARGET) == KEYS
    md = result.asset_materializations_for_node("sales__regional_runner")[0].metadata
    assert set(md["chosen_partition_keys"].value) == KEYS
    assert "chosen_partition_key" not in md
    assert _values_by_partition(instance) == {k: None for k in KEYS}


def test_dict_records_each_key_with_its_payload(mod, fx, instance):
    assert materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:emit_regions_dict"), instance).success
    vals = _values_by_partition(instance)
    assert set(vals) == KEYS
    assert vals["eu|2026-06-14T03:00:00"] == {"region": "eu", "rows": 1}


def test_list_with_shared_payload(mod, fx, instance):
    assert materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:emit_regions_shared_payload"), instance).success
    assert _values_by_partition(instance) == {k: {"batch": 1} for k in KEYS}


def test_only_new_keys_registered_on_rerun(mod, fx, instance):
    instance.add_dynamic_partitions("regional_sales", ["us|2026-06-14T03:00:00"])
    assert materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:emit_regions_list"), instance).success
    assert sorted(instance.get_dynamic_partitions("regional_sales")) == sorted(KEYS)


def test_empty_list_records_nothing(mod, fx, instance):
    assert materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:emit_no_keys"), instance).success
    assert instance.get_materialized_partitions(TARGET) == set()


def test_run_config_list_of_keys(mod, fx, instance):
    component = _comp(mod, callable_path=f"{FIXTURES_PATH}:plain_compute", key_source="run_config", key_config_field="regions")
    result = materialize(
        component, instance,
        run_config={"ops": {"sales__regional_runner": {"config": {"regions": ["us", "eu"]}}}},
    )
    assert result.success
    assert instance.get_materialized_partitions(TARGET) == {"us", "eu"}


def test_single_key_shape_unchanged(mod, fx, instance):
    result = materialize(_comp(mod, callable_path=f"{FIXTURES_PATH}:choose_region"), instance)
    md = result.asset_materializations_for_node("sales__regional_runner")[0].metadata
    assert md["chosen_partition_key"].value == "us-east"
    assert md["chosen_partition_keys"].value == ["us-east"]


@pytest.mark.parametrize("tags,expected", [(["pii", "team=data"], {"pii": "", "team": "data"}), ({"a": "b"}, {"a": "b"})])
def test_asset_tags_list_form(mod, tags, expected):
    c = _comp(mod, callable_path=f"{FIXTURES_PATH}:emit_regions_list", asset_tags=tags)
    assert c.asset_tags == expected
    spec = [a for a in c.build_defs(None).assets if isinstance(a, dg.AssetSpec)][0]
    assert dict(spec.tags) == expected
