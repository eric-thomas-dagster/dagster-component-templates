"""Airflow's `outlet_events` passed to the callable: `outlet_events[asset].add_partitions(...)` /
`.partition_keys` choose the partition keys (Airflow 3's PartitionedAtRuntime), `.extra` becomes
metadata on each reported partition -- the copied `ingest_sales` task runs with no shim. Real
dg.materialize() on a real ephemeral instance."""
import importlib

import dagster as dg
import pytest

from .conftest import materialize

FIXTURES_PATH = "assets.infrastructure.runtime_partition_asset.tests.fixture_callables"
TARGET = dg.AssetKey.from_user_string("regional_sales")
RUNNER = "ingest_sales"


@pytest.fixture()
def fx():
    m = importlib.import_module(FIXTURES_PATH)
    m.reset()
    return m


def _comp(mod, fn, **kw):
    kw.setdefault("asset_key", "regional_sales")
    kw.setdefault("executor_asset_key", RUNNER)
    kw.setdefault("dynamic_partitions_name", "regional_sales")
    return mod.RuntimePartitionAssetComponent(callable_path=f"{FIXTURES_PATH}:{fn}", **kw)


def _metadata_by_partition(instance):
    return {
        rec.partition_key: {k: getattr(v, "value", v) for k, v in rec.asset_materialization.metadata.items()}
        for rec in instance.fetch_materializations(TARGET, limit=100).records
    }


def test_copied_ingest_sales_add_partitions_needs_no_shim(mod, fx, instance):
    result = materialize(_comp(mod, "ingest_sales"), instance)
    assert result.success
    keys = ["us|2026-06-14T03:00:00", "eu|2026-06-14T03:00:00", "apac|2026-06-14T03:00:00"]
    assert instance.get_dynamic_partitions("regional_sales") == keys
    assert instance.get_materialized_partitions(TARGET) == set(keys)
    md = result.asset_materializations_for_node(RUNNER)[0].metadata
    assert md["chosen_partition_keys"].value == keys
    assert all("value" not in m for m in _metadata_by_partition(instance).values())  # returned None


def test_extra_on_every_partition_and_return_value_as_payload(mod, fx, instance):
    assert materialize(_comp(mod, "ingest_with_extra_and_return"), instance).success
    by_part = _metadata_by_partition(instance)
    assert set(by_part) == {"us|x", "eu|x"}
    for m in by_part.values():
        assert m["source"] == "api"
        assert m["rows"] == 12
        assert m["value"] == {"batch": 9}


def test_kwargs_callable_gets_outlet_events_and_partition_keys_is_assignable(mod, fx, instance):
    assert materialize(_comp(mod, "ingest_via_kwargs"), instance).success
    assert fx.CALLS["keys_seen"] == ["apac|y"]
    assert instance.get_materialized_partitions(TARGET) == {"apac|y"}


def test_extra_with_returned_key_shape(mod, fx, instance):
    # .extra alone (no add_partitions): the return value still picks the keys as before.
    c = _comp(mod, "extra_only", key_source="run_tag", key_run_tag="region")
    assert materialize(c, instance, tags={"region": "us"}).success
    m = _metadata_by_partition(instance)["us"]
    assert m["note"] == "tagged"
    assert m["value"] == {"rows": 3}


def test_add_partitions_adds_to_run_tag_key(mod, fx, instance):
    c = _comp(mod, "ingest_with_extra_and_return", key_source="run_tag", key_run_tag="region")
    assert materialize(c, instance, tags={"region": "apac|x"}).success
    assert instance.get_materialized_partitions(TARGET) == {"apac|x", "us|x", "eu|x"}
