"""Real, committed tests for DynamicPartitionMappingSensorComponent -- a real DagsterInstance
with real dynamic partitions throughout, no mocking (there's no external service here: the
only surfaces are the DagsterInstance's own dynamic-partitions store and user callables)."""
import sys
from pathlib import Path

import dagster as dg
import pytest

from .conftest import load_component_module

# callable_path is a real dotted-import path (matches production: component.py's
# _resolve_callable() does the same importlib.import_module(mod_path)), so it needs the repo
# root on sys.path -- true when pytest runs from the repo root, not guaranteed when invoked
# from elsewhere. Make it robust to either by walking up to the repo root (marked by
# manifest.json) and adding it to sys.path ourselves.
_repo_root = Path(__file__).resolve()
for _parent in _repo_root.parents:
    if (_parent / "manifest.json").exists():
        _repo_root = _parent
        break
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

FIXTURES_PATH = "sensors.dynamic_partition_mapping_sensor.tests.fixture_callables"


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


def _build(mod, **attrs):
    defaults = dict(sensor_name="derive", downstream_partitions_def_name="downstream")
    defaults.update(attrs)
    component = mod.DynamicPartitionMappingSensorComponent(**defaults)
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    """Calling a sensor function directly does NOT apply its returned
    dynamic_partitions_requests to the instance -- in real deployments the sensor daemon does
    that. Simulate the daemon here so a second tick sees the first tick's downstream additions,
    matching real production behavior."""
    result = sensor(dg.build_sensor_context(instance=instance, cursor=cursor))
    for req in (result.dynamic_partitions_requests or []):
        if type(req).__name__ == "AddDynamicPartitionsRequest":
            instance.add_dynamic_partitions(req.partitions_def_name, req.partition_keys)
        elif type(req).__name__ == "DeleteDynamicPartitionsRequest":
            for key in req.partition_keys:
                instance.delete_dynamic_partition(req.partitions_def_name, key)
    return result


def _add_requests(result):
    return [r for r in (result.dynamic_partitions_requests or []) if type(r).__name__ == "AddDynamicPartitionsRequest"]


def _delete_requests(result):
    return [r for r in (result.dynamic_partitions_requests or []) if type(r).__name__ == "DeleteDynamicPartitionsRequest"]


def test_identity_mode_copies_upstream_keys_verbatim(mod, instance):
    instance.add_dynamic_partitions("upstream", ["a", "b", "c"])
    sensor = _build(mod, upstream_partitions_def_names=["upstream"], mapping_mode="identity")
    result = _tick(sensor, instance)
    [req] = _add_requests(result)
    assert sorted(req.partition_keys) == ["a", "b", "c"]


def test_identity_mode_only_adds_new_keys_on_second_tick(mod, instance):
    instance.add_dynamic_partitions("upstream", ["a", "b"])
    sensor = _build(mod, upstream_partitions_def_names=["upstream"], mapping_mode="identity")
    _tick(sensor, instance)
    instance.add_dynamic_partitions("upstream", ["c"])
    result = _tick(sensor, instance)
    [req] = _add_requests(result)
    assert req.partition_keys == ["c"]


def test_product_mode_cross_joins_two_upstream_defs(mod, instance):
    instance.add_dynamic_partitions("regions", ["us", "eu"])
    instance.add_dynamic_partitions("tiers", ["gold", "silver"])
    sensor = _build(
        mod, upstream_partitions_def_names=["regions", "tiers"], mapping_mode="product",
        product_separator="/",
    )
    result = _tick(sensor, instance)
    [req] = _add_requests(result)
    assert sorted(req.partition_keys) == sorted(["us/gold", "us/silver", "eu/gold", "eu/silver"])


def test_product_mode_requires_at_least_two_upstream_defs(mod):
    with pytest.raises(Exception, match="requires at least 2"):
        mod.DynamicPartitionMappingSensorComponent(
            sensor_name="s", downstream_partitions_def_name="d",
            upstream_partitions_def_names=["only_one"], mapping_mode="product",
        )


def test_allowed_keys_static_list_filters(mod, instance):
    instance.add_dynamic_partitions("upstream", ["a", "b", "c"])
    sensor = _build(
        mod, upstream_partitions_def_names=["upstream"], mapping_mode="allowed_keys",
        allowed_keys=["a", "c"],
    )
    [req] = _add_requests(_tick(sensor, instance))
    assert sorted(req.partition_keys) == ["a", "c"]


def test_allowed_keys_callable_filters(mod, instance):
    instance.add_dynamic_partitions("upstream", ["k0", "k1", "k2", "k3"])
    sensor = _build(
        mod, upstream_partitions_def_names=["upstream"], mapping_mode="allowed_keys",
        allowed_keys_callable_path=f"{FIXTURES_PATH}:only_even",
    )
    [req] = _add_requests(_tick(sensor, instance))
    assert sorted(req.partition_keys) == ["k0", "k2"]


def test_fan_out_expands_each_upstream_key(mod, instance):
    instance.add_dynamic_partitions("upstream", ["x", "y"])
    sensor = _build(
        mod, upstream_partitions_def_names=["upstream"], mapping_mode="fan_out",
        expand_callable_path=f"{FIXTURES_PATH}:expand_by_two",
    )
    [req] = _add_requests(_tick(sensor, instance))
    assert sorted(req.partition_keys) == ["x-a", "x-b", "y-a", "y-b"]


def test_fan_out_requires_expand_callable_path(mod):
    with pytest.raises(Exception, match="requires: expand_callable_path"):
        mod.DynamicPartitionMappingSensorComponent(
            sensor_name="s", downstream_partitions_def_name="d",
            upstream_partitions_def_names=["u"], mapping_mode="fan_out",
        )


def test_rollup_collapses_and_dedupes(mod, instance):
    instance.add_dynamic_partitions("upstream", ["2026-01-01_a", "2026-01-01_b", "2026-01-02_a"])
    sensor = _build(
        mod, upstream_partitions_def_names=["upstream"], mapping_mode="rollup",
        rollup_callable_path=f"{FIXTURES_PATH}:rollup_to_prefix",
    )
    [req] = _add_requests(_tick(sensor, instance))
    assert sorted(req.partition_keys) == ["2026-01-01", "2026-01-02"]


def test_custom_mode_receives_all_upstream_key_lists(mod, instance):
    instance.add_dynamic_partitions("left", ["a", "b"])
    instance.add_dynamic_partitions("right", ["1", "2"])
    sensor = _build(
        mod, upstream_partitions_def_names=["left", "right"], mapping_mode="custom",
        mapping_callable_path=f"{FIXTURES_PATH}:custom_pairwise_sum",
    )
    [req] = _add_requests(_tick(sensor, instance))
    assert sorted(req.partition_keys) == ["a+1", "b+2"]


def test_no_new_keys_skips_with_reason(mod, instance):
    instance.add_dynamic_partitions("upstream", ["a"])
    sensor = _build(mod, upstream_partitions_def_names=["upstream"], mapping_mode="identity")
    _tick(sensor, instance)  # first tick adds "a"
    result = _tick(sensor, instance)  # second tick: nothing new
    assert result.skip_reason is not None
    assert not (result.dynamic_partitions_requests or [])


def test_pruning_removes_keys_no_longer_derived_after_keep_days(mod, instance, tmp_path, monkeypatch):
    import datetime as _dt
    state_path = str(tmp_path / "state.json")
    instance.add_dynamic_partitions("upstream", ["a", "b"])
    sensor = _build(
        mod, upstream_partitions_def_names=["upstream"], mapping_mode="identity",
        prune_stale_after_days=7, prune_state_path=state_path,
    )
    _tick(sensor, instance)  # seeds prune state with a, b at "now"

    real_datetime = _dt.datetime

    class _FrozenFuture(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return real_datetime.now(tz) + _dt.timedelta(days=10)

    monkeypatch.setattr(mod, "datetime", _FrozenFuture)
    instance.delete_dynamic_partition("upstream", "b")  # "b" is no longer derived upstream
    result = _tick(sensor, instance)
    deletes = _delete_requests(result)
    assert deletes, "expected a prune request once keep_days has elapsed for a key no longer derived"


def test_wrong_upstream_def_count_for_single_upstream_mode_raises(mod):
    with pytest.raises(Exception, match="requires exactly 1"):
        mod.DynamicPartitionMappingSensorComponent(
            sensor_name="s", downstream_partitions_def_name="d",
            upstream_partitions_def_names=["a", "b"], mapping_mode="identity",
        )


def test_component_registers_one_sensor(mod):
    component = mod.DynamicPartitionMappingSensorComponent(
        sensor_name="derive", downstream_partitions_def_name="downstream",
        upstream_partitions_def_names=["upstream"], mapping_mode="identity",
    )
    defs = component.build_defs(None)
    assert len(list(defs.sensors)) == 1
