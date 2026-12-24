"""mapping_mode='segments' (Airflow ProductMapper: split a composite key and map each segment)
and the optional job_name/upstream_asset_key run triggering -- a real DagsterInstance with real
dynamic partitions and real materialization events, no mocking."""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


def _build(mod, **attrs):
    defaults = dict(
        sensor_name="regional_daily", upstream_partitions_def_names=["regional_sales"],
        downstream_partitions_def_name="regional_sales_daily", mapping_mode="segments",
        segment_mappers=["identity", "start_of_day"],
    )
    defaults.update(attrs)
    return mod.DynamicPartitionMappingSensorComponent(**defaults)


def _sensor(component):
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    result = sensor(dg.build_sensor_context(instance=instance, cursor=cursor))
    for req in (result.dynamic_partitions_requests or []):
        if type(req).__name__ == "AddDynamicPartitionsRequest":
            instance.add_dynamic_partitions(req.partitions_def_name, req.partition_keys)
    return result


def _added(result):
    return [k for r in (result.dynamic_partitions_requests or []) for k in r.partition_keys]


# --- map_composite_key: the per-segment mappers -------------------------------------------

@pytest.mark.parametrize("mappers,key,expected", [
    (["identity", "start_of_day"], "us|2026-06-14T03:00:00", "us|2026-06-14"),
    (["identity", "start_of_hour"], "eu|2026-06-14T03:27:11", "eu|2026-06-14T03"),
    (["identity", "start_of_week"], "eu|2026-06-14T03:00:00", "eu|2026-06-08 (W24)"),
    (["identity", "start_of_month"], "eu|2026-06-14T03:00:00", "eu|2026-06"),
    (["identity", "start_of_quarter"], "eu|2026-06-14T03:00:00", "eu|2026-Q2"),
    (["identity", "start_of_year"], "eu|2026-06-14", "eu|2026"),
    (["regex:^(\\w+)-\\d+$", "identity"], "apac-7|x", "apac|x"),
    (["regex:^[a-z]+", "identity"], "apac7|x", "apac|x"),
    ([{"type": "regex", "pattern": "^(\\w+)-(\\d+)$", "replacement": "\\2_\\1"}, "identity"], "apac-7|x", "7_apac|x"),
    (["identity", {"type": "start_of_day", "input_format": "%Y%m%d%H", "output_format": "%Y%m%d"}], "us|2026061403", "us|20260614"),
])
def test_map_composite_key(mod, mappers, key, expected):
    assert mod.map_composite_key(key, mappers, "|") == expected


def test_map_composite_key_custom_separator(mod):
    assert mod.map_composite_key("us/2026-06-14T03:00:00", ["identity", "start_of_day"], "/") == "us/2026-06-14"


def test_map_composite_key_segment_count_mismatch_raises(mod):
    with pytest.raises(ValueError, match="expected 2"):
        mod.map_composite_key("us", ["identity", "start_of_day"])


# --- validation -----------------------------------------------------------------------------

def test_segments_requires_segment_mappers(mod):
    with pytest.raises(Exception, match="segment_mappers"):
        _build(mod, segment_mappers=None)


def test_unknown_segment_mapper_type_rejected_at_load(mod):
    with pytest.raises(Exception, match="unknown type"):
        _build(mod, segment_mappers=["identity", "start_of_decade"])


def test_bad_regex_rejected_at_load(mod):
    with pytest.raises(Exception, match="invalid regex"):
        _build(mod, segment_mappers=["regex:(", "identity"])


def test_job_name_requires_upstream_asset_key(mod):
    with pytest.raises(Exception, match="upstream_asset_key"):
        _build(mod, job_name="aggregate_regional_sales")


def test_job_name_rejects_list_level_modes(mod):
    with pytest.raises(Exception, match="per-key"):
        mod.DynamicPartitionMappingSensorComponent(
            sensor_name="s", downstream_partitions_def_name="d", upstream_partitions_def_names=["a", "b"],
            mapping_mode="product", job_name="j", upstream_asset_key="x",
        )


# --- key-set derivation -----------------------------------------------------------------------

def test_segments_mode_maps_and_dedupes_dynamic_keys(mod, instance):
    instance.add_dynamic_partitions("regional_sales", [
        "us|2026-06-14T03:00:00", "us|2026-06-14T04:00:00", "eu|2026-06-14T03:00:00", "garbage",
    ])
    result = _tick(_sensor(_build(mod)), instance)
    assert _added(result) == ["us|2026-06-14", "eu|2026-06-14"]  # "garbage" skipped, not a crash


# --- run triggering (ingest_regional_sales -> aggregate_regional_sales) ---------------------

def _report(instance, key):
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key=dg.AssetKey(["regional_sales"]), partition=key)
    )


def test_job_runs_launched_per_new_upstream_materialization(mod, instance):
    component = _build(mod, job_name="aggregate_regional_sales", upstream_asset_key="regional_sales")
    sensor = _sensor(component)
    assert sensor.job_name == "aggregate_regional_sales"

    for region in ("us", "eu", "apac"):
        _report(instance, f"{region}|2026-06-14T03:00:00")
    _report(instance, "us|2026-06-14T04:00:00")  # same day as the first us event -> one run
    result = _tick(sensor, instance)
    assert sorted(r.partition_key for r in result.run_requests) == ["apac|2026-06-14", "eu|2026-06-14", "us|2026-06-14"]
    # the mapped keys are registered on the downstream dynamic def before the runs launch
    assert sorted(_added(result)) == ["apac|2026-06-14", "eu|2026-06-14", "us|2026-06-14"]

    # nothing new -> no runs, cursor kept
    again = _tick(sensor, instance, cursor=result.cursor)
    assert not again.run_requests
    assert again.cursor == result.cursor

    # a later hour of an existing day re-triggers that day's run (key already registered)
    _report(instance, "eu|2026-06-14T05:00:00")
    third = _tick(sensor, instance, cursor=result.cursor)
    assert [r.partition_key for r in third.run_requests] == ["eu|2026-06-14"]
    assert _added(third) == []
    assert third.run_requests[0].run_key != result.run_requests[0].run_key


# --- process_existing ------------------------------------------------------------------------

def test_process_existing_default_requests_runs_for_existing_materializations(mod, instance):
    component = _build(mod, job_name="aggregate_regional_sales", upstream_asset_key="regional_sales")
    assert component.process_existing is True
    _report(instance, "us|2026-06-14T03:00:00")
    result = _tick(_sensor(component), instance)
    assert [r.partition_key for r in result.run_requests] == ["us|2026-06-14"]


def test_process_existing_false_records_existing_materializations_without_runs(mod, instance):
    component = _build(mod, job_name="aggregate_regional_sales", upstream_asset_key="regional_sales",
                       process_existing=False)
    sensor = _sensor(component)
    for region in ("us", "eu"):
        _report(instance, f"{region}|2026-06-14T03:00:00")
    first = _tick(sensor, instance)
    assert not first.run_requests
    newest = instance.fetch_materializations(dg.AssetKey(["regional_sales"]), limit=1).records[0].storage_id
    assert first.cursor == str(newest)

    # only materializations after the first evaluation launch runs
    _report(instance, "apac|2026-06-15T01:00:00")
    second = _tick(sensor, instance, cursor=first.cursor)
    assert [r.partition_key for r in second.run_requests] == ["apac|2026-06-15"]


def test_process_existing_false_with_no_materializations_yet(mod, instance):
    component = _build(mod, job_name="aggregate_regional_sales", upstream_asset_key="regional_sales",
                       process_existing=False)
    sensor = _sensor(component)
    first = _tick(sensor, instance)
    assert not first.run_requests and first.cursor == "0"
    _report(instance, "us|2026-06-14T03:00:00")
    second = _tick(sensor, instance, cursor=first.cursor)
    assert [r.partition_key for r in second.run_requests] == ["us|2026-06-14"]


def test_process_existing_false_still_adds_dynamic_partition_keys(mod, instance):
    instance.add_dynamic_partitions("regional_sales", ["us|2026-06-14T03:00:00"])
    component = _build(mod, job_name="aggregate_regional_sales", upstream_asset_key="regional_sales",
                       process_existing=False)
    _report(instance, "us|2026-06-14T03:00:00")
    first = _tick(_sensor(component), instance)
    assert not first.run_requests
    assert _added(first) == ["us|2026-06-14"]
