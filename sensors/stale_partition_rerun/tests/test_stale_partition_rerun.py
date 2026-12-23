"""StalePartitionRerunComponent against a real ephemeral DagsterInstance: partitions are
materialized with dg.materialize (metadata llm/prompt_version written by the asset itself), the
sensor is evaluated with build_sensor_context(definitions=...), nothing mocked."""
import json

import dagster as dg
import pytest

PARTS = dg.StaticPartitionsDefinition(["a", "b", "c", "d", "e"])
_VERSION = {"v": "v1", "model": "gpt-4o-mini"}


@dg.asset(partitions_def=PARTS)
def summaries(context: dg.AssetExecutionContext) -> None:
    context.add_output_metadata({"llm/prompt_version": _VERSION["v"], "llm/model": _VERSION["model"]})


@dg.asset(code_version="cv2")
def report(context: dg.AssetExecutionContext) -> None:
    context.add_output_metadata({"llm/prompt_version": _VERSION["v"]})


def _materialize(instance, keys, version="v1", model="gpt-4o-mini"):
    _VERSION["v"], _VERSION["model"] = version, model
    for pk in keys:
        assert dg.materialize([summaries], partition_key=pk, instance=instance).success


def _comp(mod, **kw):
    kw.setdefault("sensor_name", "rerun_summaries")
    kw.setdefault("asset_keys", ["summaries"])
    kw.setdefault("current_value", "v2")
    return mod.StalePartitionRerunComponent(**kw)


def _tick(component, instance, cursor=None, assets=(summaries,)):
    sensor = next(iter(component.build_defs(None).sensors))
    defs = dg.Definitions(assets=list(assets), sensors=[sensor])
    ctx = dg.build_sensor_context(instance=instance, cursor=cursor, definitions=defs)
    return sensor.evaluate_tick(ctx)


def _requested(data):
    return sorted(r.partition_key for r in data.run_requests)


# --- validation ---------------------------------------------------------------------

def test_value_source_requires_current_value(mod):
    with pytest.raises(ValueError, match="current_value"):
        mod.StalePartitionRerunComponent(sensor_name="s", asset_keys="summaries")


def test_scalar_with_two_metadata_keys_rejected(mod):
    with pytest.raises(ValueError, match="mapping"):
        _comp(mod, metadata_keys=["llm/prompt_version", "llm/model"])


def test_backfill_with_job_rejected(mod):
    with pytest.raises(ValueError, match="backfill"):
        _comp(mod, mode="backfill", job_name="j")


def test_default_status_is_stopped(mod):
    sensor = next(iter(_comp(mod).build_defs(None).sensors))
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED


# --- core behaviour -----------------------------------------------------------------

def test_only_stale_partitions_are_requested(mod, instance):
    _materialize(instance, ["a", "b", "c", "d"], version="v1")
    _materialize(instance, ["c"], version="v2")  # c already rebuilt with the new prompt
    data = _tick(_comp(mod), instance)
    assert _requested(data) == ["a", "b", "d"]  # e never materialized -> ignored
    assert all(r.asset_selection == [dg.AssetKey("summaries")] for r in data.run_requests)


def test_nothing_stale_skips(mod, instance):
    _materialize(instance, ["a", "b"], version="v2")
    data = _tick(_comp(mod), instance)
    assert not data.run_requests
    assert "No stale partitions" in data.skip_message


def test_run_keys_are_stable_and_change_with_value(mod, instance):
    _materialize(instance, ["a", "b"], version="v1")
    first = {r.partition_key: r.run_key for r in _tick(_comp(mod), instance).run_requests}
    again = {r.partition_key: r.run_key for r in _tick(_comp(mod), instance).run_requests}
    assert first == again
    assert len(set(first.values())) == 2
    v3 = {r.partition_key: r.run_key for r in _tick(_comp(mod, current_value="v3"), instance).run_requests}
    assert set(v3) == {"a", "b"} and not set(v3.values()) & set(first.values())


def test_dry_run_requests_nothing_and_lists_partitions(mod, instance):
    _materialize(instance, ["a", "b", "c"], version="v1")
    data = _tick(_comp(mod, dry_run=True), instance)
    assert not data.run_requests
    assert "dry_run: 3 stale" in data.skip_message
    for pk in ("a", "b", "c"):
        assert pk in data.skip_message
    assert data.cursor is None


def test_max_partitions_per_tick_and_cursor_walks_forward(mod, instance):
    _materialize(instance, ["a", "b", "c", "d", "e"], version="v1")
    comp = _comp(mod, max_partitions_per_tick=2)
    t1 = _tick(comp, instance)
    assert _requested(t1) == ["d", "e"]  # newest_first in partitions-def order
    t2 = _tick(comp, instance, cursor=t1.cursor)
    assert _requested(t2) == ["b", "c"]
    t3 = _tick(comp, instance, cursor=t2.cursor)
    assert _requested(t3) == ["a"]
    t4 = _tick(comp, instance, cursor=t3.cursor)
    assert not t4.run_requests and "already requested" in t4.skip_message
    # reruns land with v2 -> cursor entries for them drop out
    _materialize(instance, ["a", "b", "c", "d", "e"], version="v2")
    t5 = _tick(comp, instance, cursor=t4.cursor)
    assert "No stale partitions" in t5.skip_message


def test_oldest_first(mod, instance):
    _materialize(instance, ["a", "b", "c"], version="v1")
    assert _requested(_tick(_comp(mod, max_partitions_per_tick=1, order="oldest_first"), instance)) == ["a"]


def test_partition_range_filter(mod, instance):
    _materialize(instance, ["a", "b", "c", "d", "e"], version="v1")
    data = _tick(_comp(mod, partition_range_start="b", partition_range_end="d"), instance)
    assert _requested(data) == ["b", "c", "d"]


def test_materialized_within_days_filter(mod, instance):
    _materialize(instance, ["a"], version="v1")
    assert _requested(_tick(_comp(mod, materialized_within_days=1), instance)) == ["a"]
    assert not _tick(_comp(mod, materialized_within_days=-1), instance).run_requests


def test_include_missing(mod, instance):
    _materialize(instance, ["a", "b"], version="v2")
    data = _tick(_comp(mod, include_missing=True), instance)
    assert _requested(data) == ["c", "d", "e"]


def test_mapping_compares_several_keys(mod, instance):
    _materialize(instance, ["a", "b"], version="v2", model="gpt-4o-mini")
    _materialize(instance, ["c"], version="v2", model="gpt-4o")
    comp = _comp(mod, metadata_keys=["llm/prompt_version", "llm/model"],
                 current_value={"llm/prompt_version": "v2", "llm/model": "gpt-4o"})
    assert _requested(_tick(comp, instance)) == ["a", "b"]


def test_missing_metadata_treated_as_stale_unless_disabled(mod, instance):
    for pk in ("a", "b"):
        instance.report_runless_asset_event(dg.AssetMaterialization(asset_key="summaries", partition=pk))
    _materialize(instance, ["c"], version="v2")
    assert _requested(_tick(_comp(mod), instance)) == ["a", "b"]
    assert not _tick(_comp(mod, treat_missing_metadata_as_stale=False), instance).run_requests


# --- current value sources ----------------------------------------------------------

def test_env_var_source(mod, instance, monkeypatch):
    _materialize(instance, ["a", "b"], version="v1")
    _materialize(instance, ["c"], version="v7")
    monkeypatch.setenv("PROMPT_VERSION", "v7")
    comp = _comp(mod, current_value=None, current_value_source="env_var", current_value_env_var="PROMPT_VERSION")
    assert _requested(_tick(comp, instance)) == ["a", "b"]


def test_file_source_with_json_key(mod, instance, tmp_path):
    (tmp_path / "prompts.json").write_text(json.dumps({"summarize": {"version": "v1"}}), encoding="utf-8")
    _materialize(instance, ["a"], version="v1")
    _materialize(instance, ["b"], version="v0")
    comp = _comp(mod, current_value=None, current_value_source="file",
                 current_value_file=str(tmp_path / "prompts.json"), current_value_json_key="summarize.version")
    assert _requested(_tick(comp, instance)) == ["b"]


def test_file_source_plain_text(mod, instance, tmp_path):
    (tmp_path / "PROMPT_VERSION").write_text("v1\n", encoding="utf-8")
    _materialize(instance, ["a", "b"], version="v1")
    comp = _comp(mod, current_value=None, current_value_source="file", current_value_file=str(tmp_path / "PROMPT_VERSION"))
    assert "No stale partitions" in _tick(comp, instance).skip_message


def test_code_version_source_non_partitioned(mod, instance):
    # report recorded code version cv1 (dagster/code_version tag); current asset code_version is cv2
    @dg.asset(code_version="cv1", name="report")
    def report_v1(context):
        context.add_output_metadata({"llm/prompt_version": "v1"})

    assert dg.materialize([report_v1], instance=instance).success
    comp = _comp(mod, asset_keys="report", metadata_keys="dagster/code_version",
                 current_value=None, current_value_source="asset_code_version")
    data = _tick(comp, instance, assets=(report,))
    assert len(data.run_requests) == 1
    rr = data.run_requests[0]
    assert rr.partition_key is None and rr.asset_selection == [dg.AssetKey("report")]
    assert dg.materialize([report], instance=instance).success
    assert not _tick(comp, instance, assets=(report,)).run_requests


def test_non_partitioned_literal(mod, instance):
    assert dg.materialize([report], instance=instance).success  # records llm/prompt_version=v1
    comp = _comp(mod, asset_keys="report")
    data = _tick(comp, instance, assets=(report,))
    assert len(data.run_requests) == 1
    assert "__unpartitioned__" in data.run_requests[0].run_key


# --- targets ------------------------------------------------------------------------

def test_job_target(mod, instance):
    _materialize(instance, ["a"], version="v1")
    job = dg.define_asset_job("summaries_job", selection=[summaries])
    comp = _comp(mod, job_name="summaries_job")
    sensor = next(iter(comp.build_defs(None).sensors))
    defs = dg.Definitions(assets=[summaries], jobs=[job], sensors=[sensor])
    data = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, definitions=defs))
    assert [r.partition_key for r in data.run_requests] == ["a"]
    assert sensor.job_name == "summaries_job" and data.run_requests[0].asset_selection is None


def test_backfill_mode_single_request(mod, instance):
    _materialize(instance, ["a", "b", "c"], version="v1")
    data = _tick(_comp(mod, mode="backfill"), instance)
    assert len(data.run_requests) == 1
    rr = data.run_requests[0]
    assert rr.requires_backfill_daemon()
    subset = rr.asset_graph_subset.partitions_subsets_by_asset_key[dg.AssetKey("summaries")]
    assert set(subset.get_partition_keys()) == {"a", "b", "c"}
