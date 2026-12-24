"""task_graph_job run tags / op tags / metadata keys: the neutral names (`task/...`, `trigger/...`) are written
next to the older `airflow/...` names, and wherever the job reads one it accepts either name."""
import json
import pathlib
import sys

import dagster as dg

TESTS_DIR = pathlib.Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import test_task_graph_job as base  # noqa: E402
import test_task_graph_job_features as f  # noqa: E402  (run / py / component helpers and the callables)

mod = f.mod


def test_neutral_names_and_their_legacy_names():
    assert mod.LEGACY_KEYS == {
        "task/id": "airflow/task_id",
        "task/state": "airflow/state",
        "task/outputs": "airflow/xcom",
        "task/outputs_pushed": "airflow/xcom_pushed",
        "task/branch_followed": "airflow/followed",
        "task/branch": "airflow/branch",
        "task/trigger_rule": "airflow/trigger_rule",
        "task/outlet_uri": "airflow/uri",
        "task/leaf_states": "airflow/leaf_states",
        "trigger/asset_events": "airflow/triggering_asset_events",
    }


def test_key_get_prefers_the_neutral_name_and_falls_back_to_the_legacy_one():
    assert mod._key_get({"task/state": "success", "airflow/state": "failed"}, mod.TASK_STATE_KEY) == "success"
    assert mod._key_get({"airflow/state": "failed"}, mod.TASK_STATE_KEY) == "failed"
    assert mod._key_get(None, mod.TASK_STATE_KEY, "x") == "x"
    assert mod._with_legacy({"task/id": "a", "other": 1}) == {"task/id": "a", "airflow/task_id": "a", "other": 1}


def test_step_metadata_has_both_names():
    r = f.run([f.py("get_astronauts", "push_count", outputs=["number_of_people"])])
    md = r.metadata[("get_astronauts", "result")]
    assert md["task/id"] == md["airflow/task_id"] == "get_astronauts"
    assert md["task/state"] == md["airflow/state"] == "success"
    assert md["task/outputs"] == md["airflow/xcom"]
    assert md["task/outputs"]["number_of_people"] == 7


def test_pushed_branch_and_skip_metadata_have_both_names():
    r = f.run([f.py("p", "pusher"), f.py("b", "pick", branch=True, kwargs={"which": "pick"}), f.py("c", "give", ["b"], kwargs={"value": 1})],
              params={"pick": "c"})
    assert r.metadata[("p", "result")]["task/outputs_pushed"] == r.metadata[("p", "result")]["airflow/xcom_pushed"]
    assert r.metadata[("b", "result")]["task/branch_followed"] == r.metadata[("b", "result")]["airflow/followed"] == ["c"]
    r = f.run([f.cmd("s", "exit 99")])
    md = r.metadata[("s", "state")]
    assert md["task/state"] == md["airflow/state"] == "skipped"


def test_trigger_rule_job_states_have_both_names():
    r = f.run([f.py("bad", "boom"), f.py("after", "give", ["bad"], kwargs={"value": 1})] +
              [f.py("done", "give", ["bad"], kwargs={"value": 1}, trigger_rule="all_done")])
    md = r.metadata[("after", "result")]
    assert md["task/state"] == md["airflow/state"] == "upstream_failed"
    assert md["task/id"] == md["airflow/task_id"] == "after"


def test_op_tags_have_both_names():
    job = f.component([f.py("b", "pick", branch=True), f.py("c", "give", ["b"], kwargs={"value": 1})]).build_job()
    tags = job.graph.node_named("b").definition.tags
    assert tags["task/id"] == tags["airflow/task_id"] == "b"
    assert tags["task/trigger_rule"] == tags["airflow/trigger_rule"] == "all_success"
    assert tags["task/branch"] == tags["airflow/branch"] == "true"


def test_outlet_materialization_has_both_names_and_inlet_extra_hides_them():
    with dg.instance_for_test() as instance:
        r = f.run([
            f.py("produce", "produce_with_extra", outlets={"s3://bucket/data.csv": "bucket/data_csv"}),
            f.py("read", "read_inlet", ["produce"], inlets={"s3://bucket/data.csv": "bucket/data_csv"}),
        ], instance=instance)
        ev = instance.get_latest_materialization_event(dg.AssetKey(["bucket", "data_csv"]))
        md = {k: v.value for k, v in ev.asset_materialization.metadata.items()}
        assert md["task/id"] == md["airflow/task_id"] == "produce"
        assert md["task/outlet_uri"] == md["airflow/uri"] == "s3://bucket/data.csv"
        assert r.value("read") == {"n": 1, "myNum": 23, "task": "produce", "dag": "tg"}


def test_triggering_events_read_from_either_run_tag():
    with dg.instance_for_test() as instance:
        @dg.asset(key=["up", "ds"])
        def up_ds():
            return dg.MaterializeResult(metadata={"myNum": 5})

        dg.materialize([up_ds], instance=instance)
        sid = instance.fetch_materializations(dg.AssetKey(["up", "ds"]), limit=1).records[0].storage_id
        for tag in ("trigger/asset_events", "airflow/triggering_asset_events"):
            r = f.run([f.py("a", "read_triggering")], instance=instance, tags={tag: json.dumps({"up/ds": [sid]})})
            assert r.value("a") == {"up/ds": [5]}, tag


def _fake_output(md):
    import types

    data = types.SimpleNamespace(metadata=md, output_name="result")
    return types.SimpleNamespace(is_successful_output=True, step_output_data=data)


def test_leaf_state_failure_metadata_has_both_names_and_reads_either():
    import pytest

    class _Inner:
        def __init__(self, events):
            self.events = events

        def execute(self, plan_context, execution_plan):
            yield from self.events

    for md in ({"task/id": "end", "task/state": "upstream_failed"}, {"airflow/task_id": "end", "airflow/state": "upstream_failed"}):
        ex = mod._LeafRunStateExecutor(_Inner([_fake_output(md)]), "tg", ["end"])
        with pytest.raises(dg.Failure) as e:
            list(ex.execute(None, None))
        got = {k: getattr(v, "value", v) for k, v in e.value.metadata.items()}
        assert got["task/leaf_states"] == got["airflow/leaf_states"] == {"end": "upstream_failed"}


def test_legacy_only_step_metadata_is_still_read_by_xcom_pull():
    """A run recorded before the neutral names existed (only `airflow/task_id` / `airflow/xcom`) is still found."""
    import types

    class _Rec:
        def __init__(self, md):
            data = types.SimpleNamespace(metadata={k: dg.MetadataValue.json(v) if isinstance(v, dict) else v for k, v in md.items()})
            self.event_log_entry = types.SimpleNamespace(dagster_event=types.SimpleNamespace(event_specific_data=data))

    class _Inst:
        def get_records_for_run(self, rid, of_type=None):
            return types.SimpleNamespace(records=[_Rec({"airflow/task_id": "t", "airflow/xcom": {"k": 3}})])

    ctx = types.SimpleNamespace(instance=_Inst(), run_id="now")
    assert mod._xcom_from_runs(ctx, "dag", "t", "k", run_id="old") == 3
    assert mod._xcom_from_runs(ctx, "dag", "other", "k", run_id="old") is None


assert base  # imported for its sys.path / loader side effects
