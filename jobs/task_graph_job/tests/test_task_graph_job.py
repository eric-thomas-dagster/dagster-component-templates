"""task_graph_job: load-time validation and run semantics.

Runs use dg.execute_job on a reconstructable job (not execute_in_process, which ignores executor
config) so failures, skips and the trigger-rule executor setting behave as in a deployment. Most
runs pick the in_process executor for speed; one runs the default multiprocess executor.
"""
import importlib.util
import json
import pathlib
import sys

import dagster as dg
import pytest
from pydantic import ValidationError

TESTS_DIR = pathlib.Path(__file__).resolve().parent
COMPONENT = TESTS_DIR.parent / "component.py"
MODULE = "test_task_graph_job"  # this file, importable by name from TESTS_DIR (python steps + rebuilds)
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))


def _load():
    spec = importlib.util.spec_from_file_location("task_graph_job_component_under_test", COMPONENT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()


# ---- callables used by python steps -------------------------------------------------------------


def give(value):
    return value


def add(a, b):
    return int(a) + int(b)


def shout(producer):
    return f"{producer}!".upper()


def with_params(params, prefix=""):
    return f"{prefix}{params['region']}-{params['limit']}"


def collect(**kwargs):
    # **kwargs also gets the Airflow context (as in Airflow); keep params and the step's own arguments
    ctx = set(mod.AIRFLOW_CONTEXT_KEYS) - {"params"}
    return {k: kwargs[k] for k in sorted(kwargs) if k not in ctx}


def boom():
    raise RuntimeError("boom")


class SkipStep(Exception):  # matched by name, as a project's own callable would define it
    pass


def skip_me():
    raise SkipStep("nothing to do")


def flaky(counter, succeed_on):
    path = pathlib.Path(counter)
    n = int(path.read_text(encoding="utf-8")) + 1 if path.exists() else 1
    path.write_text(str(n), encoding="utf-8")
    if n < succeed_on:
        raise RuntimeError(f"attempt {n} fails")
    return n


# ---- helpers ------------------------------------------------------------------------------------


def build_job_from_json(attrs_json):
    return mod.TaskGraphJobComponent(**json.loads(attrs_json)).build_job(str(TESTS_DIR))


class Run:
    def __init__(self, success, events, outputs):
        self.success = success
        self.events = events  # step_key -> [event type values]
        self.outputs = outputs  # step_key -> value of output "result"

    def ran(self, key):
        return "STEP_START" in self.events.get(key, [])

    def status(self, key):
        evs = self.events.get(key, [])
        for t in ("STEP_FAILURE", "STEP_SKIPPED", "STEP_SUCCESS"):
            if t in evs:
                return t
        return None

    def state(self, key):
        """Airflow-ish state in a mixed (trigger-rule) job: the outcome envelope's state."""
        return (self.outputs.get(key) or {}).get("state")


def run(steps, executor="in_process", run_config=None, **attrs):
    attrs = {"job_name": "tg", "steps": steps, **attrs}
    recon = dg.build_reconstructable_job(
        MODULE, "build_job_from_json",
        reconstructable_args=(json.dumps(attrs),),
        reconstructor_working_directory=str(TESTS_DIR),
    )
    rc = {"execution": {"config": {executor: {}}}, **(run_config or {})}
    with dg.instance_for_test() as instance:
        with dg.execute_job(recon, instance=instance, run_config=rc) as result:
            events, outputs = {}, {}
            for e in result.all_events:
                if e.step_key:
                    events.setdefault(e.step_key, []).append(e.event_type_value)
                if e.event_type_value == "STEP_OUTPUT" and e.event_specific_data.step_output_handle.output_name == "result":
                    outputs[e.step_key] = result.output_for_node(e.step_key, "result")
            return Run(result.success, events, outputs)


def py(id, fn, depends_on=None, **extra):
    return {"id": id, "type": "python", "callable_path": f"{MODULE}:{fn}", "depends_on": depends_on or [], **extra}


def cmd(id, command, depends_on=None, **extra):
    return {"id": id, "type": "command", "command": command, "depends_on": depends_on or [], **extra}


def component(steps, **attrs):
    return mod.TaskGraphJobComponent(job_name="tg", steps=steps, **attrs)


# ---- load-time validation -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "steps, match",
    [
        ([cmd("a", "true"), cmd("a", "true")], "duplicate step ids"),
        ([cmd("a", "true", ["nope"])], "unknown step"),
        ([cmd("a", "true", ["b"]), cmd("b", "true", ["a"])], "cycle"),
        ([{"id": "a", "command": "x", "command_file": "f.sh"}], "exactly one of"),
        ([{"id": "a", "type": "command"}], "exactly one of"),
        ([cmd("a", "true", trigger_rule="all_skipped")], "trigger_rule must be one of"),
        ([cmd("a", "true", retry_backoff="random")], "retry_backoff"),
        ([{"id": "a", "type": "python", "callable_path": "no_colon"}], "module.path:function"),
        ([py("a", "give", skip_exit_code=3)], "only apply to command steps"),
        ([cmd("g", "true"), cmd("g.t", "true")], "both a step id and the task group"),
        ([cmd("a.b", "true"), cmd("a__b", "true")], "same Dagster name"),
        ([cmd("a..b", "true")], "empty task-group segment"),
        ([{"id": "a", "command": "true", "bogus": 1}], "bogus"),
    ],
)
def test_load_time_validation(steps, match):
    with pytest.raises(ValidationError, match=match):
        component(steps)


def test_type_is_inferred_and_skip_code_defaults_to_99():
    c = component([{"id": "a", "command": "true"}, {"id": "b", "callable_path": "m:f"}])
    assert [s["type"] for s in c.steps] == ["command", "python"]
    assert c.steps[0]["skip_exit_code"] == 99 and c.steps[1]["skip_exit_code"] is None


def test_executor_setting_only_with_non_default_rules():
    plain = component([cmd("a", "true"), cmd("b", "true", ["a"])]).build_job()
    mixed = component([cmd("a", "true"), cmd("b", "true", ["a"], trigger_rule="all_done")]).build_job()
    assert plain.executor_def is dg.multi_or_in_process_executor
    assert mixed.executor_def is not dg.multi_or_in_process_executor
    # the forced setting, for whichever executor the run selects
    cfg = mixed.executor_def.apply_config_mapping({"config": {"in_process": {}}}).value["config"]
    assert cfg["in_process"]["step_dependency_config"] == {"require_upstream_step_success": False}


def test_schedule_and_job_attributes():
    defs = component([cmd("a", "true")], cron_schedule="0 3 * * *", execution_timezone="America/New_York",
                     default_schedule_status="running", tags={"team": "data"}, description="nightly").build_defs(None)
    (sched,) = defs.schedules
    assert sched.name == "tg_schedule" and sched.cron_schedule == "0 3 * * *"
    assert sched.execution_timezone == "America/New_York"
    assert sched.default_status == dg.DefaultScheduleStatus.RUNNING
    job = defs.resolve_job_def("tg")
    assert job.tags["team"] == "data" and job.description == "nightly"
    assert not component([cmd("a", "true")]).build_defs(None).schedules


def test_decide_table():
    d = mod._decide
    assert d("all_success", {}) == "run"
    assert d("all_success", {"a": "success", "b": "skipped"}) == "skipped"
    assert d("all_success", {"a": "failed", "b": "skipped"}) == "upstream_failed"
    assert d("all_done", {"a": "failed"}) == "run"
    assert d("none_failed", {"a": "skipped", "b": "success"}) == "run"
    assert d("none_failed", {"a": "upstream_failed"}) == "upstream_failed"
    assert d("none_failed_min_one_success", {"a": "skipped"}) == "skipped"
    assert d("one_success", {"a": "failed", "b": "success"}) == "run"
    assert d("one_success", {"a": "skipped", "b": "skipped"}) == "skipped"


# ---- value passing, params, commands ------------------------------------------------------------


def test_value_passing_command_to_command_python_to_python_and_command_to_python():
    r = run([
        cmd("producer", "echo noise; echo 21"),
        cmd("consumer", 'echo "got $UPSTREAM_PRODUCER"', ["producer"]),
        py("a", "give", kwargs={"value": 2}),
        py("b", "give", kwargs={"value": 3}),
        py("total", "add", ["a", "b"]),
        py("loud", "shout", ["producer"]),
    ])
    assert r.success
    assert r.outputs["producer"] == "21"  # last non-empty stdout line
    assert r.outputs["consumer"] == "got 21"
    assert r.outputs["total"] == 5
    assert r.outputs["loud"] == "21!"


def test_python_gets_only_kwargs_its_signature_accepts_and_var_kwargs_gets_all():
    r = run([
        py("a", "give", kwargs={"value": 1}),
        py("x.y", "give", kwargs={"value": 2}),
        py("only_kwargs", "give", ["a"], kwargs={"value": "unchanged"}),  # no param named `a`
        py("everything", "collect", ["a", "x.y"]),
    ], params={"region": "eu"})
    assert r.success
    assert r.outputs["only_kwargs"] == "unchanged"
    assert r.outputs["everything"] == {"a": 1, "params": {"region": "eu"}, "x_y": 2}


def test_params_defaults_and_run_override():
    steps = [
        cmd("c", 'echo "$PARAM_REGION/$PARAM_LIMIT"'),
        py("p", "with_params", kwargs={"prefix": ">"}),
    ]
    r = run(steps, params={"region": "us", "limit": 10})
    assert (r.outputs["c"], r.outputs["p"]) == ("us/10", ">us-10")
    r = run(steps, params={"region": "us", "limit": 10},
            run_config={"resources": {"params": {"config": {"region": "eu"}}}})
    assert (r.outputs["c"], r.outputs["p"]) == ("eu/10", ">eu-10")


def test_command_file_keeps_literal_braces_and_stderr_is_merged(tmp_path):
    script = tmp_path / "step.sh"
    script.write_text('echo "to stdout"\necho "{{ ds }} $MY_VAR" 1>&2\n', encoding="utf-8")
    r = run([{"id": "f", "command_file": str(script).replace("\\", "/"), "env": {"MY_VAR": "v"}}])
    assert r.success and r.outputs["f"] == "{{ ds }} v"


def test_command_runs_in_fresh_temp_dir_unless_cwd_is_set(tmp_path):
    r = run([cmd("tmp", 'touch marker && basename "$PWD"'),
             cmd("here", 'basename "$PWD"', cwd=str(tmp_path).replace("\\", "/"))])
    assert r.success
    assert r.outputs["tmp"].startswith("task_graph_job_")
    assert r.outputs["here"] == tmp_path.name


def test_execution_timeout_kills_the_command():
    r = run([cmd("slow", "sleep 30", execution_timeout_seconds=1)])
    assert not r.success and r.status("slow") == "STEP_FAILURE"


# ---- all_success (default mode: plain Dagster dependencies) -------------------------------------


def test_all_success_failure_upstream_means_downstream_never_runs():
    r = run([py("bad", "boom"), py("ok", "give", kwargs={"value": 1}),
             cmd("after", "echo ran", ["bad", "ok"])])
    assert not r.success
    assert r.status("bad") == "STEP_FAILURE" and r.status("ok") == "STEP_SUCCESS"
    assert not r.ran("after")


def test_all_success_exit_99_skips_downstream_and_logs_skip_state():
    r = run([cmd("gate", "exit 99"), cmd("ok", "echo 1"), cmd("after", "echo ran", ["gate", "ok"]),
             cmd("after_after", "echo ran", ["after"])])
    assert r.success
    assert r.status("gate") == "STEP_SUCCESS" and "gate" not in r.outputs
    assert r.status("after") == "STEP_SKIPPED" and not r.ran("after")
    assert r.status("after_after") == "STEP_SKIPPED"


def test_skip_state_metadata_on_skipped_command():
    recon_attrs = {"job_name": "tg", "steps": [cmd("gate", "exit 99")]}
    job = build_job_from_json(json.dumps(recon_attrs))
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance)
        (out,) = [e for e in result.all_events if e.event_type_value == "STEP_OUTPUT"]
        assert out.event_specific_data.step_output_handle.output_name == "state"
        md = out.event_specific_data.metadata
        assert md["airflow/state"].value == "skipped" and md["exit_code"].value == 99


def test_python_skipstep_skips_downstream():
    r = run([py("gate", "skip_me"), cmd("after", "echo ran", ["gate"])])
    assert r.success and r.status("after") == "STEP_SKIPPED"


def test_nonzero_exit_fails_the_step():
    r = run([cmd("bad", "echo oops; exit 3")])
    assert not r.success and r.status("bad") == "STEP_FAILURE"


# ---- trigger rules (mixed mode) -----------------------------------------------------------------


def test_all_done_runs_after_failure_success_and_skip():
    r = run([py("bad", "boom"), cmd("ok", "echo 1"), cmd("skip", "exit 99"),
             cmd("cleanup", "echo cleaned", ["bad", "ok", "skip"], trigger_rule="all_done")])
    assert not r.success  # the failure still fails the run
    assert r.status("bad") == "STEP_FAILURE"
    assert (r.state("bad"), r.state("ok"), r.state("skip")) == ("failed", "success", "skipped")
    assert r.state("cleanup") == "success" and r.outputs["cleanup"]["value"] == "cleaned"


def test_none_failed_all_succeed_one_skipped_one_failed():
    rule = {"trigger_rule": "none_failed"}
    r = run([cmd("a", "echo a"), cmd("b", "echo b"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert r.state("n") == "success"
    r = run([cmd("a", "echo a"), cmd("b", "exit 99"), cmd("n", 'echo "a=$UPSTREAM_A b=${UPSTREAM_B-unset}"', ["a", "b"], **rule)])
    assert r.success and r.outputs["n"] == {"state": "success", "value": "a=a b=unset"}
    # upstream_failed: no step needs to run after a failure, so the job keeps Dagster's default
    # executor rule and n is never started (as for all_success), and the run fails
    r = run([cmd("a", "echo a"), cmd("b", "exit 1"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert not r.success and not r.ran("n") and r.state("n") is None


def test_none_failed_min_one_success():
    rule = {"trigger_rule": "none_failed_min_one_success"}
    r = run([cmd("a", "echo a"), cmd("b", "exit 99"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert r.state("n") == "success"
    r = run([cmd("a", "exit 99"), cmd("b", "exit 99"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert r.state("n") == "skipped"
    r = run([cmd("a", "echo a"), cmd("b", "exit 1"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert not r.success and not r.ran("n")  # upstream_failed: never started (Dagster's default rule)


def test_one_success():
    rule = {"trigger_rule": "one_success"}
    r = run([cmd("a", "exit 1"), cmd("b", "echo b"), cmd("n", 'echo "$UPSTREAM_B"', ["a", "b"], **rule)])
    assert r.outputs["n"] == {"state": "success", "value": "b"}
    r = run([cmd("a", "exit 1"), cmd("b", "exit 1"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert r.state("n") == "upstream_failed"
    r = run([cmd("a", "exit 99"), cmd("b", "exit 99"), cmd("n", "echo n", ["a", "b"], **rule)])
    assert r.state("n") == "skipped"


def test_all_success_under_trigger_rule_executor_and_state_propagation():
    """With a non-default rule in the job, all_success steps still don't do their work after a
    failed or skipped upstream, and the state flows on (A fails -> B upstream_failed -> C all_done runs)."""
    r = run([
        py("a", "boom"),
        cmd("b", "echo SHOULD_NOT_RUN", ["a"]),
        cmd("c", "echo cleanup", ["b"], trigger_rule="all_done"),
        cmd("s", "exit 99"),
        cmd("t", "echo SHOULD_NOT_RUN", ["s"]),
        cmd("u", "echo u", ["t"], trigger_rule="none_failed"),
    ])
    assert r.state("b") == "upstream_failed" and r.outputs["b"]["value"] is None
    assert r.state("c") == "success"
    assert r.state("t") == "skipped" and r.outputs["t"]["value"] is None
    assert r.state("u") == "success"


def test_skip_propagation_exit_99_all_success_vs_none_failed():
    r = run([cmd("gate", "exit 99"),
             cmd("strict", "echo SHOULD_NOT_RUN", ["gate"]),
             cmd("lenient", "echo ran", ["gate"], trigger_rule="none_failed")])
    assert r.success
    assert r.state("strict") == "skipped" and r.outputs["lenient"]["value"] == "ran"


def test_python_value_reaches_all_done_step():
    r = run([py("a", "give", kwargs={"value": 7}), py("b", "boom"),
             py("c", "collect", ["a", "b"], trigger_rule="all_done")])
    assert r.outputs["c"]["value"] == {"a": 7, "b": None, "params": {}}


# ---- retries ------------------------------------------------------------------------------------


def test_retries_then_success(tmp_path):
    counter = str(tmp_path / "n")
    r = run([py("f", "flaky", kwargs={"counter": counter, "succeed_on": 3}, retries=2, retry_delay_seconds=0)])
    assert r.success and r.outputs["f"] == 3


def test_retries_exhausted_in_mixed_mode_reports_failed_once(tmp_path):
    counter = str(tmp_path / "n")
    r = run([py("f", "flaky", kwargs={"counter": counter, "succeed_on": 99}, retries=1, retry_delay_seconds=0),
             cmd("after", "echo after", ["f"], trigger_rule="all_done")])
    assert pathlib.Path(counter).read_text(encoding="utf-8") == "2"
    assert r.events["f"].count("STEP_OUTPUT") == 1 and r.state("f") == "failed"
    assert r.state("after") == "success"


def test_retry_policy_matches_python_callable_job_semantics():
    job = component([py("f", "give", retries=3, retry_delay_seconds=5, retry_backoff="exponential")]).build_job()
    policy = job.graph.node_named("f").definition.retry_policy
    assert (policy.max_retries, policy.delay, policy.backoff) == (3, 5, dg.Backoff.EXPONENTIAL)
    job = component([py("f", "give", retries=1)]).build_job()
    policy = job.graph.node_named("f").definition.retry_policy
    assert (policy.delay, policy.backoff) == (1, None)


# ---- task groups ----------------------------------------------------------------------------------


def test_task_groups_are_nested_graphs_with_step_keys_equal_to_ids():
    steps = [
        cmd("start", "echo s"),
        cmd("group1.task1", 'echo "g1t1<$UPSTREAM_START>"', ["start"]),
        cmd("group1.task2", 'echo "g1t2<$UPSTREAM_GROUP1_TASK1>"', ["group1.task1"]),
        cmd("group2.sub.task1", 'echo "g2<$UPSTREAM_GROUP1_TASK2>"', ["group1.task2"]),
        cmd("end", 'echo "end<$UPSTREAM_GROUP2_SUB_TASK1>"', ["group2.sub.task1", "start"]),
    ]
    c = component(steps)
    assert c.task_groups_nested()
    job = c.build_job()
    assert isinstance(job.graph.node_named("group1").definition, dg.GraphDefinition)
    r = run(steps)
    assert r.success
    assert {"start", "group1.task1", "group1.task2", "group2.sub.task1", "end"} <= set(r.outputs)
    assert r.outputs["end"] == "end<g2<g1t2<g1t1<s>>>>"


def test_task_groups_with_trigger_rules():
    r = run([cmd("g.a", "exit 1"), cmd("g.b", "echo b"),
             cmd("after", "echo after", ["g.a", "g.b"], trigger_rule="all_done")])
    assert r.state("g.a") == "failed" and r.state("after") == "success"


def test_group_cycle_falls_back_to_flat_names():
    steps = [cmd("g1.a", "echo a"), cmd("g2.b", "echo b", ["g1.a"]), cmd("g1.c", 'echo "$UPSTREAM_G2_B"', ["g2.b"])]
    c = component(steps)
    assert not c.task_groups_nested()
    job = c.build_job()
    assert job.graph.node_named("g1__c").definition.tags["airflow/task_id"] == "g1.c"
    r = run(steps)
    assert r.outputs["g1__c"] == "b"


# ---- the real default executor --------------------------------------------------------------------


def test_trigger_rules_on_default_multiprocess_executor():
    r = run([py("bad", "boom"), py("ok", "give", kwargs={"value": 4}),
             py("c", "collect", ["bad", "ok"], trigger_rule="all_done"),
             cmd("strict", "echo SHOULD_NOT_RUN", ["bad"])], executor="multiprocess")
    assert r.state("c") == "success" and r.outputs["c"]["value"] == {"bad": None, "ok": 4, "params": {}}
    assert r.state("strict") == "upstream_failed"
