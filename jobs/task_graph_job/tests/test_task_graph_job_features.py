"""task_graph_job: branching, named inputs, multiple outputs, run-time templating, callbacks.

Same approach as test_task_graph_job.py: real runs of a reconstructable job via dg.execute_job, so
the trigger-rule executor setting (and the job-level callback executor) are in effect.
"""
import json
import pathlib
import subprocess
import sys

import dagster as dg
import pytest
from pydantic import ValidationError

TESTS_DIR = pathlib.Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import test_task_graph_job as base  # noqa: E402  (component loader + build_job_from_json)

mod = base.mod
HERE = "test_task_graph_job_features"


# ---- callables ----------------------------------------------------------------------------------


def give(value):
    return value


def pick(params, which="pick"):
    return params.get(which)


def collect(**kwargs):
    # **kwargs also gets the Airflow context (as in Airflow); keep params and the step's own arguments
    ctx = set(mod.AIRFLOW_CONTEXT_KEYS) - {"params"}
    return {k: kwargs[k] for k in sorted(kwargs) if k not in ctx}


def stats():
    return {"total": 10, "count": 4, "extra": "x"}


def ratio(total, count):
    return total / count


def not_a_dict():
    return [1, 2]


def pusher(ti):
    # direct_deferrable: execute_complete returns "tomato" and pushes "apple" under its own key
    ti.xcom_push(key="message_from_the_trigger", value="apple")
    return "tomato"


def push_and_dict(task_instance):
    task_instance.xcom_push("pushed", 1)
    return {"returned": 2, "pushed": 3}   # the returned dict's keys win, as in Airflow


def pull_pushed(ti, **_inputs):
    return ti.xcom_pull(task_ids="p", key="message_from_the_trigger")



def produce_with_extra(outlet_events):
    outlet_events["s3://bucket/data.csv"].extra = {"myNum": 23, "rows": [1, 2]}
    return "made"


def read_inlet(inlet_events):
    events = inlet_events["s3://bucket/data.csv"]
    last = events[-1]
    return {"n": len(events), "myNum": last.extra["myNum"], "task": last.source_task_id, "dag": last.source_dag_id}


def read_inlet_by_key(**context):
    events = context["inlet_events"]["never/made"]
    return len(events)


def read_triggering(**context):
    trig = context["triggering_dataset_events"]
    return {str(a.uri): [e.extra.get("myNum") for e in evs] for a, evs in trig.items()}


def push_count(ti):
    ti.xcom_push(key="number_of_people", value=7)
    return {"names": ["a", "b"]}


def pull_other_dag(ti):
    return {
        "pushed": ti.xcom_pull(dag_id="producer", task_ids="get_astronauts", key="number_of_people", include_prior_dates=True),
        "ret": ti.xcom_pull(dag_id="producer", task_ids="get_astronauts"),
        "missing": ti.xcom_pull(dag_id="producer", task_ids="nope", include_prior_dates=True),
    }


def pull_prior_same_dag(ti):
    return ti.xcom_pull(task_ids="get_astronauts", key="number_of_people", include_prior_dates=True)


def context_keys(**context):
    return sorted(k for k in ("ti", "ds", "dag_run", "inlet_events", "outlet_events", "triggering_asset_events", "params") if k in context)


def named_context(ds, ti, params):
    return [type(ds).__name__, ti.task_id, params]


def double(x, add=0):
    return x * 2 + add


def tag_pair(letter, number):
    return f"{letter}{number}"


def skip_odd(x):
    if x % 2:
        raise base.SkipStep("odd")
    return x


def make_list():
    return [1, 2, 3]

def boom():
    raise RuntimeError("boom")


def flaky(counter, succeed_on):
    path = pathlib.Path(counter)
    n = int(path.read_text(encoding="utf-8")) + 1 if path.exists() else 1
    path.write_text(str(n), encoding="utf-8")
    if n < succeed_on:
        raise RuntimeError(f"attempt {n} fails")
    return n


def _log(ctx, kind):
    ti = ctx["ti"]
    line = f"{kind}:{ti.task_id}:{ti.state}:{ti.try_number}:{type(ctx.get('exception')).__name__}"
    with open(ctx["params"]["cb_log"], "a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def cb_execute(ctx):
    _log(ctx, "execute")


def cb_success(ctx):
    _log(ctx, "success")


def cb_failure(ctx):
    _log(ctx, "failure")


def cb_retry(ctx):
    _log(ctx, "retry")


def cb_raises(ctx):
    raise ValueError("callback bug")


def dag_cb(ctx):
    with open(ctx["params"]["cb_log"], "a", encoding="utf-8") as fh:
        fh.write(f"dag:{ctx['dag_id']}:{ctx['dag_run'].state}:{','.join(ctx['failed_tasks'])}:{ctx['run_id'] == ctx['dag_run'].run_id}\n")


def dag_cb_ti(ctx):
    with open(ctx["params"]["cb_log"], "a", encoding="utf-8") as fh:
        states = ",".join(f"{k}={v.state}" for k, v in ctx["task_instances"].items())
        fh.write(f"ti:{ctx['ti'].task_id}:{ctx['ti'].state}:{ctx['task_instance'] is ctx['ti']}:{states}\n")


# ---- helpers ------------------------------------------------------------------------------------


class Run:
    def __init__(self, success, events, outputs, metadata):
        self.success = success
        self.events = events  # step_key -> [event types]
        self.outputs = outputs  # (step_key, output name) -> value
        self.metadata = metadata  # (step_key, output name) -> {key: value}

    def status(self, key):
        evs = self.events.get(key, [])
        for t in ("STEP_FAILURE", "STEP_SKIPPED", "STEP_SUCCESS"):
            if t in evs:
                return t
        return None

    def ran(self, key):
        return "STEP_START" in self.events.get(key, [])

    def value(self, key, output="result"):
        return self.outputs.get((key, output))

    def airflow_state(self, key):
        """Dagster-skipped -> 'skipped'; otherwise the state the step recorded."""
        if self.status(key) == "STEP_SKIPPED":
            return "skipped"
        if self.status(key) == "STEP_FAILURE" and (key, "result") not in self.metadata:
            return "failed"
        md = self.metadata.get((key, "result")) or self.metadata.get((key, "state")) or {}
        return md.get("airflow/state")


def run(steps, executor="in_process", run_config=None, instance=None, tags=None, **attrs):
    if instance is None:
        with dg.instance_for_test() as inst:
            return run(steps, executor, run_config, inst, tags, **attrs)
    attrs = {"job_name": "tg", "steps": steps, **attrs}
    recon = dg.build_reconstructable_job(
        base.MODULE, "build_job_from_json",
        reconstructable_args=(json.dumps(attrs),),
        reconstructor_working_directory=str(TESTS_DIR),
    )
    rc = {"execution": {"config": {executor: {}}}, **(run_config or {})}
    with dg.execute_job(recon, instance=instance, run_config=rc, tags=tags) as result:
        events, outputs, metadata = {}, {}, {}
        for e in result.all_events:
            if e.step_key:
                events.setdefault(e.step_key, []).append(e.event_type_value)
            if e.event_type_value == "STEP_OUTPUT":
                name = e.event_specific_data.step_output_handle.output_name
                metadata[(e.step_key, name)] = {k: v.value for k, v in e.event_specific_data.metadata.items()}
                if name != "state":
                    outputs[(e.step_key, name)] = result.output_for_node(e.step_key, name)
        return Run(result.success, events, outputs, metadata)


def py(id, fn, depends_on=None, **extra):
    return {"id": id, "type": "python", "callable_path": f"{HERE}:{fn}", "depends_on": depends_on or [], **extra}


def cmd(id, command, depends_on=None, **extra):
    return {"id": id, "type": "command", "command": command, "depends_on": depends_on or [], **extra}


def component(steps, **attrs):
    return mod.TaskGraphJobComponent(job_name="tg", steps=steps, **attrs)


# ---- branching ----------------------------------------------------------------------------------

NFMOS = {"trigger_rule": "none_failed_min_one_success"}


def nested_branch_steps():
    """Airflow's example_nested_branch_dag shape:
    branch_1 -> [true_1, false_1]; true_1 -> join_1; false_1 -> branch_2 -> [true_2, false_2] -> join_2 -> join_1
    """
    return [
        py("branch_1", "pick", branch=True, kwargs={"which": "pick1"}),
        py("true_1", "give", ["branch_1"], kwargs={"value": "t1"}),
        py("false_1", "give", ["branch_1"], kwargs={"value": "f1"}),
        py("branch_2", "pick", ["false_1"], branch=True, kwargs={"which": "pick2"}),
        py("true_2", "give", ["branch_2"], kwargs={"value": "t2"}),
        py("false_2", "give", ["branch_2"], kwargs={"value": "f2"}),
        py("join_2", "give", ["true_2", "false_2"], kwargs={"value": "j2"}, **NFMOS),
        py("join_1", "give", ["true_1", "join_2"], kwargs={"value": "j1"}, **NFMOS),
    ]


ALL = ["branch_1", "true_1", "false_1", "branch_2", "true_2", "false_2", "join_2", "join_1"]


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_nested_branch_follow_true_1(executor):
    r = run(nested_branch_steps(), executor=executor, params={"pick1": "true_1", "pick2": "true_2"})
    assert r.success
    assert {k: r.status(k) for k in ALL} == {
        "branch_1": "STEP_SUCCESS", "true_1": "STEP_SUCCESS",
        "false_1": "STEP_SKIPPED", "branch_2": "STEP_SKIPPED",
        "true_2": "STEP_SKIPPED", "false_2": "STEP_SKIPPED",
        "join_2": "STEP_SKIPPED",  # every upstream skipped
        "join_1": "STEP_SUCCESS",  # true_1 ran
    }
    assert not any(r.ran(k) for k in ("false_1", "branch_2", "true_2", "false_2", "join_2"))
    assert r.metadata[("branch_1", "result")]["airflow/followed"] == ["true_1"]
    assert r.value("branch_1") == {"state": "success", "value": "true_1"}   # what the callable returned, as Airflow's XCom
    assert r.airflow_state("join_1") == "success"


@pytest.mark.parametrize("pick2", ["true_2", "false_2"])
def test_nested_branch_follow_false_1(pick2):
    r = run(nested_branch_steps(), params={"pick1": "false_1", "pick2": pick2})
    other = "false_2" if pick2 == "true_2" else "true_2"
    assert r.success
    assert {k: r.status(k) for k in ALL} == {
        "branch_1": "STEP_SUCCESS", "true_1": "STEP_SKIPPED",
        "false_1": "STEP_SUCCESS", "branch_2": "STEP_SUCCESS",
        pick2: "STEP_SUCCESS", other: "STEP_SKIPPED",
        "join_2": "STEP_SUCCESS", "join_1": "STEP_SUCCESS",
    }
    assert r.metadata[("branch_2", "result")]["airflow/followed"] == [pick2]
    assert r.value("join_1")["value"] == "j1" and r.airflow_state("join_2") == "success"


def test_branch_in_plain_job_bare_ids_lists_none_and_value():
    steps = [
        py("g.br", "pick", branch=True),
        py("g.a", "give", ["g.br"], kwargs={"value": "a"}),
        py("g.b", "collect", ["g.br"]),
        py("after_b", "give", ["g.b"], kwargs={"value": "ab"}),
    ]
    r = run(steps, params={"pick": "a"})  # bare id inside the same group
    assert r.success
    assert r.status("g.a") == "STEP_SUCCESS"
    assert r.status("g.b") == "STEP_SKIPPED" and r.status("after_b") == "STEP_SKIPPED"
    assert r.metadata[("g.br", "result")]["airflow/followed"] == ["g.a"]

    r = run(steps, params={"pick": ["g.a", "b"]})  # a list, full and bare ids
    assert r.status("g.a") == r.status("g.b") == r.status("after_b") == "STEP_SUCCESS"
    assert r.value("g.b")["g_br"] == ["g.a", "b"]  # the branch's value is what the callable returned
    assert r.metadata[("g.br", "result")]["airflow/followed"] == ["g.a", "g.b"]

    r = run(steps, params={"pick": None})  # None: follow nothing
    assert r.success and r.status("g.a") == r.status("g.b") == "STEP_SKIPPED"


def test_branch_returning_a_non_child_fails_clearly():
    r = run([py("br", "pick", branch=True), py("a", "give", ["br"], kwargs={"value": 1}),
             py("other", "give", kwargs={"value": 2})], params={"pick": "other"})
    assert not r.success and r.status("br") == "STEP_FAILURE" and not r.ran("a")


def test_branch_failure_message():
    job = component([py("br", "pick", branch=True), py("a", "give", ["br"], kwargs={"value": 1})],
                    params={"pick": "zzz"}).build_job()
    result = job.execute_in_process(raise_on_error=False)
    (failure,) = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    msg = failure.event_specific_data.error.message
    assert "returned 'zzz', which is not one of its direct downstream steps ['a']" in msg


def test_all_done_and_none_failed_still_run_when_their_branch_path_was_not_followed():
    r = run([
        py("br", "pick", branch=True),
        py("a", "give", ["br"], kwargs={"value": "a"}),
        py("b", "give", ["br"], kwargs={"value": "b"}),
        py("a2", "give", ["a"], kwargs={"value": "a2"}),
        py("cleanup", "collect", ["a2"], trigger_rule="all_done"),
        py("lenient", "collect", ["a2", "b"], trigger_rule="none_failed"),
        py("strict", "collect", ["a2", "b"]),
    ], params={"pick": "b"})
    assert r.success
    assert r.status("a") == r.status("a2") == "STEP_SKIPPED"
    assert r.status("cleanup") == "STEP_SUCCESS" and r.value("cleanup")["value"] == {"a2": None, "params": {"pick": "b"}}
    assert r.value("lenient")["value"]["b"] == "b" and r.value("lenient")["value"]["a2"] is None
    assert r.status("strict") == "STEP_SKIPPED"


def test_branch_child_with_trigger_rule_and_another_upstream():
    """join depends on the branch directly and on a step the branch skipped: Airflow runs it."""
    r = run([
        py("br", "pick", branch=True),
        py("a", "give", ["br"], kwargs={"value": "a"}),
        py("join", "collect", ["br", "a"], **NFMOS),
    ], params={"pick": "join"})
    assert r.success and r.status("a") == "STEP_SKIPPED"
    assert r.value("join")["value"] == {"a": None, "br": "join", "params": {"pick": "join"}}


def test_branch_across_task_groups_stays_nested():
    steps = [
        py("g.br", "pick", branch=True),
        py("g.a", "give", ["g.br"], kwargs={"value": "a"}),
        py("h.b", "give", ["g.br"], kwargs={"value": "b"}),
        py("h.c", "give", ["h.b"], kwargs={"value": "c"}),
    ]
    assert component(steps).task_groups_nested()
    r = run(steps, params={"pick": "h.b"})
    assert r.status("g.a") == "STEP_SKIPPED" and r.status("h.c") == "STEP_SUCCESS"


def test_fan_in_across_groups_falls_back_to_flat():
    steps = [
        py("br", "pick", branch=True),
        py("g.a", "give", ["br"], kwargs={"value": "a"}),
        py("g.b", "give", ["br"], kwargs={"value": "b"}),
        py("join", "collect", ["g.a", "g.b"], **NFMOS),
    ]
    assert not component(steps).task_groups_nested()
    r = run(steps, params={"pick": "g.b"})
    assert r.status("g__a") == "STEP_SKIPPED" and r.value("join")["value"]["g_b"] == "b"


# ---- the private readiness hook: only for branch fan-in + a failure-tolerant step ----------------


def _all_done_below_branch_steps():
    """A fan-in join below a branch AND a step that must run after a failure (all_done)."""
    return [
        py("br", "pick", branch=True),
        py("a", "give", ["br"], kwargs={"value": "a"}),
        py("b", "give", ["br"], kwargs={"value": "b"}),
        py("join", "collect", ["a", "b"], **NFMOS),
        py("cleanup", "collect", ["join"], trigger_rule="all_done"),
    ]


def test_failure_tolerant_steps():
    steps = [py("a", "give", kwargs={"value": 1}), py("b", "give", kwargs={"value": 2}),
             py("one_up", "collect", ["a"], trigger_rule="one_success"),
             py("two_up", "collect", ["a", "b"], trigger_rule="one_success"),
             py("nf", "collect", ["a", "b"], trigger_rule="none_failed"),
             py("nfmos", "collect", ["a", "b"], **NFMOS),
             py("done", "collect", ["a"], trigger_rule="all_done")]
    assert component(steps).failure_tolerant_steps() == ["two_up", "done"]
    assert component(nested_branch_steps()).failure_tolerant_steps() == []


def test_branch_job_with_only_none_failed_min_one_success_joins_uses_public_dagster_only():
    """example_nested_branch_dag: default executor rule, no fan-in tag, and (in a fresh process, after
    building and running every branch choice) ActiveExecution is untouched."""
    script = f"""
import sys
sys.path.insert(0, {str(TESTS_DIR)!r})
import dagster as dg
from dagster._core.execution.plan.active import ActiveExecution
import test_task_graph_job_features as f

original = ActiveExecution._all_upstream_outputs_produced
job = f.component(f.nested_branch_steps()).build_job()
assert job.executor_def is dg.multi_or_in_process_executor, job.executor_def
assert f.mod.FAN_IN_TAG not in job.graph.node_named("join_1").definition.tags
expected = {{
    ("true_1", "true_2"): ("success", "skipped"),
    ("false_1", "true_2"): ("success", "success"),
    ("false_1", "false_2"): ("success", "success"),
}}
for (p1, p2), (j1, j2) in expected.items():
    r = f.run(f.nested_branch_steps(), params={{"pick1": p1, "pick2": p2}})
    assert r.success, (p1, p2)
    assert (r.airflow_state("join_1"), r.airflow_state("join_2")) == (j1, j2), (p1, p2)
assert ActiveExecution._all_upstream_outputs_produced is original
assert not f.mod._fan_in_hook_installed()
print("PUBLIC_ONLY_OK")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, encoding="utf-8",
                          cwd=str(TESTS_DIR), timeout=600)
    assert proc.returncode == 0 and "PUBLIC_ONLY_OK" in proc.stdout, proc.stdout[-3000:] + proc.stderr[-3000:]


def test_branch_join_after_a_failure_with_none_failed_min_one_success_is_upstream_failed():
    """Under the default executor rule a fan-in join with a failed upstream is never started."""
    steps = [
        py("br", "pick", branch=True),
        py("a", "boom", ["br"]),
        py("b", "give", ["br"], kwargs={"value": "b"}),
        py("join", "collect", ["a", "b"], **NFMOS),
    ]
    r = run(steps, params={"pick": ["a", "b"]})
    assert not r.success and r.status("a") == "STEP_FAILURE" and not r.ran("join")
    r = run(steps, params={"pick": "b"})  # the failing path not followed: join runs
    assert r.success and r.status("a") == "STEP_SKIPPED" and r.value("join")["value"]["b"] == "b"


def test_branch_fan_in_plus_all_done_installs_the_hook_and_runs():
    job = component(_all_done_below_branch_steps()).build_job()
    assert mod._fan_in_hook_installed()
    # join and cleanup (all_done below the branch) take fan-in inputs; the others aren't tagged
    assert job.graph.node_named("join").definition.tags[mod.FAN_IN_TAG] == "true"
    assert job.graph.node_named("cleanup").definition.tags[mod.FAN_IN_TAG] == "true"
    assert mod.FAN_IN_TAG not in job.graph.node_named("a").definition.tags
    r = run(_all_done_below_branch_steps(), params={"pick": "b"})
    assert r.success and r.status("a") == "STEP_SKIPPED"
    assert r.value("join")["value"]["b"] == "b" and r.airflow_state("cleanup") == "success"


@pytest.mark.parametrize("breakage", ["signature", "missing"])
def test_hook_guard_fails_only_that_job_with_a_clear_error(monkeypatch, breakage):
    from dagster._core.execution.plan.active import ActiveExecution

    if breakage == "signature":
        monkeypatch.setattr(ActiveExecution, "_all_upstream_outputs_produced",
                            lambda self, step_key, extra: True)
        match = "has parameters"
    else:
        monkeypatch.delattr(ActiveExecution, "_all_upstream_outputs_produced")
        match = "is missing"
    with pytest.raises(RuntimeError, match=match) as err:
        component(_all_done_below_branch_steps()).build_job()
    msg = str(err.value)
    assert "'tg'" in msg and "fan-in step(s) ['join', 'cleanup']" in msg and "(['cleanup']: all_done" in msg
    assert f"Dagster {dg.__version__}" in msg
    assert not mod._fan_in_hook_installed()
    # jobs without that combination don't need the hook and still build
    component(nested_branch_steps()).build_job()
    component([py("bad", "boom"), py("after", "collect", ["bad"], trigger_rule="all_done")]).build_job()


# ---- inputs -------------------------------------------------------------------------------------


def test_inputs_map_upstreams_to_parameter_names():
    r = run([
        py("producer", "give", kwargs={"value": 21}),
        py("other", "give", kwargs={"value": 1}),
        py("consumer", "give", ["other"], inputs={"value": "producer"}),  # producer added as a dependency
        py("only_mapped", "collect", ["producer", "other"], inputs={"data": "producer"}),
        py("listed", "collect", ["producer", "other"], inputs=["producer"]),
        cmd("shell", 'echo "$UPSTREAM_VALUE/$UPSTREAM_PRODUCER"', inputs={"value": "producer"}),
    ])
    assert r.success
    assert r.value("consumer") == 21
    assert r.value("only_mapped") == {"data": 21, "params": {}}
    assert r.value("listed") == {"params": {}, "producer": 21}
    assert r.value("shell") == "21/21"


# ---- multiple outputs ---------------------------------------------------------------------------


def test_outputs_are_dagster_outputs_and_feed_inputs():
    r = run([
        py("s", "stats", outputs=["total", "count"]),
        py("r", "ratio", inputs={"total": "s.total", "count": "s.count"}),
        py("m", "stats", multiple_outputs=True),
        py("whole", "give", inputs={"value": "m"}),
        py("one", "give", inputs={"value": "m.extra"}),
        cmd("c", """echo '{"a": 1, "b": "two"}'""", outputs="a, b"),
        py("from_cmd", "give", inputs={"value": "c.b"}),
    ])
    assert r.success
    assert r.value("s", "total") == 10 and r.value("s", "count") == 4
    assert r.value("s") == {"total": 10, "count": 4, "extra": "x"}
    assert r.value("r") == 2.5
    assert r.value("m", "extra") == "x" and ("m", "total") not in r.outputs  # only referenced keys
    assert r.value("whole") == {"total": 10, "count": 4, "extra": "x"} and r.value("one") == "x"
    assert r.value("c") == {"a": 1, "b": "two"} and r.value("from_cmd") == "two"


def test_command_inputs_are_exported_under_their_own_name_too():
    # example_bash_operator: Airflow passes two keyed XComs to a BashOperator as env={"DAG_FOLDER": ..., "FILE_COUNT": ...}
    r = run([
        cmd("describe", """printf '{"dag_folder": "/x/dags", "file_count": 2}\\n'""", multiple_outputs=True),
        cmd("show", 'echo "found $FILE_COUNT under $DAG_FOLDER ($UPSTREAM_DAG_FOLDER)"',
            inputs={"DAG_FOLDER": "describe.dag_folder", "FILE_COUNT": "describe.file_count"}),
    ])
    assert r.success
    assert r.value("show") == "found 2 under /x/dags (/x/dags)"


def test_env_is_rendered_with_render_template_only():
    r = run([
        py("up", "give", kwargs={"value": "upval"}),
        cmd("t", 'echo "$DAY|$UP|$PLAIN"', ["up"], render_template=True,
            env={"DAY": "{{ ds_nodash }}", "UP": "{{ ti.xcom_pull(task_ids='up') }}", "PLAIN": "p"}),
        cmd("n", 'echo "$DAY"', env={"DAY": "{{ ds }}"}),
    ], params={"logical_date": "2024-03-01"})
    assert r.success
    assert r.value("t") == "20240301|upval|p"
    assert r.value("n") == "{{ ds }}"


def test_outputs_in_trigger_rule_job():
    r = run([
        py("s", "stats", outputs=["total", "count"]),
        py("bad", "boom"),
        py("r", "ratio", ["bad"], inputs={"total": "s.total", "count": "s.count"}, trigger_rule="all_done"),
    ])
    assert r.value("s", "total") == {"state": "success", "value": 10}
    assert r.value("r") == {"state": "success", "value": 2.5}


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_ti_xcom_push_in_a_python_step_becomes_an_output(executor):
    r = run([
        py("p", "pusher", outputs=["message_from_the_trigger"]),
        py("d", "collect", inputs={"msg": "p.message_from_the_trigger", "ret": "p"}),
        py("pulled", "pull_pushed", inputs={"m": "p.message_from_the_trigger"}),   # xcom_pull reads a wired key
        py("both", "push_and_dict", outputs=["returned", "pushed"]),
        py("no_outputs", "pusher"),               # nothing declared: recorded as metadata only
    ], executor=executor)
    assert r.success
    assert r.value("p") == "tomato" and r.value("p", "message_from_the_trigger") == "apple"
    assert r.value("d") == {"msg": "apple", "ret": "tomato", "params": {}}
    assert r.value("pulled") == "apple"
    assert r.value("both", "returned") == 2 and r.value("both", "pushed") == 3
    assert r.value("no_outputs") == "tomato"
    assert r.metadata[("no_outputs", "result")]["airflow/xcom_pushed"] == {"message_from_the_trigger": "'apple'"}   # a preview, like `value`


def test_outputs_need_a_dict():
    r = run([py("s", "not_a_dict", outputs=["a"])])
    assert not r.success and r.status("s") == "STEP_FAILURE"


@pytest.mark.parametrize(
    "steps, match",
    [
        ([py("a", "give"), py("b", "give", inputs={"value": "nope"})], "unknown upstream"),
        ([py("a", "give"), py("b", "give", inputs={"value": "a.k"})], "declares no `outputs`"),
        ([py("a", "stats", outputs=["total"]), py("b", "give", inputs={"value": "a.count"})], "not in step"),
        ([py("a", "give", outputs=["result"])], "not one of"),
        ([py("a", "give", inputs={"not valid": "a"})], "not a valid parameter name"),
        ([cmd("a", "echo a", branch=True)], "`branch` is for python steps"),
        ([py("a", "give", branch=True, outputs=["x"])], "branch step can't have"),
        ([py("a", "give", airflow_context_env=True)], "only apply to command steps"),
        ([py("a", "give", on_success_callback="nodots")], "dotted path"),
    ],
)
def test_new_fields_validated_at_load(steps, match):
    with pytest.raises(ValidationError, match=match):
        component(steps)


# ---- run-time templating ------------------------------------------------------------------------


def test_render_template_command(monkeypatch):
    monkeypatch.setenv("AIRFLOW_VAR_BUCKET", "my-bucket")
    template = (
        'echo "{{ ds }}|{{ ds_nodash }}|{{ ts }}|{{ params.region }}|{{ dag }}|{{ task }}|'
        "{{ task_instance_key_str }}|{{ macros.ds_add(ds, 5) }}|"
        "{{ macros.ds_format(ds, '%Y-%m-%d', '%d/%m/%Y') }}|{{ ti.xcom_pull(task_ids='up') }}|"
        "{{ var.value.bucket }}|{{ run_id == dag_run.run_id }}\""
    )
    r = run([
        py("up", "give", kwargs={"value": "upval"}),
        cmd("t", template, ["up"], render_template=True),
        cmd("ctx", 'echo "$AIRFLOW_CTX_DAG_ID $AIRFLOW_CTX_TASK_ID $AIRFLOW_CTX_LOGICAL_DATE $AIRFLOW_CTX_TRY_NUMBER ${#AIRFLOW_CTX_DAG_RUN_ID}"',
            airflow_context_env=True),
        cmd("raw", "echo '{{ ds }}'"),  # not rendered without render_template
    ], params={"region": "eu", "logical_date": "2024-03-01"})
    assert r.success
    assert r.value("t") == (
        "2024-03-01|20240301|2024-03-01T00:00:00+00:00|eu|tg|t|tg__t__20240301|2024-03-06|01/03/2024|upval|my-bucket|True"
    )
    assert r.value("ctx") == "tg ctx 2024-03-01T00:00:00+00:00 1 36"
    assert r.value("raw") == "{{ ds }}"


def test_render_template_defaults_to_run_start_and_python_kwargs():
    r = run([py("p", "collect", kwargs={"day": "{{ ds }}", "nested": ["{{ task.task_id }}"], "n": 3},
                render_template=True)])
    import datetime

    assert r.success
    day = r.value("p")["day"]
    assert abs((datetime.date.fromisoformat(day) - datetime.datetime.now(datetime.timezone.utc).date()).days) <= 1
    assert r.value("p")["nested"] == ["p"] and r.value("p")["n"] == 3


def test_render_template_undefined_fails_the_step():
    r = run([cmd("t", "echo {{ nope }}", render_template=True)])
    assert not r.success and r.status("t") == "STEP_FAILURE"


def test_raw_block_keeps_braces_through_component_yaml_loading(tmp_path, monkeypatch):
    """Dagster renders {{ }} in component YAML at load; {% raw %} hands the template to run time."""
    import yaml
    from dagster.components.testing import create_defs_folder_sandbox

    sys.modules["_tgj_under_test"] = mod
    (tmp_path / "tgj_shim.py").write_text(
        "import sys\nTaskGraphJobComponent = sys.modules['_tgj_under_test'].TaskGraphJobComponent\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    attrs = {
        "job_name": "raw_job",
        "params": {"logical_date": "2024-03-01"},
        "steps": [{"id": "t", "command": "{% raw %}echo {{ ds_nodash }}{% endraw %}", "render_template": True}],
    }
    with create_defs_folder_sandbox() as sb:
        d = sb.defs_folder_path / "tgj"
        d.mkdir()
        (d / "defs.yaml").write_text(yaml.safe_dump({"type": "tgj_shim.TaskGraphJobComponent", "attributes": attrs}),
                                     encoding="utf-8")
        with sb.load_component_and_build_defs(defs_path=d) as (c, defs):
            assert c.steps[0]["command"] == "echo {{ ds_nodash }}"
            result = defs.resolve_job_def("raw_job").execute_in_process()
            assert result.output_for_node("t") == "20240301"


# ---- callbacks ----------------------------------------------------------------------------------

CBS = {
    "on_execute_callback": f"{HERE}.cb_execute",
    "on_success_callback": [f"{HERE}:cb_raises", f"{HERE}.cb_success"],  # a raising one is ignored
    "on_failure_callback": f"{HERE}.cb_failure",
    "on_retry_callback": f"{HERE}.cb_retry",
}


def test_step_callbacks_success_retry_failure(tmp_path):
    log = tmp_path / "cb.log"
    r = run([
        py("ok", "give", kwargs={"value": 1}, **CBS),
        py("flaky", "flaky", kwargs={"counter": str(tmp_path / "n1"), "succeed_on": 2},
           retries=1, retry_delay_seconds=0, **CBS),
        py("dead", "flaky", kwargs={"counter": str(tmp_path / "n2"), "succeed_on": 99},
           retries=1, retry_delay_seconds=0, **CBS),
    ], params={"cb_log": str(log)})
    assert not r.success
    assert r.status("ok") == "STEP_SUCCESS" and r.status("flaky") == "STEP_SUCCESS"
    lines = log.read_text(encoding="utf-8").splitlines()

    def of(task):
        return [ln for ln in lines if ln.split(":")[1] == task]

    assert of("ok") == ["execute:ok:running:1:NoneType", "success:ok:success:1:NoneType"]
    assert of("flaky") == [
        "execute:flaky:running:1:NoneType", "retry:flaky:up_for_retry:1:RuntimeError",
        "execute:flaky:running:2:NoneType", "success:flaky:success:2:NoneType",
    ]
    assert of("dead") == [
        "execute:dead:running:1:NoneType", "retry:dead:up_for_retry:1:RuntimeError",
        "execute:dead:running:2:NoneType", "failure:dead:failed:2:RuntimeError",
    ]


def test_step_callbacks_in_trigger_rule_job(tmp_path):
    log = tmp_path / "cb.log"
    r = run([py("bad", "boom", **CBS), cmd("after", "echo after", ["bad"], trigger_rule="all_done", **CBS)],
            params={"cb_log": str(log)})
    assert r.value("after", "result") == {"state": "success", "value": "after"}
    assert log.read_text(encoding="utf-8").splitlines() == [
        "execute:bad:running:1:NoneType", "failure:bad:failed:1:RuntimeError",
        "execute:after:running:1:NoneType", "success:after:success:1:NoneType",
    ]


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_job_level_callbacks(tmp_path, executor):
    log = tmp_path / "cb.log"
    attrs = {"on_success_callback": f"{HERE}.dag_cb", "on_failure_callback": [f"{HERE}.cb_raises", f"{HERE}.dag_cb"]}
    r = run([py("a", "give", kwargs={"value": 1})], executor=executor, params={"cb_log": str(log)}, **attrs)
    assert r.success
    r = run([py("a", "give", kwargs={"value": 1}), py("b", "boom", ["a"])], executor=executor,
            params={"cb_log": str(log)}, **attrs)
    assert not r.success
    assert log.read_text(encoding="utf-8").splitlines() == ["dag:tg:success::True", "dag:tg:failed:b:True"]


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_job_level_callbacks_get_a_task_instance(tmp_path, executor):
    log = tmp_path / "cb.log"
    attrs = {"on_success_callback": f"{HERE}.dag_cb_ti", "on_failure_callback": f"{HERE}.dag_cb_ti"}
    assert run([py("a", "give", kwargs={"value": 1}), py("b", "give", ["a"], kwargs={"value": 2})], executor=executor,
               params={"cb_log": str(log)}, **attrs).success
    # on failure: the last FAILED step, even when another step finished after it
    assert not run([py("bad", "boom"), py("ok", "give", kwargs={"value": 1}), cmd("after", "echo x", ["ok"])], executor=executor,
                   params={"cb_log": str(log)}, **attrs).success
    lines = log.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "ti:b:success:True:a=success,b=success"
    assert lines[1].startswith("ti:bad:failed:True:") and "bad=failed" in lines[1] and "after=success" in lines[1]


def test_job_level_callbacks_with_trigger_rules_keep_the_forced_setting(tmp_path):
    job = component([cmd("a", "true"), cmd("b", "true", ["a"], trigger_rule="all_done")],
                    on_failure_callback=f"{HERE}.dag_cb").build_job()
    cfg = job.executor_def.apply_config_mapping({"config": {"in_process": {}}}).value["config"]
    assert cfg["in_process"]["step_dependency_config"] == {"require_upstream_step_success": False}
    log = tmp_path / "cb.log"
    r = run([py("bad", "boom"), cmd("after", "echo after", ["bad"], trigger_rule="all_done")],
            params={"cb_log": str(log)}, on_failure_callback=f"{HERE}.dag_cb")
    assert r.value("after")["state"] == "success"
    assert log.read_text(encoding="utf-8").splitlines() == ["dag:tg:failed:bad:True"]


# ---- field shapes -------------------------------------------------------------------------------


def test_tags_accept_loose_shapes():
    assert component([cmd("a", "true")], tags=["team=data", "tier: gold"]).tags == {"team": "data", "tier": "gold"}
    assert component([cmd("a", "true")], tags={"n": 1, "ok": True}).tags == {"n": "1", "ok": "true"}


# ---- assets: outlets, inlet / triggering events ------------------------------------------------


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_outlets_record_materializations_with_outlet_events_extra(executor):
    with dg.instance_for_test() as instance:
        r = run([
            py("produce", "produce_with_extra", outlets={"s3://bucket/data.csv": "bucket/data_csv"}),
            py("read", "read_inlet", ["produce"], inlets={"s3://bucket/data.csv": "bucket/data_csv"}),
        ], executor, instance=instance)
        assert r.success
        ev = instance.get_latest_materialization_event(dg.AssetKey(["bucket", "data_csv"]))
        md = {k: v.value for k, v in ev.asset_materialization.metadata.items()}
        assert md["myNum"] == 23 and md["rows"] == [1, 2]
        assert md["airflow/task_id"] == "produce" and md["airflow/uri"] == "s3://bucket/data.csv"
        assert r.value("read") == {"n": 1, "myNum": 23, "task": "produce", "dag": "tg"}


def test_outlets_as_a_list_of_keys_and_mixed_mode():
    with dg.instance_for_test() as instance:
        r = run([
            py("a", "give", kwargs={"value": 1}, outlets=["x/one", "x/two"]),
            py("b", "boom", ["a"]),
            py("c", "give", ["b"], kwargs={"value": 2}, trigger_rule="all_done", outlets="x/three"),
        ], instance=instance)
        for k in (["x", "one"], ["x", "two"], ["x", "three"]):
            assert instance.get_latest_materialization_event(dg.AssetKey(k)) is not None, k
        assert r.airflow_state("b") == "failed"


def test_outlets_as_assets_are_linked_through_the_steps_and_never_in_a_circle():
    steps = [
        cmd("load", "true", outlets=["raw/orders"]), cmd("check", "true", ["load"]),
        cmd("build", "true", ["check"], inlets=["prices", "raw/orders"], outlets=["sales"]),
        cmd("fix", "true", ["build"], outlets=["raw/orders"]),
        cmd("tell", "true", ["fix"]),
    ]
    assert not list(component(steps).build_defs(None).assets or [])
    defs = component(steps, outlets_as_assets=True).build_defs(None)
    specs = {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}
    assert {k: sorted(d.asset_key.to_user_string() for d in s.deps) for k, s in specs.items() if k != "prices"} == {"raw/orders": [], "sales": ["prices", "raw/orders"]}
    with dg.instance_for_test() as instance:
        assert defs.resolve_job_def("tg").execute_in_process(instance=instance).success
        assert instance.get_latest_materialization_event(dg.AssetKey("sales"))


def test_a_failed_step_records_no_outlet():
    with dg.instance_for_test() as instance:
        run([py("a", "boom", outlets=["x/never"])], instance=instance)
        assert instance.get_latest_materialization_event(dg.AssetKey(["x", "never"])) is None


def test_outlet_events_for_an_undeclared_asset_fails_clearly():
    r = run([py("produce", "produce_with_extra", outlets=["other"])])
    assert not r.success


def test_inlet_events_of_an_asset_never_materialized_is_empty():
    r = run([py("a", "read_inlet_by_key", inlets=["never/made"])])
    assert r.value("a") == 0


def test_triggering_dataset_events_come_from_the_run_tag():
    with dg.instance_for_test() as instance:
        @dg.asset(key=["up", "ds"])
        def up_ds():
            return dg.MaterializeResult(metadata={"myNum": 5})

        dg.materialize([up_ds], instance=instance)
        sid = instance.fetch_materializations(dg.AssetKey(["up", "ds"]), limit=1).records[0].storage_id
        tags = {mod.TRIGGER_EVENTS_TAG: json.dumps({"up/ds": [sid]})}
        r = run([py("a", "read_triggering")], instance=instance, tags=tags)
        assert r.value("a") == {"up/ds": [5]}
        r2 = run([py("a", "read_triggering")], instance=instance)           # a manual run: no triggering events
        assert r2.value("a") == {}


# ---- xcom_pull from other runs -----------------------------------------------------------------


def test_xcom_pull_from_another_jobs_latest_run():
    with dg.instance_for_test() as instance:
        p = run([py("get_astronauts", "push_count", outputs=["number_of_people"])], instance=instance, job_name="producer")
        assert p.success
        r = run([py("print_people", "pull_other_dag")], instance=instance, job_name="consumer")
        assert r.value("print_people") == {"pushed": 7, "ret": {"names": ["a", "b"]}, "missing": None}


def test_xcom_pull_include_prior_dates_reads_an_earlier_run_of_the_same_job():
    with dg.instance_for_test() as instance:
        run([py("get_astronauts", "push_count", outputs=["number_of_people"])], instance=instance, job_name="same")
        r = run([py("get_astronauts", "push_count", outputs=["number_of_people"]), py("later", "pull_prior_same_dag")],
                instance=instance, job_name="same")
        assert r.value("later") == 7


def test_steps_record_their_xcoms_as_metadata():
    r = run([py("get_astronauts", "push_count", outputs=["number_of_people"])])
    md = r.metadata[("get_astronauts", "result")]
    assert md["airflow/task_id"] == "get_astronauts"
    assert md["airflow/xcom"] == {"number_of_people": 7, "names": ["a", "b"], "return_value": {"names": ["a", "b"]}}


# ---- Airflow context to the callable -----------------------------------------------------------


def test_kwargs_get_the_airflow_context_and_named_context_parameters_too():
    r = run([py("a", "context_keys"), py("b", "named_context")],
            params={"p": 1})
    assert r.value("a") == ["dag_run", "ds", "inlet_events", "outlet_events", "params", "ti", "triggering_asset_events"]
    assert r.value("b") == ["str", "b", {"p": 1}]


# ---- expand (dynamic task mapping) -------------------------------------------------------------


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_expand_over_a_literal_list_and_an_upstream(executor):
    r = run([
        py("lit", "double", expand={"x": [1, 2, 3]}, kwargs={"add": 1}),
        py("src", "make_list"),
        py("up", "double", expand={"x": "src"}),
        py("cross", "tag_pair", expand={"letter": ["a", "b"], "number": [1, 2]}),
        py("after", "collect", inputs={"vals": "up"}),
    ], executor)
    assert r.value("lit") == [3, 5, 7]
    assert r.value("up") == [2, 4, 6]
    assert r.value("cross") == ["a1", "a2", "b1", "b2"]
    assert r.value("after") == {"vals": [2, 4, 6], "params": {}}


def test_expand_over_a_keyed_output_and_a_command_steps_command_and_env():
    r = run([
        py("src", "give", kwargs={"value": {"xs": [4, 5]}}, outputs=["xs"]),
        py("m", "double", expand={"x": "src.xs"}),
        cmd("c", "echo unused", expand={"command": ["echo one", "echo two"]}),
        cmd("e", "echo $LETTER", expand={"LETTER": ["p", "q"]}),
    ])
    assert r.value("m") == [8, 10]
    assert r.value("c") == ["one", "two"]
    assert r.value("e") == ["p", "q"]


def test_expand_skips_instances_and_an_empty_list_skips_the_step():
    r = run([
        py("some", "skip_odd", expand={"x": [1, 2, 3, 4]}),
        py("none", "double", expand={"x": []}),
        py("all_odd", "skip_odd", expand={"x": [1, 3]}),
    ])
    assert r.value("some") == [2, 4]
    assert r.airflow_state("none") == "skipped" and r.airflow_state("all_odd") == "skipped"


def test_expand_rejected_with_branch_or_outputs():
    with pytest.raises(ValidationError, match="mapped step"):
        component([py("a", "double", expand={"x": [1]}, outputs=["y"])])
    with pytest.raises(ValidationError, match="command step maps"):
        component([cmd("a", "echo", expand={"bad-name": [1]})])


# ---- teardown ----------------------------------------------------------------------------------


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_a_failing_teardown_does_not_fail_the_run(executor):
    r = run([
        py("setup", "give", kwargs={"value": 1}),
        py("work", "give", ["setup"], kwargs={"value": 2}),
        py("cleanup", "boom", ["work"], teardown=True),
    ], executor)
    assert r.success
    assert r.airflow_state("cleanup") == "failed"


def test_teardown_defaults_to_all_done_and_runs_after_a_failure():
    c = component([py("work", "boom"), py("cleanup", "give", ["work"], kwargs={"value": 3}, teardown=True)])
    assert c.steps[1]["trigger_rule"] == "all_done"
    r = run([py("work", "boom"), py("cleanup", "give", ["work"], kwargs={"value": 3}, teardown=True)])
    assert not r.success                                   # the work failed; the teardown ran anyway
    assert r.airflow_state("cleanup") == "success"


@pytest.mark.parametrize("executor", ["in_process", "multiprocess"])
def test_a_failing_teardown_with_a_task_after_it_fails_the_run(executor):
    """setup_teardown_csv_methods: `end` after a failed teardown ends upstream_failed, and Airflow
    fails the DAG run because that leaf task did not succeed."""
    r = run([
        py("work", "give", kwargs={"value": 2}),
        py("cleanup", "boom", ["work"], teardown=True),
        py("end", "give", ["cleanup"], kwargs={"value": 3}),
    ], executor)
    assert not r.success
    assert r.airflow_state("cleanup") == "failed"
    assert r.airflow_state("end") == "upstream_failed"


def test_a_task_after_a_failed_teardown_with_all_done_keeps_the_run_green():
    r = run([
        py("work", "give", kwargs={"value": 2}),
        py("cleanup", "boom", ["work"], teardown=True),
        py("end", "give", ["cleanup"], kwargs={"value": 3}, trigger_rule="all_done"),
    ])
    assert r.success
    assert r.airflow_state("end") == "success"


def test_effective_leaves_skip_teardowns():
    c = component([
        py("setup", "give", kwargs={"value": 1}),
        py("work", "give", ["setup"], kwargs={"value": 2}),
        py("cleanup", "give", ["work"], kwargs={"value": 3}, teardown=True),
    ])
    assert c.effective_leaves() == ["work"]
    c = component([
        py("work", "give", kwargs={"value": 2}),
        py("cleanup", "give", ["work"], kwargs={"value": 3}, teardown=True),
        py("end", "give", ["cleanup"], kwargs={"value": 3}),
    ])
    assert c.effective_leaves() == ["work", "end"]   # work: only a teardown after it



# ---- bench12 gaps: Airflow retry waits, callable bash_command, dag_run.run_after ---------------------

def test_exponential_retry_wait_is_airflows_not_dagsters():
    step = {"id": "t", "retry_backoff": "exponential", "retry_delay_seconds": 60}
    waits = [mod._airflow_retry_wait(step, "tg", "run1", n) for n in (1, 2, 3)]
    for n, w in zip((1, 2, 3), waits):
        assert 60 * 2 ** (n - 1) <= w < 60 * 2 ** n          # Dagster's Backoff.EXPONENTIAL would be 60, 180, 420
    assert waits == [mod._airflow_retry_wait(step, "tg", "run1", n) for n in (1, 2, 3)]  # deterministic jitter
    assert mod._airflow_retry_wait({**step, "max_retry_delay_seconds": 90}, "tg", "run1", 3) == 90
    assert mod._airflow_retry_wait({"id": "t", "retry_backoff": "fixed", "retry_delay_seconds": 5}, "tg", "r", 1) is None
    assert mod._airflow_retry_wait({"id": "t", "retry_backoff": "linear", "retry_delay_seconds": 5, "max_retry_delay_seconds": 8}, "tg", "r", 2) == 8


def test_exponential_retry_requests_the_airflow_wait(tmp_path):
    r = run([py("flaky", "flaky", kwargs={"counter": str(tmp_path / "n"), "succeed_on": 2},
                retries=2, retry_delay_seconds=0.01, retry_backoff="exponential")])
    assert r.success and r.status("flaky") == "STEP_SUCCESS"
    assert "STEP_UP_FOR_RETRY" in r.events["flaky"]


def bash_from_context(context, jinja_env):
    return f"echo {context['params']['n']} {type(jinja_env).__name__}"


def bash_from_kwargs(**kw):
    return "echo " + ",".join(sorted(kw))


def bash_none(context, jinja_env):
    return None


def test_command_callable_is_called_like_airflows_callable_bash_command():
    r = run([
        {"id": "a", "type": "command", "command_callable": f"{HERE}:bash_from_context", "depends_on": []},
        {"id": "b", "command_callable": f"{HERE}.bash_from_kwargs", "depends_on": []},
        {"id": "c", "command_callable": f"{HERE}:bash_none", "depends_on": []},
    ], params={"n": 7})
    assert r.value("a") == "7 Environment" and r.value("b") == "context,jinja_env"
    assert r.airflow_state("c") == "failed" and not r.success


def test_command_callable_validation():
    with pytest.raises(Exception, match="exactly one of"):
        component([{"id": "a", "command": "true", "command_callable": f"{HERE}:bash_none"}])
    with pytest.raises(Exception, match="only apply to command steps"):
        component([{"id": "a", "type": "python", "callable_path": f"{HERE}:give", "command_callable": f"{HERE}:bash_none"}])


def dag_run_fields(**context):
    dr = context["dag_run"]
    return [dr.run_after == dr.logical_date, dr.dag_id, dr.run_type]


def test_dag_run_has_run_after():
    assert run([py("t", "dag_run_fields")]).value("t") == [True, "tg", "manual"]
