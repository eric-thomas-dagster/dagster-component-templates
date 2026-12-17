"""The gate sees agentic_pipeline tool calls (`<step>__tool_call_trace` metadata), and the optional SQL
ledger (a SQLAlchemy URL, here sqlite; Postgres in production) via `ledger` or `ledger_url_env_var`."""
import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
pytest.importorskip("sqlalchemy")


def _materialize_pipeline_step(instance, trace):
    @dg.asset(key="pipe_answer")
    def pipe_answer(context):
        context.add_output_metadata({"answer__tool_call_trace": dg.MetadataValue.json(trace),
                                     "answer__text": dg.MetadataValue.md("x")})
        return 1

    result = dg.materialize([pipe_answer], instance=instance)
    assert result.success
    return result.run_id


def _run_gate(component, instance):
    (check,) = component.build_defs(None).asset_checks
    job = dg.Definitions(assets=[], asset_checks=[check]).resolve_implicit_global_asset_job_def()
    res = job.execute_in_process(instance=instance, raise_on_error=False)
    (evaluation,) = res.get_asset_check_evaluations()
    return evaluation


TRACE = [{"iteration": 1, "phase": "tool_call", "tool_name": "warehouse__run_query", "tool_args": {}},
         {"iteration": 2, "phase": "final_answer_no_tool", "text": "done"}]


def _component(**kw):
    return mod.CheckpointComponent(asset_name="answer", upstream_asset_key="corpus", gated_asset_key="pipe_answer",
                                   gated_tool_patterns=["run_query"], **kw)


def test_gate_fails_on_agentic_pipeline_tool_call_without_artifact(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_pipeline_step(instance, TRACE)
    ev = _run_gate(_component(ledger=str(tmp_path)), instance)
    assert ev.passed is False and ev.metadata["gated_calls"].value == 1


def test_gate_passes_agentic_pipeline_step_without_gated_tool(tmp_path):
    instance = dg.DagsterInstance.ephemeral()
    _materialize_pipeline_step(instance, [{"iteration": 1, "phase": "tool_call", "tool_name": "fs__list", "tool_args": {}}])
    assert _run_gate(_component(ledger=str(tmp_path)), instance).passed is True


def test_sql_ledger_round_trip(tmp_path):
    url = f"sqlite:///{tmp_path / 'ledger.db'}"
    ledger = mod._open_ledger(url)
    assert isinstance(ledger, mod._SqlCheckpointLedger) and ledger.list_ids() == []
    a = ledger.submit({"question": "q"}, run_id="r1", verdict={})
    b = ledger.submit({"question": "q2"}, run_id="r1", verdict={})
    assert (a["attempt"], b["attempt"]) == (1, 2)
    assert ledger.list_ids() == sorted([a["artifact_id"], b["artifact_id"]])
    assert mod._open_ledger(url).get(a["artifact_id"])["artifact"] == {"question": "q"}
    with pytest.raises(FileNotFoundError):
        ledger.get("missing")
    assert ledger.cache_get("k") is None
    ledger.cache_set("k", {"score": 1})
    ledger.cache_set("k", {"score": 2})
    assert ledger.cache_get("k") == {"score": 2}


def test_gate_with_sql_ledger_from_env_var(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path / 'ledger.db'}"
    monkeypatch.setenv("CHECKPOINT_DB_URL", url)
    instance = dg.DagsterInstance.ephemeral()
    run_id = _materialize_pipeline_step(instance, TRACE)
    tools = mod.CheckpointTools(ledger=url)
    submitted = tools.submit_artifact(question="What was WAU?", answer="WAU was 1000.", no_definition_reason="demo",
                                      numbers_cited=[1000.0], run_id=run_id)
    assert submitted["accepted"] is True
    comp = _component(ledger_url_env_var="CHECKPOINT_DB_URL", mcp_server_resource_key="checkpoint_tools")
    ev = _run_gate(comp, instance)
    assert ev.passed is True and submitted["artifact_id"] in ev.metadata["accepted_artifact_ids"].value
    env = comp.build_defs(None).resources["checkpoint_tools"].env
    assert env.get("CHECKPOINT_LEDGER_ENV_VAR") == "CHECKPOINT_DB_URL" and "CHECKPOINT_LEDGER" not in env


def test_ledger_or_env_var_required():
    with pytest.raises(ValueError, match="ledger"):
        _component().build_defs(None)
