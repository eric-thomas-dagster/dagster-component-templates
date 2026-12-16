"""llm/* step metadata for the LLM-judge verifiers: model, prompt_version, tokens, cost, calls_made and
cache_hits ride on the verdict (under "llm") and land on that verifier's AssetCheckResult metadata.

Only the paid litellm.completion call is ever mocked, matching this repo's convention."""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()

ARTIFACT_KW = dict(
    question="What was WAU last week?", answer="WAU was 1000.",
    no_definition_reason="demo, no metric registry configured", numbers_cited=[1000.0],
)


def _install_fake_litellm(monkeypatch, usage=True, cost=0.004, cost_raises=False, raise_exc=None, calls=None):
    def completion(**kwargs):
        if calls is not None:
            calls.append(kwargs)
        if raise_exc is not None:
            raise raise_exc
        msg = types.SimpleNamespace(content='{"score": 0.9, "reasoning": "fine"}')
        resp = types.SimpleNamespace(choices=[types.SimpleNamespace(message=msg)])
        if usage:
            resp.usage = types.SimpleNamespace(prompt_tokens=400, completion_tokens=30, total_tokens=430)
        return resp

    def completion_cost(**kwargs):
        if cost_raises:
            raise ValueError("unmapped model")
        return cost

    fake = types.ModuleType("litellm")
    fake.completion = completion
    fake.completion_cost = completion_cost
    monkeypatch.setitem(sys.modules, "litellm", fake)


SPEC = {"name": "on_topic", "criterion": "stays on topic", "minimum_score": 0.7, "model": "gpt-4o-mini", "prompt_version": "judge-v1"}


def test_verdict_carries_llm_usage(monkeypatch):
    _install_fake_litellm(monkeypatch)
    result = mod._verify_judge({"question": "q", "answer": "a"}, SPEC)
    assert result["passed"] is True
    assert result["llm"] == {
        "llm/model": "gpt-4o-mini", "llm/prompt_version": "judge-v1",
        "llm/input_tokens": 400, "llm/output_tokens": 30, "llm/cost_usd": pytest.approx(0.004),
        "llm/calls_made": 1, "llm/cache_hits": 0,
    }


def test_cache_hit_reports_zero_spend(monkeypatch, tmp_path):
    calls = []
    _install_fake_litellm(monkeypatch, calls=calls)
    mod._verify_judge({"question": "q", "answer": "a"}, SPEC, ledger=str(tmp_path))
    second = mod._verify_judge({"question": "q", "answer": "a"}, SPEC, ledger=str(tmp_path))
    assert len(calls) == 1
    assert second["llm"]["llm/calls_made"] == 0 and second["llm"]["llm/cache_hits"] == 1
    assert second["llm"]["llm/cost_usd"] == 0.0 and second["llm"]["llm/prompt_version"] == "judge-v1"


def test_missing_usage_omits_keys_and_judge_error_still_reports(monkeypatch):
    _install_fake_litellm(monkeypatch, usage=False, cost_raises=True)
    result = mod._verify_judge({"question": "q", "answer": "a"}, SPEC)
    assert result["passed"] is True
    assert set(result["llm"]) == {"llm/model", "llm/prompt_version", "llm/calls_made", "llm/cache_hits"}

    _install_fake_litellm(monkeypatch, raise_exc=RuntimeError("provider 500"))
    failed = mod._verify_judge({"question": "q", "answer": "a"}, SPEC)
    assert failed["passed"] is False and failed["llm"]["llm/calls_made"] == 0


def test_judge_check_result_carries_llm_metadata(monkeypatch, tmp_path):
    _install_fake_litellm(monkeypatch)
    component = mod.CheckpointComponent(
        asset_name="answer", upstream_asset_key="corpus", gated_asset_key="agent_asset",
        gated_tool_patterns=["run_query"], ledger=str(tmp_path / "ledger"),
        judge_verifiers=[{"name": "on_topic", "criterion": "stays on topic", "model": "gpt-4o-mini", "prompt_version": "judge-v1"}],
    )
    defs = component.build_defs(None)
    submitted = mod.CheckpointTools(ledger=str(tmp_path / "ledger"), judge_verifiers=[SPEC]).submit_artifact(run_id="run-1", **ARTIFACT_KW)
    artifact_id = submitted["artifact_id"]

    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions("answer_artifacts", [artifact_id])
    artifact_asset = next(a for a in defs.assets if dg.AssetKey("answer_artifact") in a.keys)
    res = dg.materialize([artifact_asset], instance=instance, partition_key=artifact_id, raise_on_error=False)
    evals = {e.check_name: e for e in res.get_asset_check_evaluations()}

    md = {k: v.value for k, v in evals["on_topic"].metadata.items()}
    assert md["llm/model"] == "gpt-4o-mini" and md["llm/prompt_version"] == "judge-v1"
    assert md["llm/cache_hits"] == 1            # the submit-time verdict was cached next to the ledger
    assert md["llm/calls_made"] == 0 and md["llm/cost_usd"] == 0.0
    # deterministic verifiers carry no llm/* keys
    assert not any(k.startswith("llm/") for k in evals["uses_a_defined_metric"].metadata)
