"""llm/* step metadata (model, prompt_version, tokens, cost) on every llm_judge materialization.

Only the model call is faked (a stand-in `litellm` module); the REAL component is built and materialized with
dg.materialize() against a real upstream DataFrame.
"""
import inspect
import sys
import types

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


def _fake_litellm(usage=True, cost=0.01, cost_raises=False, fail_on=None):
    calls = []

    def completion(**kw):
        calls.append(kw)
        if fail_on is not None and len(calls) == fail_on:
            raise RuntimeError("provider 500")
        msg = types.SimpleNamespace(content='{"score": 8, "reason": "ok"}', tool_calls=None)
        resp = types.SimpleNamespace(choices=[types.SimpleNamespace(message=msg)])
        if usage:
            resp.usage = types.SimpleNamespace(prompt_tokens=100, completion_tokens=20, total_tokens=120)
        return resp

    def completion_cost(**kw):
        if cost_raises:
            raise ValueError("unmapped model")
        return cost

    mod = types.ModuleType("litellm")
    mod.completion = completion
    mod.completion_cost = completion_cost
    return mod, calls


def _run(monkeypatch, fake, **extra):
    monkeypatch.setitem(sys.modules, "litellm", fake)
    mod = load_component_module()
    cls = next(
        c for c in vars(mod).values()
        if inspect.isclass(c) and issubclass(c, dg.Component)
        and c is not dg.Component and c.__module__ == mod.__name__
    )
    component = cls(asset_name="out_asset", upstream_asset_key="src", response_column="response",
                    criteria=["accuracy"], model="gpt-4o", **extra)
    frame = pd.DataFrame({"response": ["a", "b", "c"]})

    @dg.asset(name="src")
    def src():
        return frame

    asset_def = component.build_defs(None).assets[0]
    res = dg.materialize([src, asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    mat = next(e for e in res.get_asset_materialization_events() if e.asset_key == dg.AssetKey("out_asset"))
    return res.output_for_node("out_asset"), {k: v.value for k, v in mat.materialization.metadata.items() if k.startswith("llm/")}


def test_llm_metadata_sums_across_rows(monkeypatch):
    fake, calls = _fake_litellm()
    _, md = _run(monkeypatch, fake, prompt_version="judge-v2")
    assert len(calls) == 3
    assert md == {
        "llm/model": "gpt-4o", "llm/prompt_version": "judge-v2",
        "llm/input_tokens": 300, "llm/output_tokens": 60, "llm/cost_usd": pytest.approx(0.03),
        "llm/calls_made": 3,
    }


def test_missing_usage_and_cost_are_omitted_never_fatal(monkeypatch):
    fake, _ = _fake_litellm(usage=False, cost_raises=True)
    out, md = _run(monkeypatch, fake)
    assert out["judge_score"].tolist() == [8.0, 8.0, 8.0]
    assert md == {"llm/model": "gpt-4o", "llm/calls_made": 3}


def test_a_failed_row_call_is_not_counted(monkeypatch):
    fake, _ = _fake_litellm(fail_on=2)
    out, md = _run(monkeypatch, fake)
    assert out["judge_score"].isna().sum() == 1
    assert md["llm/calls_made"] == 2 and md["llm/input_tokens"] == 200
