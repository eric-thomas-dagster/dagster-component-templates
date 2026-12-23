"""llm/* step metadata (model, prompt_version, tokens, cost) + the opt-in cache_uri content-hash cache.

Only the model call is faked (a stand-in `litellm` module); the REAL component is built and materialized with
dg.materialize() against a real upstream DataFrame, and the cache is a real fsspec store (local dir / memory://).
"""
import inspect
import sys
import types
import uuid

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


def _fake_litellm(usage=True, cost=0.25, cost_raises=False):
    calls = []

    def completion(**kw):
        calls.append(kw)
        msg = types.SimpleNamespace(content="reply:" + kw["messages"][-1]["content"], tool_calls=None)
        resp = types.SimpleNamespace(choices=[types.SimpleNamespace(message=msg)])
        if usage:
            resp.usage = types.SimpleNamespace(prompt_tokens=10, completion_tokens=5, total_tokens=15)
        return resp

    def completion_cost(**kw):
        if cost_raises:
            raise ValueError("This model isn't mapped yet")
        return cost

    mod = types.ModuleType("litellm")
    mod.completion = completion
    mod.completion_cost = completion_cost
    return mod, calls


def _run(monkeypatch, fake, texts=("great", "fine"), **extra):
    monkeypatch.setitem(sys.modules, "litellm", fake)
    mod = load_component_module()
    cls = next(
        c for c in vars(mod).values()
        if inspect.isclass(c) and issubclass(c, dg.Component)
        and c is not dg.Component and c.__module__ == mod.__name__
    )
    component = cls(asset_name="out_asset", upstream_asset_key="src", text_column="text", model="gpt-4o-mini", **extra)
    frame = pd.DataFrame({"text": list(texts)})

    @dg.asset(name="src")
    def src():
        return frame

    asset_def = component.build_defs(None).assets[0]
    res = dg.materialize([src, asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    mat = next(e for e in res.get_asset_materialization_events() if e.asset_key == dg.AssetKey("out_asset"))
    md = {k: v.value for k, v in mat.materialization.metadata.items() if k.startswith("llm/")}
    return res.output_for_node("out_asset"), md


def test_llm_metadata_sums_tokens_and_cost_across_rows(monkeypatch):
    fake, calls = _fake_litellm()
    out, md = _run(monkeypatch, fake, prompt_version="v3")
    assert len(calls) == 2
    assert md == {
        "llm/model": "gpt-4o-mini", "llm/prompt_version": "v3",
        "llm/input_tokens": 20, "llm/output_tokens": 10, "llm/cost_usd": pytest.approx(0.5),
        "llm/calls_made": 2,
    }
    assert "llm/cache_hits" not in md   # no cache configured -> no cache key


def test_prompt_version_omitted_when_unset(monkeypatch):
    fake, _ = _fake_litellm()
    _, md = _run(monkeypatch, fake)
    assert "llm/prompt_version" not in md and md["llm/model"] == "gpt-4o-mini"


def test_missing_usage_and_unpriceable_model_omit_keys_but_never_fail(monkeypatch):
    fake, _ = _fake_litellm(usage=False, cost_raises=True)
    out, md = _run(monkeypatch, fake)
    assert out["llm_response"].tolist() == ["reply:great", "reply:fine"]
    assert md == {"llm/model": "gpt-4o-mini", "llm/calls_made": 2}


def test_cache_uri_reuses_results_on_a_rerun(monkeypatch, tmp_path):
    cache = str(tmp_path / "llm_cache")
    fake, calls = _fake_litellm()
    first, md1 = _run(monkeypatch, fake, cache_uri=cache, prompt_version="v1")
    assert len(calls) == 2 and md1["llm/calls_made"] == 2 and md1["llm/cache_hits"] == 0
    assert len(list((tmp_path / "llm_cache").glob("*.json"))) == 2

    fake2, calls2 = _fake_litellm()
    second, md2 = _run(monkeypatch, fake2, cache_uri=cache, prompt_version="v1")
    assert calls2 == []                                   # nothing paid for twice
    assert md2["llm/calls_made"] == 0 and md2["llm/cache_hits"] == 2
    assert md2["llm/cost_usd"] == 0.0 and md2["llm/input_tokens"] == 0
    pd.testing.assert_frame_equal(first, second)


def test_cache_key_changes_with_prompt_version_model_params_and_row(monkeypatch, tmp_path):
    cache = str(tmp_path / "c")
    fake, _ = _fake_litellm()
    _run(monkeypatch, fake, cache_uri=cache, prompt_version="v1")

    for extra, texts, expect_calls in [
        ({"prompt_version": "v2"}, ("great", "fine"), 2),          # bumped prompt version
        ({"prompt_version": "v1", "temperature": 0.7}, ("great", "fine"), 2),  # generation param
        ({"prompt_version": "v1", "system_prompt": "Be terse."}, ("great", "fine"), 2),  # rendered prompt
        ({"prompt_version": "v1"}, ("great", "new row"), 1),       # only the unseen row is called
    ]:
        f, calls = _fake_litellm()
        _, md = _run(monkeypatch, f, texts=texts, cache_uri=cache, **extra)
        assert len(calls) == expect_calls, extra
        assert md["llm/cache_hits"] == 2 - expect_calls


def test_cache_works_over_an_fsspec_url(monkeypatch):
    pytest.importorskip("fsspec")
    cache = f"memory://llm-cache-{uuid.uuid4().hex}"
    fake, calls = _fake_litellm()
    _run(monkeypatch, fake, cache_uri=cache)
    fake2, calls2 = _fake_litellm()
    _, md = _run(monkeypatch, fake2, cache_uri=cache)
    assert len(calls) == 2 and calls2 == [] and md["llm/cache_hits"] == 2


def test_corrupt_cache_entry_is_a_miss_not_a_failure(monkeypatch, tmp_path):
    cache_dir = tmp_path / "c"
    fake, _ = _fake_litellm()
    _run(monkeypatch, fake, texts=("great",), cache_uri=str(cache_dir))
    (entry,) = list(cache_dir.glob("*.json"))
    entry.write_text("{not json", encoding="utf-8")
    fake2, calls2 = _fake_litellm()
    out, md = _run(monkeypatch, fake2, texts=("great",), cache_uri=str(cache_dir))
    assert len(calls2) == 1 and md["llm/cache_hits"] == 0
    assert out["llm_response"].tolist() == ["reply:great"]


def test_cache_key_is_deterministic_and_input_sensitive():
    mod = load_component_module()
    msgs = [{"role": "user", "content": "hi"}]
    params = {"max_tokens": 500, "temperature": 0.0, "fallbacks": None}
    k = mod._completion_cache_key("m", "v1", msgs, params)
    assert k == mod._completion_cache_key("m", "v1", [dict(m) for m in msgs], dict(params))
    assert k != mod._completion_cache_key("m", None, msgs, params)
    assert k != mod._completion_cache_key("m2", "v1", msgs, params)
