"""graph_coverage asset check + chunk_yield metadata. litellm.completion is monkeypatched."""
import json

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _R:
    def __init__(self, c):
        self.choices = [type("C", (), {"message": type("M", (), {"content": c})()})()]


def _fake(messages_with_triples):
    def completion(model, messages, api_key, temperature, **_):
        text = messages[0]["content"]
        for k in messages_with_triples:
            if k in text:
                return _R(json.dumps([{"subject": f"{k}A", "relation": "uses", "object": f"{k}B", "confidence": 0.9}]))
        return _R("[]")
    return completion


def _run(mod, tmp_path, coverage_check, hits):
    @dg.asset
    def chunks():
        return pd.DataFrame([{"doc_id": f"d{i}", "chunk_id": f"c{i}", "content_hash": f"h{i}",
                              "chunk_text": f"Text{i} here"} for i in range(4)])

    comp = mod.KnowledgeGraphBuilderComponent(
        asset_name="kg", upstream_asset_key="chunks", id_column="doc_id", text_column="chunk_text",
        coverage_check=coverage_check, output_mode="metadata_only",
        steps=[{"id": "x", "op": "extract", "method": "llm", "model": "m"},
               {"id": "w", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / "g.json")}],
    )
    import litellm
    litellm.completion = _fake(hits)
    return dg.materialize([chunks, *comp.build_defs(None).assets], raise_on_error=False)


def test_yield_metadata_and_passing_check(mod, tmp_path, monkeypatch):
    import litellm
    monkeypatch.setattr(litellm, "completion", litellm.completion)
    res = _run(mod, tmp_path, {"min_chunk_yield": 0.5, "min_edges": 1}, ["Text0", "Text1", "Text2"])
    md = res.asset_materializations_for_node("kg")[0].metadata
    assert md["chunk_yield"].value == 0.75 and md["chunks_with_relations"].value == 3 and md["chunks_total"].value == 4
    [ev] = res.get_asset_check_evaluations()
    assert ev.check_name == "graph_coverage" and ev.passed


def test_thin_graph_fails_check(mod, tmp_path, monkeypatch):
    import litellm
    monkeypatch.setattr(litellm, "completion", litellm.completion)
    res = _run(mod, tmp_path, {"min_chunk_yield": 0.5, "severity": "warn"}, ["Text0"])
    [ev] = res.get_asset_check_evaluations()
    assert not ev.passed and ev.severity == dg.AssetCheckSeverity.WARN
    assert "only 25% of chunks produced a relation" in ev.metadata["reason"].value


def test_no_check_without_config_but_yield_still_recorded(mod, tmp_path, monkeypatch):
    import litellm
    monkeypatch.setattr(litellm, "completion", litellm.completion)
    res = _run(mod, tmp_path, None, ["Text0", "Text1"])
    assert res.get_asset_check_evaluations() == []
    assert res.asset_materializations_for_node("kg")[0].metadata["chunk_yield"].value == 0.5


def test_bad_coverage_key_rejected(mod):
    comp = mod.KnowledgeGraphBuilderComponent(
        asset_name="kg", upstream_asset_key="chunks", id_column="doc_id", text_column="chunk_text",
        coverage_check={"min_yield": 0.5},
        steps=[{"id": "x", "op": "extract", "method": "llm", "model": "m"}],
    )
    with pytest.raises(ValueError, match="unknown key"):
        comp.build_defs(None)
