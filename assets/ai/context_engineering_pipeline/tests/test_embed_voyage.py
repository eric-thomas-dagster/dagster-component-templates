import pytest
"""embed provider='voyage' calls Voyage's REST API directly (no SDK): chunks go up as input_type
'document' in batches, come back reordered by index, and the search servers embed questions as
input_type 'query' with the same model. Fakes only urllib's urlopen."""
import importlib.util
import io
import json
import pathlib
from unittest.mock import patch

import pandas as pd

from .conftest import load_component_module

ROOT = pathlib.Path(__file__).resolve().parents[4]


class Ctx:
    class log:
        @staticmethod
        def info(*a, **k): ...
        warning = info


def _fake_urlopen(calls):
    def urlopen(req, timeout=None):
        body = json.loads(req.data)
        calls.append((req.full_url, req.get_header("Authorization"), body))
        data = [{"index": i, "embedding": [float(len(t)), float(i)]} for i, t in enumerate(body["input"])]
        return io.BytesIO(json.dumps({"data": data[::-1], "usage": {"total_tokens": 7}}).encode())
    return urlopen


def test_pipeline_embed_op_uses_voyage_documents(monkeypatch):
    mod = load_component_module()
    monkeypatch.setenv("VOYAGE_API_KEY", "vk-test")
    calls = []
    df = pd.DataFrame({"chunk_id": ["a", "b", "c"], "chunk_text": ["x", "yy", "zzz"]})
    with patch("urllib.request.urlopen", _fake_urlopen(calls)):
        out = mod._do_embed_raw(df, {"provider": "voyage", "batch_size": 2, "output_dimension": 512}, Ctx())
    assert [c[0] for c in calls] == ["https://api.voyageai.com/v1/embeddings"] * 2
    assert calls[0][1] == "Bearer vk-test"
    assert calls[0][2] == {"input": ["x", "yy"], "model": "voyage-4", "input_type": "document", "output_dimension": 512}
    assert [list(map(float, v)) for v in out["embedding"]] == [[1.0, 0.0], [2.0, 1.0], [3.0, 0.0]]  # float32 arrays
    assert out["embedding_model"].iloc[0] == "voyage-4"
    assert out.attrs["embedding_stats"]["embedding_tokens"] == 14


def test_search_server_embeds_questions_as_voyage_queries(monkeypatch):
    path = ROOT / "assets" / "ai" / "knowledge_search_server" / "component.py"
    spec = importlib.util.spec_from_file_location("ks_voyage_test", path)
    ks = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ks)
    monkeypatch.setenv("MY_VOYAGE", "vk-2")
    calls = []
    with patch("urllib.request.urlopen", _fake_urlopen(calls)):
        vec = ks._embed_query("hello", "voyage", "voyage-4-lite", "MY_VOYAGE")
    assert vec == [5.0, 0.0]
    assert calls[0][1] == "Bearer vk-2"
    assert calls[0][2] == {"input": ["hello"], "model": "voyage-4-lite", "input_type": "query"}
