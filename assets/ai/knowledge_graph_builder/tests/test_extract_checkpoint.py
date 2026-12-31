"""extract's checkpoint (resume + remember empty chunks), progress logging, and output_mode.

litellm.completion is monkeypatched, so no model is called."""
import json

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _Choice:
    def __init__(self, content):
        self.message = type("M", (), {"content": content})()


class _Resp:
    def __init__(self, content):
        self.choices = [_Choice(content)]


class _Ctx:
    def __init__(self):
        self.lines = []
        ctx = self

        class log:
            @staticmethod
            def info(msg):
                ctx.lines.append(msg)

            @staticmethod
            def warning(msg):
                ctx.lines.append(msg)

        self.log = log


def _df(n=6):
    rows = [{"doc_id": f"d{i}", "chunk_id": f"c{i}", "content_hash": f"h{i}",
             "chunk_text": (f"Thing{i} uses Widget{i}." if i % 2 == 0 else f"nothing here {i}")} for i in range(n)]
    return pd.DataFrame(rows)


def _fake(calls):
    def completion(model, messages, api_key, temperature, **_):
        text = messages[0]["content"]
        calls.append(text)
        for i in range(100):
            if f"Thing{i} uses" in text:
                return _Resp(json.dumps([{"subject": f"Thing{i}", "relation": "uses", "object": f"Widget{i}",
                                          "confidence": 0.9}]))
        return _Resp("[]")
    return completion


def _step(tmp_path, **kw):
    return {"method": "llm", "model": "gpt-4o-mini", "max_concurrency": 2,
            "checkpoint": {"provider": "sqlite", "path": str(tmp_path / "ck.db"), "flush_every": 2}, **kw}


def test_second_run_skips_every_chunk_including_empty_ones(mod, monkeypatch, tmp_path):
    import litellm
    calls = []
    monkeypatch.setattr(litellm, "completion", _fake(calls))
    first = mod._do_extract(_df(), _step(tmp_path), "doc_id", _Ctx())
    assert len(calls) == 6 and len(first) == 3

    calls.clear()
    ctx = _Ctx()
    second = mod._do_extract(_df(), _step(tmp_path), "doc_id", ctx)
    assert calls == []  # empty chunks were remembered too
    assert sorted(second["subject"]) == sorted(first["subject"])
    assert any("6 chunk(s) already extracted" in l and "3 of them had no triples" in l for l in ctx.lines)


def test_changed_chunk_or_settings_are_re_extracted(mod, monkeypatch, tmp_path):
    import litellm
    calls = []
    monkeypatch.setattr(litellm, "completion", _fake(calls))
    mod._do_extract(_df(), _step(tmp_path), "doc_id", _Ctx())

    calls.clear()
    changed = _df()
    changed.loc[0, "content_hash"] = "h0-new"
    mod._do_extract(changed, _step(tmp_path), "doc_id", _Ctx())
    assert len(calls) == 1  # only the edited chunk

    calls.clear()
    mod._do_extract(_df(), _step(tmp_path, entity_types=["tool"]), "doc_id", _Ctx())
    assert len(calls) == 6  # a new prompt invalidates every row


def test_failed_run_resumes_from_what_was_flushed(mod, monkeypatch, tmp_path):
    import litellm
    calls = []
    ok = _fake(calls)

    def flaky(model, messages, api_key, temperature, **_):
        if "Thing4" in messages[0]["content"]:
            raise RuntimeError("rate limited")
        return ok(model, messages, api_key, temperature)

    monkeypatch.setattr(litellm, "completion", flaky)
    mod._do_extract(_df(), _step(tmp_path), "doc_id", _Ctx())  # c4 fails and is not recorded

    calls.clear()
    monkeypatch.setattr(litellm, "completion", ok)
    out = mod._do_extract(_df(), _step(tmp_path), "doc_id", _Ctx())
    assert len(calls) == 1 and "Thing4" in calls[0]  # only the failed chunk is retried
    assert "Thing4" in set(out["subject"])


def test_filters_reapply_on_reuse(mod, monkeypatch, tmp_path):
    import litellm
    monkeypatch.setattr(litellm, "completion", _fake([]))
    mod._do_extract(_df(), _step(tmp_path), "doc_id", _Ctx())
    out = mod._do_extract(_df(), _step(tmp_path, min_confidence=0.95), "doc_id", _Ctx())
    assert len(out) == 0  # stored raw triples, filtered again


def test_progress_lines(mod, monkeypatch):
    import litellm
    monkeypatch.setattr(litellm, "completion", _fake([]))
    ctx = _Ctx()
    mod._do_extract(_df(), {"method": "llm", "model": "gpt-4o-mini", "progress_log_every": 2}, "doc_id", ctx)
    prog = [l for l in ctx.lines if "chunks (" in l]
    assert any(l.startswith("extract (llm): 2/6 chunks (33%)") for l in prog)
    assert prog[-1].startswith("extract (llm): 6/6 chunks (100%), 0 failed") and "done in" in prog[-1]
    assert any("sending 6 chunk(s) to gpt-4o-mini" in l for l in ctx.lines)


def test_bad_checkpoint_table_name_is_rejected(mod, tmp_path):
    with pytest.raises(ValueError, match="identifier"):
        mod._ExtractCheckpoint({"provider": "sqlite", "path": str(tmp_path / "x.db"), "table": "t; drop"}, "fp")


def test_output_mode_metadata_only_saves_no_value(mod, monkeypatch, tmp_path):
    import litellm
    monkeypatch.setattr(litellm, "completion", _fake([]))

    @dg.asset
    def chunks():
        return _df()

    def build(output_mode):
        comp = mod.KnowledgeGraphBuilderComponent(
            asset_name="kg", upstream_asset_key="chunks", id_column="doc_id", text_column="chunk_text",
            output_mode=output_mode,
            steps=[
                {"id": "extract", "op": "extract", "method": "llm", "model": "gpt-4o-mini"},
                {"id": "write", "op": "write_graph", "provider": "networkx", "path": str(tmp_path / f"{output_mode}.json")},
            ],
        )
        return comp.build_defs(None)

    for mode in ("dataframe", "metadata_only"):
        defs = build(mode)
        result = dg.materialize([chunks, *defs.assets])
        assert result.success
        mats = result.asset_materializations_for_node("kg")
        assert mats and mats[0].metadata["node_count"].value > 0
        handled = [e for e in result.all_node_events if e.node_name == "kg" and e.event_type_value == "HANDLED_OUTPUT"]
        if mode == "dataframe":
            out = result.output_for_node("kg")
            assert isinstance(out, pd.DataFrame) and len(out) > 0
            assert handled
        else:
            assert not handled  # no IO-manager write at all
