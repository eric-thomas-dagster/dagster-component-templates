"""Mistral times whole sentences only: asking it for words is refused, so the step must not."""
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest


@pytest.mark.parametrize("model,asks", [("mistral/voxtral-mini-latest", ["segment"]), ("whisper-1", ["word", "segment"]), ("groq/whisper-large-v3-turbo", ["word", "segment"])])
def test_asks_each_service_for_the_times_it_has(mod, monkeypatch, tmp_path, model, asks):
    litellm = pytest.importorskip("litellm")
    asked = {}

    def answer(**kw):
        asked.update(kw)
        return SimpleNamespace(text="Hello there.", segments=[{"start": 0.0, "end": 1.2, "text": " Hello there."}])
    monkeypatch.setattr(litellm, "transcription", answer)
    monkeypatch.setattr(mod, "_sendable_parts", lambda path, work: [(path, 0.0)])
    (tmp_path / "a.mp3").write_bytes(b"x")

    @dg.asset
    def recordings():
        return pd.DataFrame({"path": [str(tmp_path / "a.mp3")]})
    step = mod.LitellmAudioTranscriptionComponent(asset_name="said", upstream_asset_key="recordings", audio_path_column="path", model=model, segments_column="segments")
    out = dg.materialize([recordings, *step.build_defs(None).assets]).output_for_node("said")
    assert asked["timestamp_granularities"] == asks and ("response_format" in asked) == (model != "mistral/voxtral-mini-latest")
    assert out["segments"][0] == [{"start_seconds": 0.0, "end_seconds": 1.2, "text": "Hello there.", "words": []}]
