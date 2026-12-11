"""Prompting, file naming, the cost guard, dry runs, polling, filtering, failures and a real dg.materialize,
against a fake google-genai client (no network, no key) built on the real google.genai.types."""
import os
from types import SimpleNamespace

import pandas as pd
import pytest

types = pytest.importorskip("google.genai.types")

ROWS = pd.DataFrame([
    {"product_id": "p-1", "name": "Trail Shoe", "tagline": "Grip on any rock"},
    {"product_id": "p-2", "name": "Rain Shell", "tagline": "Dry in a downpour"},
    {"product_id": "p-3", "name": "Head Lamp", "tagline": "Night, solved"},
])


class FakeClient:
    """Mimics client.models.generate_videos / client.operations.get / client.files.download."""

    def __init__(self, outcome="ok", polls=1, uri_only=False):
        self.calls, self.outcome, self.polls, self.uri_only = [], outcome, polls, uri_only
        self.models = SimpleNamespace(generate_videos=self._gen)
        self.operations = SimpleNamespace(get=self._get)
        self.files = SimpleNamespace(download=self._download)
        self.downloads = 0

    def _gen(self, **kw):
        self.calls.append(kw)
        return SimpleNamespace(done=False, left=self.polls, error=None, response=None)

    def _get(self, op):
        op.left -= 1
        if op.left > 0:
            return op
        if self.outcome == "error":
            return SimpleNamespace(done=True, error={"code": 3, "message": "bad prompt"}, response=None)
        if self.outcome == "filtered":
            return SimpleNamespace(done=True, error=None, response=types.GenerateVideosResponse(
                generated_videos=[], rai_media_filtered_count=1, rai_media_filtered_reasons=["person policy"]))
        video = types.Video(uri="https://x/v.mp4", mime_type="video/mp4") if self.uri_only else types.Video(video_bytes=b"MP4DATA", mime_type="video/mp4")
        return SimpleNamespace(done=True, error=None, response=types.GenerateVideosResponse(generated_videos=[types.GeneratedVideo(video=video)]))

    def _download(self, file):
        self.downloads += 1
        file.video_bytes = b"DOWNLOADED"


def _comp(mod, tmp_path, **kw):
    base = dict(asset_name="videos", upstream_asset_key="products", output_dir=str(tmp_path / "v"),
                prompt_template="Teaser for {name}: {tagline}", filename_template="{product_id}.mp4", poll_interval_seconds=0)
    base.update(kw)
    return mod.VeoVideoGenerationComponent(**base)


def test_generates_with_config_and_cost_guard(mod, tmp_path):
    c = _comp(mod, tmp_path, max_videos=2, aspect_ratio="9:16", duration_seconds=8, generate_audio=True, negative_prompt="logos")
    client = FakeClient(polls=3)
    df = c.run(ROWS, client=client)
    assert list(df["video_status"]) == ["generated", "generated", "skipped_max_videos"]
    assert open(tmp_path / "v" / "p-1.mp4", "rb").read() == b"MP4DATA"
    assert pd.isna(df.loc[2, "video_path"]) and "max_videos=2" in df.loc[2, "video_error"]
    call = client.calls[0]
    assert call["prompt"] == "Teaser for Trail Shoe: Grip on any rock" and call["model"] == "veo-3.1-generate-001"
    cfg = call["config"]
    assert (cfg.aspect_ratio, cfg.duration_seconds, cfg.generate_audio, cfg.negative_prompt, cfg.number_of_videos) == ("9:16", 8, True, "logos", 1)
    # a re-run doesn't pay again for files that exist
    again = FakeClient()
    df2 = c.run(ROWS, client=again)
    assert list(df2["video_status"]) == ["generated", "generated", "generated"] and len(again.calls) == 1


def test_uri_download_filtered_error_and_image(mod, tmp_path):
    c = _comp(mod, tmp_path, max_videos=1)
    client = FakeClient(uri_only=True)
    assert c.run(ROWS.head(1), client=client)["video_status"][0] == "generated" and client.downloads == 1
    assert open(tmp_path / "v" / "p-1.mp4", "rb").read() == b"DOWNLOADED"

    f = _comp(mod, tmp_path, output_dir=str(tmp_path / "f")).run(ROWS.head(1), client=FakeClient(outcome="filtered"))
    assert (f.loc[0, "video_status"], f.loc[0, "video_error"]) == ("filtered", "person policy")
    e = _comp(mod, tmp_path, output_dir=str(tmp_path / "e")).run(ROWS.head(1), client=FakeClient(outcome="error"))
    assert e.loc[0, "video_status"] == "failed" and "bad prompt" in e.loc[0, "video_error"]

    img = tmp_path / "still.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\nfake")
    rows = ROWS.head(2).assign(still=[str(img), "missing.png"])
    client = FakeClient()
    out = _comp(mod, tmp_path, output_dir=str(tmp_path / "i"), image_column="still").run(rows, client=client)
    assert isinstance(client.calls[0]["image"], types.Image)
    assert out.loc[1, "video_status"] == "failed" and "image not found" in out.loc[1, "video_error"]


def test_dry_run_timeout_and_validation(mod, tmp_path):
    d = _comp(mod, tmp_path, dry_run=True).run(ROWS, client=FakeClient())
    assert set(d["video_status"]) == {"dry_run"} and d.loc[1, "video_prompt"] == "Teaser for Rain Shell: Dry in a downpour"
    t = _comp(mod, tmp_path, timeout_seconds=0, poll_interval_seconds=0.01).run(ROWS.head(1), client=FakeClient(polls=50))
    assert t.loc[0, "video_status"] == "failed" and "timed out" in t.loc[0, "video_error"]
    with pytest.raises(ValueError, match="prompt_column or prompt_template"):
        mod.VeoVideoGenerationComponent(asset_name="a", upstream_asset_key="b", output_dir="o")
    with pytest.raises(ValueError, match=".mp4"):
        _comp(mod, tmp_path, filename_template="{index}.mov")
    with pytest.raises(ValueError, match="missing column"):
        _comp(mod, tmp_path, prompt_template="{nope}").run(ROWS, client=FakeClient())
    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        os.environ.pop("GEMINI_API_KEY", None), os.environ.pop("GOOGLE_API_KEY", None)
        mod.make_client("gemini_api", "GEMINI_API_KEY", "GOOGLE_CLOUD_PROJECT", "us-central1")


def test_dagster_materialize(mod, tmp_path, monkeypatch):
    import dagster as dg
    fake = FakeClient()
    monkeypatch.setattr(mod, "make_client", lambda *a, **k: fake)

    @dg.asset
    def products():
        return ROWS

    c = _comp(mod, tmp_path, max_videos=1)
    res = dg.materialize([products, *c.build_defs(None).assets])
    assert res.success
    out = res.output_for_node("videos")
    assert list(out["video_status"]) == ["generated", "skipped_max_videos", "skipped_max_videos"]
    mat = res.get_asset_materialization_events()[-1].materialization
    assert mat.metadata["videos_generated"].value == 1


class FakeOmniClient:
    """Stands in for client.interactions.create on the Gemini API (v1beta)."""

    def __init__(self, video=True, text=None):
        self.calls, self.video, self.text = [], video, text
        self.interactions = SimpleNamespace(create=self._create)

    def _create(self, **kw):
        import base64
        self.calls.append(kw)
        parts = []
        if self.text:
            parts.append(SimpleNamespace(type="text", text=self.text))
        if self.video:
            parts.append(SimpleNamespace(type="video", data=base64.b64encode(b"MP4DATA").decode()))
        return SimpleNamespace(steps=[SimpleNamespace(type="user_input", content=None),
                                      SimpleNamespace(type="model_output", content=parts)])


def test_gemini_omni_interactions(mod, tmp_path):
    client = FakeOmniClient()
    c = _comp(mod, tmp_path, video_model="gemini-omni-1.2-flash", aspect_ratio="9:16", duration_seconds=8,
              negative_prompt="text, logos", person_generation="dont_allow", max_videos=2)
    out = c.run(ROWS, client=client)
    assert list(out["video_status"]) == ["generated", "generated", "skipped_max_videos"]
    assert open(out["video_path"][0], "rb").read() == b"MP4DATA"
    call = client.calls[0]
    assert call["model"] == "models/gemini-omni-1.2-flash"
    assert call["response_modalities"] == ["video"] and call["response_format"] == {"type": "video", "duration": "8s"}
    assert "Vertical 9:16" in call["input"] and "Avoid: text, logos." in call["input"] and "No people." in call["input"]

    refused = _comp(mod, tmp_path, video_model="gemini-omni-1.2-flash", output_dir=str(tmp_path / "r")).run(
        ROWS.head(1), client=FakeOmniClient(video=False, text="I can't make that."))
    assert refused["video_status"][0] == "filtered" and "can't make that" in refused["video_error"][0]

    assert mod.is_omni("models/gemini-omni-1.2-flash") and not mod.is_omni("veo-3.1-generate-001")
    with pytest.raises(ValueError, match="gemini_api"):
        _comp(mod, tmp_path, video_model="gemini-omni-1.2-flash", backend="vertex_ai")
    with pytest.raises(ValueError, match="Veo-only"):
        _comp(mod, tmp_path, video_model="gemini-omni-1.2-flash", image_column="still")
