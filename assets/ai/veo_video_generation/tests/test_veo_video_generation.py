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
    """Mimics client.models.generate_videos / client.operations.get on Vertex AI."""

    def __init__(self, outcome="ok", polls=1, bytes_missing=False):
        self.calls, self.outcome, self.polls, self.bytes_missing = [], outcome, polls, bytes_missing
        self.models = SimpleNamespace(generate_videos=self._gen)
        self.operations = SimpleNamespace(get=self._get)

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
        video = types.Video(uri="https://x/v.mp4", mime_type="video/mp4") if self.bytes_missing else types.Video(video_bytes=b"MP4DATA", mime_type="video/mp4")
        return SimpleNamespace(done=True, error=None, response=types.GenerateVideosResponse(generated_videos=[types.GeneratedVideo(video=video)]))


def _comp(mod, tmp_path, **kw):
    base = dict(asset_name="videos", upstream_asset_key="products", output_dir=str(tmp_path / "v"),
                prompt_template="Teaser for {name}: {tagline}", filename_template="{product_id}.mp4", poll_interval_seconds=0, backend="vertex_ai")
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


def test_no_bytes_filtered_error_and_image(mod, tmp_path):
    c = _comp(mod, tmp_path, max_videos=1)
    assert "no video bytes" in c.run(ROWS.head(1), client=FakeClient(bytes_missing=True))["video_error"][0]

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

    def __init__(self, video=True, text=None, uri=None):
        self.calls, self.video, self.text, self.uri, self.states = [], video, text, uri, ["PROCESSING", "ACTIVE"]
        self.files = SimpleNamespace(get=lambda name: SimpleNamespace(name=name, state=SimpleNamespace(name=self.states.pop(0))),
                                     download=lambda file: b"FROM " + file.name.encode())
        self.interactions = SimpleNamespace(create=self._create)

    def _create(self, **kw):
        import base64
        self.calls.append(kw)
        parts = []
        if self.text:
            parts.append(SimpleNamespace(type="text", text=self.text))
        if self.uri:
            parts.append(SimpleNamespace(type="video", data=None, uri=self.uri))
        elif self.video:
            parts.append(SimpleNamespace(type="video", data=base64.b64encode(b"MP4DATA").decode()))
        return SimpleNamespace(steps=[SimpleNamespace(type="user_input", content=None),
                                      SimpleNamespace(type="model_output", content=parts)])


def _omni(mod, tmp_path, **kw):
    return _comp(mod, tmp_path, **{"backend": "gemini_api", **kw})


def test_gemini_omni_interactions(mod, tmp_path):
    client = FakeOmniClient()
    c = _omni(mod, tmp_path, aspect_ratio="9:16", duration_seconds=8, negative_prompt="text, logos", person_generation="dont_allow",
              generate_audio=False, max_videos=2)
    out = c.run(ROWS, client=client)
    assert list(out["video_status"]) == ["generated", "generated", "skipped_max_videos"]
    assert open(out["video_path"][0], "rb").read() == b"MP4DATA"
    call = client.calls[0]
    assert call["model"] == "models/gemini-omni-1.2-flash"
    assert call["response_modalities"] == ["video"] and call["response_format"] == {"type": "video", "aspect_ratio": "9:16", "duration": "8s"}
    for said in ("Vertical 9:16", "Avoid: text, logos.", "No people.", "No sound."):
        assert said in call["input"]

    refused = _omni(mod, tmp_path, output_dir=str(tmp_path / "r")).run(ROWS.head(1), client=FakeOmniClient(video=False, text="I can't make that."))
    assert refused["video_status"][0] == "filtered" and "can't make that" in refused["video_error"][0]
    assert mod.is_omni("models/gemini-omni-1.2-flash") and not mod.is_omni("veo-3.1-generate-001")
    with pytest.raises(ValueError, match="gemini_api"):
        _comp(mod, tmp_path, video_model="gemini-omni-1.2-flash")


def test_omni_starts_from_a_picture(mod, tmp_path):
    import base64
    photo = tmp_path / "shoe.png"
    photo.write_bytes(b"\xff\xd8\xffjpeg, whatever its name says")
    client = FakeOmniClient()
    rows = pd.concat([ROWS, ROWS.head(1).assign(product_id="p-4")], ignore_index=True).assign(still=[str(photo), "missing.png", "gs://b/x.png", None])
    out = _omni(mod, tmp_path, image_column="still", max_videos=9).run(rows, client=client)
    assert list(out["video_status"]) == ["generated", "failed", "failed", "failed"] and len(client.calls) == 1
    assert "image not found" in out["video_error"][1] and "vertex_ai" in out["video_error"][2] and "no picture" in out["video_error"][3]
    picture, text = client.calls[0]["input"]
    assert picture["type"] == "image" and picture["mime_type"] == "image/jpeg" and base64.b64decode(picture["data"]) == photo.read_bytes()
    assert text["text"].startswith("Teaser for Trail Shoe") and "first frame" in text["text"]


def test_big_omni_videos_are_downloaded(mod, tmp_path):
    client = FakeOmniClient(uri="https://generativelanguage.googleapis.com/v1beta/files/abc123:download?alt=media")
    out = _omni(mod, tmp_path, resolution="1080p").run(ROWS.head(1), client=client)
    assert client.calls[0]["response_format"]["delivery"] == "uri" and not client.states
    assert open(out["video_path"][0], "rb").read() == b"FROM files/abc123"


def test_veo_with_a_gemini_key_uses_omni(mod, tmp_path):
    said = []
    log = SimpleNamespace(warning=said.append, info=lambda m: None)
    client = FakeOmniClient()
    c = _omni(mod, tmp_path, video_model="veo-3.1-generate-001")
    assert c.run(ROWS.head(1), client=client, log=log)["video_status"][0] == "generated"
    assert client.calls[0]["model"].endswith("gemini-omni-1.2-flash") and "no longer offers veo-3.1-generate-001" in said[0]
    assert _comp(mod, tmp_path).model_used == "veo-3.1-generate-001" and _comp(mod, tmp_path, video_model="veo-3.1-fast-generate-001").model_used == "veo-3.1-fast-generate-001"
