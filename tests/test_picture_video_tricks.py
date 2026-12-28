"""Several pictures in, changed videos, music, dubbing and sizes: real ffmpeg and pictures, a stand-in for Google."""
import base64
import importlib.util
import io
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

imageio_ffmpeg = pytest.importorskip("imageio_ffmpeg")
Image = pytest.importorskip("PIL.Image")
import dagster as dg  # noqa: E402

ROOT = Path(__file__).parent.parent / "assets"
FF = imageio_ffmpeg.get_ffmpeg_exe()


def cls(where, name):
    spec = importlib.util.spec_from_file_location("tricks_" + where.replace("/", "_"), ROOT / where / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return getattr(mod, name)


def ff(*args):
    subprocess.run([FF, "-v", "error", "-y", *args], check=True)


def seconds(path):
    said = subprocess.run([FF, "-hide_banner", "-i", str(path)], capture_output=True, text=True, encoding="utf-8", errors="replace").stderr
    h, m, s = re.search(r"Duration: (\d+):(\d+):([\d.]+)", said).groups()
    return int(h) * 3600 + int(m) * 60 + float(s)


def loud(path, start, length):
    """How loud a stretch is, in dB."""
    said = subprocess.run([FF, "-hide_banner", "-ss", str(start), "-t", str(length), "-i", str(path), "-af", "volumedetect", "-f", "null", "-"], capture_output=True, text=True, encoding="utf-8", errors="replace").stderr
    return float(re.search(r"mean_volume: (-?[\d.]+|-inf)", said).group(1))


def materialize(component, df, key="rows"):
    @dg.asset(key=key)
    def source():
        return df

    out = dg.materialize([source, *component.build_defs(SimpleNamespace(path=ROOT)).assets])
    assert out.success
    return out.output_for_node(component.asset_name)


def test_several_pictures_go_to_the_model_in_order(monkeypatch, tmp_path):
    genai = pytest.importorskip("google.genai")
    asked, png = [], io.BytesIO()
    Image.new("RGB", (9, 9), "green").save(png, "PNG")

    def answer(**kw):
        asked.append(kw)
        return SimpleNamespace(candidates=[SimpleNamespace(content=SimpleNamespace(parts=[SimpleNamespace(inline_data=SimpleNamespace(data=png.getvalue()))]))])

    monkeypatch.setattr(genai, "Client", lambda **kw: SimpleNamespace(models=SimpleNamespace(generate_content=answer)))
    monkeypatch.setenv("GEMINI_API_KEY", "x")
    for name in ("red", "blue"):
        Image.new("RGB", (9, 9), name).save(tmp_path / f"{name}.png")
    df = pd.DataFrame({"n": [1, 2], "a": [str(tmp_path / "red.png")] * 2, "b": [str(tmp_path / "blue.png"), None]})
    c = cls("ai/gemini_image_generation", "GeminiImageGenerationComponent")(
        asset_name="made", upstream_asset_key="rows", prompt_template="Both, {n}", input_image_column="a", more_image_columns=["b"], image_size="2K",
        output_dir=str(tmp_path / "out"))
    made = materialize(c, df)
    assert len(asked) == 1  # the row without its second picture isn't paid for
    sent = [p.inline_data.data for p in asked[0]["contents"][1:]]
    assert sent == [(tmp_path / "red.png").read_bytes(), (tmp_path / "blue.png").read_bytes()]
    assert asked[0]["config"].image_config.image_size == "2K"
    assert "source image not found" in str(made.filter(like="error").iloc[1].tolist())


class Omni:
    def __init__(self):
        self.asked, self.sent = [], []
        self.interactions = SimpleNamespace(create=self._create)
        self.files = SimpleNamespace(upload=self._upload, get=lambda name: SimpleNamespace(name=name, uri="https://files/" + name, state=SimpleNamespace(name="ACTIVE")))

    def _upload(self, file):
        self.sent.append(file)
        return SimpleNamespace(name="files/abc")

    def _create(self, **kw):
        self.asked.append(kw)
        return SimpleNamespace(steps=[SimpleNamespace(type="model_output", content=[SimpleNamespace(type="video", data=base64.b64encode(b"mp4").decode())])])


def video_step(tmp_path, **kw):
    return cls("ai/veo_video_generation", "VeoVideoGenerationComponent")(asset_name="v", upstream_asset_key="rows", prompt_template="Go", output_dir=str(tmp_path / "v"), backend="gemini_api", **kw)


def test_from_one_picture_to_another_and_changing_a_video(tmp_path):
    for name in ("red", "blue"):
        Image.new("RGB", (9, 9), name).save(tmp_path / f"{name}.png")
    (tmp_path / "in.mp4").write_bytes(b"x")
    df = pd.DataFrame({"a": [str(tmp_path / "red.png")], "b": [str(tmp_path / "blue.png")], "v": [str(tmp_path / "in.mp4")]})
    omni = Omni()
    assert video_step(tmp_path, image_column="a", last_image_column="b").run(df, client=omni)["video_status"].tolist() == ["generated"]
    kinds = [x["type"] for x in omni.asked[0]["input"]]
    assert kinds == ["image", "image", "text"] and base64.b64decode(omni.asked[0]["input"][1]["data"]) == (tmp_path / "blue.png").read_bytes()
    assert video_step(tmp_path, video_column="v", filename_template="new.mp4").run(df, client=omni)["video_status"].tolist() == ["generated"]
    ask = omni.asked[1]
    assert omni.sent == [str(tmp_path / "in.mp4")] and ask["input"][0] == {"type": "video", "uri": "https://files/files/abc"}
    assert "aspect_ratio" not in ask["response_format"] and "duration" not in ask["response_format"] and "framing" not in ask["input"][1]["text"]
    gone = video_step(tmp_path, video_column="v", filename_template="x.mp4").run(df.assign(v=None), client=omni)
    assert gone["video_status"].tolist() == ["failed"] and len(omni.asked) == 2
    with pytest.raises(ValueError):
        video_step(tmp_path, image_column="a", video_column="v")


def test_music_is_paid_for_once(tmp_path):
    asked = []

    def create(**kw):
        asked.append(kw)
        if "bad" in kw["input"]:
            raise RuntimeError("no")
        return SimpleNamespace(output_audio=SimpleNamespace(data=base64.b64encode(b"song").decode()), output_text="la")

    client = SimpleNamespace(interactions=SimpleNamespace(create=create))
    M = cls("ai/gemini_music_generation", "GeminiMusicGenerationComponent")
    c = M(asset_name="m", upstream_asset_key="rows", prompt_template="Calm {mood}", output_dir=str(tmp_path), filename_template="{mood}.mp3", max_songs=2)
    df = pd.DataFrame({"mood": ["a/b", "bad", "late"]})
    first = c.run(df, client=client)
    assert first["music_status"].tolist() == ["generated", "failed", "skipped_max_songs"] and Path(first["music_path"][0]).read_bytes() == b"song"
    assert asked[0]["model"] == "lyria-4" and "no singing" in asked[0]["input"]
    c.run(df.head(1), client=client)
    assert len(asked) == 2
    with pytest.raises(ValueError):
        M(asset_name="m", upstream_asset_key="rows", output_dir="x")


def test_a_new_voice_starts_when_the_old_one_did(tmp_path):
    ff("-f", "lavfi", "-i", "color=blue:s=90x160:d=6", "-f", "lavfi", "-i", "sine=200:d=6", "-pix_fmt", "yuv420p", str(tmp_path / "talk.mp4"))
    ff("-f", "lavfi", "-i", "sine=900:d=1", str(tmp_path / "one.mp3"))
    ff("-f", "lavfi", "-i", "sine=900:d=1.8", str(tmp_path / "two.mp3"))
    df = pd.DataFrame([
        {"local_path": str(tmp_path / "talk.mp4"), "start_seconds": 4.0, "end_seconds": 5.4, "text": "dos", "audio_path": str(tmp_path / "two.mp3")},
        {"local_path": str(tmp_path / "talk.mp4"), "start_seconds": 1.0, "end_seconds": 2.0, "text": "uno", "audio_path": str(tmp_path / "one.mp3")},
        {"local_path": str(tmp_path / "gone.mp4"), "start_seconds": 0.0, "end_seconds": 1.0, "text": "x", "audio_path": str(tmp_path / "one.mp3")},
    ])
    D = cls("transforms/video_dub", "VideoDubComponent")
    out = materialize(D(asset_name="dub", upstream_asset_key="rows", output_dir=str(tmp_path / "out"), audio_column="audio_path", original_volume=0), df)
    good, bad = out.to_dict("records")
    assert abs(seconds(good["video_path"]) - 6) < 0.2 and [x["text"] for x in good["segments"]] == ["uno", "dos"]
    assert loud(good["video_path"], 1.1, 0.8) > -40 and loud(good["video_path"], 2.4, 1.2) < -60 and loud(good["video_path"], 4.1, 1.2) > -40
    assert good["segments"][1]["start_seconds"] == 4.0 and good["segments"][1]["end_seconds"] <= 6
    assert "can't read the video" in bad["dub_error"] and pd.isna(bad["video_path"])
    under = D(asset_name="dub", upstream_asset_key="rows", output_dir=str(tmp_path / "soft"), audio_column="audio_path").run(df.head(2))
    assert loud(under["video_path"][0], 2.4, 1.2) > -60  # the original, softly
    words = D(asset_name="dub", upstream_asset_key="rows").run(df.head(2))
    assert words["video_path"][0] == str(tmp_path / "talk.mp4") and words["segments"][0][0] == {"start_seconds": 1.0, "end_seconds": 2.0, "text": "uno"}


def test_pictures_and_music_become_a_video(tmp_path):
    Image.new("RGB", (400, 300), "red").save(tmp_path / "a.jpg")
    Image.new("RGBA", (30, 80), "blue").save(tmp_path / "b.png")
    ff("-f", "lavfi", "-i", "sine=440:d=1", str(tmp_path / "song.mp3"))
    C = cls("transforms/video_compose", "VideoComposeComponent")
    c = C(asset_name="v", upstream_asset_key="rows", video_column="p", output_dir=str(tmp_path / "o"), picture_seconds=1.5, music_file=str(tmp_path / "song.mp3"), aspect_ratio="9:16")
    made = c.compose(pd.DataFrame({"p": [str(tmp_path / "a.jpg"), str(tmp_path / "b.png")]}))
    assert made["scenes"] == 2 and abs(made["duration_seconds"] - 3) < 0.3
    assert loud(made["video_path"], 1.3, 0.8) > -45 > loud(made["video_path"], 2.9, 0.1)  # plays on past its own end, then fades
    with pytest.raises(ValueError, match="music file not found"):
        c.model_copy(update={"music_file": "nope.mp3"}).compose(pd.DataFrame({"p": [str(tmp_path / "a.jpg")]}))


def test_one_picture_in_every_size(tmp_path):
    Image.new("RGB", (400, 300), "red").save(tmp_path / "a.jpg")
    c = cls("transforms/image_transform_asset", "ImageTransformAssetComponent")(
        asset_name="s", upstream_asset_key="rows", output_dir=str(tmp_path / "o"), sizes={"square": [100, 100], "story": [90, 160]})
    out = materialize(c, pd.DataFrame({"file_path": [str(tmp_path / "a.jpg")]}))
    assert out["size"].tolist() == ["square", "story"] and [Image.open(p).size for p in out["transformed_path"]] == [(100, 100), (90, 160)]


def test_lists_of_objects_become_columns():
    df = pd.DataFrame({"file": ["a", "b"], "text": ["all", "all"], "segments": [[{"start": 0, "text": "x"}, {"start": 2, "text": "y"}], []]})
    c = cls("transforms/array_exploder", "ArrayExploderComponent")(asset_name="lines", upstream_asset_key="rows", column="segments", drop_nulls=True, spread_fields=True)
    out = materialize(c, df)
    assert out.to_dict("records") == [{"file": "a", "start": 0, "text": "x"}, {"file": "a", "start": 2, "text": "y"}]
