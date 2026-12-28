"""The picture and video templates run from photo to result, with the real steps and a stand-in for Google that costs nothing."""
import base64
import io
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

genai = pytest.importorskip("google.genai")
ffmpeg = pytest.importorskip("imageio_ffmpeg")
Image = pytest.importorskip("PIL.Image")
import dagster as dg  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from test_designer_pipelines import FILE, build, component_class, ways  # noqa: E402

FOR = {t["id"]: t for t in FILE["templates"]}


@pytest.fixture
def google(monkeypatch, tmp_path):
    clip = tmp_path / "google.mp4"
    subprocess.run([ffmpeg.get_ffmpeg_exe(), "-v", "error", "-f", "lavfi", "-i", "color=blue:s=90x160:d=1", "-f", "lavfi", "-i", "sine=440:d=1", "-pix_fmt", "yuv420p", str(clip)], check=True)
    out = io.BytesIO()
    Image.new("RGB", (90, 160), "green").save(out, "PNG")
    asked = SimpleNamespace(pictures=[], videos=[])

    def picture(**kw):
        asked.pictures.append(kw)
        return SimpleNamespace(candidates=[SimpleNamespace(content=SimpleNamespace(parts=[SimpleNamespace(inline_data=SimpleNamespace(data=out.getvalue()))]))])

    def video(**kw):
        asked.videos.append(kw)
        return SimpleNamespace(steps=[SimpleNamespace(type="model_output", content=[SimpleNamespace(type="video", data=base64.b64encode(clip.read_bytes()).decode())])])

    monkeypatch.setattr(genai, "Client", lambda **kw: SimpleNamespace(models=SimpleNamespace(generate_content=picture), interactions=SimpleNamespace(create=video)))
    monkeypatch.setenv("GEMINI_API_KEY", "x")
    monkeypatch.chdir(tmp_path)
    return asked


def run(template, tmp_path, **answers):
    (tmp_path / "photos").mkdir(exist_ok=True)
    for name in ("red mug.jpg", "blue mug.PNG"):
        Image.new("RGB", (60, 60), name.split()[0]).save(tmp_path / "photos" / name)
    (tmp_path / "photos" / "notes.txt").write_text("not a photo", encoding="utf-8")
    given = {**ways(FOR[template])[0], "folder": str(tmp_path / "photos"), "file": str(tmp_path / "photos" / "red mug.jpg"), **answers}
    steps = build(FOR[template], given, name="mine")
    assets = []
    for s in steps:
        assets += component_class(s["component"])[0](**s["attributes"]).build_defs(SimpleNamespace(path=tmp_path)).assets
    result = dg.materialize(assets)
    assert result.success
    return result


def test_a_product_in_every_scene_and_only_paid_once(google, tmp_path):
    for _ in range(2):
        made = run("product_scenes", tmp_path, scenes=["On a table: morning", "On a beach"], shape="1:1").output_for_node("mine_pictures")
    assert len(made) == len(google.pictures) == 4 and all(Path(p).is_file() for p in made["picture"]) and made["picture"].nunique() == 4
    assert "On a table: morning" in google.pictures[0]["contents"][0] and google.pictures[0]["config"].image_config.aspect_ratio == "1:1"


@pytest.mark.parametrize("template,said", [("same_background", "plain white"), ("redraw_photos", "watercolour")])
def test_every_photo_is_changed(google, tmp_path, template, said):
    made = run(template, tmp_path).output_for_node("mine_pictures")
    assert len(made) == 2 and all(said in c["contents"][0] and len(c["contents"]) == 2 for c in google.pictures)
    assert google.pictures[0]["config"].image_config is None  # the shape of the photo


def test_own_style_and_ideas(google, tmp_path):
    run("redraw_photos", tmp_path, style="", own_style="an old travel poster")
    assert "as an old travel poster." in google.pictures[0]["contents"][0]
    made = run("pictures_from_ideas", tmp_path).output_for_node("mine_pictures")
    assert len(made) == 2 and google.pictures[-1]["contents"] == ["A courier on a bike in the rain. Style: a warm, realistic photo. No text, logos or watermark."]


def test_photos_move(google, tmp_path):
    made = run("photos_to_videos", tmp_path, sound=False).output_for_node("mine_clips")
    assert list(made["video_status"]) == ["generated", "generated"]
    picture, text = google.videos[0]["input"]
    assert picture["type"] == "image" and "No sound." in text["text"]
    assert google.videos[0]["response_format"] == {"type": "video", "aspect_ratio": "9:16", "duration": "5s"}


def test_one_photo_becomes_one_video(google, tmp_path):
    result = run("product_video", tmp_path, scenes=["On a table", "In a hand", "On a shelf", "Outside"])
    assert len(google.pictures) == len(google.videos) == 4
    video = result.output_for_node("mine_video")
    assert video["scenes"] == 4 and Path(video["video_path"]).is_file() and 3.5 < video["duration_seconds"] < 5
    said = subprocess.run([ffmpeg.get_ffmpeg_exe(), "-i", video["video_path"], "-af", "volumedetect", "-f", "null", "-"], capture_output=True, text=True, encoding="utf-8").stderr
    assert float(said.split("max_volume: ")[1].split(" dB")[0]) > -40
