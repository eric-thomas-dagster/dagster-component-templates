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
        if kw["model"].startswith("lyria"):
            return SimpleNamespace(output_audio=SimpleNamespace(data=base64.b64encode(b"song").decode()), output_text="")
        return SimpleNamespace(steps=[SimpleNamespace(type="model_output", content=[SimpleNamespace(type="video", data=base64.b64encode(clip.read_bytes()).decode())])])

    ready = lambda **kw: SimpleNamespace(name="files/a", uri="https://files/a", state=SimpleNamespace(name="ACTIVE"))  # noqa: E731
    files = SimpleNamespace(upload=ready, get=ready)
    monkeypatch.setattr(genai, "Client", lambda **kw: SimpleNamespace(models=SimpleNamespace(generate_content=picture), interactions=SimpleNamespace(create=video), files=files))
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


def filmed(folder, *names, size="160x90"):
    folder.mkdir(exist_ok=True)
    for name in names:
        subprocess.run([ffmpeg.get_ffmpeg_exe(), "-v", "error", "-f", "lavfi", "-i", f"testsrc=s={size}:d=4", "-f", "lavfi", "-i", "sine=300:d=4", "-pix_fmt", "yuv420p", str(folder / name)], check=True)
    return folder


@pytest.fixture
def speech(monkeypatch, tmp_path):
    """Stand-ins for the services that write down, translate and speak."""
    litellm = pytest.importorskip("litellm")
    subprocess.run([ffmpeg.get_ffmpeg_exe(), "-v", "error", "-f", "lavfi", "-i", "sine=900:d=0.8", str(tmp_path / "said.mp3")], check=True)
    asked = SimpleNamespace(spoken=[], models=[])

    def transcription(file, **kw):
        assert file.name.endswith(".mp3")
        return SimpleNamespace(text="Hello there. Goodbye.", segments=[{"start": 0.5, "end": 1.5, "text": "Hello there."}, {"start": 2.0, "end": 3.0, "text": "Goodbye."}], words=[])

    def completion(messages, **kw):
        asked.models.append(messages)
        text = '{"new_text": "Hola."}' if "Hello there.\n" in messages[-1]["content"] or messages[-1]["content"].rstrip().endswith("Hello there.") else '{"new_text": "Adios."}'
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=text), finish_reason="stop")], usage=SimpleNamespace(prompt_tokens=1, completion_tokens=1, total_tokens=2), model="x")

    def say(**kw):
        asked.spoken.append(kw["input"])
        return SimpleNamespace(content=(tmp_path / "said.mp3").read_bytes())

    for name, stand_in in (("transcription", transcription), ("completion", completion), ("speech", say)):
        monkeypatch.setattr(litellm, name, stand_in)
    monkeypatch.setenv("OPENAI_API_KEY", "x")
    monkeypatch.chdir(tmp_path)
    return asked


@pytest.mark.parametrize("template", ["subtitle_videos", "translate_subtitles", "dub_videos"])
def test_subtitles_and_a_new_voice(speech, tmp_path, template):
    film = filmed(tmp_path / "films", "talk.mp4") / "talk.mp4"
    result = run(template, tmp_path, listen_to="file", file=str(film))
    video = result.output_for_node("mine_video").iloc[0]
    assert Path(video["clip_path"]).is_file() and video["clip_path"] != str(film) and video["clip_seconds"] == pytest.approx(4, abs=0.2)
    words = Path(video["subtitles_path"]).read_text(encoding="utf-8")
    assert ("Hello there." in words) == (template == "subtitle_videos") and ("Hola." in words and "Adios." in words) == (template != "subtitle_videos")
    assert speech.spoken == (["Hola.", "Adios."] if template == "dub_videos" else [])
    assert "00:00:00,5" in words and "00:00:02,0" in words


def test_two_pictures_go_together(google, tmp_path):
    made = run("try_on", tmp_path).output_for_node("mine_pictures")
    assert len(made) == 2 and [len(c["contents"]) for c in google.pictures] == [3, 3]
    first = [c["contents"][1].inline_data.data for c in google.pictures]
    assert first == [(tmp_path / "photos" / "red mug.jpg").read_bytes()] * 2


@pytest.mark.parametrize("template,answers,count", [
    ("restore_photos", {}, 2), ("sharper_photos", {}, 2), ("sketch_to_photo", {}, 2), ("colouring_pages", {}, 2), ("profile_pictures", {}, 2), ("product_colours", {}, 6),
    ("translate_pictures", {}, 4), ("redesign_room", {}, 4), ("furniture_in_room", {}, 2), ("logo_on_things", {}, 3), ("ad_pictures", {"headlines": ["Fresh: every day?", "Two"]}, 2)])
def test_every_kind_of_picture(google, tmp_path, template, answers, count):
    made = run(template, tmp_path, **answers).output_for_node("mine_pictures")
    assert len(made) == len(google.pictures) == count and made["picture"].nunique() == count and all(Path(p).is_file() for p in made["picture"])
    assert not any("{" in c["contents"][0] for c in google.pictures)


def test_a_film_a_change_and_music(google, tmp_path):
    film = run("film_from_ideas", tmp_path).output_for_node("mine_video")
    assert film["scenes"] == 3 and isinstance(google.videos[0]["input"], str)
    changed = run("before_after", tmp_path, after=str(tmp_path / "photos" / "blue mug.PNG")).output_for_node("mine_clips")
    assert list(changed["video_status"]) == ["generated"] and [x["type"] for x in google.videos[-1]["input"]] == ["image", "image", "text"]
    restyled = run("restyle_videos", tmp_path, folder=str(filmed(tmp_path / "films", "a.mp4", "b.MP4"))).output_for_node("mine_clips")
    assert list(restyled["video_status"]) == ["generated"] * 2 and google.videos[-1]["input"][0]["type"] == "video"
    songs = run("make_music", tmp_path).output_for_node("mine_songs")
    assert list(songs["music_status"]) == ["generated"] * 2


def test_a_story_and_thumbnails(google, speech, tmp_path):
    story = run("picture_story", tmp_path).output_for_node("mine_video")
    assert story["scenes"] == 3 and len(google.pictures) == len(speech.spoken) == 3 and story["duration_seconds"] >= 12
    film = filmed(tmp_path / "films", "talk.mp4") / "talk.mp4"
    for _ in range(2):  # again is free, also on Windows
        made = run("video_thumbnails", tmp_path, file=str(film), words_on="30 days").output_for_node("mine_pictures")
    assert made["picture"].nunique() == len(made) == 4 and len(google.pictures) == 3 + 4


def test_what_needs_no_ai(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sizes = run("every_size", tmp_path).output_for_node("mine_sized")
    assert len(sizes) == 10 and Image.open(sizes[sizes["size"] == "story"]["transformed_path"].iloc[0]).size == (1080, 1920)
    assert run("smaller_photos", tmp_path).output_for_node("mine_small")["transformed_path"].str.endswith(".webp").all()
    assert len(run("photo_dates", tmp_path, save_to="csv").output_for_node("mine_details")) == 2 and "exif_make" in (tmp_path / "mine.csv").read_text(encoding="utf-8")
    assert run("photo_slideshow", tmp_path, each=1).output_for_node("mine_video")["duration_seconds"] == pytest.approx(2, abs=0.3)
    films = str(filmed(tmp_path / "films", "a.mp4", "b.MOV"))
    sound = run("video_sound", tmp_path, folder=films).output_for_node("mine_sound")
    assert sorted(Path(p).name for p in sound["audio_path"]) == ["a.mp3", "b.mp3"]
    assert run("video_shapes", tmp_path, folder=films).output_for_node("mine_video")["clip_error"].isna().all()
