"""Real ffmpeg (imageio-ffmpeg's static binary) on tiny synthetic clips: scene rendering, held frames for long
narration, captions, the join, the page and a dg.materialize with a separate voice-over asset."""
import json
import os
import subprocess

import dagster as dg
import pandas as pd
import pytest

imageio_ffmpeg = pytest.importorskip("imageio_ffmpeg")
FF = imageio_ffmpeg.get_ffmpeg_exe()


def _clip(path, seconds=2, size="320x240"):
    subprocess.run([FF, "-v", "error", "-y", "-f", "lavfi", "-i", f"testsrc=size={size}:rate=24:duration={seconds}",
                    "-pix_fmt", "yuv420p", str(path)], check=True)
    return str(path)


def _tone(path, seconds):
    subprocess.run([FF, "-v", "error", "-y", "-f", "lavfi", "-i", f"sine=frequency=440:duration={seconds}", str(path)], check=True)
    return str(path)


def _comp(mod, tmp_path, **kw):
    base = dict(asset_name="video", upstream_asset_key="clips", output_dir=str(tmp_path / "site"), caption_column="caption",
                title="Weekly releases", subtitle="Dec 7-11", fps=12, caption_font_size=20)
    base.update(kw)
    return mod.VideoComposeComponent(**base)


def test_compose_scenes_captions_and_page(mod, tmp_path):
    df = pd.DataFrame([
        {"scene": 2, "video_path": _clip(tmp_path / "b.mp4"), "audio_path": _tone(tmp_path / "b.mp3", 3.5), "caption": "Second", "narration": "Two."},
        {"scene": 1, "video_path": _clip(tmp_path / "a.mp4"), "audio_path": None, "caption": "First scene caption", "narration": "One."},
        {"scene": 3, "video_path": None, "audio_path": None, "caption": "no clip"},
    ])
    c = _comp(mod, tmp_path, order_column="scene", aspect_ratio="9:16")
    res = c.compose(df)
    assert res["scenes"] == 2 and res["skipped_rows"] == 1
    # scene 1 = 2s clip, silent; scene 2 = 3.5s narration + 0.4s tail held over a 2s clip
    assert 5.6 < res["duration_seconds"] < 6.4
    probe = subprocess.run([FF, "-hide_banner", "-i", res["video_path"]], capture_output=True, text=True, encoding="utf-8").stderr
    assert "720x1280" in probe and "aac" in probe and "h264" in probe
    files = set(res["files"])
    assert {"video.mp4", "index.html", "storyboard.json"} <= files and any(f.startswith("archive/") for f in files)
    page = open(os.path.join(res["output_dir"], "index.html"), encoding="utf-8").read()
    assert 'src="video.mp4"' in page and "First scene caption" in page and "Dec 7-11" in page
    board = json.load(open(os.path.join(res["output_dir"], "storyboard.json"), encoding="utf-8"))
    assert [b["caption"] for b in board] == ["First scene caption", "Second"] and board[1]["has_voiceover"]


def test_no_extend_and_validation(mod, tmp_path):
    df = pd.DataFrame([{"video_path": _clip(tmp_path / "a.mp4"), "audio_path": _tone(tmp_path / "a.mp3", 4)}])
    res = _comp(mod, tmp_path, extend_to_audio=False, caption_column=None, aspect_ratio="16:9", keep_history=False).compose(df)
    assert 1.8 < res["duration_seconds"] < 2.3 and "archive" not in str(res["files"])
    with pytest.raises(ValueError, match="nothing to compose"):
        _comp(mod, tmp_path).compose(pd.DataFrame([{"video_path": None}]))
    with pytest.raises(ValueError, match="video_column"):
        _comp(mod, tmp_path).compose(pd.DataFrame([{"x": 1}]))
    with pytest.raises(ValueError, match=".mp4"):
        _comp(mod, tmp_path, video_filename="out.mov")


def test_dagster_materialize_with_audio_asset(mod, tmp_path):
    clips = pd.DataFrame([{"video_path": _clip(tmp_path / "a.mp4"), "caption": "Hello"},
                          {"video_path": _clip(tmp_path / "b.mp4"), "caption": "World"}])
    voice = pd.DataFrame([{"audio_path": _tone(tmp_path / "a.mp3", 1)}, {"audio_path": _tone(tmp_path / "b.mp3", 1)}])

    @dg.asset(name="clips")
    def _clips():
        return clips

    @dg.asset(name="voice")
    def _voice():
        return voice

    c = _comp(mod, tmp_path, audio_asset_key="voice")
    defs = c.build_defs(None)
    result = dg.materialize([_clips, _voice, *defs.assets])
    assert result.success
    out = result.output_for_node("video")
    assert out["scenes"] == 2 and os.path.isfile(out["video_path"])


def test_clips_keep_their_own_sound(mod, tmp_path):
    ffmpeg = mod.find_ffmpeg() if hasattr(mod, "find_ffmpeg") else FFMPEG
    loud, silent = tmp_path / "loud.mp4", tmp_path / "silent.mp4"
    base = [ffmpeg, "-loglevel", "error", "-y", "-f", "lavfi", "-i", "color=red:s=64x64:d=1"]
    subprocess.run([*base, "-f", "lavfi", "-i", "sine=440:d=1", "-shortest", str(loud)], check=True)
    subprocess.run([*base, str(silent)], check=True)
    assert mod.has_sound(ffmpeg, str(loud)) and not mod.has_sound(ffmpeg, str(silent))

    def loudest(keep):
        c = mod.VideoComposeComponent(asset_name="v", upstream_asset_key="s", output_dir=str(tmp_path / f"out{keep}"), keep_clip_audio=keep, write_page=False)
        made = c.compose(pd.DataFrame({"video_path": [str(loud), str(silent)]}))["video_path"]
        said = subprocess.run([ffmpeg, "-i", made, "-af", "volumedetect", "-f", "null", "-"], capture_output=True, text=True, encoding="utf-8").stderr
        return float(said.split("max_volume: ")[1].split(" dB")[0])

    assert loudest(True) > -40 and loudest(False) < -60
