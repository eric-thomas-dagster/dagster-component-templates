import os
import subprocess

import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("PIL")
pytest.importorskip("imageio_ffmpeg")


def seg(a, b, text, words=None):
    return {"start_seconds": a, "end_seconds": b, "text": text, "words": words or []}


def words(*items):
    return [{"word": w, "start_seconds": a, "end_seconds": b} for w, a, b in items]


def test_captions_follow_the_words_and_take_the_punctuation_from_the_sentence(mod):
    s = [seg(10, 13, "Hello there, world. Bye.", words(("Hello", 10, 10.4), ("there", 10.4, 10.8), ("world", 10.8, 11.2), ("Bye", 12.5, 13)))]
    assert mod.caption_lines(s, 10, 20, 40) == [(0, 1.5, "Hello there, world."), (2.5, 3.3, "Bye.")]


def test_captions_without_word_times_share_the_segment_out(mod):
    got = mod.caption_lines([seg(0, 4, "aaaa bbbb cccc dddd")], 0, 4, 9)
    assert [t for _, _, t in got] == ["aaaa bbbb", "cccc dddd"] and got[0][1] == pytest.approx(2.0) and got[1][1] == 4


def test_only_what_is_said_in_the_clip_and_no_lonely_last_word(mod):
    s = [seg(0, 2, "before"), seg(5, 8, "one two three four."), seg(20, 22, "after")]
    assert [t for _, _, t in mod.caption_lines(s, 4, 10, 14)] == ["one two three four."]


def test_srt(mod):
    assert mod.srt([(0, 1.5, "Hi"), (3661.2, 3662, "Bye")]) == "1\n00:00:00,000 --> 00:00:01,500\nHi\n\n2\n01:01:01,200 --> 01:01:02,000\nBye\n\n"


@pytest.fixture()
def video(mod, tmp_path):
    path = str(tmp_path / "it's a talk.mp4")
    subprocess.run([mod._ffmpeg_path(), "-loglevel", "error", "-y", "-f", "lavfi", "-i", "testsrc=s=320x180:r=10:d=4", "-f", "lavfi", "-i", "sine=d=4", "-shortest", path], check=True)
    return path


def _look(mod, path):
    return subprocess.run([mod._ffmpeg_path(), "-hide_banner", "-i", path], capture_output=True, text=True, encoding="utf-8", errors="replace").stderr


@pytest.mark.parametrize("fit", ["fill", "whole"])
def test_a_run_makes_clips_and_keeps_the_rows_it_could_not_do(mod, video, tmp_path, fit):
    @dg.asset
    def moments():
        return pd.DataFrame({"local_path": [video, video, "gone.mp4"], "start_seconds": [1.0, None, 0], "end_seconds": [2.5, None, 1], "title": ["What? A \"title\"/", "", "x"],
                             "segments": [[seg(1, 2, "Grüße an alle.")], None, []]})

    out_dir = str(tmp_path / "out")
    d = mod.VideoClipMakerComponent(asset_name="shorts", upstream_asset_key="moments", output_dir=out_dir, fit=fit, title_seconds=1).build_defs(None)
    out = dg.materialize([moments, *d.assets]).output_for_node("shorts")
    assert [os.path.basename(p) if isinstance(p, str) else None for p in out.clip_path] == ["it-s-a-talk-what-a-title.mp4", "it-s-a-talk.mp4", None]
    assert out.clip_seconds[0] == 1.5 and "no video" in out.clip_error[2] and "segments" not in out
    said = _look(mod, out.clip_path[0])
    assert "1080x1920" in said and "Audio: aac" in said and "Duration: 00:00:01.5" in said
    assert "Grüße" in open(out.subtitles_path[0], encoding="utf-8").read() and not isinstance(out.subtitles_path[1], str)


def test_same_shape_and_the_error_when_nothing_worked(mod, video, tmp_path):
    c = mod.VideoClipMakerComponent(asset_name="a", upstream_asset_key="b", output_dir=str(tmp_path), shape="same")
    c.make_clip(mod._ffmpeg_path(), {"local_path": video}, str(tmp_path / "o.mp4"))
    assert "320x180" in _look(mod, str(tmp_path / "o.mp4"))
    with pytest.raises(ValueError, match="4 seconds long"):
        c.make_clip(mod._ffmpeg_path(), {"local_path": video, "start_seconds": 9}, str(tmp_path / "o.mp4"))
