import subprocess
import types

import pytest


def test_words_go_to_their_sentence_and_count_from_the_start_of_the_recording(mod):
    answer = types.SimpleNamespace(
        segments=[{"start": 0, "end": 2, "text": " Hi there."}, types.SimpleNamespace(start=2, end=4, text=" Bye.")],
        words=[{"word": "Hi", "start": 0.1, "end": 0.5}, {"word": "there", "start": 0.5, "end": 1.9}, {"word": "Bye", "start": 2.2, "end": 4.3}])
    got = mod._timed_segments(answer, 1200.0)
    assert [(s["start_seconds"], s["end_seconds"], s["text"], [w["word"] for w in s["words"]]) for s in got] == [
        (1200.0, 1202.0, "Hi there.", ["Hi", "there"]), (1202.0, 1204.0, "Bye.", ["Bye"])]
    assert mod._timed_segments(types.SimpleNamespace(text="no times"), 0) == []


def test_sound_is_taken_out_of_a_video_and_small_recordings_go_as_they_are(mod, tmp_path):
    pytest.importorskip("imageio_ffmpeg")
    video, silent, sound = (str(tmp_path / n) for n in ("a.mp4", "silent.mp4", "a.mp3"))
    make = [mod._ffmpeg_path(), "-loglevel", "error", "-y", "-f", "lavfi", "-i", "testsrc=s=64x64:d=1"]
    subprocess.run([*make, "-f", "lavfi", "-i", "sine=d=1", video], check=True)
    subprocess.run([*make, silent], check=True)
    subprocess.run([mod._ffmpeg_path(), "-loglevel", "error", "-y", "-f", "lavfi", "-i", "sine=d=1", sound], check=True)
    work = tmp_path / "work"
    work.mkdir()
    (part, offset), = mod._sendable_parts(video, str(work))
    assert part.endswith("part000.mp3") and offset == 0
    assert mod._sendable_parts(sound, str(work)) == [(sound, 0.0)]
    assert mod._sendable_parts(silent, str(work)) == []
