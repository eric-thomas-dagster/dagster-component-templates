"""The "bundled ffmpeg" block (_ffmpeg_path: the machine's ffmpeg, else the one in the imageio-ffmpeg package) is inlined,
byte-identical, in every component that runs ffmpeg (no shared helper files). This compares the copies and tries one."""
import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_BEGIN, _END = "# BEGIN bundled ffmpeg", "# END bundled ffmpeg"
COMPONENTS = [
    "assets/transforms/audio_transform_asset",
    "assets/transforms/video_frame_extract_asset",
    "assets/transforms/video_audio_extract_asset",
    "assets/transforms/video_metadata_extractor",
    "assets/source/synthetic_video_generator",
    "assets/ai/video_scene_summarizer",
    "assets/ai/audio_transcriber",
    "assets/ai/audio_diarized_transcriber",
    "assets/ai/litellm_audio_transcription",
    "assets/transforms/video_clip_maker",
    "assets/transforms/video_dub",
]


def _block(d):
    t = (ROOT / d / "component.py").read_text(encoding="utf-8")
    return t[t.index(_BEGIN): t.index(_END)]


@pytest.mark.parametrize("d", COMPONENTS)
def test_same_block_and_the_package_that_brings_ffmpeg(d):
    assert _block(d) == _block(COMPONENTS[0])
    assert "imageio-ffmpeg" in (ROOT / d / "requirements.txt").read_text(encoding="utf-8")


def _load():
    scope = {}
    exec(_block(COMPONENTS[0]), scope)
    return scope["_ffmpeg_path"]


def test_uses_the_bundled_one_and_puts_it_on_path_under_its_plain_name(tmp_path, monkeypatch):
    import shutil
    import sys
    import types
    bundled = tmp_path / "ffmpeg-some-platform-v7.exe"
    bundled.write_bytes(b"binary")
    bundled.chmod(0o755)
    monkeypatch.setitem(sys.modules, "imageio_ffmpeg", types.SimpleNamespace(get_ffmpeg_exe=lambda: str(bundled)))
    monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path))
    monkeypatch.setenv("PATH", str(tmp_path / "nothing"))
    found = _load()()
    assert Path(found).stem == "ffmpeg" and Path(found).read_bytes() == b"binary"
    assert os.path.samefile(shutil.which("ffmpeg"), found)
    assert os.path.samefile(_load()(), found) and os.environ["PATH"].count("dagster_ffmpeg") == 1


def test_a_wrong_path_and_no_package_say_what_to_do(monkeypatch, tmp_path):
    import sys
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(RuntimeError, match="Clear that setting"):
        _load()("/nowhere/ffmpeg")
    monkeypatch.setitem(sys.modules, "imageio_ffmpeg", None)
    with pytest.raises(RuntimeError, match="pip install imageio-ffmpeg"):
        _load()()
