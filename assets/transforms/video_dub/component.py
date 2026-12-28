"""Put a new voice on a video, line by line, and keep the words with their times for subtitles.

One row per spoken line: which video, when it was said, the new text and a recording of it. Every line starts when the
original did. A line that is too long for its place is spoken a bit faster, and the next one waits when that isn't
enough. The original sound stays underneath, softly. Without recordings only the lines are put together, for subtitles
in another language: the video keeps its own sound.
"""
import os
import re
import subprocess
import tempfile
import wave
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator

# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization

RATE = 44100


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, float) and v != v) or not str(v).strip()


class VideoDubComponent(dg.Component, dg.Model, dg.Resolvable):
    """Put a new voice on a video, line by line, e.g. in another language."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="One row per spoken line: the video, when it was said, the new text and the recording of it.")
    video_column: str = Field(default="local_path", description="Column with the path of the video.")
    start_column: str = Field(default="start_seconds", description="Column with when the line starts, in seconds.")
    end_column: str = Field(default="end_seconds", description="Column with when the line ends, in seconds.")
    text_column: str = Field(default="text", description="Column with the new text of the line, for the subtitles.")
    audio_column: Optional[str] = Field(default=None, description="Column with the recording of the line, e.g. audio_path from a text-to-speech step. Empty: the video keeps its own sound, and only the lines are put together for subtitles.")
    original_volume: float = Field(default=0.1, description="How loud the original sound stays under the new voice, from 0 (gone) to 1.")
    max_speed: float = Field(default=1.4, description="How much faster a line may be spoken to fit in its place.")
    output_dir: str = Field(default="dubbed", description="Folder to save the videos in.")
    ffmpeg_binary: str = Field(default="ffmpeg", description="ffmpeg to use. Leave as it is to use this machine's, or the one that comes with this step.")
    partition_type: Optional[Literal["dynamic"]] = Field(default=None, description="'dynamic': one run for each video, from a sensor that adds a partition for every new file. Unset: all of them in every run.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partitions, the same as in the steps before this one.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    def _sound(self, ffmpeg: str, path: str, speed: float = 1.0):
        """A recording as mono samples, spoken faster when asked."""
        import numpy as np
        steps = []
        while speed > 2:  # older versions of ffmpeg go up to twice as fast in one step
            steps, speed = [*steps, "atempo=2"], speed / 2
        steps += [f"atempo={speed:.4f}"] if speed > 1 else []
        done = subprocess.run([ffmpeg, "-v", "error", "-i", path, *(["-af", ",".join(steps)] if steps else []), "-f", "s16le", "-ac", "1", "-ar", str(RATE), "-"], capture_output=True)
        if done.returncode:
            raise RuntimeError(f"can't read {os.path.basename(path)}: {done.stderr.decode('utf-8', 'replace').strip()[-300:]}")
        return np.frombuffer(done.stdout, dtype="<i2")

    def dub(self, ffmpeg: str, video: str, lines: List[Dict[str, Any]], out: str) -> List[Dict[str, Any]]:
        """Make one video; returns the lines with the times they are really spoken."""
        import numpy as np
        said = subprocess.run([ffmpeg, "-hide_banner", "-i", video], capture_output=True, text=True, encoding="utf-8", errors="replace").stderr or ""
        found = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", said)
        if not found:
            raise RuntimeError(f"can't read the video {os.path.basename(video)}")
        length = int(found[1]) * 3600 + int(found[2]) * 60 + float(found[3])
        track = np.zeros(int(length * RATE) + 1, dtype=np.int32)
        spoken, free = [], 0.0
        for n, line in enumerate(lines):
            start = max(line["start_seconds"], free)
            if start >= length:
                break
            sound = self._sound(ffmpeg, line["audio"])
            until = max(lines[n + 1]["start_seconds"] if n + 1 < len(lines) else length, line["end_seconds"])
            room = max(until - start, 0.2)
            if len(sound) / RATE > room:
                sound = self._sound(ffmpeg, line["audio"], min(self.max_speed, len(sound) / RATE / room))
            at = int(start * RATE)
            sound = sound[: len(track) - at]
            track[at : at + len(sound)] += sound
            free = start + len(sound) / RATE
            spoken.append({"start_seconds": round(start, 2), "end_seconds": round(free, 2), "text": line["text"]})
        with tempfile.TemporaryDirectory() as folder:
            voice = os.path.join(folder, "voice.wav")
            with wave.open(voice, "wb") as fh:
                fh.setnchannels(1)
                fh.setsampwidth(2)
                fh.setframerate(RATE)
                fh.writeframes(np.clip(track, -32768, 32767).astype("<i2").tobytes())
            under = self.original_volume > 0 and re.search(r"Stream #0:\S+.*Audio:", said)
            mix = (f"[0:a]aresample={RATE},aformat=channel_layouts=stereo,volume={self.original_volume}[o];[1:a]aformat=channel_layouts=stereo[v];"
                   "[o][v]amix=inputs=2:duration=longest:normalize=0[a]") if under else "[1:a]aformat=channel_layouts=stereo[a]"
            done = subprocess.run([ffmpeg, "-v", "error", "-y", "-i", video, "-i", voice, "-filter_complex", mix, "-map", "0:v:0", "-map", "[a]", "-c:v", "copy",
                                   "-c:a", "aac", "-b:a", "160k", "-t", f"{length:.3f}", "-movflags", "+faststart", out], capture_output=True, text=True, encoding="utf-8", errors="replace")
            if done.returncode:
                raise RuntimeError(f"ffmpeg couldn't make the video: {done.stderr.strip()[-300:]}")
        return spoken

    def run(self, df: pd.DataFrame, log=None) -> pd.DataFrame:
        """Dub every video in df; usable without Dagster."""
        needed = [self.video_column, self.start_column, self.end_column, self.text_column, *([self.audio_column] if self.audio_column else [])]
        missing = [c for c in needed if c not in df.columns]
        if missing:
            raise ValueError(f"There is no column {missing[0]!r}; there are {list(df.columns)}")
        ffmpeg = _ffmpeg_path(self.ffmpeg_binary) if self.audio_column else None
        folder = os.path.abspath(self.output_dir)
        made, used = [], set()
        for video, group in df.groupby(self.video_column, sort=False):
            rows = sorted((r for r in group.to_dict(orient="records") if not _blank(r[self.text_column]) and not _blank(r[self.start_column])), key=lambda r: float(r[self.start_column]))
            lines = [{"start_seconds": float(r[self.start_column]), "end_seconds": float(r[self.start_column] if _blank(r[self.end_column]) else r[self.end_column]),
                      "text": str(r[self.text_column]).strip(), "audio": r.get(self.audio_column) if self.audio_column else None} for r in rows]
            result = {"local_path": str(video), "video_path": None, "segments": [], "lines": len(lines), "lines_without_voice": 0, "dub_error": None}
            try:
                if not self.audio_column:
                    result.update(video_path=str(video), segments=[{k: v for k, v in x.items() if k != "audio"} for x in lines])
                else:
                    voiced = [x for x in lines if not _blank(x["audio"]) and os.path.isfile(str(x["audio"]))]
                    if not voiced:
                        raise RuntimeError("none of its lines has a recording")
                    os.makedirs(folder, exist_ok=True)
                    base = name = os.path.splitext(os.path.basename(str(video)))[0]
                    while name in used:
                        name = f"{base}-{len(used)}"
                    used.add(name)
                    out = os.path.join(folder, f"{name}.mp4")
                    if os.path.abspath(str(video)) == out:
                        raise RuntimeError("output_dir is the folder of the video itself, which would be overwritten")
                    result.update(segments=self.dub(ffmpeg, str(video), voiced, out), video_path=out, lines_without_voice=len(lines) - len(voiced))
            except Exception as exc:  # one bad video must not lose the others
                result["dub_error"] = str(exc)
            if log:
                log.info(f"{os.path.basename(str(video))}: {result['dub_error'] or str(len(result['segments'])) + ' lines'}")
            made.append(result)
        return pd.DataFrame(made, columns=["local_path", "video_path", "segments", "lines", "lines_without_voice", "dub_error"])

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        if self.partition_type and not self.dynamic_partition_name:
            raise ValueError("partition_type 'dynamic' needs dynamic_partition_name")

        @dg.asset(
            partitions_def=dg.DynamicPartitionsDefinition(name=self.dynamic_partition_name) if self.partition_type else None,
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name, kinds={"video"}, description=self.description or "The videos with their new voice.",
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if isinstance(upstream, dict):  # one frame per partition
                upstream = pd.concat(list(upstream.values()), ignore_index=True) if upstream else pd.DataFrame()
            out = component.run(upstream, context.log)
            bad = out["dub_error"].dropna()
            if len(out) and len(bad) == len(out):
                raise RuntimeError(f"No video could be made: {bad.iloc[0]}")
            shown = out.drop(columns=["segments"]).head(20)
            context.add_output_metadata({
                "dagster/row_count": len(out), "videos": len(out) - len(bad), "videos_that_failed": len(bad),
                "preview": dg.MetadataValue.md(shown.to_markdown(index=False) if len(shown) else "There were no lines."),
            })
            return out

        return dg.Definitions(assets=[_asset])


# BEGIN bundled ffmpeg (inlined per component; keep copies identical, see tests/test_bundled_ffmpeg_drift.py)
def _ffmpeg_path(binary=None):
    """The ffmpeg to run: `binary` if this machine has it, else the one that comes with the imageio-ffmpeg package.

    That one has the platform in its file name, so it is copied once to a folder of its own as plain "ffmpeg" and the folder
    is put on PATH: libraries like Whisper start "ffmpeg" by that name themselves.
    """
    import os
    import shutil
    import tempfile

    binary = binary or "ffmpeg"
    found = shutil.which(binary)
    if found:
        return found
    if binary != "ffmpeg":
        raise RuntimeError(f"There is no ffmpeg at {binary!r}. Clear that setting to use the one that comes with this step.")
    try:
        import imageio_ffmpeg
    except ImportError as e:
        raise RuntimeError("This step needs ffmpeg. Run `pip install imageio-ffmpeg`, or install ffmpeg on this computer.") from e
    bundled = imageio_ffmpeg.get_ffmpeg_exe()
    folder = os.path.join(tempfile.gettempdir(), "dagster_ffmpeg", os.path.splitext(os.path.basename(bundled))[0])
    target = os.path.join(folder, "ffmpeg.exe" if os.name == "nt" else "ffmpeg")
    if not os.path.exists(target) or os.path.getsize(target) != os.path.getsize(bundled):
        os.makedirs(folder, exist_ok=True)
        part = f"{target}.{os.getpid()}"
        shutil.copy2(bundled, part)
        try:
            os.replace(part, target)
        except OSError:  # another run got there first and is using it
            os.remove(part)
    if folder not in os.environ.get("PATH", "").split(os.pathsep):
        os.environ["PATH"] = folder + os.pathsep + os.environ.get("PATH", "")
    return target
# END bundled ffmpeg
