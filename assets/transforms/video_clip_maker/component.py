"""Cut clips out of videos, shape them for phones and put the words on screen.

One clip per row: which video, and from when to when (leave the times out for the whole video, e.g. to add subtitles).
Captions follow the speech, from a transcript with times, and are drawn with Pillow, so it works without fonts or a
special ffmpeg. The same words are saved as an .srt file next to each clip.
"""
import os
import re
import subprocess
import tempfile
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
import pandas as pd
from pydantic import Field

SIZES = {"9:16": (1080, 1920), "1:1": (1080, 1080), "4:5": (1080, 1350), "16:9": (1920, 1080)}
_FONTS = (
    "C:/Windows/Fonts/arialbd.ttf", "C:/Windows/Fonts/msyhbd.ttc", "C:/Windows/Fonts/YuGothB.ttc", "C:/Windows/Fonts/malgunbd.ttf", "C:/Windows/Fonts/Nirmala.ttc",
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf", "/System/Library/Fonts/Supplemental/Arial Unicode.ttf", "/System/Library/Fonts/PingFang.ttc",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf", "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
)


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, float) and v != v) or v == ""


def caption_lines(segments: List[Dict[str, Any]], start: float, end: float, max_chars: int) -> List[Tuple[float, float, str]]:
    """What to show when, in seconds from the start of the clip: a few words at a time, as they are said."""
    words: List[Tuple[float, float, str, bool]] = []
    for seg in segments:
        a, b, text = float(seg["start_seconds"]), float(seg["end_seconds"]), str(seg.get("text") or "").split()
        timed = seg.get("words")
        timed = [] if timed is None else list(timed)
        if timed:
            # Speech services leave the punctuation out of the single words; the sentence has it.
            said = text if len(text) == len(timed) else [str(w["word"]) for w in timed]
            words += [(float(w["start_seconds"]), float(w["end_seconds"]), t, k == len(timed) - 1) for k, (w, t) in enumerate(zip(timed, said))]
        elif text:  # no times per word: share the segment out by length
            total, at = sum(len(t) + 1 for t in text), a
            for k, t in enumerate(text):
                until = at + (b - a) * (len(t) + 1) / total
                words.append((at, until, t, k == len(text) - 1))
                at = until
    words = [w for w in words if w[1] > start and w[0] < end]
    groups: List[List[Tuple[float, float, str, bool]]] = []
    for w in words:
        now = groups[-1] if groups else None
        if (now is None or len(" ".join(x[2] for x in now)) + 1 + len(w[2]) > max_chars or w[0] - now[-1][1] > 0.6
                or re.search(r"[.!?\u2026\u3002]$", now[-1][2])):
            groups.append([w])
        else:
            now.append(w)
    for n in range(len(groups) - 1, 0, -1):  # a sentence's last word on its own reads badly
        before, g = groups[n - 1], groups[n]
        if len(g) == 1 and g[0][0] - before[-1][1] <= 0.6 and not re.search(r"[.!?\u2026\u3002]$", before[-1][2]) and len(" ".join(x[2] for x in before + g)) <= max_chars * 1.5:
            groups[n - 1: n + 1] = [before + g]
    out = []
    for n, g in enumerate(groups):
        following = groups[n + 1][0][0] if n + 1 < len(groups) else end
        until = following if following - g[-1][1] < 0.6 else g[-1][1] + 0.3  # stay up through a short pause
        a, b = max(g[0][0], start) - start, min(until, end) - start
        if out and a < out[-1][1]:
            a = out[-1][1]
        if b - a > 0.03:
            out.append((round(a, 3), round(b, 3), " ".join(x[2] for x in g)))
    return out


def srt(lines: List[Tuple[float, float, str]]) -> str:
    def at(s: float) -> str:
        ms = round(s * 1000)
        return f"{ms // 3600000:02d}:{ms // 60000 % 60:02d}:{ms // 1000 % 60:02d},{ms % 1000:03d}"
    return "".join(f"{n}\n{at(a)} --> {at(b)}\n{text}\n\n" for n, (a, b, text) in enumerate(lines, 1))


def _font(text: str, size: int, chosen: Optional[str]) -> Any:
    """A bold font that has every letter in `text`; else the chosen one, or the one that comes with Pillow."""
    from PIL import ImageFont

    if chosen:
        return ImageFont.truetype(chosen, size)
    letters = sorted({c for c in text if not c.isspace()})
    for path in _FONTS:
        if not os.path.isfile(path):
            continue
        font = ImageFont.truetype(path, size)
        missing = bytes(font.getmask("\uffff"))
        if all(ord(c) < 128 or bytes(font.getmask(c)) != missing for c in letters):
            return font
    return ImageFont.load_default(size=size)


def draw_caption(text: str, width: int, height: int, font: Any, size: int, position: str, path: str) -> None:
    """White words with a dark edge on a see-through picture the size of the video."""
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    lines: List[str] = []
    for word in text.split():
        longer = f"{lines[-1]} {word}" if lines else word
        if lines and draw.textlength(longer, font=font) <= width * 0.86:
            lines[-1] = longer
        else:
            lines.append(word)
    step, edge = round(size * 1.2), max(2, round(size * 0.1))
    # Phone apps put their own buttons and text over the lowest fifth of a tall video.
    top = {"top": height * 0.1, "middle": (height - step * len(lines)) / 2, "bottom": height * (0.76 if height > width else 0.92) - step * len(lines)}[position]
    for n, line in enumerate(lines):
        draw.text((width / 2, top + step * (n + 0.5)), line, font=font, fill=(255, 255, 255, 255), stroke_width=edge, stroke_fill=(0, 0, 0, 235), anchor="mm")
    img.save(path)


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


class VideoClipMakerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Cut a clip out of a video for every row, shape it for phones and put the words on screen.

    Example:
        ```yaml
        type: dagster_community_components.VideoClipMakerComponent
        attributes:
          asset_name: talk_shorts
          upstream_asset_key: talk_moments
          output_dir: shorts
        ```
    """

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="One row per clip: which video, and from when to when (e.g. from video_moment_picker).")
    video_column: str = Field(default="local_path", description="Column with the path of the video on this machine.")
    start_column: Optional[str] = Field(default="start_seconds", description="Column with where the clip starts, in seconds. Empty, or no such column: the start of the video.")
    end_column: Optional[str] = Field(default="end_seconds", description="Column with where the clip ends, in seconds. Empty, or no such column: the end of the video.")
    title_column: Optional[str] = Field(default="title", description="Column with the clip's title, used in its file name.")
    shape: Literal["9:16", "1:1", "4:5", "16:9", "same"] = Field(default="9:16", description="The shape of the clip: 9:16 for Shorts, Reels and TikTok, 1:1 or 4:5 for feeds, 16:9 for wide, or 'same' as the video.")
    fit: Literal["fill", "whole"] = Field(default="fill", description="When the shape is different: 'fill' cuts off the sides, 'whole' keeps the whole picture over a blurred background (better for screen recordings and slides).")
    keep_side: Literal["left", "center", "right"] = Field(default="center", description="With 'fill', which part of the picture to keep.")
    captions: bool = Field(default=True, description="Show the words on screen as they are said.")
    segments_column: str = Field(default="segments", description="Column with what was said and when: a list of {start_seconds, end_seconds, text}, as the transcription steps write it. No such column: no captions.")
    caption_position: Literal["bottom", "middle", "top"] = Field(default="bottom", description="Where the words go.")
    caption_size: int = Field(default=80, ge=10, le=400, description="Size of the words, in pixels on a 1080 wide video.")
    caption_max_letters: int = Field(default=22, ge=5, le=200, description="About how many letters to show at once.")
    caption_font: Optional[str] = Field(default=None, description="Path of a font file (.ttf or .otf). Empty: a bold font from this machine.")
    title_seconds: float = Field(default=0, ge=0, description="Show the clip's title at the top for this many seconds at the start. 0: don't show it.")
    output_dir: str = Field(description="Folder to save the clips in.")
    ffmpeg_binary: str = Field(default="ffmpeg", description="ffmpeg to use. Leave as it is to use this machine's, or the one that comes with this step.")
    partition_type: Optional[Literal["dynamic"]] = Field(default=None, description="'dynamic': one run for each video, from a sensor that adds a partition for every new file. Unset: all of them in every run.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partitions, the same as in the steps before this one.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    def make_clip(self, ffmpeg: str, row: Dict[str, Any], out: str) -> Dict[str, Any]:
        """Make one clip and its .srt; usable without Dagster."""
        video = row.get(self.video_column)
        if _blank(video) or not os.path.isfile(str(video)):
            raise FileNotFoundError(f"There is no video at {video!r}")
        about = subprocess.run([ffmpeg, "-hide_banner", "-i", str(video)], capture_output=True, text=True, encoding="utf-8", errors="replace").stderr
        size = re.search(r"Video: .*?, (\d{2,5})x(\d{2,5})", about)
        length = re.search(r"Duration: (\d+):(\d+):([\d.]+)", about)
        if not size or not length:
            raise ValueError(f"{video} isn't a video ffmpeg can read")
        whole = int(length[1]) * 3600 + int(length[2]) * 60 + float(length[3])
        start = row.get(self.start_column) if self.start_column else None
        end = row.get(self.end_column) if self.end_column else None
        start = 0.0 if _blank(start) else max(0.0, float(start))
        end = whole if _blank(end) else min(whole, float(end))
        if end - start < 0.1:
            raise ValueError(f"The clip would run from {start:g} to {end:g} seconds, and the video is {whole:g} seconds long")
        w, h = int(size[1]), int(size[2])
        if re.search(r"rotation of -?(90|270)", about):  # filmed upright on a phone
            w, h = h, w
        if self.shape == "same":
            w, h = w // 2 * 2, h // 2 * 2
            chain = f"[0:v]scale={w}:{h},setsar=1[v]"
        else:
            w, h = SIZES[self.shape]
            side = {"left": "0", "center": "(iw-ow)/2", "right": "iw-ow"}[self.keep_side]
            cover = f"scale={w}:{h}:force_original_aspect_ratio=increase,crop={w}:{h}"
            if self.fit == "fill":
                chain = f"[0:v]{cover}:{side}:(ih-oh)/2,setsar=1[v]"
            else:
                chain = (f"[0:v]split[back][front];[back]{cover},gblur=sigma=40,eq=brightness=-0.12[b];"
                         f"[front]scale={w}:{h}:force_original_aspect_ratio=decrease[f];[b][f]overlay=(W-w)/2:(H-h)/2,setsar=1[v]")
        said = row.get(self.segments_column)
        said = list(said) if isinstance(said, (list, tuple)) or hasattr(said, "tolist") else []
        lines = caption_lines(said, start, end, self.caption_max_letters)
        args = [ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-ss", f"{start:.3f}", "-t", f"{end - start:.3f}", "-i", str(video)]
        show, inputs = "[v]", 1
        title = row.get(self.title_column) if self.title_column else None
        px = max(12, round(self.caption_size * min(w, h) / 1080))
        with tempfile.TemporaryDirectory() as work:
            if self.title_seconds and not _blank(title):
                top = "top" if not (self.captions and lines and self.caption_position == "top") else "middle"
                draw_caption(str(title), w, h, _font(str(title), px, self.caption_font), px, top, os.path.join(work, "title.png"))
                args += ["-i", os.path.join(work, "title.png")]
                chain += f";{show}[{inputs}:v]overlay=0:0:enable='lt(t,{self.title_seconds:g})'[t]"
                show, inputs = "[t]", inputs + 1
            if self.captions and lines:
                font = _font(" ".join(t for _, _, t in lines), px, self.caption_font)
                draw_caption("", w, h, font, px, self.caption_position, os.path.join(work, "none.png"))
                # One picture after the other, each for as long as its words are up.
                playlist, at = ["ffconcat version 1.0"], 0.0
                for n, (a, b, text) in enumerate(lines):
                    if a > at:
                        playlist += ["file none.png", f"duration {a - at:.3f}"]
                    draw_caption(text, w, h, font, px, self.caption_position, os.path.join(work, f"{n}.png"))
                    playlist += [f"file {n}.png", f"duration {b - a:.3f}"]
                    at = b
                playlist += ["file none.png", "duration 1", "file none.png"]
                with open(os.path.join(work, "captions.txt"), "w", encoding="utf-8") as f:
                    f.write("\n".join(playlist))
                args += ["-f", "concat", "-safe", "0", "-i", os.path.join(work, "captions.txt")]
                chain += f";{show}[{inputs}:v]overlay=0:0:eof_action=repeat[c]"
                show = "[c]"
            args += ["-filter_complex", chain, "-map", show, "-map", "0:a:0?", "-t", f"{end - start:.3f}", "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
                     "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "160k", "-ac", "2", "-movflags", "+faststart", out]
            done = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if done.returncode:
            raise RuntimeError(f"ffmpeg couldn't make the clip: {done.stderr.strip()[-500:]}")
        words = None
        if lines:
            words = os.path.splitext(out)[0] + ".srt"
            with open(words, "w", encoding="utf-8") as f:
                f.write(srt(lines))
        return {"clip_path": out, "subtitles_path": words, "clip_seconds": round(end - start, 2), "clip_error": None}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        if self.partition_type and not self.dynamic_partition_name:
            raise ValueError("partition_type 'dynamic' needs dynamic_partition_name")

        @dg.asset(
            partitions_def=dg.DynamicPartitionsDefinition(name=self.dynamic_partition_name) if self.partition_type else None,
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name, kinds={"video"},
            description=self.description or "Clips cut out of the videos, with the words on screen.",
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if isinstance(upstream, dict):  # one frame per partition
                upstream = pd.concat(list(upstream.values()), ignore_index=True) if upstream else pd.DataFrame()
            if component.video_column not in upstream.columns:
                raise ValueError(f"There is no {component.video_column!r} column with the videos in {component.upstream_asset_key}: it has {list(upstream.columns)}")
            ffmpeg = _ffmpeg_path(component.ffmpeg_binary)
            folder = os.path.abspath(component.output_dir)
            os.makedirs(folder, exist_ok=True)
            made: List[Dict[str, Any]] = []
            used: set = set()
            for n, row in enumerate(upstream.to_dict(orient="records"), 1):
                title = row.get(component.title_column) if component.title_column else None
                parts = [os.path.splitext(os.path.basename(str(row[component.video_column])))[0], "" if _blank(title) else str(title)]
                base = name = "-".join(p for p in (re.sub(r"[^\w]+", "-", x.lower()).strip("-")[:60].strip("-") for x in parts) if p) or f"clip-{n}"
                again = 2
                while name in used:
                    name, again = f"{base}-{again}", again + 1
                used.add(name)
                try:
                    made.append(component.make_clip(ffmpeg, row, os.path.join(folder, f"{name}.mp4")))
                    context.log.info(f"{n}/{len(upstream)}: {name}.mp4, {made[-1]['clip_seconds']:g} seconds")
                except Exception as e:
                    made.append({"clip_path": None, "subtitles_path": None, "clip_seconds": None, "clip_error": str(e)})
                    context.log.warning(f"{n}/{len(upstream)}: {name}: {e}")
            bad = [m["clip_error"] for m in made if m["clip_error"]]
            if made and len(bad) == len(made):
                raise RuntimeError(f"No clip could be made. {bad[0]}")
            columns = ["clip_path", "subtitles_path", "clip_seconds", "clip_error"]
            out = upstream.reset_index(drop=True).drop(columns=[c for c in (component.segments_column, *columns) if c in upstream.columns])
            out = pd.concat([out, pd.DataFrame(made, columns=columns)], axis=1)
            shown = pd.DataFrame([{"clip": os.path.basename(m["clip_path"] or ""), "seconds": m["clip_seconds"], "problem": m["clip_error"] or ""} for m in made[:20]])
            context.add_output_metadata({
                "dagster/row_count": len(out), "clips": len(made) - len(bad), "clips_that_failed": len(bad), "folder": dg.MetadataValue.path(folder),
                "preview": dg.MetadataValue.md(shown.to_markdown(index=False) if len(shown) else "There was nothing to cut."),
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
