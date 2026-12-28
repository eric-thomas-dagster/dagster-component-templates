"""VideoComposeComponent -- stitch per-scene clips, voice-overs and captions into one video plus a web page.

Upstream is a DataFrame with one row per scene: a clip path column (veo_video_generation's `video_path`) and,
optionally, an audio path column (litellm_text_to_speech's `audio_path`) and a caption column. Rows from a second
asset (e.g. the voice-over) can be joined in by position with `audio_asset_key`. Each scene is scaled and
cropped to the output size, its voice-over laid over it (the last frame is held if the narration runs longer
than the clip), the caption burned in near the bottom, and the scenes are joined into one H.264/AAC MP4.

It also writes an index.html that plays the video and lists the storyboard, and returns
{output_dir, files, video_path, ...}, the same shape as html_dashboard, so static_site_publish can put the
page on GitHub Pages, Netlify, Vercel or S3 as-is.

ffmpeg comes from `ffmpeg_path`, else the ffmpeg on PATH, else the static binary bundled with imageio-ffmpeg
(so Dagster+ Serverless needs no system install). Captions are drawn with Pillow, not ffmpeg's drawtext, so
no font file has to exist on the machine.
"""
import html
import json
import os
import re
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator

SIZES = {"9:16": (720, 1280), "16:9": (1280, 720), "1:1": (1080, 1080)}


PICTURES = (".jpg", ".jpeg", ".png", ".webp")


def find_ffmpeg(explicit: Optional[str] = None) -> str:
    """ffmpeg_path, else ffmpeg on PATH, else imageio-ffmpeg's bundled static binary."""
    if explicit:
        return explicit
    on_path = shutil.which("ffmpeg")
    if on_path:
        return on_path
    try:
        import imageio_ffmpeg
    except ImportError as exc:
        raise RuntimeError("ffmpeg not found: install ffmpeg, or pip install imageio-ffmpeg (bundles a static binary)") from exc
    return imageio_ffmpeg.get_ffmpeg_exe()


def media_duration(ffmpeg: str, path: str) -> float:
    """Duration in seconds, read from ffmpeg's own probe output (no ffprobe needed)."""
    proc = subprocess.run([ffmpeg, "-hide_banner", "-i", path], capture_output=True, text=True, encoding="utf-8")
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", proc.stderr or "")
    if not m:
        raise ValueError(f"could not read the duration of {path}")
    h, mi, s = m.groups()
    return int(h) * 3600 + int(mi) * 60 + float(s)


def has_sound(ffmpeg: str, path: str) -> bool:
    proc = subprocess.run([ffmpeg, "-hide_banner", "-i", path], capture_output=True, text=True, encoding="utf-8", errors="replace")
    return bool(re.search(r"Stream #0:\S+.*Audio:", proc.stderr or ""))


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, float) and v != v) or not str(v).strip()


def caption_png(text: str, width: int, height: int, path: str, font_size: int, position: Literal["bottom", "top", "center"]) -> None:
    """A transparent full-frame PNG with the caption wrapped in a rounded dark band."""
    from PIL import Image, ImageDraw, ImageFont
    img = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    try:
        font = ImageFont.load_default(size=font_size)
    except TypeError:  # Pillow < 10.1 has no sized default font
        font = ImageFont.load_default()
    max_w = int(width * 0.86)
    words, lines, line = str(text).split(), [], ""
    for w in words:
        trial = f"{line} {w}".strip()
        if draw.textlength(trial, font=font) <= max_w or not line:
            line = trial
        else:
            lines.append(line)
            line = w
    if line:
        lines.append(line)
    gap = int(font_size * 0.3)
    heights = [draw.textbbox((0, 0), ln, font=font)[3] for ln in lines]
    block_h = sum(heights) + gap * (len(lines) - 1)
    block_w = max(draw.textlength(ln, font=font) for ln in lines)
    pad = int(font_size * 0.6)
    y0 = {"bottom": int(height * 0.80) - block_h, "top": int(height * 0.08), "center": (height - block_h) // 2}[position]
    x0 = (width - block_w) / 2
    draw.rounded_rectangle([x0 - pad, y0 - pad, x0 + block_w + pad, y0 + block_h + pad], radius=pad, fill=(10, 16, 30, 190))
    y = y0
    for ln, h in zip(lines, heights):
        draw.text(((width - draw.textlength(ln, font=font)) / 2, y), ln, font=font, fill=(255, 255, 255, 255))
        y += h + gap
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


class VideoComposeComponent(dg.Component, dg.Model, dg.Resolvable):
    """Join per-scene clips + voice-over + captions into one MP4 and a page that plays it (publishable as-is)."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="One row per scene with a clip path (e.g. veo_video_generation's output).")
    video_column: str = Field(default="video_path", description="Column with each scene's clip path. Rows without a clip are skipped.")
    audio_asset_key: Optional[str] = Field(
        default=None, description="Optional second asset with the voice-over rows (e.g. litellm_text_to_speech), joined to the scenes by position.")
    audio_column: Optional[str] = Field(default="audio_path", description="Column with each scene's voice-over path (in upstream or audio_asset_key). Missing files mean a silent scene.")
    caption_column: Optional[str] = Field(default=None, description="Column with the on-screen caption per scene (leave unset for none).")
    order_column: Optional[str] = Field(default=None, description="Sort scenes by this column (default: row order).")
    aspect_ratio: Literal["9:16", "16:9", "1:1"] = Field(default="9:16", description="Output frame: 9:16 is 720x1280, 16:9 is 1280x720, 1:1 is 1080x1080.")
    fps: int = Field(default=30, description="Output frame rate.")
    extend_to_audio: bool = Field(default=True, description="Hold a clip's last frame when its narration runs longer than the clip.")
    tail_seconds: float = Field(default=0.4, description="Silence after each scene's narration before the next scene.")
    caption_position: Literal["bottom", "top", "center"] = Field(default="bottom", description="Where captions sit.")
    caption_font_size: int = Field(default=44, description="Caption size in pixels at the output resolution.")
    keep_clip_audio: bool = Field(default=False, description="Keep each clip's own sound: quietly under the voice-over, or as it is when there is none.")
    picture_seconds: float = Field(default=4.0, description="How long a still picture stays on screen, when a scene is a picture (jpg, png, webp) instead of a clip. It zooms in slowly.")
    music_file: Optional[str] = Field(default=None, description="A music file to play under the whole video. It starts over when it is too short, and fades out at the end.")
    music_volume: float = Field(default=0.3, description="How loud the music is, from 0 to 1.")
    output_dir: str = Field(description="Folder for the video, index.html and storyboard.json.")
    video_filename: str = Field(default="video.mp4", description="Name of the joined MP4 in output_dir.")
    title: str = Field(default="Video", description="Page title (also shown above the video).")
    subtitle: Optional[str] = Field(default=None, description="Line under the title, e.g. the week covered.")
    write_page: bool = Field(default=True, description="Write index.html (video player + storyboard) next to the MP4.")
    keep_history: bool = Field(default=True, description="Also copy the MP4 to archive/<date>.mp4 so past videos stay published.")
    ffmpeg_path: Optional[str] = Field(default=None, description="ffmpeg binary (default: PATH, then imageio-ffmpeg's bundled binary).")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if not self.video_filename.lower().endswith(".mp4"):
            raise ValueError("video_filename must end in .mp4")
        if self.fps <= 0 or self.caption_font_size <= 0:
            raise ValueError("fps and caption_font_size must be positive")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Video Compose", editable=True)

    # ------------------------------------------------------------------ helpers

    def scenes(self, df: pd.DataFrame, audio_df: Optional[pd.DataFrame] = None) -> List[Dict[str, Any]]:
        """Scene rows in order, with clip, audio and caption resolved; rows without a clip file dropped."""
        if self.video_column not in df.columns:
            raise ValueError(f"video_column {self.video_column!r} not in columns {list(df.columns)}")
        if self.order_column:
            df = df.sort_values(self.order_column, kind="stable")
        rows = df.reset_index(drop=True).to_dict(orient="records")
        audio_rows = audio_df.reset_index(drop=True).to_dict(orient="records") if audio_df is not None else None
        if audio_rows is not None and self.audio_column and audio_rows and self.audio_column not in audio_rows[0]:
            raise ValueError(f"audio_column {self.audio_column!r} not in audio asset columns {list(audio_rows[0])}")
        out = []
        for i, row in enumerate(rows):
            clip = row.get(self.video_column)
            if _blank(clip) or not os.path.isfile(str(clip)):
                continue
            src = audio_rows[i] if audio_rows is not None and i < len(audio_rows) else row
            audio = src.get(self.audio_column) if self.audio_column else None
            audio = str(audio) if not _blank(audio) and os.path.isfile(str(audio)) else None
            caption = row.get(self.caption_column) if self.caption_column else None
            if _blank(caption) and audio_rows is not None and self.caption_column:
                caption = src.get(self.caption_column)
            out.append({"index": i, "clip": str(clip), "audio": audio, "caption": None if _blank(caption) else str(caption), "row": row})
        return out

    def _from_picture(self, ffmpeg: str, picture: str, workdir: str, n: int) -> str:
        """A clip of a still picture that slowly gets closer."""
        w, h = SIZES[self.aspect_ratio]
        frames = max(1, round(self.picture_seconds * self.fps))
        out = os.path.join(workdir, f"picture_{n}.mp4")
        upright = os.path.join(workdir, f"picture_{n}.png")
        from PIL import Image, ImageOps
        with Image.open(picture) as im:  # twice the size, so the slow zoom doesn't shake
            ImageOps.fit(ImageOps.exif_transpose(im).convert("RGB"), (w * 2, h * 2)).save(upright)
        self._ffmpeg([ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-i", upright, "-vf",
                      f"zoompan=z='1+0.08*on/{frames}':x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':d={frames}:s={w}x{h}:fps={self.fps},format=yuv420p",
                      "-frames:v", str(frames), "-c:v", "libx264", "-preset", "veryfast", "-crf", "18", out], f"picture {n}")
        return out

    def _add_music(self, ffmpeg: str, video: str, workdir: str) -> None:
        if not os.path.isfile(self.music_file):
            raise ValueError(f"music file not found: {self.music_file}")
        length = media_duration(ffmpeg, video)
        fade = min(2.0, length / 4)
        out = os.path.join(workdir, "with_music.mp4")
        self._ffmpeg([ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-i", video, "-stream_loop", "-1", "-i", self.music_file, "-filter_complex",
                      f"[1:a]aresample=44100,aformat=channel_layouts=stereo,volume={self.music_volume},afade=t=out:st={length - fade:.3f}:d={fade:.3f}[m];"
                      f"[0:a][m]amix=inputs=2:duration=first:normalize=0[a]",
                      "-map", "0:v", "-map", "[a]", "-c:v", "copy", "-c:a", "aac", "-b:a", "160k", "-t", f"{length:.3f}", "-movflags", "+faststart", out], "the music")
        shutil.move(out, video)

    def _render_scene(self, ffmpeg: str, scene: Dict[str, Any], workdir: str, n: int) -> str:
        w, h = SIZES[self.aspect_ratio]
        clip_len = media_duration(ffmpeg, scene["clip"])
        length = clip_len
        if scene["audio"]:
            audio_len = media_duration(ffmpeg, scene["audio"]) + self.tail_seconds
            length = max(clip_len, audio_len) if self.extend_to_audio else clip_len
        args = [ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-i", scene["clip"]]
        inputs = 1
        audio_idx = cap_idx = None
        if scene["audio"]:
            args += ["-i", scene["audio"]]
            audio_idx, inputs = inputs, inputs + 1
        if scene["caption"]:
            png = os.path.join(workdir, f"caption_{n}.png")
            caption_png(scene["caption"], w, h, png, self.caption_font_size, self.caption_position)
            args += ["-i", png]
            cap_idx, inputs = inputs, inputs + 1
        hold = max(0.0, length - clip_len)
        v = (f"[0:v]scale={w}:{h}:force_original_aspect_ratio=increase,crop={w}:{h},setsar=1,fps={self.fps},"
             f"tpad=stop_mode=clone:stop_duration={hold:.3f},format=yuv420p[v0]")
        chain = [v]
        last = "v0"
        if cap_idx is not None:
            chain.append(f"[{last}][{cap_idx}:v]overlay=0:0:format=auto,format=yuv420p[v1]")
            last = "v1"
        silence = f"anullsrc=channel_layout=stereo:sample_rate=44100,atrim=0:{length:.3f}"
        own = self.keep_clip_audio and has_sound(ffmpeg, scene["clip"])
        if audio_idx is not None and own:
            chain.append(f"[{audio_idx}:a]aresample=44100,apad[na];[0:a]aresample=44100,volume=0.25,apad[ca];"
                         f"[na][ca]amix=inputs=2:duration=first,atrim=0:{length:.3f}[a]")
        elif audio_idx is not None:
            chain.append(f"[{audio_idx}:a]aresample=44100,aformat=channel_layouts=stereo,apad,atrim=0:{length:.3f}[a]")
        else:
            chain.append(f"[0:a]aresample=44100,aformat=channel_layouts=stereo,apad,atrim=0:{length:.3f}[a]" if own else f"{silence}[a]")
        out = os.path.join(workdir, f"scene_{n:02d}.mp4")
        args += ["-filter_complex", ";".join(chain), "-map", f"[{last}]", "-map", "[a]", "-t", f"{length:.3f}",
                 "-c:v", "libx264", "-preset", "veryfast", "-crf", "21", "-pix_fmt", "yuv420p",
                 "-c:a", "aac", "-b:a", "160k", "-ar", "44100", "-ac", "2", out]
        self._ffmpeg(args, f"scene {n}")
        return out

    @staticmethod
    def _ffmpeg(args: List[str], what: str) -> None:
        proc = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if proc.returncode != 0:
            raise RuntimeError(f"ffmpeg failed on {what}: {(proc.stderr or '').strip()[-800:]}")

    def _page(self, scenes: List[Dict[str, Any]], duration: float, generated_at: str, archive: List[str]) -> str:
        e = html.escape
        board = "".join(
            f"<li><span class=n>{k + 1}</span><div><b>{e(s['caption'] or '')}</b>"
            f"{'<p>' + e(str(s['row'].get('narration'))) + '</p>' if not _blank(s['row'].get('narration')) else ''}</div></li>"
            for k, s in enumerate(scenes))
        past = "".join(f'<a href="archive/{e(a)}">{e(a[:-4])}</a>' for a in sorted(archive, reverse=True)[1:13])
        portrait = self.aspect_ratio == "9:16"
        return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{e(self.title)}</title><style>
:root{{color-scheme:dark}}body{{margin:0;font:16px/1.5 system-ui,-apple-system,Segoe UI,sans-serif;background:#0b1020;color:#e6e9f2}}
main{{max-width:{'980' if portrait else '1100'}px;margin:0 auto;padding:32px 20px;display:grid;gap:28px;grid-template-columns:{'minmax(280px,420px) 1fr' if portrait else '1fr'}}}
header{{grid-column:1/-1}}h1{{margin:0 0 4px;font-size:28px}}.sub{{color:#9aa3b8}}video{{width:100%;border-radius:14px;background:#000;box-shadow:0 10px 40px #0008}}
ol{{list-style:none;padding:0;margin:0;display:grid;gap:12px}}li{{display:flex;gap:12px;background:#141b31;border:1px solid #232c47;border-radius:12px;padding:12px 14px}}
.n{{flex:none;width:28px;height:28px;border-radius:50%;background:#4f46e5;display:grid;place-items:center;font-weight:700}}li p{{margin:4px 0 0;color:#b8c0d4}}
.meta{{color:#9aa3b8;font-size:14px}}.past a{{margin-right:12px;color:#8ab4ff}}
</style></head><body><main><header><h1>{e(self.title)}</h1>{f'<div class=sub>{e(self.subtitle)}</div>' if self.subtitle else ''}</header>
<div><video controls playsinline preload="metadata" src="{e(self.video_filename)}"></video>
<div class=meta>{len(scenes)} scenes · {duration:.0f}s · updated {e(generated_at)}</div></div>
<section><h2>Storyboard</h2><ol>{board}</ol>{f'<p class=past>Earlier: {past}</p>' if past else ''}</section>
</main></body></html>"""

    def compose(self, df: pd.DataFrame, audio_df: Optional[pd.DataFrame] = None, log=None) -> Dict[str, Any]:
        """Render and join the scenes; usable without Dagster."""
        scenes = self.scenes(df, audio_df)
        if not scenes:
            raise ValueError(f"no scene has a clip file in {self.video_column!r}; nothing to compose")
        ffmpeg = find_ffmpeg(self.ffmpeg_path)
        os.makedirs(self.output_dir, exist_ok=True)
        video_path = os.path.join(self.output_dir, self.video_filename)
        with tempfile.TemporaryDirectory() as work:
            parts = []
            for n, s in enumerate(scenes):
                if str(s["clip"]).lower().endswith(PICTURES):
                    s = {**s, "clip": self._from_picture(ffmpeg, s["clip"], work, n)}
                parts.append(self._render_scene(ffmpeg, s, work, n))
                if log:
                    log.info(f"scene {n + 1}/{len(scenes)} rendered ({'voice-over' if s['audio'] else 'silent'}"
                             f"{', caption' if s['caption'] else ''})")
            listing = os.path.join(work, "parts.txt")
            with open(listing, "w", encoding="utf-8") as fh:
                fh.writelines(f"file '{p.replace(os.sep, '/')}'\n" for p in parts)
            self._ffmpeg([ffmpeg, "-hide_banner", "-loglevel", "error", "-y", "-f", "concat", "-safe", "0", "-i", listing,
                          "-c", "copy", "-movflags", "+faststart", video_path], "the final join")
            if self.music_file:
                self._add_music(ffmpeg, video_path, work)
        duration = media_duration(ffmpeg, video_path)
        files = [self.video_filename]
        now = datetime.now(timezone.utc)
        archive = []
        if self.keep_history:
            os.makedirs(os.path.join(self.output_dir, "archive"), exist_ok=True)
            name = f"{now:%Y-%m-%d}.mp4"
            shutil.copyfile(video_path, os.path.join(self.output_dir, "archive", name))
            files.append(f"archive/{name}")
            archive = [f for f in os.listdir(os.path.join(self.output_dir, "archive")) if f.endswith(".mp4")]
        board = [{"scene": k + 1, "caption": s["caption"], "clip": os.path.basename(s["clip"]), "has_voiceover": bool(s["audio"]),
                  **{c: s["row"].get(c) for c in ("narration", "prompt") if not _blank(s["row"].get(c))}} for k, s in enumerate(scenes)]
        with open(os.path.join(self.output_dir, "storyboard.json"), "w", encoding="utf-8") as fh:
            json.dump(board, fh, indent=2, default=str)
        files.append("storyboard.json")
        if self.write_page:
            with open(os.path.join(self.output_dir, "index.html"), "w", encoding="utf-8") as fh:
                fh.write(self._page(scenes, duration, now.strftime("%b %d, %Y %H:%M UTC"), archive))
            files.append("index.html")
        return {"output_dir": os.path.abspath(self.output_dir), "files": files, "video_path": os.path.abspath(video_path),
                "duration_seconds": round(duration, 2), "scenes": len(scenes), "skipped_rows": len(df) - len(scenes)}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        ins = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))}
        if self.audio_asset_key:
            ins["audio"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.audio_asset_key))

        def _df(v: Any, name: str) -> pd.DataFrame:
            if isinstance(v, list):
                v = pd.DataFrame(v)
            if not isinstance(v, pd.DataFrame):
                raise TypeError(f"{name} must be a DataFrame, got {type(v).__name__}")
            return v

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={"video"},
                  description=self.description or f"Scenes joined into {self.video_filename} with a page, in {self.output_dir}.")
        def _compose(context: dg.AssetExecutionContext, upstream: Any, **kwargs) -> Dict[str, Any]:
            audio = kwargs.get("audio")
            result = component.compose(_df(upstream, "upstream"), _df(audio, "audio") if audio is not None else None, log=context.log)
            context.add_output_metadata({
                "video_path": dg.MetadataValue.path(result["video_path"]), "duration_seconds": result["duration_seconds"],
                "scenes": result["scenes"], "skipped_rows": result["skipped_rows"], "files": dg.MetadataValue.json(result["files"]),
            })
            return result

        return dg.Definitions(assets=[_compose])
