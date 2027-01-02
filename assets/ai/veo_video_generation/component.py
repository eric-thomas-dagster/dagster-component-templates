"""VeoVideoGenerationComponent -- generate one short video per DataFrame row with Google's Gemini Omni or Veo.

Uses the native `google-genai` SDK (Gemini API key, or Vertex AI with application-default credentials).
Each row's prompt (a column, or a template filled from the row) starts a Veo generation; the long-running
operation is polled until done and the MP4 is saved to output_dir. An optional image column turns a still
(e.g. from gemini_image_generation) into the video's first frame.

Video generation is billed per second of output. `max_videos` (default 3) caps how many rows one run
generates; rows past the cap are returned with status 'skipped_max_videos', never silently dropped.
`dry_run: true` writes the planned prompts and settings without calling the API.

Output: the upstream rows plus video_path, video_status ('generated' | 'failed' | 'filtered' |
'skipped_max_videos' | 'dry_run'), video_error and video_prompt columns.

Models: with a Gemini API key, Gemini Omni (`gemini-omni-1.2-flash`) through the interactions endpoint. With Vertex AI,
Veo (`veo-3.1-generate-001`, `veo-3.1-fast-generate-001`) through `generate_videos`. Google took Veo off the Gemini API
on 2026-10-22, so a Veo id with a Gemini API key uses Omni instead, and says so in the run's log.

Note: OpenAI's Sora 2 video models and Videos API were shut down on 2026-09-24, so this component targets Google.
"""
import os
import re
import time
from typing import Any, Dict, Literal, Optional

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator


def is_omni(model: str) -> bool:
    """Gemini Omni models make video through the interactions API, not generate_videos."""
    return "gemini-omni" in str(model).lower()


def make_client(backend: str, api_key_env_var: str, project_env_var: str, location: str, api_version: Optional[str] = None,
                api_key: Optional[str] = None):
    """A google-genai client for the Gemini API (API key) or Vertex AI (application-default credentials)."""
    try:
        from google import genai
    except ImportError as exc:
        raise ImportError("google-genai is required: pip install 'google-genai>=1.0'") from exc
    if backend == "vertex_ai":
        project = os.environ.get(project_env_var)
        if not project:
            raise ValueError(f"backend vertex_ai needs a Google Cloud project id in env var {project_env_var}")
        return genai.Client(vertexai=True, project=project, location=location)
    key = api_key or os.environ.get(api_key_env_var) or os.environ.get("GOOGLE_API_KEY")
    if not key:
        raise ValueError(f"{api_key_env_var} is not set (GOOGLE_API_KEY also works)")
    return genai.Client(api_key=key, http_options={"api_version": api_version}) if api_version else genai.Client(api_key=key)


def _slug(text: Any) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]+", "_", str(text)).strip("_")[:80] or "video"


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


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


class VeoVideoGenerationComponent(dg.Component, dg.Model, dg.Resolvable):
    """Generate a short video (MP4) per DataFrame row with Google Gemini Omni or Veo: text-to-video, or image-to-video from a still."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame; each row (up to max_videos) becomes one video.")
    prompt_column: Optional[str] = Field(default=None, description="Column holding each row's video prompt.")
    prompt_template: Optional[str] = Field(
        default=None, description="Prompt built from the row's columns, e.g. 'A slow drone shot over {city} at sunset, {style}'. "
                                  "Used when prompt_column is not set.")
    image_column: Optional[str] = Field(
        default=None, description="Optional column with a local image path or gs:// URI to use as the first frame (image-to-video). gs:// is for Vertex AI only. A row without a picture gets no video.")
    last_image_column: Optional[str] = Field(default=None, description="Optional column with a picture to end on: the video goes from image_column to this one. Omni: 3 to 10 seconds.")
    video_column: Optional[str] = Field(default=None, description="Optional column with a video on this computer to change, instead of making a new one: the prompt says what should be different. Gemini Omni only, up to 15 seconds, and not offered by Google in the EEA, Switzerland and the UK. Keeps its own length and shape.")
    video_model: Optional[str] = Field(default=None, description=(
        "Unset: gemini-omni-1.2-flash with a Gemini API key, veo-3.1-generate-001 on Vertex AI. "
        "Veo is only on Vertex AI now: with a Gemini API key, Omni is used instead of it."))
    backend: Literal["gemini_api", "vertex_ai"] = Field(
        default="gemini_api", description="gemini_api (an API key from Google AI Studio) or vertex_ai (application-default credentials).")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the Gemini connection to use, set up once in this project. Its key is used instead of api_key_env_var, when backend is gemini_api.")
    api_key_env_var: str = Field(
        default="GEMINI_API_KEY", description="gemini_api: env var with the API key (GOOGLE_API_KEY also works).",
        json_schema_extra={"ui:widget": "env_var"})
    project_env_var: str = Field(
        default="GOOGLE_CLOUD_PROJECT", description="vertex_ai: env var with the Google Cloud project id.",
        json_schema_extra={"ui:widget": "env_var"})
    location: str = Field(default="us-central1", description="vertex_ai: region.")
    aspect_ratio: Literal["16:9", "9:16"] = Field(default="16:9", description="16:9 (landscape) or 9:16 (portrait, for Reels / Shorts / TikTok).")
    duration_seconds: Optional[int] = Field(default=8, description="Clip length in seconds (the model decides the allowed values; Omni: 3 to 15, Veo 3.x: 4, 6 or 8).")
    resolution: Optional[Literal["720p", "1080p"]] = Field(default=None, description="720p or 1080p (model default when unset).")
    generate_audio: Optional[bool] = Field(default=None, description="Generate a soundtrack with the video (models that support it).")
    negative_prompt: Optional[str] = Field(default=None, description="What the video should not contain, e.g. 'text overlays, logos'.")
    enhance_prompt: Optional[bool] = Field(default=None, description="Let the model rewrite the prompt for better results.")
    person_generation: Optional[Literal["dont_allow", "allow_adult"]] = Field(default=None, description="Whether people may appear.")
    seed: Optional[int] = Field(default=None, description="Fixed seed for more repeatable results.")
    output_dir: str = Field(description="Folder for the MP4 files.")
    filename_template: str = Field(
        default="{index}.mp4", description="File name per row; any column, plus {index}, e.g. '{product_id}.mp4'.")
    max_videos: int = Field(default=3, description="Most videos generated per run (video is billed per second); extra rows are marked skipped_max_videos.")
    skip_existing: bool = Field(default=True, description="Skip a row whose output file already exists (re-runs don't pay twice).")
    dry_run: bool = Field(default=False, description="Plan only: fill video_prompt and status 'dry_run' without calling the API.")
    poll_interval_seconds: float = Field(default=15.0, description="Seconds between status checks on a running generation.")
    timeout_seconds: float = Field(default=900.0, description="Give up on one video after this many seconds (status 'failed').")
    deps: Optional[List[str]] = Field(default=None, description="Other assets that have to be made first, such as one that brings back earlier files.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if is_omni(self.video_model) and self.backend != "gemini_api":
            raise ValueError("Gemini Omni models need backend: gemini_api (the interactions API is not on Vertex AI)")
        if self.last_image_column and not self.image_column:
            raise ValueError("last_image_column needs image_column, the picture to start from")
        if self.video_column and self.image_column:
            raise ValueError("set video_column or image_column, not both")
        if self.video_column and not is_omni(self.model_used):
            raise ValueError("video_column needs a Gemini Omni model (backend: gemini_api)")
        if not (self.prompt_column or self.prompt_template):
            raise ValueError("set prompt_column or prompt_template")
        if self.max_videos < 0:
            raise ValueError("max_videos must be >= 0")
        if not self.filename_template.lower().endswith(".mp4"):
            raise ValueError("filename_template must end in .mp4")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Veo Video Generation", editable=True)

    # ------------------------------------------------------------------ helpers

    @property
    def model_used(self) -> str:
        """The model a run really uses: Google has no Veo on the Gemini API any more."""
        if self.backend == "gemini_api" and (not self.video_model or "veo-" in self.video_model.lower()):
            return "gemini-omni-1.2-flash"
        return self.video_model or "veo-3.1-generate-001"

    def prompt_for(self, row: Dict[str, Any]) -> str:
        if self.prompt_column:
            if self.prompt_column not in row:
                raise ValueError(f"prompt_column {self.prompt_column!r} not in columns {list(row)}")
            return str(row[self.prompt_column])
        try:
            return self.prompt_template.format(**row)
        except KeyError as exc:
            raise ValueError(f"prompt_template uses missing column {exc}; columns: {list(row)}") from exc

    def path_for(self, row: Dict[str, Any], index: int) -> str:
        try:
            name = self.filename_template.format(index=index, **{k: _slug(v) for k, v in row.items()})
        except KeyError as exc:
            raise ValueError(f"filename_template uses missing column {exc}") from exc
        return os.path.join(self.output_dir, os.path.basename(name))

    def _config(self, types):
        kw = {"number_of_videos": 1, "aspect_ratio": self.aspect_ratio}
        for name in ("duration_seconds", "resolution", "generate_audio", "negative_prompt", "enhance_prompt", "person_generation", "seed"):
            v = getattr(self, name)
            if v is not None:
                kw[name] = v
        return types.GenerateVideosConfig(**kw)

    def _image(self, types, ref: Any):
        if ref is None or (isinstance(ref, float) and ref != ref) or not str(ref).strip():
            return None
        ref = str(ref).strip()
        if ref.startswith("gs://"):
            mime = "image/png" if ref.lower().endswith(".png") else "image/jpeg"
            return types.Image(gcs_uri=ref, mime_type=mime)
        if not os.path.isfile(ref):
            raise FileNotFoundError(f"image not found: {ref}")
        return types.Image.from_file(location=ref)

    def _omni_prompt(self, prompt: str, from_image: bool = False, to_image: bool = False) -> str:
        """Omni takes exclusions, and what a picture is for, in the prompt itself."""
        extra = ["Use the picture as the first frame, and keep what is in it exactly as it looks."] if from_image else []
        if to_image:
            extra = ["Start with the first picture and end with the second picture, both exactly as they look."]
        if not self.video_column:
            extra.append("Vertical 9:16 framing." if self.aspect_ratio == "9:16" else "Landscape 16:9 framing.")
        if self.negative_prompt:
            extra.append(f"Avoid: {self.negative_prompt}.")
        if self.person_generation == "dont_allow":
            extra.append("No people.")
        if self.generate_audio is False:
            extra.append("No sound.")
        return f"{prompt.rstrip()} {' '.join(extra)}"

    def _omni_image(self, ref: Any) -> Optional[Dict[str, str]]:
        import base64
        if ref is None or (isinstance(ref, float) and ref != ref) or not str(ref).strip():
            return None
        ref = str(ref).strip()
        if ref.startswith("gs://"):
            raise ValueError("a gs:// image needs backend: vertex_ai; give a file on this computer")
        if not os.path.isfile(ref):
            raise FileNotFoundError(f"image not found: {ref}")
        with open(ref, "rb") as fh:
            data = fh.read()
        kind = "jpeg" if data[:3] == b"\xff\xd8\xff" else "webp" if data[:4] == b"RIFF" and data[8:12] == b"WEBP" else "png"
        return {"type": "image", "data": base64.b64encode(data).decode("ascii"), "mime_type": f"image/{kind}"}

    def generate_one_omni(self, client, prompt: str, image_ref: Any, path: str, log=None, last_ref: Any = None, video_ref: Any = None) -> Dict[str, Any]:
        """One Gemini Omni interaction; the video comes back in the model output, inline (base64) or as a file to download."""
        import base64
        used = self.model_used
        model = used if used.startswith("models/") else f"models/{used}"
        fmt: Dict[str, Any] = {"type": "video"} if self.video_column else {"type": "video", "aspect_ratio": self.aspect_ratio}
        if self.duration_seconds and not self.video_column:
            fmt["duration"] = f"{int(self.duration_seconds)}s"
        if self.resolution:
            fmt["resolution"] = self.resolution
        if self.resolution == "1080p":
            fmt["delivery"] = "uri"  # too big to come back inline
        image = self._omni_image(image_ref) if self.image_column else None
        last = self._omni_image(last_ref) if self.last_image_column else None
        given = [x for x in (image, last, self._upload(client, video_ref) if self.video_column else None) if x]
        text = self._omni_prompt(prompt, from_image=image is not None, to_image=last is not None)
        it = client.interactions.create(model=model, input=[*given, {"type": "text", "text": text}] if given else text,
                                        generation_config={"max_output_tokens": 65536},
                                        response_modalities=["video"], response_format=fmt)
        texts = []
        for step in getattr(it, "steps", None) or []:
            if getattr(step, "type", None) != "model_output":
                continue
            for part in getattr(step, "content", None) or []:
                if getattr(part, "type", None) == "video" and (getattr(part, "data", None) or getattr(part, "uri", None)):
                    data = base64.b64decode(part.data) if getattr(part, "data", None) else self._download(client, part.uri)
                    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
                    with open(path, "wb") as fh:
                        fh.write(data)
                    return {"status": "generated", "error": None}
                if getattr(part, "type", None) == "text" and getattr(part, "text", None):
                    texts.append(part.text)
        return {"status": "filtered", "error": ("no video returned: " + " ".join(texts)[:300]) if texts else "no video returned"}

    def _download(self, client, uri: str) -> bytes:
        """The video at a Gemini file address."""
        found = re.search(r"files/[^/:?]+", uri)
        if not found:
            raise RuntimeError(f"Google returned a video address that can't be read: {uri}")
        return client.files.download(file=self._ready(client, found.group(0)))

    def _upload(self, client, ref: Any) -> Dict[str, str]:
        """Hand a video to Google, and wait until it can be used."""
        if not os.path.isfile(str(ref)):
            raise FileNotFoundError(f"video not found: {ref}")
        file = self._ready(client, client.files.upload(file=str(ref)).name)
        return {"type": "video", "uri": file.uri}

    def _ready(self, client, name: str):
        started = time.monotonic()
        while True:
            file = client.files.get(name=name)
            state = getattr(getattr(file, "state", None), "name", None) or str(getattr(file, "state", ""))
            if state == "ACTIVE":
                return file
            if state == "FAILED" or time.monotonic() - started > self.timeout_seconds:
                raise RuntimeError(f"Google didn't get the video ready ({state or 'timed out'})")
            time.sleep(self.poll_interval_seconds)

    def generate_one(self, client, types, prompt: str, image_ref: Any, path: str, log=None, last_ref: Any = None, video_ref: Any = None) -> Dict[str, Any]:
        """Start one generation, poll it, save the MP4. Returns {status, error}."""
        if is_omni(self.model_used):
            return self.generate_one_omni(client, prompt, image_ref, path, log, last_ref, video_ref)
        kwargs: Dict[str, Any] = {"model": self.model_used, "prompt": prompt, "config": self._config(types)}
        if self.last_image_column:
            kwargs["config"].last_frame = self._image(types, last_ref)
        image = self._image(types, image_ref) if self.image_column else None
        if image is not None:
            kwargs["image"] = image
        op = client.models.generate_videos(**kwargs)
        started = time.monotonic()
        while not getattr(op, "done", False):
            if time.monotonic() - started > self.timeout_seconds:
                return {"status": "failed", "error": f"timed out after {self.timeout_seconds:.0f}s"}
            time.sleep(self.poll_interval_seconds)
            op = client.operations.get(op)
        if getattr(op, "error", None):
            return {"status": "failed", "error": str(op.error)}
        resp = getattr(op, "response", None) or getattr(op, "result", None)
        videos = list(getattr(resp, "generated_videos", None) or [])
        if not videos:
            reasons = getattr(resp, "rai_media_filtered_reasons", None) or []
            return {"status": "filtered", "error": "; ".join(reasons) or "no video returned"}
        video = videos[0].video
        if getattr(video, "video_bytes", None) is None:
            return {"status": "failed", "error": f"Veo returned no video bytes (uri: {getattr(video, 'uri', None)})"}
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        video.save(path)
        return {"status": "generated", "error": None}

    def run(self, df: pd.DataFrame, client=None, log=None, api_key: Optional[str] = None) -> pd.DataFrame:
        """Generate videos for df's rows; usable without Dagster (pass a client to test)."""
        out = df.copy().reset_index(drop=True)
        cols = {"video_path": [], "video_status": [], "video_error": [], "video_prompt": []}
        made = 0
        types = None
        needs = [c for c in (self.image_column, self.last_image_column, self.video_column) if c]
        if self.video_model and self.model_used != self.video_model and log:
            log.warning(f"Google no longer offers {self.video_model} with a Gemini API key; using {self.model_used} instead.")
        for i, row in enumerate(out.to_dict(orient="records")):
            prompt = self.prompt_for(row)
            path = self.path_for(row, i)
            cols["video_prompt"].append(prompt)
            if self.dry_run:
                status, err, p = "dry_run", None, None
            elif self.skip_existing and os.path.isfile(path):
                status, err, p = "generated", None, path
            elif any(pd.isna(row.get(c)) or not str(row[c]).strip() for c in needs):
                # Without its picture this would be a paid video of something made up.
                status, err, p = "failed", f"no picture or video in {' or '.join(needs)}", None
            elif made >= self.max_videos:
                status, err, p = "skipped_max_videos", f"max_videos={self.max_videos} reached", None
            else:
                if client is None:
                    client = make_client(self.backend, self.api_key_env_var, self.project_env_var, self.location,
                                         api_version="v1beta" if is_omni(self.model_used) else None, api_key=api_key)
                if types is None and not is_omni(self.model_used):
                    from google.genai import types as _types
                    types = _types
                made += 1
                try:
                    res = self.generate_one(client, types, prompt, row.get(self.image_column) if self.image_column else None, path, log,
                                            last_ref=row.get(self.last_image_column) if self.last_image_column else None,
                                            video_ref=row.get(self.video_column) if self.video_column else None)
                except Exception as exc:  # one bad row must not lose the others
                    res = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
                status, err = res["status"], res["error"]
                p = path if status == "generated" else None
                if log:
                    log.info(f"row {i}: {status}{' - ' + err if err else ''}")
            cols["video_path"].append(p)
            cols["video_status"].append(status)
            cols["video_error"].append(err)
        for k, v in cols.items():
            out[k] = v
        return out

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        connection = self.resource_key if self.backend == "gemini_api" else None

        @dg.asset(name=self.asset_name, required_resource_keys={connection} if connection else None, ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
                  deps=[dg.AssetKey.from_user_string(k) for k in self.deps or []],
                  group_name=self.group_name, kinds={"google", "video"},
                  description=self.description or f"Videos ({self.model_used}) written to {self.output_dir}.")
        def _videos(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if isinstance(upstream, list):
                upstream = pd.DataFrame(upstream)
            if not isinstance(upstream, pd.DataFrame):
                raise TypeError(f"upstream must be a DataFrame, got {type(upstream).__name__}")
            df = component.run(upstream, log=context.log,
                               api_key=getattr(context.resources, connection).api_key if connection else None)
            counts = df["video_status"].value_counts().to_dict()
            context.add_output_metadata({
                "videos_generated": int(counts.get("generated", 0)), "status_counts": dg.MetadataValue.json(counts),
                "output_dir": dg.MetadataValue.path(os.path.abspath(component.output_dir)),
                "model": component.model_used, "dry_run": component.dry_run,
            })
            failed = int(counts.get("failed", 0))
            if failed and failed == len(df) - int(counts.get("skipped_max_videos", 0)) and not component.dry_run:
                raise RuntimeError(f"every attempted video failed: {df['video_error'].dropna().iloc[0]}")
            return df

        return dg.Definitions(assets=[_videos])
