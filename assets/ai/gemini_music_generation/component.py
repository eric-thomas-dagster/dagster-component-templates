"""Make a song or background music for every row with Google's Lyria, from a description in plain words.

One request to Google per row (billed per song). The prompt comes from a column or a template filled from the row; say the
style, mood, instruments and about how long it should be. Songs that were already made are kept, and `max_songs` caps
what one run can cost.
"""
import base64
import os
import re
from typing import Any, Dict, Optional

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


class GeminiMusicGenerationComponent(dg.Component, dg.Model, dg.Resolvable):
    """Make a song or background music (MP3 or WAV) per row with Google Lyria."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="One row per song.")
    prompt_column: Optional[str] = Field(default=None, description="Column with what the music should be like. Set this or prompt_template.")
    prompt_template: Optional[str] = Field(default=None, description="What the music should be like, filled from the row's columns, e.g. 'A calm piano piece for {scene}, about one minute'.")
    instrumental: bool = Field(default=True, description="Music without singing. Off: the model may write and sing lyrics.")
    music_model: str = Field(default="lyria-4", description="lyria-4 (songs of up to about 5 minutes) or lyria-3-clip-preview (30 seconds).")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the Gemini connection to use, set up once in this project. Its key is used instead of api_key_env_var.")
    api_key_env_var: str = Field(default="GEMINI_API_KEY", description="Env var with the Google AI key (GOOGLE_API_KEY also works).", json_schema_extra={"ui:widget": "env_var"})
    output_dir: str = Field(description="Folder to save the music in.")
    filename_template: str = Field(default="{index}.mp3", description="File name per row, ending in .mp3 or .wav; any column, plus {index}.")
    max_songs: int = Field(default=3, description="Most songs made in one run. Extra rows are marked skipped_max_songs, and made by the next run.")
    skip_existing: bool = Field(default=True, description="Keep a song whose file is already there instead of paying for it again.")
    timeout_seconds: float = Field(default=300.0, description="Give up on one song after this many seconds.")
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
        if not (self.prompt_column or self.prompt_template):
            raise ValueError("set prompt_column or prompt_template")
        if not self.filename_template.lower().endswith((".mp3", ".wav")):
            raise ValueError("filename_template must end in .mp3 or .wav")
        return self

    def _client(self, api_key: Optional[str]):
        try:
            from google import genai
        except ImportError as exc:
            raise ImportError("google-genai is required: pip install 'google-genai>=1.55'") from exc
        key = api_key or os.environ.get(self.api_key_env_var) or os.environ.get("GOOGLE_API_KEY")
        if not key:
            raise ValueError(f"{self.api_key_env_var} is not set (GOOGLE_API_KEY also works)")
        return genai.Client(api_key=key, http_options={"api_version": "v1beta", "timeout": int(self.timeout_seconds * 1000)})

    def make_song(self, client, prompt: str, path: str) -> Dict[str, Any]:
        text = f"{prompt.rstrip()} Instrumental only, no singing." if self.instrumental else prompt
        extra = {"response_format": {"type": "audio", "mime_type": "audio/wav"}} if path.lower().endswith(".wav") else {}
        answer = client.interactions.create(model=self.music_model, input=text, **extra)
        audio = getattr(answer, "output_audio", None)
        words = getattr(answer, "output_text", None)
        if not getattr(audio, "data", None):
            return {"music_path": None, "music_status": "filtered", "music_error": f"no music returned: {words or ''}".strip(": ")[:300], "lyrics": None}
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(base64.b64decode(audio.data))
        return {"music_path": path, "music_status": "generated", "music_error": None, "lyrics": words}

    def run(self, df: pd.DataFrame, client=None, log=None, api_key: Optional[str] = None) -> pd.DataFrame:
        """Make the songs for df's rows; usable without Dagster (pass a client to test)."""
        out = df.reset_index(drop=True)
        made, results = 0, []
        for n, row in enumerate(out.to_dict(orient="records")):
            try:
                prompt = str(row[self.prompt_column]) if self.prompt_column else self.prompt_template.format(**row)
                name = self.filename_template.format(index=n, **{k: re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", str(v)).strip(" .")[:80] for k, v in row.items() if k != "index"})
            except KeyError as exc:
                raise ValueError(f"There is no column {exc}; there are {list(row)}") from exc
            path = os.path.join(self.output_dir, os.path.basename(name))
            if self.skip_existing and os.path.isfile(path):
                results.append({"music_path": path, "music_status": "generated", "music_error": None, "lyrics": None})
                continue
            if made >= self.max_songs:
                results.append({"music_path": None, "music_status": "skipped_max_songs", "music_error": f"max_songs={self.max_songs} reached", "lyrics": None})
                continue
            client = client or self._client(api_key)
            made += 1
            try:
                results.append(self.make_song(client, prompt, path))
            except Exception as exc:  # one bad row must not lose the others
                results.append({"music_path": None, "music_status": "failed", "music_error": f"{type(exc).__name__}: {exc}", "lyrics": None})
            if log:
                log.info(f"{n + 1}/{len(out)}: {results[-1]['music_status']} {results[-1]['music_error'] or ''}")
        columns = ["music_path", "music_status", "music_error", "lyrics"]
        return pd.concat([out.drop(columns=[c for c in columns if c in out.columns]), pd.DataFrame(results, columns=columns)], axis=1)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), required_resource_keys={self.resource_key} if self.resource_key else None,
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            deps=[dg.AssetKey.from_user_string(k) for k in self.deps or []],
            group_name=self.group_name, kinds={"google", "audio"}, description=self.description or "Music made with Google Lyria.",
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if isinstance(upstream, dict):  # one frame per partition
                upstream = pd.concat(list(upstream.values()), ignore_index=True) if upstream else pd.DataFrame()
            key = getattr(context.resources, component.resource_key).api_key if component.resource_key else None
            out = component.run(upstream, log=context.log, api_key=key)
            counts = out["music_status"].value_counts().to_dict()
            context.add_output_metadata({
                "dagster/row_count": len(out), "songs": int(counts.get("generated", 0)), "status_counts": dg.MetadataValue.json(counts),
                "folder": dg.MetadataValue.path(os.path.abspath(component.output_dir)), "model": component.music_model,
            })
            if len(out) and not counts.get("generated"):
                raise RuntimeError(f"No music could be made: {out['music_error'].dropna().iloc[0]}")
            return out

        return dg.Definitions(assets=[_asset])
