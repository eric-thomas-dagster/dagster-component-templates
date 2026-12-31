"""Pick the best moments of a video from what is said in it.

Reads a transcript with times (`segments_column` of audio_transcriber or litellm_audio_transcription, or
audio_diarized_transcriber's segments), asks a language model which parts stand on their own, and returns one row per
moment: when it starts and ends, a title and why it was picked. The model only names lines of the transcript; the times
come from the transcript, so a clip never starts or stops mid-sentence because a model made up a number.
"""
import json
import os
import re
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import ConfigDict, Field


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _clock(seconds: float) -> str:
    return f"{int(seconds) // 60}:{int(seconds) % 60:02d}"


def _json_in(text: str) -> Dict[str, Any]:
    """The JSON object in a model's answer, whatever it wrote around it."""
    text = re.sub(r"<think>.*?</think>", "", text or "", flags=re.S)
    found = json.loads(text[text.index("{"): text.rindex("}") + 1])
    if not isinstance(found.get("moments"), list):
        raise ValueError("no list of moments in the answer")
    return found


def settle_moments(picks: List[Dict[str, Any]], segments: List[Dict[str, Any]], count: int, shortest: float, longest: float) -> List[Dict[str, Any]]:
    """The model's picks as real start and end times: the right length, whole sentences, best first, none overlapping."""
    def span(a: int, b: int) -> float:
        return segments[b]["end_seconds"] - segments[a]["start_seconds"]

    def score(pick: Dict[str, Any]) -> float:
        try:
            return float(pick.get("score") or 0)
        except (TypeError, ValueError):
            return 0.0

    kept: List[Dict[str, Any]] = []
    last_line = len(segments) - 1
    for pick in sorted((p for p in picks if isinstance(p, dict)), key=score, reverse=True):
        try:
            a, b = sorted(min(max(int(pick[k]), 0), last_line) for k in ("first_line", "last_line"))
        except (KeyError, TypeError, ValueError):
            continue
        while b > a and span(a, b) > longest:
            b -= 1
        while span(a, b) < shortest:
            if b < last_line and span(a, b + 1) <= longest:
                b += 1
            elif a > 0 and span(a - 1, b) <= longest:
                a -= 1
            else:
                break
        while b < last_line and not re.search(r"[.!?\u2026\u3002]['\"\u201d)]*$", segments[b]["text"]) and span(a, b + 1) <= longest:
            b += 1  # finish the sentence
        if span(a, b) > longest or span(a, b) < shortest or any(a <= k["_b"] and b >= k["_a"] for k in kept):
            continue
        mine = segments[a: b + 1]
        words = [w for s in mine for w in s.get("words") or []]
        start = max(0.0, (words[0]["start_seconds"] if words else mine[0]["start_seconds"]) - 0.1)
        end = (words[-1]["end_seconds"] if words else mine[-1]["end_seconds"]) + 0.4
        if b < last_line:  # a breath, but not the next word
            following = segments[b + 1].get("words") or []
            end = max(mine[-1]["end_seconds"], min(end, following[0]["start_seconds"] if following else segments[b + 1]["start_seconds"]))
        kept.append({
            "_a": a, "_b": b, "title": str(pick.get("title") or "").strip() or f"Moment at {_clock(start)}", "reason": str(pick.get("reason") or "").strip(),
            "score": score(pick), "start_seconds": round(start, 2), "end_seconds": round(end, 2), "duration_seconds": round(end - start, 2),
            "text": " ".join(s["text"] for s in mine), "segments": mine,
        })
        if len(kept) == count:
            break
    return [{k: v for k, v in m.items() if not k.startswith("_")} for m in kept]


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


class VideoMomentPickerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Pick the best moments of each video from its transcript, one row per moment with its times and a title.

    Example:
        ```yaml
        type: dagster_community_components.VideoMomentPickerComponent
        attributes:
          asset_name: talk_moments
          upstream_asset_key: talk_transcripts
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          moments_per_video: 3
        ```
    """

    model_config = ConfigDict(populate_by_name=True)
    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="The transcripts, one row per video.")
    segments_column: str = Field(default="segments", description="Column with what was said and when: a list of {start_seconds, end_seconds, text}, as the transcription steps write it.")
    looking_for: str = Field(
        default="Moments that make sense on their own and would make someone stop scrolling: a surprising fact, a strong opinion, a good story, a useful tip or a funny line.",
        description="What makes a good moment, in your own words.")
    moments_per_video: int = Field(default=3, ge=1, le=20, description="The most moments to pick from one video. You get fewer when there aren't that many good ones.")
    shortest_seconds: float = Field(default=15, gt=0, description="No moment is shorter than this.")
    longest_seconds: float = Field(default=60, gt=0, description="No moment is longer than this.")
    model_id: str = Field(alias="model", default="gpt-5.4-mini", description="The language model, the way LiteLLM names it, e.g. 'gpt-5.4-mini', 'claude-sonnet-5-6', 'mistral/mistral-large-latest' or 'nvidia_nim/meta/llama-3.3-70b-instruct'. claude-code/claude-opus-5-6 uses the Claude Code on this machine with its own sign-in, without a key.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a LiteLLM connection in this project. Its login is used instead of the connection settings here.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var with the model provider's API key, e.g. OPENAI_API_KEY.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Env var with a custom API address, for a proxy, a gateway or a model on this computer.", json_schema_extra={"ui:widget": "env_var"})
    on_error: Literal["skip", "fail"] = Field(default="skip", description="When one video can't be done: 'skip' goes on with the others (it still fails when none worked). 'fail' stops at the first one.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if self.shortest_seconds > self.longest_seconds:
            raise ValueError("shortest_seconds can't be more than longest_seconds")
        return self

    def _ask(self, segments: List[Dict[str, Any]], login: Dict[str, Any]) -> List[Dict[str, Any]]:
        import litellm

        lines = "\n".join(f"[{n}] {_clock(s['start_seconds'])}-{_clock(s['end_seconds'])} {s['text']}" for n, s in enumerate(segments))
        # A few spares: some won't fit the length, or overlap a better one.
        ask = (
            f"This is the transcript of a video, one numbered line at a time. Pick up to {self.moments_per_video + 2} parts of it to cut out as short clips.\n\n"
            f"What to look for: {self.looking_for}\n\n"
            f"Each part is a run of lines, {self.shortest_seconds:g} to {self.longest_seconds:g} seconds long. Start where a thought starts, never halfway, and end once it is finished. "
            "Parts can't overlap. Pick fewer when there aren't that many good ones.\n\n"
            'Answer with JSON only: {"moments": [{"first_line": 0, "last_line": 4, "title": "...", "reason": "...", "score": 0-100}]}. '
            "title: at most 60 characters, in the language of the transcript, saying what is in the clip without exaggerating. reason: one sentence on why it works on its own.\n\n"
            f"Transcript:\n{lines}"
        )
        messages = [{"role": "user", "content": ask}]
        for attempt in (1, 2):
            answer = _ask_model(litellm.completion, model=self.model_id, messages=messages, num_retries=2, **login).choices[0].message.content
            try:
                return _json_in(answer)["moments"]
            except ValueError as e:
                if attempt == 2:
                    raise ValueError(f"{self.model_id} didn't answer in the form it was asked for: {str(answer)[:200]!r}") from e
                messages += [{"role": "assistant", "content": answer or "(nothing)"}, {"role": "user", "content": "That isn't the JSON I asked for. Answer again with only the JSON object."}]
        return []

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name, kinds={"ai", "video"},
            required_resource_keys={self.resource_key} if self.resource_key else None,
            description=self.description or "The best moments of each video, from what is said in it.",
        )
        def _asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if isinstance(upstream, dict):  # one frame per partition
                upstream = pd.concat(list(upstream.values()), ignore_index=True) if upstream else pd.DataFrame()
            column = component.segments_column
            if column not in upstream.columns:
                raise ValueError(f"There is no {column!r} column in {component.upstream_asset_key}. In the transcription step, set segments_column to {column!r} so it also writes when each part was said.")
            if component.resource_key:
                login = getattr(context.resources, component.resource_key).login()
            else:
                login = {k: _require_env(v) for k, v in (("api_key", component.api_key_env_var), ("api_base", component.api_base_env_var)) if v}
            keep = [c for c in upstream.columns if c not in (column, "transcription", "transcript", "words", "title", "reason", "score", "text", "error")]
            rows, silent, failed = [], [], {}
            for n, row in enumerate(upstream.to_dict(orient="records"), 1):
                name = next((os.path.basename(str(row[c])) for c in ("name", "local_path", "path", "video_path", "file_path") if row.get(c)), f"video {n}")
                said = row[column]
                segments = [s for s in (said if isinstance(said, (list, tuple)) or hasattr(said, "tolist") else []) if str(s.get("text") or "").strip()]
                if not segments:
                    silent.append(name)
                    context.log.warning(f"{name}: nothing is said in it, so there is nothing to pick from.")
                    continue
                try:
                    picks = component._ask(segments, login)
                except Exception as e:
                    if component.on_error == "fail":
                        raise
                    failed[name] = str(e)
                    context.log.warning(f"{name}: {e}")
                    continue
                moments = settle_moments(picks, segments, component.moments_per_video, component.shortest_seconds, component.longest_seconds)
                context.log.info(f"{name}: {len(moments)} moments")
                rows += [{**{k: row[k] for k in keep}, "moment": k, **m} for k, m in enumerate(moments, 1)]
            if failed and len(failed) + len(silent) == len(upstream):
                raise RuntimeError("No video could be done. " + "; ".join(f"{k}: {v}" for k, v in list(failed.items())[:3]))
            columns = [*keep, "moment", "title", "reason", "score", "start_seconds", "end_seconds", "duration_seconds", "text", "segments"]
            out = pd.DataFrame(rows, columns=columns)
            shown = [{"video": next((os.path.basename(str(r[c])) for c in ("name", "local_path", "path", "video_path", "file_path") if r.get(c)), ""),
                      "from": _clock(r["start_seconds"]), "to": _clock(r["end_seconds"]), "title": r["title"], "why": r["reason"]} for r in rows[:20]]
            context.add_output_metadata({
                "dagster/row_count": len(out), "videos": len(upstream), "videos_without_speech": len(silent), "videos_that_failed": len(failed),
                "preview": dg.MetadataValue.md(pd.DataFrame(shown).to_markdown(index=False) if shown else "No moments found."),
            })
            return out

        return dg.Definitions(assets=[_asset])


# BEGIN claude code as a model (inlined per component; keep copies identical, see tests/test_claude_code_model.py)
def _by_claude_code(model) -> bool:
    """Whether the model is claude-code/<model>: the Claude Code installed on this machine answers, with its own sign-in and no key."""
    return str(model or "").lower().startswith("claude-code/")


def _ask_model(complete, **call):
    """LiteLLM's `complete(**call)`, unless the model is claude-code/<model>."""
    return _ask_claude_code(**call) if _by_claude_code(call.get("model")) else complete(**call)


def _ask_claude_code(model, messages, tools=None, tool_choice=None, reasoning_effort=None, timeout=None, **_not_for_it):
    """One answer from Claude Code, in the shape LiteLLM gives. It gets no tools, files, connectors or settings: it only answers.

    A key in the environment isn't used, so it runs on the plan this machine is signed in to. When a tool has to be called,
    the answer is that call."""
    import json
    import os
    import re
    import shutil
    import subprocess
    import tempfile
    from types import SimpleNamespace

    home = os.path.expanduser("~")
    places = [os.path.join(home, *f) for f in ((".local", "bin"), (".claude", "local"), (".npm-global", "bin"), (".bun", "bin"))]
    claude = shutil.which("claude") or next((found for found in (shutil.which("claude", path=p) for p in places) if found), None)
    if not claude:
        raise RuntimeError(f"{model}: Claude Code was not found on this machine. Install it (https://claude.com/claude-code) where this runs "
                           "and sign in with `claude auth login`, or choose a model with a key.")

    system, content = [], []
    for message in messages:
        parts = message["content"] if isinstance(message["content"], list) else [{"type": "text", "text": str(message["content"])}]
        if message["role"] == "system":
            system += [p["text"] for p in parts]
            continue
        if message["role"] == "assistant":
            content.append({"type": "text", "text": "Your answer to that was:"})
        for part in parts:
            if part.get("type") != "image_url":
                content.append({"type": "text", "text": part["text"]})
                continue
            url = part["image_url"]["url"] if isinstance(part["image_url"], dict) else part["image_url"]
            inline = re.match(r"data:([^;,]+);base64,(.*)$", url, re.S)
            content.append({"type": "image", "source": {"type": "base64", "media_type": inline[1].replace("image/jpg", "image/jpeg"), "data": inline[2]} if inline else {"type": "url", "url": url}})

    schema, functions = None, [t["function"] for t in tools or []]
    if functions and tool_choice in (None, "auto", "none"):
        raise ValueError(f"{model} only answers, so it can't use tools here. Use a claude_code step, or a model with a key.")
    if len(functions) == 1:
        schema = functions[0].get("parameters") or {"type": "object"}
    elif functions:
        schema = {"type": "object", "required": ["tool", "input"], "properties": {
            "tool": {"type": "string", "enum": [f["name"] for f in functions]}, "input": {"type": "object"}}}
        system.append("Choose exactly one of these tools. Give its name as `tool`, and what it takes as `input`:\n" + json.dumps(functions, ensure_ascii=False))
    # npm's claude.cmd on Windows garbles quotes, and a command line has a limit: then it is asked in words.
    given = json.dumps(schema) if schema else ""
    as_setting = bool(schema) and not claude.lower().endswith((".cmd", ".bat")) and len(given) < 8000
    if schema and not as_setting:
        system.append("Answer with only a JSON object that fits this JSON Schema, and nothing around it:\n" + given)

    env = {k: v for k, v in os.environ.items() if k.upper() not in (
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_CHILD_SESSION")}
    seconds = float(timeout or 900)
    with tempfile.TemporaryDirectory(prefix="claude_code_", ignore_cleanup_errors=True) as folder:
        told = os.path.join(folder, "system.txt")
        with open(told, "w", encoding="utf-8") as f:
            f.write("\n\n".join(system) or "Do what the message asks. Answer with only that.")
        cmd = [claude, "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--model", str(model).split("/", 1)[1],
               "--system-prompt-file", told, "--setting-sources", "", "--tools", "", "--strict-mcp-config", "--no-session-persistence"]
        if as_setting:
            cmd += ["--json-schema", given]
        if reasoning_effort in ("low", "medium", "high", "xhigh", "max"):
            cmd += ["--effort", reasoning_effort]
        try:
            ran = subprocess.run(cmd, input=json.dumps({"type": "user", "message": {"role": "user", "content": content}}) + "\n", cwd=folder, env=env, capture_output=True,
                                 encoding="utf-8", errors="replace", timeout=seconds, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{model}: no answer from Claude Code after {seconds:g} seconds.") from None

    answer = {}
    for line in ran.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("type") == "result":
            answer = event
    text = str(answer.get("result") or "")
    if not answer or answer.get("is_error") or answer.get("subtype") != "success":
        why = text or "; ".join(str(e) for e in answer.get("errors") or []) or answer.get("subtype") or f"it stopped with exit code {ran.returncode}. {ran.stderr.strip()[-600:]}"
        hint = " Sign in on this machine with `claude auth login`." if "login" in why.lower() else ""
        raise RuntimeError(f"{model}: {why}{hint}")

    calls = None
    if schema:
        said = answer.get("structured_output")
        if not isinstance(said, dict):
            try:
                said = json.loads(text[text.find("{"):text.rfind("}") + 1])
            except ValueError:
                said = None
        if isinstance(said, dict):
            name, given = (functions[0]["name"], said) if len(functions) == 1 else (said.get("tool"), said.get("input") or {})
            calls = [SimpleNamespace(id="call_1", type="function", function=SimpleNamespace(name=name, arguments=json.dumps(given, ensure_ascii=False)))]
    used = answer.get("usage") or {}
    tokens_in = sum(int(used.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))
    tokens_out = int(used.get("output_tokens") or 0)
    return SimpleNamespace(
        model=model, usage={"prompt_tokens": tokens_in, "completion_tokens": tokens_out, "total_tokens": tokens_in + tokens_out},
        choices=[SimpleNamespace(finish_reason="tool_calls" if calls else "length" if answer.get("stop_reason") == "max_tokens" else "stop",
                                 message=SimpleNamespace(role="assistant", content="" if calls else text, tool_calls=calls))])
# END claude code as a model
