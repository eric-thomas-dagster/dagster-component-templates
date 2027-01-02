"""SyntheticPromptGeneratorComponent — emit prompt text strings for LLM demos.

Sibling of `synthetic_image_generator`, `synthetic_audio_generator`,
`synthetic_pdf_generator`, `synthetic_video_generator` — completes the
"synthetic <modality> generator" family with a prompts primitive that
emits plain text.

── Mode selection ─────────────────────────────────────────────────────

Set exactly ONE of these shapes:

  A. LITERAL       — `prompts: {key: text}`
                     Each key = a static partition.

  B. TEMPLATE      — `topics: [...]` + `template: "..."`
                     Each topic = a static partition; template rendered.

  C. FIXED         — `prompt: "..."`
                     Unpartitioned single string.

  D. COMPOSED      — `topics: [...]` + any of the v1.5 levers
                     (persona/style/length/task_type/format_hint/depth) +
                     optional `count_per_topic:` for N variants per topic.
                     Deterministic template composition — no LLM, no
                     network. Levers give ~150 variants per topic (5^6)
                     depending on which are set.

  E. LLM           — `topics: [...]` + `paraphrase_model: "..."` +
                     optional levers (interpreted as natural-language
                     hints, not enum lookups).
                     LiteLLM generates paraphrased variants at
                     materialization time. Optional
                     `include_wrong_variants:` sprinkles adversarial /
                     under-specified prompts for eval + robustness.

Modes D and E use partition-key convention `{topic}` (when
count_per_topic=1) or `{topic}__v{n}` (when >1). Every partition
independently materializes → one str per partition, ready for
`AgenticPipelineComponent`'s `source: {kind: upstream_asset, ...}`.

── Design of the systematic composer (Mode D) ─────────────────────────

Composition happens in a fixed order:
  1) OPENER — persona-based ("As a student trying to learn…"), or
     task-type based ("Compare and contrast…"), or bare ("Explain X.")
  2) STYLE hint    — precision / register (e.g. "Use precise technical
     vocabulary.")
  3) LENGTH hint   — target word count
  4) FORMAT hint   — bullets / paragraphs / table / code
  5) DEPTH hint    — assumed background

Each hint is picked deterministically (seeded per (topic, variant_idx))
from a small set of templates. Variants within a topic differ because
the seed changes; across topics the same lever produces predictable
sibling structure.

── Design of the LLM elevation (Mode E) ───────────────────────────────

Same lever surface, but the LLM interprets each lever as a
natural-language hint and paraphrases. Meta-prompt structure:

  "Generate one clear, natural-sounding prompt on: <topic>.
   The prompt should sound like it comes from a <persona>.
   Style: <style>. Length: <length>. Frame it as a <task_type>.
   Ask for the answer in <format_hint>. Assume the audience is
   <depth>-level. This is variant N. Make it distinct from others.
   Return ONLY the prompt text, no preamble."

`include_wrong_variants: true` peppers in adversarial variants (short,
ambiguous, jargon-heavy) — useful when the downstream is a robustness
eval or a defensive-prompting test.
"""
import os
from typing import Any, Dict, List, Optional

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    StaticPartitionsDefinition,
    asset,
)
from pydantic import Field


# ── Systematic composition templates (Mode D) ─────────────────────────

_PERSONA_OPENERS: Dict[str, List[str]] = {
    "student": [
        "As a student trying to learn, help me understand {topic}.",
        "I'm a student new to this — walk me through {topic}.",
        "Help me build intuition for {topic}, from the basics up.",
    ],
    "engineer": [
        "As a senior engineer, give a rigorous treatment of {topic}.",
        "Cover {topic} for someone who ships production systems.",
        "What are the load-bearing details of {topic} in practice?",
    ],
    "executive": [
        "For a busy executive, briefly explain {topic} and why it matters.",
        "Give me the executive summary of {topic}.",
        "In business terms, what is {topic} and where does it apply?",
    ],
    "novice": [
        "In plain language, explain {topic} to someone with no background.",
        "I know nothing about this — explain {topic} simply.",
        "Give me a beginner-friendly explanation of {topic}.",
    ],
    "expert": [
        "For an expert audience, cover {topic} in depth. Skip introductions.",
        "Give an expert-level treatment of {topic}, including edge cases.",
        "Discuss {topic} at the level of a domain specialist.",
    ],
}

_TASK_VERBS: Dict[str, List[str]] = {
    "question": [
        "How does {topic} work?",
        "What is {topic} and why does it matter?",
        "Can you explain what {topic} is?",
    ],
    "instruction": [
        "Explain {topic}.",
        "Describe {topic}.",
        "Walk through {topic}.",
    ],
    "comparison": [
        "Compare and contrast the leading approaches to {topic}.",
        "What are the trade-offs between the main variants of {topic}?",
        "How does {topic} compare against its alternatives?",
    ],
    "analysis": [
        "Analyze the trade-offs in {topic}.",
        "What are the strengths and weaknesses of {topic}?",
        "Give a critical analysis of {topic}.",
    ],
    "explanation": [
        "Give a thorough explanation of {topic}.",
        "Explain the underlying mechanics of {topic}.",
        "Explain how {topic} works and why it works that way.",
    ],
    "debate": [
        "Debate the strengths and weaknesses of {topic}.",
        "Argue both sides of {topic}.",
        "Present a debate on {topic}, then pick a side.",
    ],
}

_STYLE_HINTS: Dict[str, List[str]] = {
    "formal": ["Use precise, academic language."],
    "casual": ["Use conversational, friendly language."],
    "technical": [
        "Use precise technical vocabulary and include equations where helpful.",
        "Include the actual technical detail — variable names, complexity, edge cases.",
    ],
    "journalistic": [
        "Structure it like a news article with a lede and supporting details.",
    ],
}

_LENGTH_HINTS: Dict[str, List[str]] = {
    "short": ["Keep it under 100 words.", "Be concise — 100 words max."],
    "medium": ["Aim for ~250 words.", "Around 250 words is right."],
    "long": [
        "Aim for ~500 words with sub-sections.",
        "Go long — around 500 words, structured with headings.",
    ],
}

_FORMAT_HINTS: Dict[str, List[str]] = {
    "bullets": ["Use bullet points.", "Present the answer as a bulleted list."],
    "paragraphs": ["Use flowing paragraphs.", "Write it as prose."],
    "table": ["Present the answer as a table where applicable."],
    "code": ["Include code examples.", "Use code blocks for illustration."],
}

_DEPTH_HINTS: Dict[str, List[str]] = {
    "intro": ["Assume the reader has no prior background."],
    "intermediate": ["Assume the reader has basic familiarity with the field."],
    "advanced": ["Assume the reader is an expert; skip introductions."],
}

_VALID_PERSONAS = set(_PERSONA_OPENERS)
_VALID_STYLES = set(_STYLE_HINTS)
_VALID_LENGTHS = set(_LENGTH_HINTS)
_VALID_TASK_TYPES = set(_TASK_VERBS)
_VALID_FORMAT_HINTS = set(_FORMAT_HINTS)
_VALID_DEPTHS = set(_DEPTH_HINTS)


# BEGIN reasoning-output normalization (inlined per component; keep copies identical — see tests/test_reasoning_output.py)
import json as _json_r  # noqa: E402
import re as _re_r  # noqa: E402
from typing import List, Optional, Tuple  # noqa: E402,F401

_THINK_BLOCK_R = _re_r.compile(r"<think>(.*?)</think>", _re_r.S | _re_r.I)
_TOOL_CALL_BLOCK_R = _re_r.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", _re_r.S)


def split_reasoning(content: Optional[str]) -> Tuple[str, Optional[str]]:
    """Split `<think>…</think>` reasoning out of model text -> (answer, reasoning).

    Reasoning models (Qwen3, DeepSeek-R1, ...) often inline their chain of thought. Left in, it breaks JSON parsing,
    classification and routing downstream. Handles a closed block, an UNCLOSED block (output truncated by max_tokens
    mid-thought: everything after `<think>` is reasoning and there is no answer yet), and a bare closing tag (some chat
    templates put the opening tag in the prompt). Returns (content, None) untouched when there is no reasoning."""
    content = content or ""
    if "think>" not in content.lower():
        return content, None
    parts = [m.strip() for m in _THINK_BLOCK_R.findall(content) if m.strip()]
    rest = _THINK_BLOCK_R.sub("", content)
    m = _re_r.search(r"<think>(.*)$", rest, _re_r.S | _re_r.I)
    if m:
        if m.group(1).strip():
            parts.append(m.group(1).strip())
        rest = rest[: m.start()]
    elif _re_r.search(r"</think>", rest, _re_r.I) and not parts:
        before, after = _re_r.split(r"</think>", rest, maxsplit=1, flags=_re_r.I)
        if before.strip():
            parts.append(before.strip())
        rest = after
    return rest.strip(), ("\n\n".join(parts) if parts else None)


def parse_text_tool_calls(content: Optional[str]) -> Tuple[str, List[dict]]:
    """Recover `<tool_call>{"name":…,"arguments":{…}}</tool_call>` that Qwen/Hermes-style models emit as plain text when the
    server did not parse it into structured tool_calls -> (remaining text, [{name, arguments(json str)}])."""
    content = content or ""
    calls: List[dict] = []
    for raw in _TOOL_CALL_BLOCK_R.findall(content):
        try:
            obj = _json_r.loads(raw)
        except _json_r.JSONDecodeError:
            continue
        name = obj.get("name")
        if not name:
            continue
        args = obj.get("arguments", obj.get("parameters", {}))
        calls.append({"name": name, "arguments": args if isinstance(args, str) else _json_r.dumps(args)})
    return (_TOOL_CALL_BLOCK_R.sub("", content).strip() if calls else content), calls


def ollama_chat_model(model: str, has_tools: bool) -> str:
    """LiteLLM's `ollama/` route is /api/generate (no tool support); `ollama_chat/` is /api/chat, which has it."""
    if has_tools and model.lower().startswith("ollama/"):
        return "ollama_chat/" + model.split("/", 1)[1]
    return model
# END reasoning-output normalization


def _pick(rng, options: List[str]) -> str:
    return options[rng.randrange(len(options))]


def _compose_systematic(
    topic: str,
    variant_idx: int,
    persona: Optional[str],
    style: Optional[str],
    length: Optional[str],
    task_type: Optional[str],
    format_hint: Optional[str],
    depth: Optional[str],
    seed: int,
) -> str:
    """Mode D: build a prompt deterministically from lever configs.

    Seeded per (topic, variant_idx) so re-materializing a partition
    produces the same prompt bit-for-bit — matters for CI + auditing.
    """
    import random

    seed_val = seed + (hash(topic) & 0xFFFFFFFF) + variant_idx * 997
    rng = random.Random(seed_val)

    parts: List[str] = []

    # 1) Opener — persona OR task_type, or bare fallback
    if persona:
        opener = _pick(rng, _PERSONA_OPENERS[persona])
    elif task_type:
        opener = _pick(rng, _TASK_VERBS[task_type])
    else:
        opener = "Explain {topic}."
    parts.append(opener.replace("{topic}", topic))

    # 2-5) Optional hints in fixed order
    for lever, table in (
        (style, _STYLE_HINTS),
        (length, _LENGTH_HINTS),
        (format_hint, _FORMAT_HINTS),
        (depth, _DEPTH_HINTS),
    ):
        if lever:
            parts.append(_pick(rng, table[lever]))

    return " ".join(parts)


def _compose_llm(
    topic: str,
    variant_idx: int,
    count_per_topic: int,
    paraphrase_model: str,
    login: dict,
    system_prompt: Optional[str],
    temperature: float,
    max_tokens: int,
    persona: Optional[str],
    style: Optional[str],
    length: Optional[str],
    task_type: Optional[str],
    format_hint: Optional[str],
    depth: Optional[str],
    include_wrong_variants: bool,
    seed: int,
    reasoning_sink: Optional[list] = None,
) -> str:
    """Mode E: ask LiteLLM to generate one paraphrased prompt variant.

    Same lever surface as Mode D, but the LLM interprets each as a
    natural-language hint instead of picking from an enum table.

    include_wrong_variants=True peppers adversarial / under-specified
    prompts in the mix (approximately every 3rd variant) — useful when
    the downstream is a robustness eval.
    """
    try:
        import litellm  # type: ignore
    except ImportError:
        raise ImportError(
            "Mode E (paraphrase_model:) requires litellm. "
            "Install with: pip install litellm"
        )

    # Deterministic-ish adversarial slot every 3rd variant when opted in.
    is_wrong_variant = include_wrong_variants and variant_idx > 0 and variant_idx % 3 == 0

    hints: List[str] = [f"Topic: {topic}."]
    if persona:
        hints.append(f"Sound like a {persona}.")
    if style:
        hints.append(f"Style: {style}.")
    if length:
        hints.append(f"The requested answer should be {length}.")
    if task_type:
        hints.append(f"Frame it as a {task_type}.")
    if format_hint:
        hints.append(f"Ask for the answer in {format_hint} format.")
    if depth:
        hints.append(f"Assume {depth}-level audience.")

    if is_wrong_variant:
        hints.append(
            "Make it deliberately ambiguous, under-specified, or over-jargoned — "
            "a bad prompt useful for testing robustness."
        )

    hints.append(f"This is variant {variant_idx + 1} of {count_per_topic}. Make it distinct.")
    hints.append("Return ONLY the prompt text, no preamble, no quotes.")

    meta_prompt = " ".join(hints)

    completion_kwargs: Dict[str, Any] = {
        "model": paraphrase_model,
        "messages": [
            {
                "role": "system",
                "content": system_prompt or (
                    "You are a prompt-writing assistant. Emit ONE prompt per response."
                ),
            },
            {"role": "user", "content": meta_prompt},
        ],
        "temperature": temperature,
        "drop_params": True,  # the newest Claude models take no temperature
        "max_tokens": max_tokens,
        # Best-effort determinism — some providers honor seed, others ignore it
        "seed": seed + variant_idx,
    }
    completion_kwargs.update(login)

    resp = litellm.completion(**completion_kwargs)
    text, _reasoning = split_reasoning(resp.choices[0].message.content)
    text = text.strip()
    if reasoning_sink is not None and _reasoning:
        reasoning_sink.append(_reasoning)
    # Strip surrounding quotes the LLM sometimes adds
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ('"', "'"):
        text = text[1:-1]
    return text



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


# BEGIN model login (inlined per component; keep copies identical, see tests/test_model_connections.py)
def _model_login(context, resource_key, api_key_env_var=None, api_base_env_var=None, sdk=False, required=False) -> dict:
    """How to sign in to the model: its api_key and api_base, as far as they are known.

    They come from the connection chosen in resource_key, or else from the environment variables. sdk=True names them the
    way the clients of OpenAI and Anthropic do (base_url); without it they are what LiteLLM takes."""
    import os

    if resource_key:
        connection = getattr(context.resources, resource_key)
        login = connection.login() if hasattr(connection, "login") else {
            "api_key": connection.api_key, "api_base": getattr(connection, "base_url", None)}
    else:
        login = {"api_key": os.environ.get(api_key_env_var or ""), "api_base": os.environ.get(api_base_env_var or "")}
        if required and not login["api_key"]:
            raise ValueError(f"Environment variable {api_key_env_var!r} is not set. Set it, or choose a connection.")
    if sdk:
        login = {"api_key": login.get("api_key"), "base_url": login.get("api_base")}
    return {name: value for name, value in login.items() if value}
# END model login


class SyntheticPromptGeneratorComponent(Component, Model, Resolvable):
    """Emit deterministic or LLM-elevated prompt text strings for LLM /
    agent demos.

    Five modes total (v1 → v2). See the module docstring for the mode-
    selection tree and lever taxonomy.

    Emit contract: `str` per materialization — snaps into
    `AgenticPipelineComponent`'s `source: {kind: upstream_asset, ...}`
    with no glue asset required.
    """

    asset_name: str = Field(description="Dagster asset name.")

    # ── Mode A: literal per-key mapping ────────────────────────────────
    prompts: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Mode A: literal per-key mapping. Keys become static partitions; "
            "the mapped string is the partition's output."
        ),
    )

    # ── Mode B: template ──────────────────────────────────────────────
    template: Optional[str] = Field(
        default=None,
        description=(
            "Mode B: template rendered per topic. Substitutes `{topic}` and "
            "`{partition_key}` with the topic value. Requires `topics`."
        ),
    )

    # ── Mode C: fixed single ──────────────────────────────────────────
    prompt: Optional[str] = Field(
        default=None,
        description="Mode C: unpartitioned single-string prompt.",
    )

    # ── Shared: topics list (used by modes B / D / E) ─────────────────
    topics: Optional[List[str]] = Field(
        default=None,
        description=(
            "List of topics. In mode B, template is rendered per topic. In mode "
            "D (composed) and mode E (LLM), each topic is expanded into "
            "`count_per_topic` variants. Partition keys are `{topic}` when "
            "count=1, `{topic}__v{n}` when >1."
        ),
    )

    # ── v1.5 systematic levers (Mode D) ───────────────────────────────
    persona: Optional[str] = Field(
        default=None,
        description="student | engineer | executive | novice | expert",
    )
    style: Optional[str] = Field(
        default=None,
        description="formal | casual | technical | journalistic",
    )
    length: Optional[str] = Field(
        default=None, description="short | medium | long",
    )
    task_type: Optional[str] = Field(
        default=None,
        description="question | instruction | comparison | analysis | explanation | debate",
    )
    format_hint: Optional[str] = Field(
        default=None, description="bullets | paragraphs | table | code",
    )
    depth: Optional[str] = Field(
        default=None, description="intro | intermediate | advanced",
    )
    count_per_topic: int = Field(
        default=1,
        description=(
            "Modes D + E: number of prompt variants per topic. Partition keys "
            "are `{topic}` when 1, `{topic}__v{n}` (0-indexed) when >1."
        ),
    )
    seed: int = Field(
        default=42,
        description="Reproducibility seed for mode D (composed picking) and mode E (LLM seed).",
    )

    # ── v2 LLM elevation (Mode E) ─────────────────────────────────────
    paraphrase_model: Optional[str] = Field(
        default=None,
        description=(
            "Mode E: LiteLLM model string (e.g. 'gpt-5.4-mini', "
            "'claude-haiku-4-5-20251001'). Presence triggers LLM mode — the "
            "same v1.5 levers become natural-language hints instead of enum "
            "lookups."
        ),
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Mode E: env var holding the LLM provider's API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_base_env_var: Optional[str] = Field(
        default=None,
        description="Mode E: env var holding a custom API base URL (self-hosted / proxies).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    system_prompt: Optional[str] = Field(
        default=None,
        description="Mode E: override the default paraphraser system prompt.",
    )
    temperature: float = Field(default=0.7)
    max_tokens: int = Field(default=300)
    include_reasoning: bool = Field(default=False, description="Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think>. The thinking is always stripped from the generated prompt (mode: llm); when true it is also attached as a 'reasoning' metadata entry on the materialization (the asset value stays the clean prompt string).")
    include_wrong_variants: bool = Field(
        default=False,
        description=(
            "Mode E: pepper adversarial / under-specified variants (every 3rd) "
            "into the output — useful for downstream robustness / eval flows."
        ),
    )

    # ── Standard catalog metadata ────────────────────────────────────
    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="prompts")
    kinds: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=(), tags=('tags',))

    def _validate_mode(self) -> str:
        """Return the resolved mode, or raise for ambiguous / empty configs."""
        modes: List[str] = []

        if self.prompts:
            modes.append("prompts")

        if self.topics:
            # Which sub-mode within topics-based configuration?
            if self.template:
                modes.append("template")
            elif self.paraphrase_model:
                modes.append("llm")
            elif any(
                [self.persona, self.style, self.length, self.task_type, self.format_hint, self.depth]
            ):
                modes.append("composed")
            else:
                raise ValueError(
                    "`topics:` requires one of: `template:` (mode B), "
                    "`paraphrase_model:` (mode E), or at least one lever "
                    "(`persona:` / `style:` / `length:` / `task_type:` / "
                    "`format_hint:` / `depth:`) for mode D."
                )

        if self.prompt is not None:
            modes.append("prompt")

        if not modes:
            raise ValueError(
                "Must set exactly one of: `prompts:`, `prompt:`, or `topics:` "
                "(with `template:` / `paraphrase_model:` / any composed lever)."
            )
        if len(modes) > 1:
            raise ValueError(
                f"Multiple modes set ({modes}); pick exactly one."
            )

        # Validate lever enum values
        for name, value, valid in (
            ("persona", self.persona, _VALID_PERSONAS),
            ("style", self.style, _VALID_STYLES),
            ("length", self.length, _VALID_LENGTHS),
            ("task_type", self.task_type, _VALID_TASK_TYPES),
            ("format_hint", self.format_hint, _VALID_FORMAT_HINTS),
            ("depth", self.depth, _VALID_DEPTHS),
        ):
            if value is not None and value not in valid:
                raise ValueError(
                    f"Invalid `{name}: {value!r}`. Valid: {sorted(valid)}"
                )
        if self.count_per_topic < 1:
            raise ValueError("count_per_topic must be >= 1")

        return modes[0]

    def _partition_keys_for_topics_mode(self) -> List[str]:
        """Modes D + E build partition keys as topic__v{n} when count > 1."""
        assert self.topics is not None
        if self.count_per_topic == 1:
            return list(self.topics)
        return [f"{t}__v{i}" for t in self.topics for i in range(self.count_per_topic)]

    def _split_partition_key(self, partition_key: str) -> "tuple[str, int]":
        """Undo topic__v{n} → (topic, variant_idx). Returns (topic, 0) for
        count_per_topic==1."""
        if "__v" in partition_key and self.count_per_topic > 1:
            topic, _, v = partition_key.rpartition("__v")
            try:
                return topic, int(v)
            except ValueError:
                return partition_key, 0
        return partition_key, 0

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Synthetic Prompt Generator', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        mode = self._validate_mode()

        partitions_def = None
        prompts_dict: Optional[Dict[str, str]] = None
        template_str: Optional[str] = None
        single_prompt: Optional[str] = None

        if mode == "prompts":
            assert self.prompts is not None
            partitions_def = StaticPartitionsDefinition(list(self.prompts.keys()))
            prompts_dict = dict(self.prompts)
        elif mode == "template":
            assert self.topics is not None
            partitions_def = StaticPartitionsDefinition(list(self.topics))
            template_str = self.template
        elif mode == "prompt":
            single_prompt = self.prompt
        elif mode in ("composed", "llm"):
            partitions_def = StaticPartitionsDefinition(self._partition_keys_for_topics_mode())
        else:  # unreachable per _validate_mode
            raise AssertionError(f"unknown mode {mode!r}")

        # Snapshot the lever values so closures don't reference `self` at
        # materialization time (Dagster serializes tasks).
        persona = self.persona
        style = self.style
        length = self.length
        task_type = self.task_type
        format_hint = self.format_hint
        depth = self.depth
        seed = self.seed
        count_per_topic = self.count_per_topic
        paraphrase_model = self.paraphrase_model
        api_key_env_var = self.api_key_env_var
        api_base_env_var = self.api_base_env_var
        system_prompt = self.system_prompt
        temperature = self.temperature
        max_tokens = self.max_tokens
        include_wrong_variants = self.include_wrong_variants
        include_reasoning = self.include_reasoning

        asset_name = self.asset_name
        description = (
            self.description
            or f"Synthetic prompt asset (mode={mode}) — one string per materialization."
        )
        kinds_list = self.kinds or ["prompt", "synthetic"]

        def _resolve(partition_key: Optional[str], reasoning_sink: Optional[list] = None, login: Optional[dict] = None) -> str:
            if mode == "prompts":
                if partition_key is None:
                    raise ValueError(
                        f"{asset_name}: mode=prompts requires a partition_key."
                    )
                assert prompts_dict is not None
                if partition_key not in prompts_dict:
                    raise KeyError(
                        f"{asset_name}: no prompt for partition {partition_key!r}."
                    )
                return prompts_dict[partition_key]

            if mode == "template":
                if partition_key is None:
                    raise ValueError(f"{asset_name}: mode=template requires a partition_key.")
                assert template_str is not None
                return template_str.replace("{topic}", partition_key).replace(
                    "{partition_key}", partition_key
                )

            if mode == "prompt":
                assert single_prompt is not None
                return single_prompt

            if mode == "composed":
                if partition_key is None:
                    raise ValueError(f"{asset_name}: mode=composed requires a partition_key.")
                topic, v_idx = self._split_partition_key(partition_key)
                return _compose_systematic(
                    topic=topic,
                    variant_idx=v_idx,
                    persona=persona,
                    style=style,
                    length=length,
                    task_type=task_type,
                    format_hint=format_hint,
                    depth=depth,
                    seed=seed,
                )

            # mode == "llm"
            if partition_key is None:
                raise ValueError(f"{asset_name}: mode=llm requires a partition_key.")
            topic, v_idx = self._split_partition_key(partition_key)
            assert paraphrase_model is not None
            return _compose_llm(
                topic=topic,
                variant_idx=v_idx,
                count_per_topic=count_per_topic,
                paraphrase_model=paraphrase_model,
                login=login or {},
                system_prompt=system_prompt,
                temperature=temperature,
                max_tokens=max_tokens,
                persona=persona,
                style=style,
                length=length,
                task_type=task_type,
                format_hint=format_hint,
                depth=depth,
                include_wrong_variants=include_wrong_variants,
                seed=seed,
                reasoning_sink=reasoning_sink,
            )

        @asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            group_name=self.group_name,
            kinds=set(kinds_list),
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext):
            partition_key = context.partition_key if context.has_partition_key else None
            _thinking: list = []
            login = _model_login(context, model_connection, api_key_env_var, api_base_env_var) if mode == "llm" else None
            text = _resolve(partition_key, _thinking, login)
            metadata: Dict[str, Any] = {
                "mode": MetadataValue.text(mode),
                "char_count": MetadataValue.int(len(text)),
                "preview": MetadataValue.md(f"> {text[:400]}"),
            }
            if partition_key is not None:
                metadata["partition_key"] = MetadataValue.text(partition_key)
            if include_reasoning and _thinking:
                metadata["reasoning"] = MetadataValue.md("\n\n".join(_thinking))
            return Output(value=text, metadata=metadata)

        return Definitions(assets=[_asset])
