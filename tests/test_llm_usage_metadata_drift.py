"""The "llm usage metadata" block (LlmUsageTally / llm_response_usage / llm_usage_metadata_values: the standard
llm/model, llm/prompt_version, llm/input_tokens, llm/output_tokens, llm/cost_usd, llm/calls_made, llm/cache_hits
step metadata) is inlined, byte-identical, in every LLM-calling component that emits it (no shared helper files,
per this repo's self-contained-component convention). This drift test compares the copies.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_BEGIN, _END = "# BEGIN llm usage metadata", "# END llm usage metadata"

COMPONENTS = [
    "assets/ai/litellm_batch_completion/component.py",
    "assets/ai/litellm_agent/component.py",
    "assets/ai/llm_judge/component.py",
    "assets/ai/checkpoint/component.py",
]
REF = ROOT / COMPONENTS[0]


def _block(p: Path) -> str:
    t = p.read_text(encoding="utf-8")
    return t[t.index(_BEGIN): t.index(_END) + len(_END)]


def test_every_tracked_component_actually_has_the_block():
    missing = [c for c in COMPONENTS if _BEGIN not in (ROOT / c).read_text(encoding="utf-8")]
    assert not missing, f"tracked but missing the block: {missing}"


def test_inlined_copies_are_identical():
    ref = _block(REF)
    drift = [c for c in COMPONENTS if _block(ROOT / c) != ref]
    assert not drift, "llm usage metadata block differs from the litellm_batch_completion copy:\n  " + "\n  ".join(drift)
