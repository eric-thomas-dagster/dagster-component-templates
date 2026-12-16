"""Code this component inlines instead of importing (components are self-contained) must stay identical to its canonical copy."""
import re

from .conftest import HERE, ROOT

COMPONENT = (HERE / "component.py").read_text(encoding="utf-8")


def _block(text: str, name: str) -> str:
    m = re.search(rf"# BEGIN {re.escape(name)}.*?# END {re.escape(name)}", text, re.S)
    assert m, f"block {name!r} not found"
    return m.group(0)


def _function(text: str, name: str) -> str:
    m = re.search(rf"\ndef {re.escape(name)}\(.*?(?=\n# END |\n\n\n)", text, re.S)
    assert m, f"function {name!r} not found"
    return m.group(0).strip("\n")


def test_ab_proportion_test_is_ab_test_analysis_verbatim():
    canonical = (ROOT / "assets" / "analytics" / "ab_test_analysis" / "component.py").read_text(encoding="utf-8")
    assert _block(COMPONENT, "ab-proportion-test") == _block(canonical, "ab-proportion-test")


def test_outcome_fold_is_the_store_verbatim():
    canonical = (ROOT / "resources" / "context_receipt_store" / "component.py").read_text(encoding="utf-8")
    assert _function(COMPONENT, "_fold_outcome_event") == _function(canonical, "_fold_outcome_event")


def test_field_shape_and_freshness_blocks_are_the_shared_copies():
    stripe = (ROOT / "assets" / "sinks" / "stripe_refund" / "component.py").read_text(encoding="utf-8")
    treatments = (ROOT / "assets" / "analytics" / "ab_treatments" / "component.py").read_text(encoding="utf-8")
    assert _block(COMPONENT, "field-shape normalization") == _block(stripe, "field-shape normalization")
    assert _block(COMPONENT, "freshness-policy compat") == _block(treatments, "freshness-policy compat")
