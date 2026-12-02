"""`build_defs` warns (doesn't raise) when google-genai isn't installed, so `dg check defs`
surfaces a missing provider SDK up front instead of the first materialization failing with a
buried ImportError -- without breaking the whole code location's load over one missing optional
dep."""
import sys

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_warns_when_google_genai_is_not_installed(mod, monkeypatch):
    # Setting sys.modules["google.genai"] = None alone isn't enough once some OTHER test in
    # the same process has already done a real `from google import genai` (now that
    # google-genai is a real transitive dep of several vendor packages this repo's CI
    # installs): `from google import genai` falls back to a cached `genai` attribute on the
    # real `google` package module object if one is already set there, bypassing the
    # sys.modules override entirely -- confirmed via a real full-suite CI failure, not
    # theorized. Clearing that cached attribute too (if present) makes this test's
    # "simulate not installed" setup actually airtight regardless of test order/process state.
    monkeypatch.setitem(sys.modules, "google.genai", None)
    google_pkg = sys.modules.get("google")
    if google_pkg is not None and hasattr(google_pkg, "genai"):
        monkeypatch.delattr(google_pkg, "genai", raising=False)
    component = mod.GeminiAgentComponent(asset_name="agent_out", prompt="hi")
    with pytest.warns(UserWarning, match="google-genai is not installed"):
        component.build_defs(None)


def test_no_warning_when_google_genai_is_installed(mod, recwarn):
    pytest.importorskip("google.genai")
    component = mod.GeminiAgentComponent(asset_name="agent_out", prompt="hi")
    component.build_defs(None)
    assert not any("google-genai is not installed" in str(w.message) for w in recwarn.list)
