"""A literal MCP header may reference env vars as ${NAME} -- e.g. Authorization: "Bearer ${DAGSTER_CHAT_API_TOKEN}"
for the Dagster+ MCP server when the env var holds only the token."""
import importlib.util
import pathlib

import pytest

_PY = pathlib.Path(__file__).resolve().parent.parent / "component.py"
_spec = importlib.util.spec_from_file_location("anthropic_agent_hdr_test", _PY)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


def test_literal_header_expands_env_refs(monkeypatch):
    monkeypatch.setenv("TOK", "user:abc")
    h = _mod._resolve_headers({"headers": {"Authorization": "Bearer ${TOK}", "Dagster-Cloud-Organization": "acme"}}, "dgp")
    assert h == {"Authorization": "Bearer user:abc", "Dagster-Cloud-Organization": "acme"}


def test_missing_env_ref_fails_clearly(monkeypatch):
    monkeypatch.delenv("NOPE", raising=False)
    with pytest.raises(ValueError, match="NOPE"):
        _mod._resolve_headers({"headers": {"Authorization": "Bearer ${NOPE}"}}, "dgp")
