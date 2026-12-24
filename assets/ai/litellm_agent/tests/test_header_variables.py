"""`${NAME}` in a tool server's header is read from the environment, as the other agents do."""
import pytest

from .conftest import load_component_module

_resolve_headers = load_component_module()._resolve_headers


def test_a_header_reads_its_key_from_the_environment(monkeypatch):
    monkeypatch.setenv("MY_TOKEN", "abc")
    cfg = {"headers": {"Authorization": "Bearer ${MY_TOKEN}", "X-Plain": "as is"}, "headers_env": {"X-Key": "MY_TOKEN"}}
    assert _resolve_headers(cfg, "s") == {"Authorization": "Bearer abc", "X-Plain": "as is", "X-Key": "abc"}


def test_a_missing_variable_is_named(monkeypatch):
    monkeypatch.delenv("MY_TOKEN", raising=False)
    with pytest.raises(ValueError, match="MY_TOKEN"):
        _resolve_headers({"headers": {"Authorization": "Bearer ${MY_TOKEN}"}}, "s")
