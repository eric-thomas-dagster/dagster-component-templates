"""Real, committed test for a confirmed gap: a channel whose `/tables` or `/loc_groups`
definition call fails was silently skipped during discovery with ZERO logging -- the
pre-fix code's own comment said "Log-worthy, but not fatal" but no log call actually existed.
A customer with one broken channel definition had no way to know discovery had quietly
dropped it, short of noticing a missing asset days later.

Fixed via the standard `logging` module (no `context` object is available in this async
state-refresh path) -- this test asserts the warning is actually emitted, with the broken
channel's name and the real exception message in it, and that discovery still succeeds for
every OTHER channel rather than failing the whole run.
"""
import asyncio
import json

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _resource(mod, **overrides):
    attrs = dict(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="admin", password="secret")
    attrs.update(overrides)
    return mod.HvrHubResource(**attrs)


def test_broken_channel_is_logged_and_skipped_but_discovery_continues(mod, monkeypatch, tmp_path, caplog):
    class _FakeClient:
        def list_channels(self):
            return ["broken_channel", "good_channel"]

        def list_tables(self, channel):
            if channel == "broken_channel":
                raise RuntimeError("F_JR0E1F: channel definition is corrupt")
            return ["orders"]

        def list_loc_groups(self, channel):
            return {"tgt_dw": {"role": "target"}, "src_db": {"role": "source"}}

    monkeypatch.setattr(mod.HvrHubResource, "client", lambda self: _FakeClient())

    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod))
    state_path = tmp_path / "state.json"

    import logging
    with caplog.at_level(logging.WARNING):
        asyncio.run(comp.write_state_to_path(state_path))

    assert any(
        "broken_channel" in r.getMessage() and "F_JR0E1F" in r.getMessage()
        for r in caplog.records
    ), "broken channel's name and the real exception must be in a logged warning"

    state = json.loads(state_path.read_text(encoding="utf-8"))
    channels_discovered = {row["channel"] for row in state["rows"]}
    assert channels_discovered == {"good_channel"}, "the broken channel must be skipped, not crash discovery"
