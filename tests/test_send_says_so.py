"""A message that nobody got is not a run that went well."""
import importlib.util
import smtplib
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


def _step(name, cls, **settings):
    spec = importlib.util.spec_from_file_location(f"{name}_says_so", ROOT / "assets" / "sinks" / name / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, getattr(module, cls)(asset_name="sent", upstream_asset_key="rows", **settings).build_defs(None)


def _run(defs):
    @dg.asset
    def rows():
        return pd.DataFrame({"title": ["a", "b"], "to": ["a@example.com", "b@example.com"]})

    return dg.materialize([rows, *defs.assets], raise_on_error=False)


def _why(result):
    return str(next(e for e in result.all_events if e.is_step_failure).event_specific_data.error.cause)


@pytest.mark.parametrize("got_through, ok", [(0, False), (1, True), (2, True)])
@pytest.mark.parametrize("name, cls, call, settings", [
    ("slack_message_send", "SlackMessageSendComponent", "_post_slack_message", {"token_env_var": "T", "channel_template": "C1", "message_template": "{title}"}),
    ("msteams_message_send", "MSTeamsMessageSendComponent", "_post_teams_message", {"webhook_url_env_var": "T", "message_template": "{title}"}),
])
def test_chat(monkeypatch, name, cls, call, settings, got_through, ok):
    monkeypatch.setenv("T", "https://example.com/hook")
    monkeypatch.setitem(sys.modules, "slack_sdk", None)
    monkeypatch.setitem(sys.modules, "dagster_msteams", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "dagster_msteams.client", SimpleNamespace(TeamsClient=lambda **k: None))
    module, defs = _step(name, cls, **settings)
    if hasattr(module, "_slack"):  # slack_sdk isn't installed everywhere the tests run
        monkeypatch.setattr(module, "_slack", lambda *a, **k: None)
    calls = []

    def post(*a, **k):
        calls.append(1)
        if len(calls) > got_through:
            raise RuntimeError("not_in_channel")

    monkeypatch.setattr(module, call, post)
    result = _run(defs)
    assert result.success is ok and len(calls) == 2
    if not ok:
        assert "none of the 2 message(s)" in _why(result) and "not_in_channel" in _why(result)


@pytest.mark.parametrize("got_through, ok", [(0, False), (1, True)])
def test_email(monkeypatch, got_through, ok):
    calls = []

    class Server:
        esmtp_features = {}
        def __init__(self, *a, **k): ...
        def __enter__(self): return self
        def __exit__(self, *a): ...
        def ehlo_or_helo_if_needed(self): ...
        def send_message(self, m):
            calls.append(m)
            if len(calls) > got_through:
                raise smtplib.SMTPSenderRefused(550, b"no", "x")

    monkeypatch.setattr(smtplib, "SMTP", Server)
    _, defs = _step("smtp_send_asset", "SmtpSendAssetComponent", host="localhost", use_starttls=False, sender="me@example.com", to_template="{to}", subject_template="{title}", body_template="{title}")
    result = _run(defs)
    assert result.success is ok and len(calls) == 2
