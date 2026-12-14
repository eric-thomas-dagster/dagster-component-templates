"""post_teams_message / TeamsWebhookResource.post_message post ONE message to an incoming webhook
with requests alone (dagster-msteams is not installed here); requests.post is faked."""
import sys

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


class _Resp:
    def __init__(self, status_code=200, text="1"):
        self.status_code = status_code
        self.text = text


@pytest.fixture
def posts(monkeypatch):
    import requests
    calls = []

    def _post(url, json=None, timeout=None, **k):
        calls.append({"url": url, "json": json, "timeout": timeout})
        return _Resp(200)

    monkeypatch.setattr(requests, "post", _post)
    return calls


def test_module_loads_without_dagster_msteams():
    assert callable(mod.post_teams_message)


def test_posts_a_message_card_to_the_url_from_the_env_var(posts, monkeypatch):
    monkeypatch.setenv("ADF_TEAMS_WEBHOOK_NOTIFY", "https://example.webhook.office.com/webhookb2/abc")
    status = mod.post_teams_message(
        "Load finished: 42 rows", webhook_url_env_var="ADF_TEAMS_WEBHOOK_NOTIFY", title="Sales load", theme_color="#00FF00",
    )
    assert status == 200
    assert posts[0]["url"] == "https://example.webhook.office.com/webhookb2/abc"
    assert posts[0]["json"] == {
        "@type": "MessageCard",
        "@context": "https://schema.org/extensions",
        "summary": "Sales load",
        "text": "Load finished: 42 rows",
        "title": "Sales load",
        "themeColor": "00FF00",
    }


def test_payload_replaces_the_card(posts):
    card = {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "content": {}}]}
    mod.post_teams_message(webhook_url="https://hook", payload=card)
    assert posts[0]["json"] == card


def test_unset_env_var_and_http_error_fail_without_printing_the_url(monkeypatch):
    import requests
    monkeypatch.delenv("NOPE_HOOK", raising=False)
    with pytest.raises(ValueError, match="NOPE_HOOK"):
        mod.post_teams_message("x", webhook_url_env_var="NOPE_HOOK")
    monkeypatch.setattr(requests, "post", lambda *a, **k: _Resp(400, "Bad payload"))
    with pytest.raises(RuntimeError) as e:
        mod.post_teams_message("x", webhook_url="https://secret-hook/xyz")
    assert "400" in str(e.value) and "secret-hook" not in str(e.value)


def test_webhook_resource_type_registers_a_resource_with_post_message(posts, monkeypatch):
    monkeypatch.setenv("MY_TEAMS_HOOK", "https://hook/1")
    comp = mod.MSTeamsResourceComponent(webhook_url_env_var="MY_TEAMS_HOOK", resource_type="webhook", resource_key="teams")
    defs = comp.build_defs(context=None)

    @dg.asset
    def notify(teams: mod.TeamsWebhookResource):
        assert teams.post_message("done", title="Run") == 200

    assert dg.materialize([notify], resources=defs.resources).success
    assert posts[0]["url"] == "https://hook/1"
    assert posts[0]["json"]["text"] == "done"
