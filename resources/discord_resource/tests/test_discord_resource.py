from unittest.mock import MagicMock, patch

import pytest


def _resource(mod, **kw):
    return mod.DiscordPostResource(**kw)


def test_post_message_content_only_no_wait(mod):
    resp = MagicMock(status_code=204, text="")
    with patch("requests.post", return_value=resp) as post:
        result = _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message("hello")
    assert result == {"ok": True}
    args, kwargs = post.call_args
    assert args[0] == "https://discord.com/api/webhooks/1/abc"
    assert kwargs["json"] == {"content": "hello"}
    assert kwargs["params"] is None


def test_post_message_with_username_and_avatar(mod):
    resp = MagicMock(status_code=204, text="")
    with patch("requests.post", return_value=resp) as post:
        _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message(
            "hello", username="Dagster", avatar_url="https://example.com/a.png"
        )
    _, kwargs = post.call_args
    assert kwargs["json"] == {"content": "hello", "username": "Dagster", "avatar_url": "https://example.com/a.png"}


def test_post_message_embeds_only(mod):
    resp = MagicMock(status_code=204, text="")
    embed = {"title": "Run finished", "description": "ok"}
    with patch("requests.post", return_value=resp) as post:
        _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message(embeds=[embed])
    _, kwargs = post.call_args
    assert kwargs["json"] == {"embeds": [embed]}


def test_post_message_requires_content_or_embeds(mod):
    with pytest.raises(ValueError, match="content.*embeds"):
        _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message()


def test_post_message_requires_webhook_url(mod):
    with pytest.raises(ValueError, match="webhook_url"):
        _resource(mod).post_message("hello")


def test_post_message_param_webhook_url_overrides_configured(mod):
    resp = MagicMock(status_code=204, text="")
    with patch("requests.post", return_value=resp) as post:
        _resource(mod, webhook_url="https://discord.com/api/webhooks/1/configured").post_message(
            "hello", webhook_url="https://discord.com/api/webhooks/2/override"
        )
    args, _ = post.call_args
    assert args[0] == "https://discord.com/api/webhooks/2/override"


def test_post_message_wait_true_returns_message_body(mod):
    resp = MagicMock(status_code=200, text="{}")
    resp.json.return_value = {"id": "123", "content": "hello"}
    with patch("requests.post", return_value=resp) as post:
        result = _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message("hello", wait=True)
    assert result == {"ok": True, "message": {"id": "123", "content": "hello"}}
    _, kwargs = post.call_args
    assert kwargs["params"] == {"wait": "true"}


def test_post_message_tts(mod):
    resp = MagicMock(status_code=204, text="")
    with patch("requests.post", return_value=resp) as post:
        _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message("hello", tts=True)
    _, kwargs = post.call_args
    assert kwargs["json"]["tts"] is True


def test_post_message_non_2xx_raises(mod):
    resp = MagicMock(status_code=404, text="Unknown Webhook")
    with patch("requests.post", return_value=resp):
        with pytest.raises(RuntimeError, match="404"):
            _resource(mod, webhook_url="https://discord.com/api/webhooks/1/abc").post_message("hello")


def test_component_registers_resource(mod):
    component = mod.DiscordResourceComponent(resource_key="my_discord")
    defs = component.build_defs(context=None)
    resource = defs.resources["my_discord"]
    assert isinstance(resource, mod.DiscordPostResource)
