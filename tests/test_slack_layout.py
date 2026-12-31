"""How a message looks in Slack: heading, Markdown, a small line with the run, and always a plain version too."""
import importlib.util
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest

PATH = Path(__file__).resolve().parents[1] / "assets/sinks/slack_message_send/component.py"


@pytest.fixture
def mod():
    spec = importlib.util.spec_from_file_location("slack_layout", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sent(mod, monkeypatch, refuses=None, **settings):
    calls = []
    monkeypatch.setenv("T", "xoxb-x")
    monkeypatch.setattr(mod, "_slack", lambda *a, **k: None)

    def post(slack, channel, text, thread_ts=None, **more):
        calls.append({"text": text, **more})
        if refuses and "blocks" in more:
            raise mod.SlackError("chat_postMessage", refuses)

    monkeypatch.setattr(mod, "_post_slack_message", post)

    @dg.asset
    def rows():
        return pd.DataFrame({"title": ["Two new things"], "body": ["**Big**\n\u2022 [One](https://example.com/1)\n> so good\n<!channel>"]})

    defs = mod.SlackMessageSendComponent(asset_name="sent", upstream_asset_key="rows", token_env_var="T", channel_template="C1", **settings).build_defs(None)
    return dg.materialize([rows, *defs.assets], raise_on_error=False), calls


def test_as_before_without_a_layout(mod, monkeypatch):
    _, calls = _sent(mod, monkeypatch, message_template="*{title}*")
    assert calls == [{"text": "*Two new things*"}]


def test_heading_markdown_and_run(mod, monkeypatch):
    result, calls = _sent(mod, monkeypatch, title_template="{title}", message_template="{body}", text_format="markdown", footer_template="From news", include_run_link=True, webserver_base_url="https://d.example.com/")
    head, body, foot = calls[0]["blocks"]
    assert head["text"] == {"type": "plain_text", "text": "Two new things"}
    assert body["type"] == "markdown" and "- [One](https://example.com/1)" in body["text"] and "<!channel>" not in body["text"]
    assert foot["elements"][0]["text"] == f"From news  \u00b7  <https://d.example.com/runs/{result.run_id}|See the run>"
    assert calls[0]["text"].startswith("*Two new things*\n*Big*\n\u2022 <https://example.com/1|One>") and "<!channel>" not in calls[0]["text"]
    assert calls[0]["unfurl_links"] is False


@pytest.mark.parametrize("why, ok, tries", [("invalid_blocks", True, 2), ("not_in_channel", False, 1)])
def test_a_refused_layout_goes_out_as_text(mod, monkeypatch, why, ok, tries):
    result, calls = _sent(mod, monkeypatch, refuses=why, title_template="{title}", message_template="{body}", text_format="markdown")
    assert result.success is ok and len(calls) == tries and "blocks" not in calls[-1] or not ok


def test_long_texts_fit(mod):
    line = "x" * 900 + "\n"
    said, blocks = mod._layout("t" * 200, line * 20, True, "")
    assert len(blocks[0]["text"]["text"]) == 150
    assert all(b["type"] == "section" and len(b["text"]["text"]) <= 3000 for b in blocks[1:])
    assert "".join(b["text"]["text"] for b in blocks[1:]).count("x") == 18000
    assert mod._layout("", "y" * 7000, False, "f")[1][0]["text"]["text"] == "y" * 3000


def test_links_without_an_address_become_text(mod):
    text = "[price](#), [day](https://), [news](https://example.com/a) and `rows[0](x)`"
    assert mod._layout("", text, True, "")[1][0]["text"] == "price, day, [news](https://example.com/a) and `rows[0](x)`"
