"""What the library does with Slack is written once: the connection (slack_resource) offers it as SlackFunctions, and each Slack
step has an identical copy, signed in with the connection it names or with its own token. Tried here with slack_sdk's real client
against a small local server that answers the way Slack does."""
import http.server
import importlib.util
import json
import re
import threading
import urllib.parse
from pathlib import Path

import pytest

pytest.importorskip("slack_sdk")
ROOT = Path(__file__).resolve().parent.parent
CONNECTION = "resources/slack_resource"
STEPS = [
    "assets/ai/slack_approval_gate", "assets/ai/slack_chat_tools", "assets/sinks/slack_message_send", "assets/sinks/slack_reply",
    "sensors/failed_run_agent_sensor",
    "sensors/github_pull_request_agent_sensor", "sensors/scheduled_slack_agent_sensor", "sensors/slack_agent_request_sensor",
    "sensors/slack_pr_approval_watcher", "sensors/slack_run_request_sensor", "sensors/ticket_announcer",
]


def _block(path, name):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    return re.search(rf"# BEGIN {name} .*?# END {name}", text, re.S).group(0)


def _load(path):
    spec = importlib.util.spec_from_file_location("slack_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path", STEPS)
def test_copies_are_identical(path):
    assert _block(path, "slack functions") == _block(CONNECTION, "slack functions")
    assert _block(path, "slack login") == _block(STEPS[0], "slack login")


@pytest.mark.parametrize("path", STEPS)
def test_steps_only_reach_slack_through_the_functions(path):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    for name in ("slack functions", "slack login"):
        text = text.replace(_block(path, name), "")
    assert not re.search(r"\.(chat_|conversations_|reactions_(add|get|remove)|users_|files_upload|auth_test)|_get_slack_client|WebClient\(", text)


@pytest.fixture
def server():
    class Slack(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode("utf-8", "replace")
            if "json" in self.headers.get("Content-Type", ""):
                sent = json.loads(body)
            else:
                sent = dict(urllib.parse.parse_qsl(body or urllib.parse.urlsplit(self.path).query))
            method = urllib.parse.urlsplit(self.path).path.rsplit("/", 1)[-1]
            server.calls.append((method, sent, self.headers.get("Authorization")))
            queue = server.answers.get(method) or [{}]
            answer = queue.pop(0) if len(queue) > 1 else queue[0]
            pause = answer.get("pause") if isinstance(answer, dict) else None
            reply = json.dumps({"ok": False, "error": "ratelimited"} if pause else {"ok": True, **answer}).encode()
            self.send_response(429 if pause else 200)
            if pause:
                self.send_header("Retry-After", str(pause))
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST

        def log_message(self, *_a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Slack)
    server.calls, server.answers = [], {}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture(params=["connection", "step"])
def slack(request, server, monkeypatch):
    import slack_sdk
    real = slack_sdk.WebClient
    monkeypatch.setattr(slack_sdk, "WebClient", lambda token: real(token=token, base_url=f"http://127.0.0.1:{server.server_port}/api/"))
    if request.param == "connection":
        return _load(CONNECTION).SlackPostResource(token="xoxb-1")
    monkeypatch.setenv("MY_SLACK", "xoxb-1")
    return _load("sensors/ticket_announcer")._slack("MY_SLACK")


@pytest.fixture
def pauses(monkeypatch):
    taken = []
    monkeypatch.setattr("time.sleep", taken.append)
    return taken


def test_posting_replying_and_updating(slack, server):
    server.answers["chat.postMessage"] = [{"ts": "1.0", "channel": "C1"}]
    assert slack.post_message("#sales", "hello")["channel"] == "C1"
    slack.reply("C1", "1.0", "more")
    slack.update_message("C1", "1.0", "changed")
    assert [(m, s.get("thread_ts"), s["text"]) for m, s, _ in server.calls] == [
        ("chat.postMessage", None, "hello"), ("chat.postMessage", "1.0", "more"), ("chat.update", None, "changed")]
    assert server.calls[0][2] == "Bearer xoxb-1"


def test_reading_a_channel_follows_pages_and_stops_at_the_limit(slack, server):
    def pages():
        return [{"messages": [{"ts": str(n)}], "response_metadata": {"next_cursor": f"c{n}"}} for n in (3, 2)] + [{"messages": [{"ts": "1"}]}]
    server.answers["conversations.history"] = pages()
    assert [m["ts"] for m in slack.read_channel("C1", oldest="0")] == ["3", "2", "1"]
    assert [s.get("cursor") for _, s, _ in server.calls] == [None, "c3", "c2"]
    server.answers["conversations.history"] = pages()
    assert len(slack.read_channel("C1", max_pages=2)) == 2
    server.answers["conversations.history"], server.calls[:] = pages(), []
    assert next(slack.iter_channel("C1"))["ts"] == "3" and len(server.calls) == 1


def test_one_message_from_a_channel_or_a_thread(slack, server):
    server.answers["conversations.history"] = [{"messages": [{"ts": "1.0", "text": "question"}]}]
    server.answers["conversations.replies"] = [{"messages": [{"ts": "1.0", "text": "question"}, {"ts": "2.0", "text": "follow-up"}]}]
    assert slack.read_message("C1", "1.0", "1.0")["text"] == "question"
    assert slack.read_message("C1", "2.0", "1.0")["text"] == "follow-up"
    assert slack.read_message("C1", "9.0") is None


def test_reactions(slack, server):
    server.answers["reactions.add"] = [{"ok": False, "error": "already_reacted"}]
    server.answers["reactions.remove"] = [{"ok": False, "error": "no_reaction"}]
    server.answers["reactions.get"] = [{"message": {"reactions": [{"name": "+1", "users": ["U1", "U2"]}]}}]
    slack.add_reaction("C1", "1.0", ":eyes:")
    slack.remove_reaction("C1", "1.0", "eyes")
    assert server.calls[0][1]["name"] == "eyes"
    assert slack.reactions("C1", "1.0") == {"+1": ["U1", "U2"]}
    server.answers["reactions.add"] = [{"ok": False, "error": "invalid_name"}]
    with pytest.raises(RuntimeError, match="invalid_name"):
        slack.add_reaction("C1", "1.0", "nope")


def test_people(slack, server):
    server.answers["users.info"] = [{"user": {"profile": {"email": "a@b.co", "real_name": "Ann"}}}]
    server.answers["users.lookupByEmail"] = [{"user": {"id": "U7"}}, {"ok": False, "error": "users_not_found"}]
    server.answers["auth.test"] = [{"user_id": "UBOT"}]
    assert (slack.user_email("U1"), slack.user_name("U1"), slack.bot_user_id()) == ("a@b.co", "Ann", "UBOT")
    assert (slack.find_user("a@b.co"), slack.find_user("x@b.co")) == ("U7", None)
    server.answers["users.info"] = [{"ok": False, "error": "missing_scope"}]
    assert (slack.user_email("U1"), slack.user_name("U1")) == (None, "U1")


def test_uploading_a_file(slack, server, tmp_path):
    (tmp_path / "r.txt").write_text("report", encoding="utf-8")
    server.answers["files.getUploadURLExternal"] = [{"upload_url": f"http://127.0.0.1:{server.server_port}/up", "file_id": "F1"}]
    server.answers["files.completeUploadExternal"] = [{"files": [{"id": "F1"}]}]
    slack.upload_file("C1", str(tmp_path / "r.txt"), "Report.txt", thread_ts="1.0", comment="here")
    finished = next(s for m, s, _ in server.calls if m == "files.completeUploadExternal")
    assert (finished["channel_id"], finished["thread_ts"], finished["initial_comment"]) == ("C1", "1.0", "here")


def test_a_short_pause_is_waited_out(slack, server, pauses):
    server.answers["chat.postMessage"] = [{"pause": 3}, {"ts": "1.0", "channel": "C1"}]
    assert slack.post_message("C1", "hi")["ts"] == "1.0"
    assert pauses == [3.0]


def test_a_long_or_repeated_pause_is_handed_back(slack, server, pauses):
    server.answers["conversations.history"] = [{"pause": 60}]
    with pytest.raises(RuntimeError, match="retry after 60s") as e:
        slack.read_channel("C1")
    assert e.value.retry_after == 60 and pauses == []
    server.answers["conversations.history"] = [{"pause": 2}]
    with pytest.raises(RuntimeError, match="ratelimited"):
        slack.read_channel("C1")
    assert pauses == [2.0]


def test_a_refusal_says_why_and_which_scope_is_missing(slack, server):
    server.answers["chat.postMessage"] = [{"ok": False, "error": "missing_scope", "needed": "chat:write"}]
    with pytest.raises(RuntimeError, match=r"Slack chat_postMessage failed: missing_scope \(the app needs the chat:write scope\)"):
        slack.post_message("C1", "hi")


def test_a_connection_with_a_webhook_too_still_posts_to_a_named_channel(slack, server):
    if not hasattr(slack, "webhook_url"):
        pytest.skip("only the connection has a webhook")
    both = type(slack)(token="xoxb-1", webhook_url="http://127.0.0.1:9/never")
    both.reply("C1", "1.0", "hi")
    assert server.calls[0][1]["channel"] == "C1"


def test_one_message_per_row_survives_slacks_limit(server, monkeypatch, pauses):
    import dagster as dg
    import pandas as pd
    import slack_sdk
    real = slack_sdk.WebClient
    monkeypatch.setattr(slack_sdk, "WebClient", lambda token: real(token=token, base_url=f"http://127.0.0.1:{server.server_port}/api/"))
    server.answers["chat.postMessage"] = [{"ts": "1.0"}, {"pause": 1}, {"ts": "2.0"}]

    @dg.asset
    def rows():
        return pd.DataFrame({"name": ["Acme", "Globex"]})

    step = _load("assets/sinks/slack_message_send").SlackMessageSendComponent(
        asset_name="tell", upstream_asset_key="rows", resource_key="slack", channel_template="#c", message_template="{name}")
    result = dg.materialize([rows, *step.build_defs(None).assets], resources={"slack": _load(CONNECTION).SlackPostResource(token="xoxb-1")})
    assert result.output_for_node("tell").iloc[0]["messages_sent"] == 2 and pauses == [1.0]
