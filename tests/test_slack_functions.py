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
ALERTS = ["assets/sinks/metric_threshold_alert", "assets/sinks/scheduled_report_delivery", "sensors/asset_check_alert_sensor", "sensors/failure_alert_sensor"]


def _block(path, name):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    return re.search(rf"# BEGIN {name} .*?# END {name}", text, re.S).group(0)


def _load(path):
    spec = importlib.util.spec_from_file_location("slack_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path", STEPS + ALERTS)
def test_copies_are_identical(path):
    assert _block(path, "slack functions") == _block(CONNECTION, "slack functions")
    assert _block(path, "slack login") == _block(STEPS[0], "slack login")
    if path in ALERTS:
        assert _block(path, "slack alert") == _block(ALERTS[0], "slack alert")


@pytest.mark.parametrize("path", STEPS + ALERTS)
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


def test_a_channel_can_be_given_by_its_name(slack, server):
    slack._known_channels.clear()
    server.answers["users.conversations"] = [{"channels": [{"id": "C1", "name": "sales"}], "response_metadata": {"next_cursor": "x"}}, {"channels": [{"id": "G2", "name": "yes-or-no"}]}]
    server.answers["reactions.get"] = [{"message": {"reactions": [{"name": "white_check_mark", "users": ["U1"]}]}}]
    assert slack.reactions("#yes-or-no", "1.0") == {"white_check_mark": ["U1"]}
    slack.read_channel("yes-or-no")
    slack.read_channel("C1")
    asked = [(m, s.get("channel")) for m, s, _ in server.calls]
    assert asked == [("users.conversations", None)] * 2 + [("reactions.get", "G2"), ("conversations.history", "G2"), ("conversations.history", "C1")]
    assert slack.same_channel("G2", "#Yes-Or-No") and not slack.same_channel("G2", "#sales") and not slack.same_channel(None, "#sales")


def test_a_name_it_cannot_find_says_what_to_do(slack, server):
    slack._known_channels.clear()
    server.answers["users.conversations"] = [{"ok": False, "error": "missing_scope", "needed": "groups:read"}, {"channels": [{"id": "C1", "name": "sales"}]}]
    with pytest.raises(Exception, match="isn't in a channel called #hidden.*groups:read"):
        slack.read_channel("#hidden")
    server.answers["users.conversations"] = [{"ok": False, "error": "missing_scope", "needed": "channels:read"}]
    with pytest.raises(Exception, match="channels:read.*give the channel's id"):
        slack.read_channel("#hidden")
    assert slack.read_channel("#sales") == []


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


def test_a_time_from_the_clock_is_sent_the_way_slack_reads_it(slack, server):
    """With more than six decimals Slack answers ok with no messages, so approvals were only found now and then."""
    server.answers["conversations.history"] = [{"messages": []}]
    slack.read_channel("C1", oldest="1798718203.2336391")
    slack.read_channel("C1", oldest="1798718203.233639")
    slack.read_channel("C1", oldest="0")
    assert [s["oldest"] for _, s, _ in server.calls] == ["1798718203.233639", "1798718203.233639", "0"]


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


# ------------------------------------------------------------------ alerts and reports, signed in through a connection

@pytest.fixture
def project(tmp_path, server, monkeypatch):
    """A project with a Slack connection that has a bot token and one that is a webhook. Returns the folder of a step in it."""
    from types import SimpleNamespace

    import slack_sdk
    real = slack_sdk.WebClient
    monkeypatch.setattr(slack_sdk, "WebClient", lambda token: real(token=token, base_url=f"http://127.0.0.1:{server.server_port}/api/"))
    monkeypatch.setenv("TEAM_TOKEN", "xoxb-team")
    monkeypatch.setenv("TEAM_HOOK", f"http://127.0.0.1:{server.server_port}/hook")
    for name, setting in (("bot", "token_env_var: TEAM_TOKEN"), ("hook", "webhook_url_env_var: TEAM_HOOK")):
        (tmp_path / "defs" / name).mkdir(parents=True)
        (tmp_path / "defs" / name / "defs.yaml").write_text(
            f"type: dagster_community_components.SlackResourceComponent\nattributes:\n  resource_key: {name}\n  {setting}\n", encoding="utf-8")
    server.answers["chat.postMessage"] = [{"ts": "1.0", "channel": "C1"}]
    server.answers["files.getUploadURLExternal"] = [{"upload_url": f"http://127.0.0.1:{server.server_port}/up", "file_id": "F1"}]
    server.answers["files.completeUploadExternal"] = [{"files": [{"id": "F1"}]}]
    return SimpleNamespace(path=tmp_path / "defs" / "step")


def _alert(path, **settings):
    """The real component of each, with whatever else it needs."""
    module = _load(path)
    if path.endswith("metric_threshold_alert"):
        return module, module.MetricThresholdAlertComponent(check_name="c", asset_key="rows", label="Rows", condition="above", threshold=1, **settings)
    if path.endswith("scheduled_report_delivery"):
        return module, module.ScheduledReportDeliveryComponent(asset_name="r", title="Weekly", page_url="https://x.example/", render="none", **settings)
    if path.endswith("failure_alert_sensor"):
        return module, module.FailureAlertSensorComponent(sensor_name="s", assets=["orders"], **settings)
    slack = settings.pop("slack", {})
    return module, module.AssetCheckAlertSensorComponent(sensor_name="s", rules=[{"checks": ["orders:x"], "slack": slack}], **settings)


def _signed_in(path, project, monkeypatch, **settings):
    """What the component makes of its `slack` block once it's loaded in a project."""
    module, step = _alert(path, **settings)
    made, real = [], module._slack_target
    monkeypatch.setattr(module, "_slack_target", lambda *a: made.append(real(*a)) or made[-1])
    step.build_defs(project)
    return module, made[0]


@pytest.mark.parametrize("path", ALERTS)
def test_an_alert_signs_in_with_the_connection(path, project, server, monkeypatch):
    module, slack = _signed_in(path, project, monkeypatch, slack_resource_key="bot", slack={"channel": "#ops"})
    module._post_to_slack(slack, "It broke", [{"type": "divider"}])
    method, sent, login = server.calls[0]
    assert (method, sent["channel"], sent["text"], login) == ("chat.postMessage", "#ops", "It broke", "Bearer xoxb-team")
    assert "divider" in str(sent["blocks"])
    _, slack = _signed_in(path, project, monkeypatch, slack_resource_key="hook")
    assert (slack.webhook_url_env_var, slack.bot_token_env_var) == ("TEAM_HOOK", None)
    _, slack = _signed_in(path, project, monkeypatch, slack_resource_key="bot", slack={"webhook_url_env_var": "MINE", "channel": "#ops"})
    assert (slack.webhook_url_env_var, slack.bot_token_env_var) == ("MINE", None)


@pytest.mark.parametrize("path", ALERTS)
def test_an_alert_that_could_not_post_is_refused_when_loaded(path, project):
    with pytest.raises(ValueError, match="slack: set channel"):
        _alert(path, slack_resource_key="bot")[1].build_defs(project)
    with pytest.raises(ValueError, match="Connections here: bot, hook"):
        _alert(path, slack_resource_key="nope", slack={"channel": "#ops"})[1].build_defs(project)


@pytest.mark.parametrize("path", ALERTS)
def test_an_alert_is_sent_without_slack_sdk_too(path, monkeypatch):
    import sys
    from types import SimpleNamespace
    module, sent = _load(path), []
    monkeypatch.setitem(sys.modules, "slack_sdk", None)
    monkeypatch.setenv("TOKEN", "xoxb-1")
    answer = {"ok": True, "ts": "1.0"}
    monkeypatch.setattr("requests.post", lambda url, **k: sent.append((url, k)) or SimpleNamespace(json=lambda: answer))
    target = module.SlackTarget(bot_token_env_var="TOKEN", channel="C1")
    assert module._post_to_slack(target, "It broke", [])["ts"] == "1.0"
    assert sent[0][0] == "https://slack.com/api/chat.postMessage" and sent[0][1]["headers"] == {"Authorization": "Bearer xoxb-1"}
    answer = {"ok": False, "error": "not_in_channel"}
    with pytest.raises(RuntimeError, match="not_in_channel"):
        module._post_to_slack(target, "It broke", [])


def test_a_crossed_threshold_reaches_slack_even_when_its_busy(project, server, pauses):
    import dagster as dg
    server.answers["chat.postMessage"] = [{"pause": 2}, {"ts": "1.0"}]

    @dg.asset
    def rows():
        return [{"n": 1}, {"n": 2}]

    defs = _alert("assets/sinks/metric_threshold_alert", slack_resource_key="bot", slack={"channel": "#ops"})[1].build_defs(project)
    with dg.instance_for_test() as instance:
        dg.materialize([rows, *defs.asset_checks], instance=instance, raise_on_error=False)
    assert [m for m, *_ in server.calls] == ["chat.postMessage"] * 2 and 2.0 in pauses
    assert "Rows" in server.calls[1][1]["text"]


def test_a_reports_picture_goes_in_the_messages_thread(project, server, tmp_path):
    step = _alert("assets/sinks/scheduled_report_delivery", slack_resource_key="bot", slack={"channel": "#ops"})[1]
    module = _load("assets/sinks/scheduled_report_delivery")
    step = step.model_copy(update={"slack": module._slack_target(step.slack, "bot", project)})
    (tmp_path / "snapshot.png").write_bytes(b"png")
    out = step._send_slack("Weekly", [], None, "sub", None, str(tmp_path / "snapshot.png"), b"png", str(tmp_path), {})
    finished = next(s for m, s, _ in server.calls if m == "files.completeUploadExternal")
    assert out == {"via": "bot", "ts": "1.0"} and (finished["channel_id"], finished["thread_ts"]) == ("C1", "1.0")
    assert "Weekly" in str(finished["files"])


def test_both_senders_read_markdown_the_same_way():
    assert _block("assets/sinks/slack_message_send", "slack markdown") == _block("assets/sinks/slack_reply", "slack markdown")
