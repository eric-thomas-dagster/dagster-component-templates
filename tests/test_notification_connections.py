"""The Slack and Teams jobs, the heartbeat job and the Slack message sensor can use a connection the project has. Without one they
do what they did before. No service is asked: `requests.post` and slack_sdk are replaced."""
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
SLACK_API = "https://slack.com/api/chat.postMessage"
CHANNEL = "https://graph.microsoft.com/v1.0/teams/T/channels/C/messages"
SLACK_JOB, TEAMS_JOB, HEARTBEAT, SENSOR = (
    "jobs/slack_notification_job", "jobs/teams_notification_job", "jobs/observability_heartbeat_job", "sensors/slack_notification")
CONNECTIONS = {
    "bot": ("Slack", {"token_env_var": "TEAM_TOKEN"}), "hook": ("Slack", {"webhook_url_env_var": "TEAM_HOOK"}),
    "both": ("Slack", {"token_env_var": "TEAM_TOKEN", "webhook_url_env_var": "TEAM_HOOK"}), "empty": ("Slack", {}),
    "app": ("MSTeams", {"tenant_id_env_var": "TENANT", "client_id_env_var": "CLIENT", "secret_env_var": "SECRET", "refresh_token_env_var": "REFRESH"}),
    "teams_hook": ("MSTeams", {"webhook_url_env_var": "TEAM_HOOK"}), "plain": ("MSTeams", {}),
}
CONNECTIONS["app_and_hook"] = ("MSTeams", {**CONNECTIONS["app"][1], "webhook_url_env_var": "TEAM_HOOK"})


def _block(path, name):
    return re.search(rf"# BEGIN {name} .*?# END {name}", (ROOT / path / "component.py").read_text(encoding="utf-8"), re.S).group(0)


def test_copies_are_identical():
    for path in (SLACK_JOB, HEARTBEAT):
        assert _block(path, "slack functions") == _block("resources/slack_resource", "slack functions")
        assert _block(path, "slack job post") == _block(SLACK_JOB, "slack job post")
    for path in (TEAMS_JOB, HEARTBEAT):
        assert _block(path, "teams functions") == _block("resources/msteams_resource", "teams functions")
        assert _block(path, "teams login") == _block("sensors/ticket_announcer", "teams login")
        assert _block(path, "teams job post") == _block(TEAMS_JOB, "teams job post")


@pytest.fixture
def project(tmp_path, monkeypatch):
    for name, (kind, settings) in CONNECTIONS.items():
        (tmp_path / "defs" / name).mkdir(parents=True)
        (tmp_path / "defs" / name / "defs.yaml").write_text(json.dumps(  # JSON is YAML
            {"type": f"dagster_community_components.{kind}ResourceComponent", "attributes": {"resource_key": name, **settings}}), encoding="utf-8")
    for name in ("SLACK_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL", "MSTEAMS_WEBHOOK_URL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {"TEAM_TOKEN": "xoxb-team", "TEAM_HOOK": "https://hook.example/team", "MINE": "https://hook.example/mine",
                        "TENANT": "tid", "CLIENT": "cid", "SECRET": "sec", "REFRESH": "seed"}.items():
        monkeypatch.setenv(name, value)
    return SimpleNamespace(path=tmp_path / "defs" / "step")


@pytest.fixture
def web(monkeypatch):
    """What was sent, as (url, body, headers), and `answers`: {url: (status, body)} where it isn't a yes."""
    import requests

    sent, answers = [], {}

    def post(url, json=None, headers=None, **more):
        sent.append((url, json, headers))
        if "login.microsoftonline.com" in url:
            status, body = 200, {"access_token": "at-1"}
        else:
            status, body = answers.get(url, (200, {"ok": True, "ts": "1.0", "channel": "C1", "id": "1"}))
        response = requests.Response()
        response.status_code, response.url = status, url
        response._content = __import__("json").dumps(body).encode()
        return response

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(requests, "get", lambda url, **_: sent.append((url, None, None)))
    return SimpleNamespace(sent=sent, answers=answers, posts=lambda: [s for s in sent if "login.microsoftonline.com" not in s[0]])


def _defs(path, name, project, **settings):
    spec = importlib.util.spec_from_file_location("notify_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, name)(**settings).build_defs(project)


def _run(path, project, **settings):
    name, needed = {
        SLACK_JOB: ("SlackNotificationJobComponent", {"message": "done"}),
        TEAMS_JOB: ("TeamsNotificationJobComponent", {"title": "R&D", "text": "a < b\nc"}),
        HEARTBEAT: ("ObservabilityHeartbeatJobComponent", {"message": "alive"}),
    }[path]
    (job,) = _defs(path, name, project, job_name="j", **needed, **settings).jobs
    result = job.execute_in_process(raise_on_error=False)
    why = [str(e.event_specific_data.error.cause or e.event_specific_data.error) for e in result.all_events if e.is_step_failure]
    return result.success, why[0] if why else ""


# ------------------------------------------------------------------ the Slack job

def test_slack_job_posts_with_the_connections_token(project, web):
    assert _run(SLACK_JOB, project, resource_key="bot", channel="#ops") == (True, "")
    assert web.sent == [(SLACK_API, {"channel": "#ops", "text": "done"}, {"Authorization": "Bearer xoxb-team"})]
    _run(SLACK_JOB, project, resource_key="bot", channel="#ops", username="ETL", icon_emoji=":tada:")
    assert web.sent[1][1] == {"channel": "#ops", "text": "done", "username": "ETL", "icon_emoji": ":tada:"}


@pytest.mark.parametrize("settings, url", [
    ({"resource_key": "hook"}, "team"), ({"resource_key": "both"}, "team"), ({"webhook_url_env": "MINE"}, "mine"),
    ({"resource_key": "bot", "webhook_url_env": "MINE"}, "mine"), ({"resource_key": "hook", "webhook_url_env": "MINE"}, "mine"),
])
def test_slack_job_posts_to_a_webhook_as_before(project, web, settings, url):
    assert _run(SLACK_JOB, project, channel="#ops", **settings)[0]
    assert web.sent == [(f"https://hook.example/{url}", {"text": "done", "channel": "#ops", "icon_emoji": ":robot_face:"}, None)]


@pytest.mark.parametrize("settings", [{}, {"resource_key": "empty"}, {"resource_key": "bot", "webhook_url_env": "SLACK_WEBHOOK_URL"}])
def test_slack_job_uses_the_usual_variable_as_before(project, web, monkeypatch, settings):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hook.example/usual")
    assert _run(SLACK_JOB, project, **settings)[0] and web.sent[0][0] == "https://hook.example/usual"


def test_slack_job_uses_the_token_when_a_form_wrote_the_defaults_out(project, web):
    assert _run(SLACK_JOB, project, resource_key="bot", channel="#ops", webhook_url_env="SLACK_WEBHOOK_URL", icon_emoji=":robot_face:")[0]
    assert web.sent == [(SLACK_API, {"channel": "#ops", "text": "done"}, {"Authorization": "Bearer xoxb-team"})]


def test_slack_job_says_whats_wrong(project, web, monkeypatch):
    with pytest.raises(ValueError, match="'bot' posts with a bot token. Set channel"):
        _run(SLACK_JOB, project, resource_key="bot")
    with pytest.raises(ValueError, match="resource_key='nope' doesn't name a connection.*Connections here: .*bot"):
        _run(SLACK_JOB, project, resource_key="nope", channel="#ops")
    web.answers[SLACK_API] = (200, {"ok": False, "error": "not_in_channel"})
    ok, why = _run(SLACK_JOB, project, resource_key="bot", channel="#ops")
    assert not ok and "not_in_channel" in why
    web.answers[SLACK_API] = (500, {})
    assert not _run(SLACK_JOB, project, resource_key="bot", channel="#ops")[0]
    monkeypatch.delenv("TEAM_TOKEN")
    ok, why = _run(SLACK_JOB, project, resource_key="bot", channel="#ops")
    assert not ok and "TEAM_TOKEN" in why


# ------------------------------------------------------------------ the Teams job

@pytest.mark.parametrize("connection", ["app", "app_and_hook"])
def test_teams_job_posts_to_a_channel_with_the_app_login(project, web, connection):
    assert _run(TEAMS_JOB, project, resource_key=connection, teams_team_id="T", teams_channel_id="C") == (True, "")
    (url, body, headers), = web.posts()
    assert (url, headers["Authorization"]) == (CHANNEL, "Bearer at-1")
    assert body["body"] == {"contentType": "html", "content": "<b>R&amp;D</b><br>a &lt; b<br>c"}


@pytest.mark.parametrize("settings, url", [
    ({"resource_key": "teams_hook"}, "team"), ({"resource_key": "app_and_hook"}, "team"), ({"webhook_url_env": "MINE"}, "mine"),
    ({"resource_key": "app", "webhook_url_env": "MINE"}, "mine"), ({}, "TEAMS_WEBHOOK_URL"), ({"resource_key": "plain"}, "MSTEAMS_WEBHOOK_URL"),
])
def test_teams_job_posts_to_a_webhook(project, web, monkeypatch, settings, url):
    for name in ("TEAMS_WEBHOOK_URL", "MSTEAMS_WEBHOOK_URL"):
        monkeypatch.setenv(name, f"https://hook.example/{name}")
    assert _run(TEAMS_JOB, project, **settings)[0]
    assert web.sent == [(f"https://hook.example/{url}", {"@type": "MessageCard", "@context": "https://schema.org/extensions",
                                                        "themeColor": "0076D7", "title": "R&D", "text": "a < b\nc"}, None)]


def test_teams_job_says_whats_wrong(project, web):
    for given in ({}, {"teams_team_id": "T"}, {"teams_channel_id": "C"}):
        with pytest.raises(ValueError, match="Set teams_team_id and teams_channel_id"):
            _run(TEAMS_JOB, project, resource_key="app", **given)
    with pytest.raises(ValueError, match="resource_key='nope' doesn't name a connection"):
        _run(TEAMS_JOB, project, resource_key="nope")
    web.answers[CHANNEL] = (403, {"error": {"code": "Forbidden", "message": "no"}})
    ok, why = _run(TEAMS_JOB, project, resource_key="app", teams_team_id="T", teams_channel_id="C")
    assert not ok and "Forbidden (403): no" in why
    web.answers["https://hook.example/team"] = (404, {})
    assert not _run(TEAMS_JOB, project, resource_key="teams_hook")[0]


# ------------------------------------------------------------------ the heartbeat job

def test_heartbeat_goes_through_both_connections(project, web):
    assert _run(HEARTBEAT, project, slack_resource_key="bot", slack_channel="#ops", teams_resource_key="app", teams_team_id="T", teams_channel_id="C")[0]
    slack, teams = web.posts()
    assert slack == (SLACK_API, {"channel": "#ops", "text": "alive"}, {"Authorization": "Bearer xoxb-team"})
    assert teams[0] == CHANNEL and teams[1]["body"]["content"] == "<b>Heartbeat</b><br>alive"


def test_heartbeat_uses_the_connections_webhooks(project, web):
    assert _run(HEARTBEAT, project, slack_resource_key="both", teams_resource_key="teams_hook")[0]
    assert web.sent == [("https://hook.example/team", {"text": "alive"}, None),
                        ("https://hook.example/team", {"@type": "MessageCard", "title": "Heartbeat", "text": "alive"}, None)]
    web.sent.clear()
    assert _run(HEARTBEAT, project, slack_resource_key="both", slack_channel="#ops")[0]
    assert [url for url, *_ in web.sent] == [SLACK_API]


def test_heartbeat_without_a_connection_is_as_before(project, web):
    web.answers["https://hook.example/mine"] = (500, {})  # never looked at
    assert _run(HEARTBEAT, project, slack_webhook_url_env="MINE", teams_webhook_url_env="MINE", pagerduty_routing_key_env="TEAM_TOKEN",
                http_heartbeat_url="https://up.example/")[0]
    assert [url for url, *_ in web.sent] == [
        "https://hook.example/mine", "https://events.pagerduty.com/v2/enqueue", "https://up.example/", "https://hook.example/mine"]
    web.sent.clear()
    assert _run(HEARTBEAT, project)[0] and web.sent == []
    assert _run(HEARTBEAT, project, slack_webhook_url_env="MINE", slack_resource_key="bot")[0]
    assert [url for url, *_ in web.sent] == ["https://hook.example/mine"]


def test_heartbeat_that_was_refused_fails_after_the_others_were_sent(project, web):
    web.answers[SLACK_API] = (200, {"ok": False, "error": "channel_not_found"})
    ok, why = _run(HEARTBEAT, project, slack_resource_key="bot", slack_channel="#ops", teams_resource_key="teams_hook", http_heartbeat_url="https://up.example/")
    assert not ok and "slack: Slack chat_postMessage failed: channel_not_found" in why and "teams" not in why
    assert {url for url, *_ in web.sent} == {SLACK_API, "https://hook.example/team", "https://up.example/"}
    web.answers["https://hook.example/team"] = (404, {})
    ok, why = _run(HEARTBEAT, project, teams_resource_key="teams_hook")
    assert not ok and "teams: the webhook answered 404" in why


@pytest.mark.parametrize("settings, says", [
    ({"slack_resource_key": "bot"}, "Set slack_channel"), ({"slack_resource_key": "empty"}, "neither a bot token nor a webhook"),
    ({"slack_resource_key": "nope"}, "slack_resource_key='nope' doesn't name a connection"),
    ({"teams_resource_key": "app"}, "Set teams_team_id and teams_channel_id"),
    ({"teams_resource_key": "nope"}, "teams_resource_key='nope' doesn't name a connection"),
])
def test_heartbeat_says_whats_wrong_when_loaded(project, settings, says):
    with pytest.raises(ValueError, match=says):
        _run(HEARTBEAT, project, **settings)


# ------------------------------------------------------------------ the sensor

@pytest.fixture
def tokens(monkeypatch):
    """The tokens the sensor signed in with."""
    used = []

    class WebClient:
        def __init__(self, token):
            used.append(token)

        def conversations_history(self, **_):
            return {"messages": [{"ts": "5.0", "text": "alert", "user": "U1"}]}

    monkeypatch.setitem(sys.modules, "slack_sdk", SimpleNamespace(WebClient=WebClient))
    monkeypatch.setitem(sys.modules, "slack_sdk.errors", SimpleNamespace(SlackApiError=type("SlackApiError", (Exception,), {})))
    return used


def _sensor(project, **settings):
    (sensor,) = _defs(SENSOR, "SlackNotificationSensorComponent", project, sensor_name="s", channel_id="C1", job_name="j", **settings).sensors

    def tick():
        with dg.build_sensor_context(instance=dg.DagsterInstance.ephemeral()) as context:
            return sensor.evaluate_tick(context).run_requests
    return tick


def test_sensor_reads_the_connections_token_at_each_tick(project, tokens, monkeypatch):
    monkeypatch.setenv("SLACK_TOKEN", "xoxb-general")
    monkeypatch.delenv("TEAM_TOKEN")
    tick = _sensor(project, resource_key="bot", slack_token="xoxb-own")
    with pytest.raises(Exception) as e:
        tick()
    assert "reads its bot token from TEAM_TOKEN, which isn't set" in str(e.value.__cause__ or e.value)
    for token in ("xoxb-1", "xoxb-2"):
        monkeypatch.setenv("TEAM_TOKEN", token)
        assert [r.run_key for r in tick()] == ["slack-C1-5.0"]
    assert tokens == ["xoxb-1", "xoxb-2"]


def test_sensor_without_a_connection_is_as_before(project, tokens, monkeypatch):
    assert len(_sensor(project, slack_token="xoxb-own")()) == 1
    monkeypatch.setenv("SLACK_TOKEN", "xoxb-general")
    _sensor(project, slack_token="xoxb-own")()
    assert tokens == ["xoxb-own", "xoxb-general"]


def test_sensor_says_whats_wrong_when_loaded(project, tokens):
    with pytest.raises(ValueError, match="set slack_token, or resource_key to a Slack connection"):
        _sensor(project)
    with pytest.raises(ValueError, match="'hook' has no bot token"):
        _sensor(project, resource_key="hook")
    with pytest.raises(ValueError, match="resource_key='nope' doesn't name a connection"):
        _sensor(project, resource_key="nope")
