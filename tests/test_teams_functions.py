"""What the library does with Microsoft Teams is written once: the connection (msteams_resource) offers it as TeamsFunctions, and each
Teams step has an identical copy, signed in with the connection it names or with its own app login. Tried here over real HTTP against a
small local server that answers the way Microsoft does."""
import http.server
import importlib.util
import json
import re
import threading
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
CONNECTION = "resources/msteams_resource"
STEPS = [
    "assets/ai/teams_approval_gate", "assets/ai/teams_chat_tools", "assets/sinks/teams_reply", "sensors/failed_run_agent_sensor",
    "sensors/github_pull_request_agent_sensor", "sensors/scheduled_slack_agent_sensor", "sensors/teams_agent_request_sensor",
    "sensors/teams_pr_approval_watcher", "sensors/teams_run_request_sensor", "sensors/ticket_announcer",
]
ALERTS = ["assets/sinks/metric_threshold_alert", "assets/sinks/scheduled_report_delivery", "sensors/asset_check_alert_sensor", "sensors/failure_alert_sensor"]
LOGIN = ("MY_TENANT", "MY_CLIENT", "MY_SECRET", "MY_REFRESH")
CHANNEL = "/teams/T/channels/C/messages"


def _block(path, name):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    return re.search(rf"# BEGIN {name} .*?# END {name}", text, re.S).group(0)


def _load(path):
    spec = importlib.util.spec_from_file_location("teams_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path", STEPS + ALERTS)
def test_copies_are_identical(path):
    if path in ALERTS:
        assert _block(path, "teams alert") == _block(ALERTS[0], "teams alert")
    else:
        assert _block(path, "teams functions") == _block(CONNECTION, "teams functions")
        assert _block(path, "teams login") == _block(STEPS[0], "teams login")


@pytest.mark.parametrize("path", STEPS)
def test_steps_only_reach_teams_through_the_functions(path):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    for name in ("teams functions", "teams login"):
        text = text.replace(_block(path, name), "")
    assert not re.search(r"graph\.microsoft\.com/v1|login\.microsoftonline|_get_teams_bearer\(|_teams_sign_in\(", text)


@pytest.fixture
def server(monkeypatch):
    """`answers` maps "METHOD /path" to what comes back in turn, the last one for good: a body, or (status, body, headers)."""
    import requests

    class Microsoft(http.server.BaseHTTPRequestHandler):
        def handle_any(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            url = urllib.parse.urlsplit(self.path)
            path, query = urllib.parse.unquote(url.path).removeprefix("/v1.0"), dict(urllib.parse.parse_qsl(url.query))
            kind = self.headers.get("Content-Type", "")
            sent = json.loads(body) if "json" in kind else dict(urllib.parse.parse_qsl(body.decode())) if "form" in kind else body
            server.calls.append((self.command, path, query, sent, self.headers.get("Authorization")))
            queue = server.answers.get(f"{self.command} {path}") or [{}]
            answer = queue.pop(0) if len(queue) > 1 else queue[0]
            status, answer, headers = answer if isinstance(answer, tuple) else (200, answer, {})
            reply = b"" if status == 204 else json.dumps(answer).encode()
            self.send_response(status)
            for name, value in {"Content-Type": "application/json", "Content-Length": str(len(reply)), **headers}.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST = do_PATCH = do_PUT = handle_any

        def log_message(self, *_a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Microsoft)
    server.calls, server.answers = [], {"POST /tid/oauth2/v2.0/token": [{"access_token": "at-1", "expires_in": 3600}]}
    here = f"http://127.0.0.1:{server.server_port}"
    for method in ("get", "post", "patch", "put"):
        def send(url, _real=getattr(requests, method), **arguments):
            return _real(re.sub(r"^https://(graph\.microsoft\.com|login\.microsoftonline\.com)", here, url), **arguments)
        monkeypatch.setattr(requests, method, send)
    for name, value in zip(LOGIN, ("tid", "cid", "sec", "seed")):
        monkeypatch.setenv(name, value)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture(params=["connection", "step"])
def teams(request, server):
    if request.param == "connection":
        return _load(CONNECTION).TeamsResource(tenant_id="tid", client_id="cid", client_secret="sec", refresh_token="seed")
    return _load("sensors/ticket_announcer")._teams(*LOGIN)


@pytest.fixture
def pauses(monkeypatch):
    taken = []
    monkeypatch.setattr("time.sleep", taken.append)
    return taken


def _asked(server):
    return [c for c in server.calls if "oauth2" not in c[1]]


def test_posting_replying_and_updating(teams, server):
    server.answers[f"POST {CHANNEL}"] = [(201, {"id": "1", "webUrl": "https://teams.example/1"}, {})]
    server.answers[f"PATCH {CHANNEL}/1/replies/2"] = [(204, None, {})]
    assert teams.post_to_channel("T", "C", teams.to_html("a < b\nc"))["id"] == "1"
    teams.reply("T", "C", "1", "more")
    teams.update_reply("T", "C", "1", "2", "changed")
    asked = _asked(server)
    assert [(m, p, s["body"]["content"]) for m, p, _, s, _ in asked] == [
        ("POST", CHANNEL, "a &lt; b<br>c"), ("POST", f"{CHANNEL}/1/replies", "more"), ("PATCH", f"{CHANNEL}/1/replies/2", "changed")]
    assert "attachments" not in asked[0][3] and {a for *_, a in asked} == {"Bearer at-1"}
    assert len(server.calls) == 4, "one sign-in is enough"
    assert server.calls[0][3]["grant_type"] == "refresh_token"


def test_reading_follows_pages_and_stops_at_the_limit(teams, server):
    def pages(path):
        more = f"https://graph.microsoft.com/v1.0{path}?$skiptoken="
        return [{"value": [{"id": str(n)}], "@odata.nextLink": f"{more}{n}"} for n in (3, 2)] + [{"value": [{"id": "1"}]}]
    for path, read in ((CHANNEL, lambda **k: teams.read_channel("T", "C", **k)), (f"{CHANNEL}/9/replies", lambda **k: teams.read_replies("T", "C", "9", **k))):
        server.answers[f"GET {path}"], server.calls[:] = pages(path), []
        assert [m["id"] for m in read(page_size=500)] == ["3", "2", "1"]
        assert [q for _, _, q, *_ in _asked(server)] == [{"$top": "50"}, {"$skiptoken": "3"}, {"$skiptoken": "2"}]
        server.answers[f"GET {path}"] = pages(path)
        assert len(read(max_pages=2)) == 2


def test_the_channel_is_read_back_to_a_moment(teams, server):
    now = datetime.now(timezone.utc)
    server.answers[f"GET {CHANNEL}"] = [{"value": [
        {"id": str(h), "createdDateTime": (now - timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M:%S.1234567Z")} for h in (1, 5, 30)]}]
    assert [m["id"] for m in teams.iter_channel("T", "C", hours=24)] == ["1", "5"]


def test_reactions(teams, server):
    server.answers[f"POST {CHANNEL}/1/setReaction"] = [(204, None, {})]
    teams.add_reaction("T", "C", "1", "👀")
    teams.add_reaction("T", "C", "2", "like", parent_id="1")
    teams.remove_reaction("T", "C", "1", "👀")
    assert [(p, s) for _, p, _, s, _ in _asked(server)] == [
        (f"{CHANNEL}/1/setReaction", {"reactionType": "👀"}), (f"{CHANNEL}/1/replies/2/setReaction", {"reactionType": "like"}),
        (f"{CHANNEL}/1/unsetReaction", {"reactionType": "👀"})]
    who = [{"reactionType": r, "user": {"user": {"id": u}}} for r, u in (("like", "A"), ("like", "B"), ("sad", "C"))]
    assert teams.reactions({"reactions": who + [{"reactionType": "like", "user": None}]}) == {"like": ["A", "B"], "sad": ["C"]}
    assert teams.reactions({}) == {}


def test_people(teams, server):
    server.answers["GET /users/A"] = [{"mail": None, "userPrincipalName": "a@b.co"}]
    server.answers["GET /users/B"] = [(403, {"error": {"code": "Forbidden"}}, {})]
    assert (teams.user_email("A"), teams.user_email("B")) == ("a@b.co", None)


def test_uploading_a_file(teams, server, tmp_path):
    (tmp_path / "r.txt").write_text("report", encoding="utf-8")
    server.answers["GET /teams/T/channels/C/filesFolder"] = [{"id": "F", "parentReference": {"driveId": "D"}}]
    where = "PUT /drives/D/items/F:/Q3 #1?.txt:/content"
    server.answers[where] = [(201, {"webUrl": "https://files.example/r"}, {})]
    assert teams.upload_file(teams.files_folder("T", "C"), str(tmp_path / "r.txt"), "Q3 #1?.txt")["webUrl"] == "https://files.example/r"
    assert server.calls[-1][3] == b"report"


def test_a_short_pause_is_waited_out(teams, server, pauses):
    server.answers[f"POST {CHANNEL}"] = [(429, {}, {"Retry-After": "3"}), {"id": "1"}]
    assert teams.post_to_channel("T", "C", "hi")["id"] == "1" and pauses == [3.0]


def test_a_long_or_repeated_pause_is_handed_back(teams, server, pauses):
    server.answers[f"GET {CHANNEL}"] = [(429, {}, {"Retry-After": "60"})]
    with pytest.raises(RuntimeError, match="retry after 60s") as e:
        teams.read_channel("T", "C")
    assert e.value.retry_after == 60 and pauses == []
    server.answers[f"GET {CHANNEL}"] = [(429, {}, {"Retry-After": "2"})]
    with pytest.raises(RuntimeError, match="could not read the channel: TooManyRequests"):
        teams.read_channel("T", "C")
    assert pauses == [2.0]


def test_a_refusal_says_why(teams, server):
    server.answers[f"POST {CHANNEL}"] = [(403, {"error": {"code": "Forbidden", "message": "API requires one of 'ChannelMessage.Send'."}}, {})]
    with pytest.raises(RuntimeError, match=r"Teams could not post to the channel: Forbidden \(403\): API requires one of 'ChannelMessage.Send'"):
        teams.post_to_channel("T", "C", "hi")


# ------------------------------------------------------------------ signing in

def _refused(*_):
    return (400, {"error": "invalid_grant", "error_description": "AADSTS700082: The refresh token has expired.\r\nTrace ID: 1"}, {})


def test_a_new_refresh_token_is_kept_and_the_variables_is_the_way_back(server, tmp_path):
    module, token = _load("sensors/teams_run_request_sensor"), "POST /tid/oauth2/v2.0/token"
    state = module._StateFS(str(tmp_path))
    server.answers[token] = [{"access_token": "a", "refresh_token": "second"}, {"access_token": "b"}, _refused(), {"access_token": "c"}, _refused()]
    for _ in range(3):
        module._teams(*LOGIN, state)
    assert [c[3]["refresh_token"] for c in server.calls] == ["seed", "second", "second", "seed"]
    with pytest.raises(RuntimeError, match=r"could not sign in: invalid_grant \(400\): AADSTS700082: The refresh token has expired\.$"):
        module._teams(*LOGIN, state)


def test_missing_variables_are_named(monkeypatch):
    for name in LOGIN[:3]:
        monkeypatch.setenv(name, "x")
    with pytest.raises(RuntimeError, match="not all set: MY_REFRESH missing"):
        _load("sensors/ticket_announcer")._teams(*LOGIN)


def test_the_connection_signs_in_again_before_its_token_runs_out(server, monkeypatch):
    server.answers["POST /tid/oauth2/v2.0/token"] = [{"access_token": "a", "refresh_token": "second", "expires_in": 3600}, {"access_token": "b", "expires_in": 3600}]
    connection = _load(CONNECTION).TeamsResource(tenant_id="tid", client_id="cid", client_secret="sec", refresh_token="seed")
    now = [1000.0]
    monkeypatch.setattr("time.time", lambda: now[0])
    assert (connection.get_token(), connection.get_token()) == ("a", "a")
    now[0] += 3500
    assert connection.get_token() == "b" and [c[3]["refresh_token"] for c in server.calls] == ["seed", "second"]


# ------------------------------------------------------------------ in a project

@pytest.fixture
def project(tmp_path, server, monkeypatch):
    """A project with a Teams connection that has an app login, one that is a webhook, and an app login from before there was one."""
    monkeypatch.setenv("TEAM_HOOK", f"http://127.0.0.1:{server.server_port}/hook")
    login = "\n".join(f"  {k}: {v}" for k, v in zip(("tenant_id_env_var", "client_id_env_var", "secret_env_var", "refresh_token_env_var"), LOGIN))
    for name, kind, settings in (("app", "MSTeams", login), ("hook", "MSTeams", "  webhook_url_env_var: TEAM_HOOK"), ("plain", "MSTeams", ""),
                                 ("older", "ServiceLogin", "  service: Microsoft Teams app\n" + login)):
        (tmp_path / "defs" / name).mkdir(parents=True)
        (tmp_path / "defs" / name / "defs.yaml").write_text(
            f"type: dagster_community_components.{kind}ResourceComponent\nattributes:\n  resource_key: {name}\n{settings}\n", encoding="utf-8")
    return SimpleNamespace(path=tmp_path / "defs" / "step")


def test_the_connection_in_an_asset(server, monkeypatch):
    import dagster as dg

    server.answers[f"POST {CHANNEL}"] = [{"id": "1"}]
    module = _load(CONNECTION)
    monkeypatch.setenv("TEAM_HOOK", f"http://127.0.0.1:{server.server_port}/hook")
    names = dict(zip(("tenant_id_env_var", "client_id_env_var", "secret_env_var", "refresh_token_env_var"), LOGIN))
    defs = module.MSTeamsResourceComponent(resource_key="teams", webhook_url_env_var="TEAM_HOOK", **names).build_defs(None)

    @dg.asset(required_resource_keys={"teams"})
    def tell(context):
        context.resources.teams.post_to_channel("T", "C", "hi")
        context.resources.teams.post_message("to the webhook")

    assert dg.materialize([tell], resources=defs.resources).success
    assert [c[1] for c in server.calls] == ["/tid/oauth2/v2.0/token", CHANNEL, "/hook"]
    with pytest.raises(ValueError, match="needs secret_env_var, refresh_token_env_var too"):
        module.MSTeamsResourceComponent(tenant_id_env_var="A", client_id_env_var="B").build_defs(None)


@pytest.mark.parametrize("login", ["app", "older"])
def test_a_ticket_is_announced_through_the_connection(project, login, server):
    module = _load("sensors/ticket_announcer")
    server.answers[f"POST {CHANNEL}"] = [{"id": "77"}]
    step = module.TicketAnnouncerComponent(repo="a/b", platform="teams", teams_team_id="T", teams_channel_id="C", teams_resource_key=login)
    used = {}
    real = module._use_connection
    module._use_connection = lambda component, *a, **k: used.setdefault(k["key"], real(component, *a, **k))
    step.build_defs(project)
    signed_in = used["teams_resource_key"]
    names = ("teams_tenant_id_env_var", "teams_client_id_env_var", "teams_client_secret_env_var", "teams_refresh_token_env_var")
    tags = module.post_announcement("teams", "New <ticket>", teams_team_id="T", teams_channel_id="C", **{n: getattr(signed_in, n) for n in names})
    assert tags["teams/thread_id"] == "77" and server.calls[-1][3]["body"]["content"] == "New &lt;ticket&gt;"


def test_the_agents_tools_sign_in_both_ways_they_can_run(project, server, monkeypatch, tmp_path):
    module = _load("assets/ai/teams_chat_tools")
    step = module.TeamsChatToolsComponent(connection_resource_key="app", mcp_server_resource_key="mcp", oauth_state_dir=str(tmp_path))
    resources = step.build_defs(project).resources
    assert resources["teams_chat_tools"].resource_fn(None).refresh_token_env == "MY_REFRESH"

    # the separate process gets the login, and the names of the variables it's in
    env = resources["mcp"].model_dump()["env"]
    assert env["MY_REFRESH"] == "seed"
    started = []
    monkeypatch.setattr(module, "build_mcp_server", lambda tools: started.append(tools) or SimpleNamespace(run=lambda **_k: None))
    for name, value in {**env, "TEAMS_CHAT_TOOLS_TEAM_ID": "T", "TEAMS_CHAT_TOOLS_CHANNEL_ID": "C", "TEAMS_CHAT_TOOLS_THREAD_ID": "1"}.items():
        monkeypatch.setenv(name, value)
    module.main()
    server.answers[f"GET {CHANNEL}/1"] = [{"id": "1", "body": {"content": "<p>why?</p>"}, "from": {"user": {"id": "A"}}}]
    assert [m["text"] for m in started[0].call("get_thread")["messages"]] == ["why?"]
    server.answers[f"GET {CHANNEL}/1"] = [(404, {"error": {"code": "NotFound", "message": "gone"}}, {})]
    assert "could not read the message: NotFound (404): gone" in started[0].call("get_thread")["error"]


def test_a_vote_on_a_later_page_of_replies_counts(server):
    module = _load("assets/ai/teams_approval_gate")
    said = lambda who, text: {"from": {"user": {"id": who}}, "body": {"content": f"<p>{text}</p>"}}  # noqa: E731
    server.answers[f"GET {CHANNEL}/1/replies"] = [
        {"value": [said("X", "looking")], "@odata.nextLink": f"https://graph.microsoft.com/v1.0{CHANNEL}/1/replies?$skiptoken=2"}, {"value": [said("A", "approve")]}]
    assert module._fetch_votes(module._teams(*LOGIN), "T", "C", "1", "reply", "APPROVE", "REJECT", ["A"]) == {"approve": ["A"], "reject": []}


# ------------------------------------------------------------------ alerts and reports

def _alert(path, **settings):
    module = _load(path)
    if path.endswith("metric_threshold_alert"):
        return module, module.MetricThresholdAlertComponent(check_name="c", asset_key="rows", label="Rows", condition="above", threshold=1, **settings)
    if path.endswith("scheduled_report_delivery"):
        return module, module.ScheduledReportDeliveryComponent(asset_name="r", title="Weekly", page_url="https://x.example/", render="none", **settings)
    if path.endswith("failure_alert_sensor"):
        return module, module.FailureAlertSensorComponent(sensor_name="s", assets=["orders"], **settings)
    return module, module.AssetCheckAlertSensorComponent(sensor_name="s", rules=[{"checks": ["orders:x"], "teams": settings.pop("teams", {})}], **settings)


@pytest.mark.parametrize("path", ALERTS)
def test_an_alert_goes_to_the_connections_webhook(path, project, monkeypatch):
    def webhook(**settings):
        module, step = _alert(path, **settings)
        made, real = [], module._teams_target
        monkeypatch.setattr(module, "_teams_target", lambda *a: made.append(real(*a)) or made[-1])
        step.build_defs(project)
        return made[0].webhook_url_env_var

    assert webhook(teams_resource_key="hook") == "TEAM_HOOK"
    assert webhook(teams_resource_key="plain") == "MSTEAMS_WEBHOOK_URL"
    assert webhook(teams_resource_key="hook", teams={"webhook_url_env_var": "MINE"}) == "MINE"
    assert webhook(teams={"webhook_url_env_var": "MINE"}) == "MINE"
    with pytest.raises(ValueError, match="Connections here: app, hook, older, plain"):
        webhook(teams_resource_key="nope")
    with pytest.raises(ValueError, match="teams.*webhook_url_env_var, or teams_resource_key"):
        _alert(path, teams={})


def test_a_crossed_threshold_reaches_the_connections_channel(project, server):
    import dagster as dg

    @dg.asset
    def rows():
        return [{"n": 1}, {"n": 2}]

    defs = _alert("assets/sinks/metric_threshold_alert", teams_resource_key="hook")[1].build_defs(project)
    with dg.instance_for_test() as instance:
        dg.materialize([rows, *defs.asset_checks], instance=instance, raise_on_error=False)
    assert [c[1] for c in server.calls] == ["/hook"] and "Rows" in json.dumps(server.calls[0][3])
