"""Connections whose service replaces the refresh token at each renewal keep the newest one under `state_key`.

A small token endpoint runs on this computer and behaves like the strictest of those services: a refresh token works once, and
an old one is refused. The storage is the one a local Dagster has."""
import importlib.util
import json
import re
import shutil
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

import dagster as dg
import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
BEGIN, END = "# BEGIN kept sign-in", "# END kept sign-in"
RESOURCES = ["quickbooks", "xero", "outreach", "oauth_token", "http", "msteams"]
INGESTIONS = ["quickbooks", "xero", "constant_contact", "etsy", "microsoft_advertising", "pardot"]
TEAMS_STEPS = ["assets/ai/teams_approval_gate", "assets/ai/teams_chat_tools", "assets/sinks/teams_reply"] + [f"sensors/{s}" for s in (
    "failed_run_agent_sensor", "github_pull_request_agent_sensor", "scheduled_slack_agent_sensor", "teams_agent_request_sensor",
    "teams_pr_approval_watcher", "teams_run_request_sensor", "ticket_announcer")]
FOLDERS = [f"resources/{r}_resource" for r in RESOURCES] + [f"assets/ingestion/{i}_ingestion" for i in INGESTIONS] + [
    *TEAMS_STEPS, "assets/ai/email_approval_gate", "jobs/observability_heartbeat_job", "jobs/teams_notification_job"]


def _block(path):
    text = path.read_text(encoding="utf-8")
    return text[text.index(BEGIN): text.index(END)]


def test_the_copies_are_identical():
    folders = [*FOLDERS, "assets/ai/mcp_token_refresher"]
    having = {p.parent.relative_to(ROOT).as_posix() for top in ("assets", "resources", "sensors", "jobs", "integrations", "asset_checks")
              for p in (ROOT / top).rglob("component.py") if BEGIN in p.read_text(encoding="utf-8")}
    assert having == set(folders)
    assert len({_block(ROOT / f / "component.py") for f in folders}) == 1


def _load(folder, name=None):
    name = name or "kept_" + Path(folder).name
    spec = importlib.util.spec_from_file_location(name, ROOT / folder / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except ImportError as e:
        pytest.skip(f"needs {e.name}")
    if hasattr(module, "_SIGN_IN_PAUSE"):
        module._SIGN_IN_PAUSE = 0.05
    return module


class Service:
    """Each refresh token works once."""

    def __init__(self):
        self.valid, self.count, self.refused, self.lifetime, self.delay, self.asked = "seed", 0, 0, 10, 0, []
        self.lock = threading.Lock()
        service = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                form = {k: v[0] for k, v in parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8")).items()}
                threading.Event().wait(service.delay)
                with service.lock:
                    service.asked.append({**form, "authorization": self.headers.get("Authorization")})
                    if form.get("refresh_token") == service.valid:
                        service.count += 1
                        service.valid = f"refresh-{service.count}"
                        status, body = 200, {"access_token": f"access-{service.count}", "refresh_token": service.valid}
                        if service.lifetime:
                            body["expires_in"] = service.lifetime
                    else:
                        service.refused += 1
                        status, body = 400, {"error": "invalid_grant"}
                data = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/token"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def service(monkeypatch):
    service, post = Service(), requests.post
    monkeypatch.setattr(requests, "post", lambda url, **k: post(service.url, **k))  # the services' own addresses are fixed
    for name, value in {"ID": "cid", "SECRET": "sec", "TOKEN": "seed", "TENANT": "tid"}.items():
        monkeypatch.setenv(name, value)
    yield service
    service.server.shutdown()
    service.server.server_close()


@pytest.fixture(scope="module")
def new_home(tmp_path_factory):
    """A local Dagster as it comes: it keeps defs state in its own folder without being told to."""
    folder = tmp_path_factory.mktemp("home")
    (folder / "dagster.yaml").write_text("telemetry:\n  enabled: false\n", encoding="utf-8")
    with pytest.MonkeyPatch.context() as m:
        m.setenv("DAGSTER_HOME", str(folder))
        with dg.DagsterInstance.get() as instance:  # makes the databases, which takes seconds
            instance.defs_state_storage.get_latest_defs_state_info()
            instance.get_runs(limit=1)
    return folder


@pytest.fixture
def home(new_home, tmp_path, monkeypatch):
    shutil.copytree(new_home, tmp_path / "home")
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path / "home"))


LOGIN = {"client_id_env_var": "ID", "client_secret_env_var": "SECRET", "refresh_token_env_var": "TOKEN", "state_key": "login"}


def _access_token(name):
    """A new process: load the module afresh, make the resource and ask it for a token."""
    module = _load(f"resources/{name}_resource")
    if name in ("quickbooks", "xero", "outreach"):
        cls = {"quickbooks": "QuickBooks", "xero": "Xero", "outreach": "Outreach"}[name]
        more = {"realm_id": "1"} if name == "quickbooks" else {}
        made = getattr(module, f"{cls}ResourceComponent")(resource_key="r", **LOGIN, **more)
        getattr(module, f"{cls}Resource")._token_cache = {}
        return made.build_defs(None).resources["r"]._get_access_token()
    if name == "oauth_token":
        made = module.OAuthTokenResourceComponent(resource_key="r", token_endpoint="https://x.example/token", grant_type="refresh_token", scope="read", **LOGIN)
        return made.build_defs(None).resources["r"].get_access_token()
    if name == "http":
        made = module.HTTPResourceComponent(
            resource_key="r", base_url="https://x.example", auth_type="oauth2_refresh_token", oauth2_token_url="https://x.example/token",
            state_key="login", **{f"oauth2_{k}": v for k, v in LOGIN.items() if k != "state_key"})
        resource = made.build_defs(None).resources["r"]
        return module._get_oauth2_refresh_token_access_token(
            resource.oauth2_token_url, resource.oauth2_client_id_env_var, resource.oauth2_client_secret_env_var,
            resource.oauth2_refresh_token_env_var, state_key=resource.state_key)
    return module.TeamsResource(tenant_id="tid", client_id="cid", client_secret="sec", refresh_token="seed", state_key="login",
                                client_secret_env_var="SECRET").get_token()


def _run(name, monkeypatch):
    """One run of an ingestion, stopped where it would start to load data."""
    dlt = pytest.importorskip("dlt")
    module = _load(f"assets/ingestion/{name}_ingestion")
    login = dict(LOGIN)
    if name not in ("etsy", ):
        login["client_id"] = "cid"
        login.pop("client_id_env_var")
    else:
        login.pop("client_secret_env_var")
    more = {"quickbooks": {"realm_id": "1"}, "etsy": {"api_key_env_var": "ID", "shop_id": "1"}, "pardot": {"business_unit_id": "b"},
            "microsoft_advertising": {"account_id": "1", "customer_id": "2", "developer_token_env_var": "ID"}}.get(name, {})
    reached = []

    def stop(*args, **kwargs):
        reached.append(1)
        raise RuntimeError("far enough")

    class Connections:
        def raise_for_status(self): pass
        def json(self): return [{"tenantId": "t"}]

    monkeypatch.setattr(requests, "get", lambda *a, **k: Connections())
    monkeypatch.setattr(dlt, "pipeline", stop)
    cls = next(v for k, v in vars(module).items() if k.endswith("IngestionComponent"))
    made = cls(asset_name="a", **login, **more).build_defs(None)
    with dg.DagsterInstance.get() as instance:
        result = dg.materialize(list(made.assets), instance=instance, raise_on_error=False)
    assert reached, [e.message for e in result.all_events if e.is_failure]


def _refresh_job(**settings):
    module = _load("assets/ai/mcp_token_refresher")
    job = module.McpTokenRefresherComponent(job_name="renew", state_key="login", **settings).build_defs(None).jobs[0]
    with dg.DagsterInstance.get() as instance:
        return job.execute_in_process(instance=instance, raise_on_error=False)


@pytest.mark.parametrize("name", RESOURCES)
def test_a_connection_survives_renewals_and_the_scheduled_job_can_renew_it(name, service, home):
    assert [_access_token(name) for _ in range(3)] == ["access-1", "access-2", "access-3"]
    assert _refresh_job().success
    assert _access_token(name) == "access-5"
    assert service.refused == 0
    first, scheduled = service.asked[0], service.asked[3]
    assert {k: v for k, v in first.items() if k != "refresh_token"} == {k: v for k, v in scheduled.items() if k != "refresh_token"}


@pytest.mark.parametrize("name", INGESTIONS)
def test_an_ingestion_survives_renewals_and_the_scheduled_job_can_renew_it(name, service, home, monkeypatch):
    for _ in range(2):
        _run(name, monkeypatch)
    assert _refresh_job().success
    _run(name, monkeypatch)
    assert (service.count, service.refused) == (4, 0)
    first, scheduled = service.asked[0], service.asked[2]
    assert {k: v for k, v in first.items() if k != "refresh_token"} == {k: v for k, v in scheduled.items() if k != "refresh_token"}


def _ask(service):
    def ask(token):
        r = requests.post("x", data={"refresh_token": token})
        r.raise_for_status()
        return r.json()
    return ask


@pytest.fixture
def stay():
    return lambda n=0: _load("resources/xero_resource", f"kept_process_{n}")._stay_signed_in


def test_without_a_state_key_the_second_process_is_refused(service, stay):
    assert stay()(_ask(service), "seed")["access_token"] == "access-1"
    with pytest.raises(requests.HTTPError):
        stay(1)(_ask(service), "seed")


def test_a_good_access_token_is_shared_instead_of_renewed(service, home, stay):
    service.lifetime = 3600
    assert [stay(n)(_ask(service), "seed", "login")["access_token"] for n in range(3)] == ["access-1"] * 3
    assert stay()(_ask(service), "seed", "login", force=True)["access_token"] == "access-2"


@pytest.mark.parametrize("lifetime", [3600, 0])  # Salesforce doesn't say how long an access token lasts
@pytest.mark.parametrize("notes_seen", [True, False])
def test_runs_that_renew_at_once(lifetime, notes_seen, service, home):
    service.lifetime, service.delay = lifetime, 0.2
    got, failed = [], []
    # A copy of the module per run, as separate processes have, so that they share only the storage.
    modules = [_load("resources/xero_resource", f"kept_run_{n}") for n in range(4 if notes_seen else 2)]
    for module in modules:
        module._SIGN_IN_PAUSE = 0.7  # longer than a write takes
    together = threading.Barrier(2)
    from dagster._core.storage.defs_state.blob_storage_state_storage import UPathDefsStateStorage
    real = UPathDefsStateStorage.get_latest_version
    lock = threading.Lock()

    def ask(token):
        if not notes_seen and token == "seed":
            together.wait(20)
        return _ask(service)(token)

    def run(module):
        try:
            got.append(module._stay_signed_in(ask, "seed", "login")["access_token"])
        except Exception as e:  # noqa: BLE001
            failed.append(e)

    patch = pytest.MonkeyPatch()
    if not notes_seen:  # the worst case: each run sees its own note only, so both ask
        mine = {}

        def upload(self, key, version, path, _real=UPathDefsStateStorage.upload_state_from_path):
            if key.endswith("--renewing"):
                mine[threading.get_ident()] = version
            with lock:
                _real(self, key, version, path)
        patch.setattr(UPathDefsStateStorage, "upload_state_from_path", upload)
        patch.setattr(UPathDefsStateStorage, "get_latest_version",
                      lambda self, key: mine.get(threading.get_ident()) if key.endswith("--renewing") else real(self, key))
    threads = [threading.Thread(target=run, args=(m,)) for m in modules]
    [t.start() for t in threads]
    [t.join() for t in threads]
    patch.undo()
    assert not failed
    assert service.refused == (0 if notes_seen else 1)
    if lifetime:
        assert set(got) == {"access-1"}
    with dg.DagsterInstance.get():
        assert modules[0]._stay_signed_in(_ask(service), "seed", "login", force=True)["access_token"] == f"access-{service.count}"


def test_a_new_sign_in_in_the_variable_is_used(service, home, stay):
    service.lifetime = 3600
    stay()(_ask(service), "seed", "login")
    service.valid = "signed-in-again"
    assert stay(1)(_ask(service), "signed-in-again", "login")["access_token"] == "access-2"
    assert stay(2)(_ask(service), "signed-in-again", "login")["access_token"] == "access-2"


def test_a_dead_sign_in_says_what_to_do(service, home, stay):
    stay()(_ask(service), "seed", "login")
    service.valid = "gone"
    with pytest.raises(RuntimeError, match="Sign in to the service again and put the new refresh token"):
        stay(1)(_ask(service), "seed", "login")
    result = _refresh_job()
    assert not result.success


def test_a_service_that_is_down_costs_nothing(service, home, stay):
    stay()(_ask(service), "seed", "login")

    def down(token):
        raise requests.ConnectionError("down")
    with pytest.raises(requests.ConnectionError):
        stay(1)(down, "seed", "login")
    assert stay(2)(_ask(service), "seed", "login")["access_token"] == "access-2"


def test_a_storage_that_cannot_be_written_to_spends_no_token(service, home, stay, monkeypatch):
    from dagster._core.storage.defs_state.blob_storage_state_storage import UPathDefsStateStorage

    def broken(*args):
        raise OSError("read-only")
    with monkeypatch.context() as m:
        m.setattr(UPathDefsStateStorage, "upload_state_from_path", broken)
        with pytest.raises(OSError, match="read-only"):
            stay()(_ask(service), "seed", "login")
    assert service.asked == []


def test_without_storage_it_says_so_and_lasts_as_long_as_the_process(service, home, monkeypatch, stay):
    monkeypatch.setattr(dg.DagsterInstance, "defs_state_storage", None)
    said = []

    class Log:
        warning = error = staticmethod(said.append)
    renew = stay()
    assert [renew(_ask(service), "seed", "login", log=Log)["access_token"] for _ in range(3)] == ["access-1", "access-2", "access-3"]
    assert "no defs_state_storage" in said[0]


def test_the_job_before_the_first_run(home, service):
    result = _refresh_job()
    assert "run a step that uses it once first" in result.failure_data_for_node("renew_op").error.message


def test_a_shared_login_passes_its_state_key_on(tmp_path):
    step = tmp_path / "defs" / "step"
    step.mkdir(parents=True)
    (tmp_path / "defs" / "login").mkdir()
    (tmp_path / "defs" / "login" / "defs.yaml").write_text(json.dumps({
        "type": "x.ServiceLoginResourceComponent", "attributes": {"resource_key": "etsy", "service": "Etsy", "state_key": "etsy_login"}}), encoding="utf-8")
    module = _load("assets/ingestion/etsy_ingestion")

    class Context:
        path = step
    made = module._use_connection(module.EtsyIngestionComponent(asset_name="a", shop_id="1", resource_key="etsy"), Context, {"state_key": "state_key"}, service="Etsy")
    assert made.state_key == "etsy_login"


# ------------------------------------------------------------------ the Teams steps and email approval

VARIABLES = ("TENANT", "ID", "SECRET", "TOKEN")


class Folder:
    """A step's own folder, with the token it kept there before there was a state_key."""

    def __init__(self, token=None):
        self.files = {name: {"refresh_token": token} for name in (".teams_oauth_state.json", ".email_oauth_state.json") if token}

    path = staticmethod(lambda name: name)

    def exists(self, name):
        return name in self.files

    def read_json(self, name):
        return self.files[name]

    def write_json(self, name, value):
        self.files[name] = value


def _step_token(kind, folder, state_key="login"):
    if kind == "teams":
        return _load("sensors/ticket_announcer")._teams(*VARIABLES, folder, state_key=state_key).get_token()
    return _load("assets/ai/email_approval_gate")._get_email_oauth2_bearer(folder, *VARIABLES, state_key)


@pytest.mark.parametrize("kind, scope", [("teams", "https://graph.microsoft.com/.default offline_access"), ("email", "SMTP.Send offline_access")])
def test_a_step_survives_renewals_and_the_scheduled_job_can_renew_it(kind, scope, service, home):
    folder = Folder()
    assert [_step_token(kind, folder) for _ in range(2)] == ["access-1", "access-2"]
    assert _refresh_job().success
    service.lifetime = 3600
    assert [_step_token(kind, folder) for _ in range(3)] == ["access-4"] * 3  # shared while it is good
    assert (service.count, service.refused, folder.files) == (4, 0, {})
    assert all(a["scope"].endswith(scope) and a["client_secret"] == "sec" for a in service.asked)


@pytest.mark.parametrize("kind", ["teams", "email"])
def test_the_token_a_step_kept_in_its_folder_is_taken_over(kind, service, home):
    service.valid = "from-the-folder"  # the variable's has long run out
    assert _step_token(kind, Folder("from-the-folder")) == "access-1"
    assert _step_token(kind, Folder()) == "access-2"


@pytest.mark.parametrize("kind", ["teams", "email"])
def test_without_a_state_key_a_step_uses_its_folder_as_before(kind, service, home):
    folder = Folder()
    assert [_step_token(kind, folder, None) for _ in range(2)] == ["access-1", "access-2"]
    assert [f["refresh_token"] for f in folder.files.values()] == ["refresh-2"]


@pytest.mark.parametrize("path", TEAMS_STEPS)
def test_every_sign_in_of_a_step_passes_its_state_key(path):
    text = (ROOT / path / "component.py").read_text(encoding="utf-8")
    text = text[:text.index("# BEGIN teams login")] + text[text.index("# END teams login"):]
    calls = re.findall(r"(?<![\w.])_teams\(((?:[^()]|\([^()]*\))*)\)", text)
    assert calls and all("state_key=" in c for c in calls)


def test_a_sensor_keeps_the_sign_in_in_the_storage_of_its_own_dagster(service, home, monkeypatch):
    """A code server answers ticks in other threads, and on Dagster+ DAGSTER_HOME says nothing about where the storage is."""
    from dagster._core.definitions.sensor_definition import SensorEvaluationContext

    monkeypatch.setenv("GITHUB_TOKEN", "x")
    module = _load("sensors/teams_pr_approval_watcher")
    monkeypatch.setattr(module, "TeamsFunctions", lambda: (_ for _ in ()).throw(RuntimeError("signed in")))
    step = module.TeamsPrApprovalWatcherComponent(
        sensor_name="s", repo="o/r", teams_team_id="T", teams_channel_id="C", teams_tenant_id_env_var="TENANT", teams_client_id_env_var="ID",
        teams_client_secret_env_var="SECRET", teams_refresh_token_env_var="TOKEN", teams_state_key="login")
    sensor = next(iter(step.build_defs(None).sensors))
    with dg.DagsterInstance.get() as instance:
        ref = instance.get_ref()
    monkeypatch.delenv("DAGSTER_HOME")
    said = []

    def tick():
        with SensorEvaluationContext(
                instance_ref=ref, last_tick_completion_time=None, last_run_key=None, cursor=None, log_key=None, repository_name=None) as context:
            said.append(str(sensor(context)))

    thread = threading.Thread(target=tick)
    thread.start()
    thread.join()
    assert "signed in" in said[0]
    with dg.DagsterInstance.from_ref(ref) as instance:
        assert instance.defs_state_storage.get_latest_version("login")


def test_the_agents_teams_server_gets_an_access_token_from_the_run(service, home, monkeypatch):
    service.lifetime = 3600
    module = _load("assets/ai/teams_chat_tools")
    step = module.TeamsChatToolsComponent(
        mcp_server_resource_key="mcp", teams_tenant_id_env_var="TENANT", teams_client_id_env_var="ID", teams_client_secret_env_var="SECRET",
        teams_refresh_token_env_var="TOKEN", teams_state_key="login")
    resources = step.build_defs(None).resources
    assert service.count == 0  # loading the project signs nobody in
    dumped = resources["mcp"].model_dump()
    assert dumped["env"]["TEAMS_CHAT_TOOLS_ACCESS_TOKEN"] == "access-1"
    assert "kept_sign_in" not in dumped and resources["teams_chat_tools"].resource_fn(None).state_key == "login"

    used = []

    def read_message(teams, *_):
        used.append(teams.get_token())
        if len(used) == 2:
            raise module.TeamsError("read the message", 401)
        return {"id": "1", "body": {"content": "hello"}}

    monkeypatch.setattr(module.TeamsFunctions, "read_message", read_message)
    monkeypatch.setattr(module.TeamsFunctions, "read_replies", lambda *_, **__: [])
    started = []
    monkeypatch.setattr(module, "build_mcp_server", lambda tools: started.append(tools) or type("S", (), {"run": lambda *_, **__: None})())
    for name, value in {**dumped["env"], "TEAMS_CHAT_TOOLS_TEAM_ID": "T", "TEAMS_CHAT_TOOLS_CHANNEL_ID": "C", "TEAMS_CHAT_TOOLS_THREAD_ID": "1"}.items():
        monkeypatch.setenv(name, value)
    module.main()
    service.valid = "seed"  # Microsoft leaves the old refresh token working
    assert [started[0].call("get_thread")["message_count"] for _ in range(2)] == [1, 1]
    assert used == ["access-1", "access-1", "access-2"]  # the second time it had run out, so the server signed in itself
