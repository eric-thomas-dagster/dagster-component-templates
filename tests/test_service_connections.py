"""Loaders, sinks, AI steps and ETL tools sign in with the connection chosen for them.

Each runs through Dagster with a real connection component from this library. Services with a plain web API answer from a small
local server; for the others the service's own client library is used and only its network is replaced."""
import base64
import importlib.util
import json
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = {c["id"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
ROWS = [{"id": 1, "note": "a"}, {"id": 2, "note": "b"}]


def _make(component_id, **settings):
    entry = MANIFEST[component_id]
    spec = importlib.util.spec_from_file_location(f"case2_{component_id}", ROOT / entry["path"] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, entry["component_type"].rsplit(".", 1)[-1])(**settings).build_defs(None)


def _connection(component_id, **settings):
    return _make(component_id, resource_key="shared", **settings).resources


def _run(made, resources, **upstream):
    """Run the component's asset, given what the assets it reads hold."""
    given = [_holds(k, v) for k, v in upstream.items()]
    result = dg.materialize([*given, *made.assets], resources=resources, instance=dg.DagsterInstance.ephemeral())
    assert result.success
    return result


def _holds(name, value):
    @dg.asset(name=name)
    def upstream():
        return value

    return upstream


@pytest.fixture(autouse=True)
def keys(monkeypatch):
    """Environment variables K1, K2... holding value1, value2..."""
    for n in range(1, 4):
        monkeypatch.setenv(f"K{n}", f"value{n}")


@pytest.fixture
def web():
    """A web server that answers from `replies` ({"METHOD /path": answer}) and keeps what it was asked."""
    asked, replies = [], {}

    class Handler(BaseHTTPRequestHandler):
        def answer(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = urllib.parse.unquote(self.path.split("?")[0])
            asked.append(SimpleNamespace(path=path, login=self.headers.get("Authorization"), body=body))
            reply = replies.get(f"{self.command} {path}")
            data = reply if isinstance(reply, bytes) else json.dumps(reply).encode()
            self.send_response(404 if reply is None else 200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = answer
        log_message = lambda self, *_: None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield SimpleNamespace(url=f"http://127.0.0.1:{server.server_port}", asked=asked, replies=replies)
    server.shutdown()
    server.server_close()


# --- Message service -> database ------------------------------------------------------------------------------------------

LOADERS = {  # service: (connection, settings that say what to read, the address a connection replaces)
    "eventhubs": ({"connection_string_env_var": "CS"}, {"eventhub_name": "h", "max_wait_seconds": 1}, "connection_string_env_var"),
    "servicebus": ({"connection_string_env_var": "CS"}, {"queue_name": "q", "max_wait_seconds": 1}, "connection_string_env_var"),
    "kinesis": ({"region_name": "eu-west-1", "aws_access_key_id_env_var": "K1", "aws_secret_access_key_env_var": "K2"}, {"stream_name": "s"}, None),
    "sqs": ({"region_name": "eu-west-1", "aws_access_key_id_env_var": "K1", "aws_secret_access_key_env_var": "K2"}, {"queue_url": "https://sqs/q"}, None),
    "mqtt": ({"broker_host": "broker", "broker_port": 8883, "use_tls": True, "username_env_var": "K1", "password_env_var": "K2"},
             {"topic": "t", "collect_seconds": 0.1}, "broker_host"),
    "nats": ({"servers": "nats://n", "username_env_var": "K1", "password_env_var": "K2"}, {"subject": "s", "use_jetstream": False}, "nats_url"),
    "pulsar": ({"service_url": "pulsar://p:6650", "jwt_token_env_var": "K1"}, {"topic": "t"}, "service_url"),
    "rabbitmq": ({"host": "rabbit", "username_env_var": "K1", "password_env_var": "K2"}, {"queue_name": "q"}, "amqp_url"),
}
AZURE = "Endpoint=sb://shop.servicebus.windows.net/;SharedAccessKeyName=reader;SharedAccessKey=c2VjcmV0"


def _load(service, tmp_path, database=True, **settings):
    """Run a loader with its connection and, for the database, either another connection or an address."""
    url = f"sqlite:///{(tmp_path / 'out.db').as_posix()}"
    resources = _connection(f"{service}_resource", **LOADERS[service][0])
    where = {"database_url": url}
    if database:
        resources = {**resources, "db": dg.ResourceDefinition.hardcoded_resource(SimpleNamespace(get_connection_string=lambda: url, connection_string=url, url=url))}
        where = {"resource_key": "db"}
    made = _make(f"{service}_to_database_asset", asset_name="a", table_name="t", **{f"{service}_resource_key": "shared"}, **where,
                 **LOADERS[service][1], **settings)
    if database:
        assert made.assets[0].required_resource_keys >= {"shared", "db"}
        made = _make(f"{service}_to_database_asset", asset_name="a", table_name="t", **{f"{service}_resource_key": "shared"}, database_url=url,
                     **LOADERS[service][1], **settings)
    _run(made, resources)
    return pd.read_sql("select * from t", url)


@pytest.mark.parametrize("service", [s for s, case in LOADERS.items() if case[2]])
def test_a_loader_needs_a_connection_or_an_address(service):
    settings = {"asset_name": "a", "table_name": "t", "database_url": "sqlite://", **LOADERS[service][1]}
    with pytest.raises(ValueError, match=f"choose a connection .{service}_resource_key. or fill in {LOADERS[service][2]}"):
        _make(f"{service}_to_database_asset", **settings)
    assert _make(f"{service}_to_database_asset", **settings, **{LOADERS[service][2]: "x"}).assets


@pytest.mark.parametrize("service", ["kinesis", "sqs"])
def test_load_from_aws(service, tmp_path, monkeypatch):
    botocore = pytest.importorskip("botocore.client")
    seen, deleted = set(), []
    queue = [{"MessageId": str(r["id"]), "ReceiptHandle": "r", "Body": json.dumps(r)} for r in ROWS]

    def call(self, operation, given):
        login = self._request_signer._credentials
        seen.add((login.access_key, login.secret_key, self.meta.region_name))
        if operation == "ReceiveMessage":
            return {"Messages": [queue.pop() for _ in list(queue)]}
        if operation == "DeleteMessageBatch":
            deleted.extend(given["Entries"])
        return {"DescribeStream": {"StreamDescription": {"Shards": [{"ShardId": "0"}]}}, "GetShardIterator": {"ShardIterator": "i"},
                "GetRecords": {"Records": [{"Data": json.dumps(r).encode(), "SequenceNumber": "1"} for r in ROWS]}}.get(operation, {})

    monkeypatch.setattr(botocore.BaseClient, "_make_api_call", call)
    assert sorted(_load(service, tmp_path)["id"]) == [1, 2]
    assert seen == {("value1", "value2", "eu-west-1")} and len(deleted) == (2 if service == "sqs" else 0)


def test_load_from_eventhubs(tmp_path, monkeypatch):
    """The real client's receive_batch() only returns once the client is closed, so a quiet hub must not keep a run going."""
    eventhub = pytest.importorskip("azure.eventhub")
    monkeypatch.setenv("CS", AZURE)
    seen = []
    events = {"0": [SimpleNamespace(body_as_str=lambda **_: json.dumps(ROWS[0]))], "1": [SimpleNamespace(body_as_str=lambda **_: json.dumps(ROWS[1]))]}

    def receive(self, on_event_batch, partition_id, **_):
        seen.append((self._address.hostname, self._credential.policy, self.eventhub_name))
        closed = threading.Event()
        monkeypatch.setattr(self, "close", closed.set)
        batches = iter([events[partition_id]])
        for _ in range(50):
            if closed.is_set():
                return
            on_event_batch(SimpleNamespace(partition_id=partition_id, update_checkpoint=lambda *_: None), next(batches, []))
        raise AssertionError("still receiving when there was nothing left")

    monkeypatch.setattr(eventhub.EventHubConsumerClient, "get_partition_ids", lambda self: ["0", "1"])
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "receive_batch", receive)
    assert sorted(_load("eventhubs", tmp_path)["id"]) == [1, 2]
    assert seen == [("shop.servicebus.windows.net", "reader", "h")] * 2


def test_eventhubs_errors_are_not_an_empty_hub(tmp_path, monkeypatch):
    eventhub = pytest.importorskip("azure.eventhub")
    monkeypatch.setenv("CS", AZURE)
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "get_partition_ids", lambda self: ["0"])
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "receive_batch", lambda self, on_error, **_: on_error(None, RuntimeError("not allowed")))
    with pytest.raises(RuntimeError, match="not allowed"):
        _load("eventhubs", tmp_path)


def _servicebus(monkeypatch, seen):
    servicebus = pytest.importorskip("azure.servicebus")
    monkeypatch.setenv("CS", AZURE)
    batches = [[json.dumps(r) for r in ROWS]]  # str(message) is its text

    class Receiver:
        __enter__ = lambda self: self
        __exit__ = lambda self, *_: None
        receive_messages = lambda self, **_: batches.pop() if batches else []
        complete_message = lambda self, message: seen.append("completed")

    class Sender(Receiver):
        create_message_batch = lambda self: servicebus.ServiceBusMessageBatch()
        send_messages = lambda self, batch: seen.extend(["sent"] * len(batch))

    def opened(self, kind):
        seen.append((self.fully_qualified_namespace, self._credential.policy))
        return kind()

    monkeypatch.setattr(servicebus.ServiceBusClient, "get_queue_receiver", lambda self, **_: opened(self, Receiver))
    monkeypatch.setattr(servicebus.ServiceBusClient, "get_queue_sender", lambda self, **_: opened(self, Sender))


def test_load_from_servicebus(tmp_path, monkeypatch):
    seen = []
    _servicebus(monkeypatch, seen)
    assert sorted(_load("servicebus", tmp_path)["id"]) == [1, 2]
    assert seen == [("shop.servicebus.windows.net", "reader"), "completed", "completed"]


def test_send_to_servicebus(monkeypatch):
    seen = []
    _servicebus(monkeypatch, seen)
    made = _make("dataframe_to_servicebus", asset_name="a", upstream_asset_key="up", destination_name="q", resource_key="shared")
    _run(made, _connection("servicebus_resource", connection_string_env_var="CS"), up=pd.DataFrame(ROWS))
    assert seen == [("shop.servicebus.windows.net", "reader"), "sent", "sent"]


def test_send_to_eventhubs(monkeypatch):
    eventhub = pytest.importorskip("azure.eventhub")
    monkeypatch.setenv("CS", AZURE)
    sent = []

    class Batch(list):
        add = list.append

    monkeypatch.setattr(eventhub.EventHubProducerClient, "create_batch", lambda self, **_: Batch())
    monkeypatch.setattr(eventhub.EventHubProducerClient, "send_batch",
                        lambda self, batch, **_: sent.extend((self._address.hostname, e.body_as_json()["id"]) for e in batch))
    made = _make("dataframe_to_eventhub", asset_name="a", upstream_asset_key="up", eventhub_name="h", resource_key="shared")
    _run(made, _connection("eventhubs_resource", connection_string_env_var="CS"), up=pd.DataFrame(ROWS))
    assert sent == [("shop.servicebus.windows.net", 1), ("shop.servicebus.windows.net", 2)]


@pytest.mark.parametrize("sink", ["dataframe_to_servicebus", "dataframe_to_eventhub"])
def test_a_sink_needs_a_connection_or_an_address(sink):
    where = {"destination_name": "q"} if sink.endswith("bus") else {"eventhub_name": "h"}
    with pytest.raises(ValueError, match="choose a connection .resource_key. or fill in connection_string_env_var"):
        _make(sink, asset_name="a", upstream_asset_key="up", **where)


@pytest.mark.parametrize("answer", [0, 5])
def test_load_from_mqtt(answer, tmp_path, monkeypatch):
    mqtt = pytest.importorskip("paho.mqtt.client")
    seen = {}

    def connect(self, host, port=1883, keepalive=60, *_, **__):
        seen.update(host=host, port=port, login=(self._username, self._password), tls=self._ssl_context is not None)
        self.on_connect(self, None, {}, answer)
        for row in ROWS if answer == 0 else []:
            self.on_message(self, None, SimpleNamespace(topic="t", payload=json.dumps(row).encode()))

    monkeypatch.setattr(mqtt.Client, "connect", connect)
    monkeypatch.setattr(mqtt.Client, "subscribe", lambda self, *_, **__: (0, 1))
    monkeypatch.setattr(mqtt.Client, "loop_start", lambda self: 0)
    if answer:  # a wrong password used to look like a topic without messages
        with pytest.raises(Exception, match="refused the login .code 5"):
            _load("mqtt", tmp_path)
    else:
        assert sorted(_load("mqtt", tmp_path)["id"]) == [1, 2]
    assert seen == {"host": "broker", "port": 8883, "login": (b"value1", b"value2"), "tls": True}


def test_load_from_nats(tmp_path, monkeypatch):
    nats = pytest.importorskip("nats")
    seen, left = [], list(ROWS)

    class Subscription:
        async def next_msg(self, **_):
            if not left:
                raise nats.errors.TimeoutError
            return SimpleNamespace(data=json.dumps(left.pop()).encode())

        async def unsubscribe(self):
            pass

    class Client:
        async def subscribe(self, subject):
            return Subscription()

        async def close(self):
            seen.append("closed")

    async def connect(**options):
        seen.append(options)
        return Client()

    monkeypatch.setattr(nats, "connect", connect)
    assert sorted(_load("nats", tmp_path)["id"]) == [1, 2]
    assert seen == [{"servers": ["nats://n"], "user": "value1", "password": "value2"}, "closed"]


def test_load_from_pulsar(tmp_path, monkeypatch):
    seen, left, acknowledged = [], list(ROWS), []

    class Consumer:
        close = lambda self: None
        acknowledge = lambda self, message_id: acknowledged.append(message_id)

        def receive(self, **_):
            row = left.pop()
            return SimpleNamespace(data=lambda: json.dumps(row).encode(), message_id=lambda: row["id"])

    class Client:
        def __init__(self, url, authentication=None):
            seen.append((url, authentication))

        subscribe = lambda self, *_, **__: Consumer()
        close = lambda self: None

    kinds = SimpleNamespace(Exclusive=1, Shared=2, Failover=3, KeyShared=4)
    monkeypatch.setitem(sys.modules, "pulsar", SimpleNamespace(
        Client=Client, ConsumerType=kinds, InitialPosition=SimpleNamespace(Earliest=1), AuthenticationToken=lambda token: f"Bearer {token}"))
    assert sorted(_load("pulsar", tmp_path)["id"]) == [1, 2]
    assert seen == [("pulsar://p:6650", "Bearer value1")] * 2 and sorted(acknowledged) == [1, 2]


def test_load_from_rabbitmq(tmp_path, monkeypatch):
    pika = pytest.importorskip("pika")
    seen, left = [], list(ROWS)

    class Channel:
        basic_qos = lambda self, **_: None
        basic_ack = lambda self, **_: seen.append("acknowledged")
        basic_get = lambda self, **_: (SimpleNamespace(delivery_tag=1), None, json.dumps(left.pop()).encode()) if left else (None, None, None)

    class Connection:
        def __init__(self, params):
            seen.append((params.host, params.credentials.username, params.credentials.password))

        channel = lambda self: Channel()
        close = lambda self: seen.append("closed")

    monkeypatch.setattr(pika, "BlockingConnection", Connection)
    assert sorted(_load("rabbitmq", tmp_path)["id"]) == [1, 2]
    assert seen == [("rabbit", "value1", "value2"), "acknowledged", "acknowledged", "closed"]


@pytest.mark.parametrize("admin", [True, False])
def test_pulsar_topic_stats(admin, web):
    web.replies["GET /admin/v2/persistent/public/default/t/stats"] = {"msgRateIn": 1, "subscriptions": {"s": {"msgBacklog": 3}}}
    # Without an admin address it is worked out from the service's.
    where = {"service_url": "pulsar://p:6650", "admin_url": web.url} if admin else {"service_url": web.url.replace("http", "pulsar")}
    made = _make("pulsar_topic_stats_query", asset_name="a", tenant="public", namespace="default", topic="t", resource_key="shared")
    result = _run(made, _connection("pulsar_resource", jwt_token_env_var="K1", **where))
    assert len(result.output_for_node("a")) == 1 and web.asked[0].login == "Bearer value1"


# --- AI -------------------------------------------------------------------------------------------------------------------

_TEXT = {"up": pd.DataFrame([{"id": 1, "text": "hello"}])}
_UP = {"upstream_asset_key": "up"}
LITELLM = {  # component: (settings, the address it asks)
    "litellm_batch_completion": ({**_UP, "text_column": "text", "output_column": "out"}, "/chat/completions"),
    "litellm_function_calling": ({**_UP, "text_column": "text", "tools": [{"type": "function", "function": {"name": "f", "parameters": {"type": "object", "properties": {}}}}]}, "/chat/completions"),
    "litellm_structured_output": ({**_UP, "text_column": "text", "schema_definition": {"name": {"type": "string"}}}, "/chat/completions"),
    "litellm_inference_asset": ({**_UP, "prompt_template": "{text}", "response_column": "out"}, "/chat/completions"),
    "litellm_agent": ({"prompt": "hello", "mcp_servers": []}, "/chat/completions"),
    "litellm_embedding_batch": ({**_UP, "text_column": "text", "output_column": "out"}, "/embeddings"),
    "litellm_image_generation": ({**_UP, "prompt_column": "text", "size": "1024x1024"}, "/images/generations"),
    "litellm_text_to_speech": ({**_UP, "text_column": "text", "output_filename_template": "{id}.mp3", "voice": "nova"}, "/audio/speech"),
    "litellm_audio_transcription": ({**_UP, "audio_path_column": "path"}, "/audio/transcriptions"),
}


@pytest.mark.parametrize("component_id", LITELLM)
def test_litellm(component_id, web, tmp_path):
    pytest.importorskip("litellm")
    settings, path = LITELLM[component_id]
    web.replies.update({
        "POST /chat/completions": {"id": "1", "object": "chat.completion", "created": 1, "model": "m", "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
                                   "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": '{"name": "x"}'}}]},
        "POST /embeddings": {"object": "list", "model": "m", "data": [{"object": "embedding", "index": 0, "embedding": [0.1, 0.2]}], "usage": {"prompt_tokens": 1, "total_tokens": 1}},
        "POST /images/generations": {"created": 1, "data": [{"url": "http://x/y.png"}]},
        "POST /audio/speech": b"sound",
        "POST /audio/transcriptions": {"text": "hello"},
    })
    key = "litellm_resource_key" if component_id == "litellm_inference_asset" else "resource_key"
    upstream = _TEXT if "upstream_asset_key" in settings else {}
    if component_id == "litellm_audio_transcription":
        (tmp_path / "a.wav").write_bytes(b"RIFF")
        upstream = {"up": pd.DataFrame([{"path": str(tmp_path / "a.wav")}])}
    if component_id == "litellm_text_to_speech":
        settings = {**settings, "output_dir": str(tmp_path)}
    made = _make(component_id, asset_name="a", model="openai/m", **{key: "shared"}, **settings)
    _run(made, _connection("litellm_resource", api_key_env_var="K1", api_base=web.url), **upstream)
    assert web.asked and {(a.path, a.login) for a in web.asked} == {(path, "Bearer value1")}


def test_litellm_connection_needs_a_key_or_an_address():
    with pytest.raises(ValueError, match="fill in api_key_env_var or api_base"):
        _make("litellm_resource")
    with pytest.raises(ValueError, match="choose a connection .resource_key. or fill in api_key_env_var"):
        _make("litellm_text_to_speech", asset_name="a", upstream_asset_key="up", text_column="text")


@pytest.mark.parametrize("login", [{}, {"api_key_env_var": "K1"}])
def test_ollama(login, web):
    web.replies["POST /api/generate"] = {"response": "hi"}
    made = _make("ollama_inference_asset", asset_name="a", model="m", prompt_template="{text}", response_column="out",
                 ollama_resource_key="shared", upstream_asset_key="up")
    result = _run(made, _connection("ollama_resource", host=web.url + "/", **login), **_TEXT)
    assert list(result.output_for_node("a")["out"]) == ["hi"]
    assert [a.login for a in web.asked] == ["Bearer value1" if login else None]


# --- ETL tools ------------------------------------------------------------------------------------------------------------

def _basic(user, password):
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


def _tick(made, resources):
    @dg.job(name="j")
    def job():
        pass

    (sensor,) = made.sensors
    project = dg.Definitions.merge(made, dg.Definitions(resources=resources, jobs=[job]))
    with dg.build_sensor_context(resources=resources, definitions=project, instance=dg.DagsterInstance.ephemeral()) as context:
        return sensor.evaluate_tick(context)


def test_abinitio(web):
    runs = "/abinitio/eme-rest-api/v1/jobs//P/load.mp/runs"
    web.replies.update({f"POST {runs}": {"runId": 7}, f"GET {runs}/7": {"status": "ok"}, f"GET {runs}": {"runs": [{"runId": 7, "id": 7, "status": "ok"}]}})
    shared = _connection("abinitio_resource", eme_url=web.url + "/", username_env_var="K1", password_env_var="K2")
    _run(_make("abinitio_run_asset", asset_key="a", job_path="/P/load.mp", resource_key="shared", poll_interval_seconds=0.01), shared)
    assert _tick(_make("abinitio_job_sensor", sensor_name="s", job_name="j", job_path="/P/load.mp", resource_key="shared"), shared).run_requests
    assert len(web.asked) == 3 and {a.login for a in web.asked} == {_basic("value1", "value2")}


def test_matillion(web):
    job = "/rest/v1/project/name/p/version/name/v/job/name/load"
    web.replies.update({f"POST {job}/run": {"id": 7}, f"GET {job}/run/id/7": {"state": "SUCCESS", "status": "SUCCESS"},
                        f"GET {job}/runs": [{"id": 7, "state": "SUCCESS", "status": "SUCCESS"}]})
    shared = _connection("matillion_resource", instance_url=web.url + "/", username_env_var="K1", password_env_var="K2")
    what = {"project": "p", "version": "v", "job_name": "load", "resource_key": "shared"}
    _run(_make("matillion_run_asset", asset_key="a", poll_interval_seconds=0.01, **what), shared)
    _tick(_make("matillion_job_sensor", sensor_name="s", **{**what, "job_name_dagster": "j"}), shared)
    assert len(web.asked) == 3 and {a.login for a in web.asked} == {_basic("value1", "value2")}


def test_rivery(monkeypatch):
    import requests
    asked = []

    def answer(url, headers, **_):
        asked.append((url.split("/api")[0], headers["Authorization"]))
        run = {"runId": 7, "id": 7, "status": "success"}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {**run, "runs": [run]})

    monkeypatch.setattr(requests, "get", answer)
    monkeypatch.setattr(requests, "post", answer)
    shared = _connection("rivery_resource", api_token_env_var="K1", region="eu1")
    _run(_make("rivery_run_asset", asset_key="a", river_id="r", resource_key="shared", poll_interval_seconds=0.01), shared)
    _tick(_make("rivery_job_sensor", sensor_name="s", river_id="r", job_name="j", resource_key="shared"), shared)
    assert len(asked) == 3 and set(asked) == {("https://eu1.rivery.io", "Bearer value1")}


def test_precisely_connect(web):
    web.replies.update({"POST /projects/7/runtask": {"jobRunId": "9"}, "GET /projects/7/status": b"COMPLETED"})
    shared = _connection("precisely_resource", host=web.url + "/", api_token_env_var="K1")
    _run(_make("precisely_connect_job_trigger", asset_key="a", job_id="7", resource_key="shared"), shared)
    assert _tick(_make("precisely_job_sensor", sensor_name="s", job_run_id="7", job_name="j", resource_key="shared"), shared).run_requests
    assert [(a.path, a.login) for a in web.asked] == [("/projects/7/runtask", "Bearer value1"), ("/projects/7/status", "Bearer value1")]


@pytest.mark.parametrize("own_address", [True, False])
def test_precisely_apis(own_address, web):
    web.replies.update({"POST /token": {"access_token": "t"}, "POST /verify": {"responses": []},
                        "POST /dq/datasets/d/rules/run": {"runId": "9"}, "GET /dq/runs/9": {"status": "COMPLETED"},
                        "GET /dq/runs/9/results": {"results": [{"ruleId": "r", "passed": True, "status": "PASSED"}]}})
    shared = _connection("precisely_api_resource", client_id_env_var="K1", client_secret_env_var="K2",
                         **({"token_url": web.url + "/token"} if own_address else {}))
    step = {"resource_key": "shared", "token_url": web.url + ("/wrong" if own_address else "/token")}
    _run(_make("precisely_address_verify", asset_name="a", upstream_asset_key="up", address_column="text", verify_url=web.url + "/verify", **step),
         shared, **_TEXT)
    checks = _make("precisely_dis_dq_check", asset_key="up", dataset_id="d", rule_ids=["r"], dq_base_url=web.url + "/dq", poll_interval_seconds=1, **step)
    result = dg.materialize([_holds("up", 1), *checks.asset_checks], resources=shared, instance=dg.DagsterInstance.ephemeral())
    assert result.get_asset_check_evaluations()
    assert [a.login for a in web.asked if a.path == "/token"] == [_basic("value1", "value2")] * 2
    assert {a.login for a in web.asked if a.path != "/token"} == {"Bearer t"}
