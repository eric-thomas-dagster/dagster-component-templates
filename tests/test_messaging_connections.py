"""Monitors, observation sensors and external assets for message services sign in with the connection chosen in `resource_key`.

Each runs through Dagster with a real connection component from this library. The service's own client library is used too; only
its network is replaced (a small local server where the protocol is simple)."""
import http.server
import importlib.util
import json
import socketserver
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = {c["id"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
SERVICES = {  # service: (connection settings, settings that say what to watch, the address field a connection replaces)
    "eventhubs": ({"fully_qualified_namespace": "ns"}, {"eventhub_name": "h"}, "namespace"),
    "servicebus": ({"fully_qualified_namespace": "ns"}, {"queue_name": "q"}, "namespace"),
    "kinesis": ({}, {"stream_name": "st"}, None),
    "sqs": ({}, {"queue_url": "https://sqs/q"}, None),
    "mqtt": ({"broker_host": "b"}, {"topic": "t"}, "broker_host"),
    "nats": ({"servers": "nats://n"}, {"stream_name": "ORDERS"}, "servers"),
    "pulsar": ({"service_url": "pulsar://p:6650"}, {"topic": "t"}, "service_url"),
    "rabbitmq": ({"host": "r"}, {"queue_name": "q"}, "host"),
}
MONITOR = {"nats": {"consumer_name": "c", "fetch_timeout_seconds": 1}, "pulsar": {"subscription_name": "sub"},
           "mqtt": {"collect_window_seconds": 1}}
KINDS = ["monitor", "observation", "external"]


@dg.job(name="j")
def JOB():
    pass


def _make(component_id, **settings):
    entry = MANIFEST[component_id]
    spec = importlib.util.spec_from_file_location(f"case_{component_id}", ROOT / entry["path"] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, entry["component_type"].rsplit(".", 1)[-1])(**settings).build_defs(None)


def _component(service, kind, **settings):
    watched = SERVICES[service][1]
    if kind == "monitor":
        return _make(f"{service}_monitor", sensor_name="s", job_name="j", **watched, **MONITOR.get(service, {}), **settings)
    if kind == "observation":
        return _make(f"{service}_observation_sensor", sensor_name="s", asset_key="a", **watched, **settings)
    return _make(f"external_{service}_asset", asset_key="a", create_observation_sensor=True, **watched, **settings)


def _tick(service, kind, connection, **settings):
    resources = connection if isinstance(connection, dict) and "shared" in connection else _make(
        f"{service}_resource", resource_key="shared", **{**SERVICES[service][0], **connection}).resources
    made = _component(service, kind, resource_key="shared", **settings)
    (sensor,) = made.sensors
    project = dg.Definitions.merge(made, dg.Definitions(
        resources=resources, assets=[] if made.assets else [dg.AssetSpec("a")], jobs=[JOB]))
    with dg.build_sensor_context(resources=resources, definitions=project, instance=dg.DagsterInstance.ephemeral()) as context:
        result = sensor.evaluate_tick(context)  # what the Dagster daemon calls
    assert result.asset_events or result.run_requests, result.skip_message
    return result


@pytest.fixture
def keys(monkeypatch):
    """Environment variables K1, K2... holding value1, value2..."""
    for n in range(1, 5):
        monkeypatch.setenv(f"K{n}", f"value{n}")


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("service", [s for s, case in SERVICES.items() if case[2]])
def test_needs_a_connection_or_an_address(service, kind):
    if kind == "monitor" and service in ("eventhubs", "servicebus"):
        pytest.skip("says so when it runs: it takes either of two addresses")
    with pytest.raises(ValueError, match=f"choose a connection .* or fill in {SERVICES[service][2]}"):
        _component(service, kind)
    assert _component(service, kind, resource_key="shared").sensors
    assert _component(service, kind, **{SERVICES[service][2]: "x"}).sensors


@pytest.mark.parametrize("kind", ["observation", "external"])
@pytest.mark.parametrize("service", SERVICES)
def test_a_python_resource_with_observe_is_asked_instead(service, kind):
    observing = SimpleNamespace(observe=lambda source: {"data_version": "7", "source": source})
    result = _tick(service, kind, {"shared": dg.ResourceDefinition.hardcoded_resource(observing)})
    (event,) = result.asset_events
    assert event.metadata["source"].value and event.tags["dagster/data_version"] == "7"


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("service", ["kinesis", "sqs"])
def test_aws(service, kind, keys, monkeypatch):
    botocore = pytest.importorskip("botocore.client")
    seen = {}
    answers = {
        "ListShards": {"Shards": [{"ShardId": "0"}]}, "GetShardIterator": {"ShardIterator": "i"},
        "GetRecords": {"Records": [{"SequenceNumber": "1", "PartitionKey": "p", "Data": b"x", "ApproximateArrivalTimestamp": NOW}]},
        "DescribeStreamSummary": {"StreamDescriptionSummary": {"OpenShardCount": 1}},
        "ReceiveMessage": {"Messages": [{"MessageId": "1", "ReceiptHandle": "r", "Body": "b"}]},
        "GetQueueAttributes": {"Attributes": {"ApproximateNumberOfMessages": "1"}},
    }

    def call(self, operation, _):
        login = self._request_signer._credentials
        seen.update(login=(login.access_key, login.secret_key, login.token), region=self.meta.region_name, url=self.meta.endpoint_url)
        return answers.get(operation, {})

    monkeypatch.setattr(botocore.BaseClient, "_make_api_call", call)
    _tick(service, kind, {"region_name": "eu-west-1", "aws_access_key_id_env_var": "K1", "aws_secret_access_key_env_var": "K2",
                          "aws_session_token_env_var": "K3", "endpoint_url": "http://localhost:4566"})
    assert seen == {"login": ("value1", "value2", "value3"), "region": "eu-west-1", "url": "http://localhost:4566"}


AZURE = "Endpoint=sb://shop.servicebus.windows.net/;SharedAccessKeyName=reader;SharedAccessKey=c2VjcmV0"
PRINCIPAL = {"fully_qualified_namespace": "shop", "tenant_id_env_var": "K1", "client_id_env_var": "K2", "client_secret_env_var": "K3"}


@pytest.fixture(params=["connection string", "service principal"])
def azure(request, keys, monkeypatch):
    """(connection settings, a check that a client signs in with them)"""
    identity = pytest.importorskip("azure.identity")
    monkeypatch.setenv("CS", AZURE)
    signed_in = []

    class Credential:
        def __init__(self, *login, **_):
            signed_in.append(login)

        def get_token(self, *_, **__):
            raise AssertionError("no network in tests")

    monkeypatch.setattr(identity, "ClientSecretCredential", Credential)
    if request.param == "connection string":
        return {"connection_string_env_var": "CS", "fully_qualified_namespace": None}, lambda policy: policy == "reader"
    return PRINCIPAL, lambda policy: signed_in[-1:] == [("value1", "value2", "value3")]


@pytest.mark.parametrize("kind", KINDS)
def test_eventhubs(kind, azure, monkeypatch):
    eventhub = pytest.importorskip("azure.eventhub")
    connection, signed_in = azure
    seen = {}

    def receive(self, *_, **__):  # one read from the network: two events, then nothing new
        left = self.__dict__.setdefault("left", [eventhub.EventData("a"), eventhub.EventData("b")])
        time.sleep(0.01)
        self._on_event_received(left.pop(0) if left else None)

    def partitions(self):
        seen.update(host=self._address.hostname, policy=getattr(self._credential, "policy", None))
        return ["0", "1"]

    monkeypatch.setattr(eventhub._consumer.EventHubConsumer, "receive", receive)
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "get_partition_ids", partitions)
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "get_partition_properties", lambda self, p: {"last_enqueued_sequence_number": 5})
    result = _tick("eventhubs", kind, connection)
    if kind == "monitor":
        assert len(result.run_requests) == 4
    assert seen["host"] == "shop.servicebus.windows.net" and signed_in(seen["policy"])


def test_eventhubs_monitor_stops_at_the_limit(azure, monkeypatch):
    eventhub = pytest.importorskip("azure.eventhub")
    monkeypatch.setattr(eventhub._consumer.EventHubConsumer, "receive", lambda self, *_: self._on_event_received(eventhub.EventData("a")))
    monkeypatch.setattr(eventhub.EventHubConsumerClient, "get_partition_ids", lambda self: ["0", "1"])
    assert len(_tick("eventhubs", "monitor", azure[0], max_events_per_partition=3).run_requests) == 6


@pytest.mark.parametrize("kind", KINDS)
def test_servicebus(kind, azure, monkeypatch):
    bus = pytest.importorskip("azure.servicebus")
    management = pytest.importorskip("azure.servicebus.management")
    connection, signed_in = azure
    seen = {}
    message = SimpleNamespace(message_id="1", body=[b"x"], subject="", content_type="", enqueued_time_utc=NOW, sequence_number=1)

    class Receiver:
        __enter__ = lambda self: self
        __exit__ = complete_message = lambda self, *_: None
        receive_messages = lambda self, **_: [message]

    def look(self, *_, **__):
        seen.update(host=self.fully_qualified_namespace if kind == "monitor" else self._endpoint.split("://")[-1].strip("/"),
                    policy=getattr(self._credential, "policy", None) or getattr(self._credential, "_policy", None)
                    or getattr(self._credential, "_sas_key_name", None) or getattr(self._credential, "name", None))
        return Receiver() if kind == "monitor" else SimpleNamespace(
            active_message_count=1, dead_letter_message_count=0, scheduled_message_count=0)

    monkeypatch.setattr(bus.ServiceBusClient, "get_queue_receiver", look)
    monkeypatch.setattr(management.ServiceBusAdministrationClient, "get_queue_runtime_properties", look)
    _tick("servicebus", kind, connection)
    assert seen["host"] == "shop.servicebus.windows.net" and signed_in(seen["policy"])


@pytest.mark.parametrize("kind", KINDS)
def test_mqtt(kind, keys, monkeypatch):
    mqtt = pytest.importorskip("paho.mqtt.client")
    seen = {}

    def connect(self, host, port=1883, keepalive=60, *_, **__):
        seen.update(host=host, port=port, login=(self._username, self._password), tls=self._ssl_context is not None)
        self.on_connect(self, None, {}, 0)
        if self.on_message:
            self.on_message(self, None, SimpleNamespace(topic="t", payload=b"x", qos=0, retain=False, timestamp=1.0))

    monkeypatch.setattr(mqtt.Client, "connect", connect)
    monkeypatch.setattr(mqtt.Client, "subscribe", lambda self, *_, **__: (0, 1))
    monkeypatch.setattr(mqtt.Client, "loop_start", lambda self: 0)
    result = _tick("mqtt", kind, {"broker_host": "broker", "broker_port": 8883, "use_tls": True,
                                  "username_env_var": "K1", "password_env_var": "K2"})
    if kind != "monitor":
        assert result.asset_events[0].metadata["broker_reachable"].value is True
        assert result.asset_events[0].metadata["broker_host"].value == "broker"
    assert seen == {"host": "broker", "port": 8883, "login": (b"value1", b"value2"), "tls": True}


@pytest.fixture
def nats_server():
    """Enough of a NATS server for a JetStream stream ORDERS with one message, read through a consumer named c."""
    logins, acknowledged = [], []

    class Session(socketserver.StreamRequestHandler):
        def send(self, *parts):
            self.wfile.write(b"".join(p if isinstance(p, bytes) else p.encode() for p in parts))

        def handle(self):
            self.send('INFO {"server_id":"x","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576,"jetstream":true}\r\n')
            inboxes = {}
            for line in self.rfile:
                verb, *args = line.decode().split()
                if verb == "CONNECT":
                    logins.append(json.loads(line.decode().split(" ", 1)[1]))
                elif verb == "PING":
                    self.send("PONG\r\n")
                elif verb == "SUB":
                    inboxes[args[0]] = args[-1]
                elif verb in ("PUB", "HPUB"):
                    self.rfile.read(int(args[-1]) + 2)
                    subject, reply = args[0], args[1]
                    sid = next((s for i, s in inboxes.items() if reply == i or (i.endswith("*") and reply.startswith(i[:-1]))), None)
                    if subject == "$JS.API.STREAM.INFO.ORDERS":
                        body = json.dumps({"type": "io.nats.jetstream.api.v1.stream_info_response", "created": "2026-01-01T00:00:00Z",
                                           "config": {"name": "ORDERS", "subjects": ["orders"]},
                                           "state": {"messages": 1, "bytes": 5, "first_seq": 1, "last_seq": 1, "consumer_count": 1}})
                        self.send(f"MSG {reply} {sid} {len(body)}\r\n{body}\r\n")
                    elif subject == "$JS.API.CONSUMER.MSG.NEXT.ORDERS.c":
                        self.send(f"MSG orders {sid} $JS.ACK.ORDERS.c.1.1.1.1767225600000000000.0 5\r\nhello\r\n")
                        status = "NATS/1.0 408 Request Timeout\r\n\r\n"
                        self.send(f"HMSG {reply} {sid} {len(status)} {len(status)}\r\n{status}\r\n")
                    elif subject.startswith("$JS.ACK"):
                        acknowledged.append(subject)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Session)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield SimpleNamespace(url=f"nats://127.0.0.1:{server.server_address[1]}", logins=logins, acknowledged=acknowledged)
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("kind", KINDS)
def test_nats(kind, keys, nats_server):
    pytest.importorskip("nats")
    result = _tick("nats", kind, {"servers": nats_server.url, "username_env_var": "K1", "password_env_var": "K2"})
    if kind == "monitor":
        assert json.loads(result.run_requests[0].tags["sensor/event"])["data"] == "hello"
        assert len(nats_server.acknowledged) == 1
    else:
        assert result.asset_events[0].metadata["messages"].value == 1
    assert (nats_server.logins[0]["user"], nats_server.logins[0]["pass"]) == ("value1", "value2")


def test_nats_logins(tmp_path, monkeypatch):
    client = pytest.importorskip("nats.aio.client")
    nkeys = pytest.importorskip("nkeys")
    seed = nkeys.encode_seed(b"\x01" * 32, nkeys.PREFIX_BYTE_USER).decode()
    monkeypatch.setenv("JWT", "my.jwt")
    monkeypatch.setenv("SEED", seed)
    monkeypatch.setenv("TOKEN", "t")
    text = f"-----BEGIN NATS USER JWT-----\nmy.jwt\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
    (tmp_path / "me.creds").write_bytes(text.encode())
    monkeypatch.setenv("CREDS_FILE", str(tmp_path / "me.creds"))
    monkeypatch.setenv("CREDS_TEXT", text)

    def options(**settings):
        resource = _make("nats_resource", resource_key="shared", servers="nats://a, nats://b", **settings).resources["shared"]
        return resource.process_config_and_initialize().connect_options()

    assert options(token_env_var="TOKEN") == {"servers": ["nats://a", "nats://b"], "token": "t"}
    assert options(nkey_env_var="SEED")["nkeys_seed_str"] == seed
    for login in ({"jwt_env_var": "JWT", "nkey_env_var": "SEED"}, {"credentials_env_var": "CREDS_FILE"}, {"credentials_env_var": "CREDS_TEXT"}):
        nats = client.Client()  # what connect() does with it before it opens the network
        nats._user_credentials, nats._nkeys_seed, nats._nkeys_seed_str = options(**login)["user_credentials"], None, None
        nats._setup_nkeys_connect()
        assert nats._user_jwt_cb().decode() == "my.jwt"
        assert nats._signature_cb("nonce")
    with pytest.raises(ValueError, match="needs nkey_env_var"):
        options(jwt_env_var="JWT")


@pytest.mark.parametrize("kind", KINDS)
def test_pulsar(kind, keys, monkeypatch):
    seen = {}
    if kind == "monitor":
        pulsar = pytest.importorskip("pulsar")
        message = SimpleNamespace(message_id=lambda: 1, data=lambda: b"x", publish_timestamp=lambda: 1, event_timestamp=lambda: 1,
                                  partition_key=lambda: "", properties=lambda: {})

        class Consumer:
            left = [message]
            acknowledge = close = lambda self, *_: None

            def receive(self, **_):
                return self.left.pop()

        class Client:
            def __init__(self, url, authentication=None, **_):
                seen.update(url=url, login=authentication)

            subscribe = lambda self, **_: Consumer()
            close = lambda self: None

        monkeypatch.setattr(pulsar, "Client", Client)
        monkeypatch.setattr(pulsar, "AuthenticationToken", lambda token: f"Bearer {token}")
        _tick("pulsar", kind, {"service_url": "pulsar://p:6650", "jwt_token_env_var": "K1"})
        assert seen == {"url": "pulsar://p:6650", "login": "Bearer value1"}
        return

    class Admin(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.update(path=self.path, login=self.headers["Authorization"])
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"msgRateIn": 2.5, "storageSize": 9}')

        log_message = lambda self, *_: None

    server = http.server.HTTPServer(("127.0.0.1", 0), Admin)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        result = _tick("pulsar", kind, {"admin_url": f"http://127.0.0.1:{server.server_port}", "jwt_token_env_var": "K1"})
    finally:
        server.shutdown()
        server.server_close()
    assert result.asset_events[0].metadata["storage_size_bytes"].value == 9
    assert seen == {"path": "/admin/v2/persistent/public/default/t/stats", "login": "Bearer value1"}


@pytest.mark.parametrize("kind", KINDS)
def test_rabbitmq(kind, keys, monkeypatch):
    pika = pytest.importorskip("pika")
    seen = {}

    class Channel:
        messages = [(SimpleNamespace(delivery_tag=1, routing_key="k", exchange="", redelivered=False),
                     SimpleNamespace(message_id="1", content_type="", headers={}, timestamp=1, delivery_mode=1), b"x")]
        queue_declare = lambda self, **_: SimpleNamespace(method=SimpleNamespace(message_count=1, consumer_count=0))
        basic_ack = basic_nack = close = lambda self, *_, **__: None
        is_closed = False
        is_open = True

        def basic_get(self, *_, **__):
            return self.messages.pop() if self.messages else (None, None, None)

    class Connection:
        is_closed = False

        def __init__(self, params):
            seen.update(host=params.host, port=params.port, vhost=params.virtual_host, tls=params.ssl_options is not None,
                        login=(params.credentials.username, params.credentials.password))

        def channel(self):
            channel = Channel()
            channel.messages = list(Channel.messages)
            return channel

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(pika, "BlockingConnection", Connection)
    result = _tick("rabbitmq", kind, {"host": "rabbit", "port": 5671, "virtual_host": "shop", "use_tls": True,
                                      "username_env_var": "K1", "password_env_var": "K2"})
    if kind != "monitor":
        assert result.asset_events[0].metadata["host"].value == "rabbit"
    assert seen == {"host": "rabbit", "port": 5671, "vhost": "shop", "tls": True, "login": ("value1", "value2"), "closed": True}


@pytest.mark.parametrize("service", ["eventhubs", "servicebus"])
def test_azure_connection_needs_an_address(service):
    with pytest.raises(ValueError, match="fill in connection_string_env_var or fully_qualified_namespace"):
        _make(f"{service}_resource")
