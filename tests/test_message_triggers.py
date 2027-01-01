"""Queue and mailbox sensors start assets (an agent) with `asset_keys`: the message goes in a run tag, `agentic/input` by
default, which agentic_pipeline reads as `{input}`. Only each service's own client is replaced."""
import itertools
import datetime
import importlib.util
import json
import re
import sys
from email.message import EmailMessage
from pathlib import Path
from types import ModuleType, SimpleNamespace

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
NOW = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
SENT = itertools.count(1)
MANIFEST = {c["id"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}
SETTINGS = {
    "email_inbox_sensor": {"host": "h", "username_env_var": "MAIL_U", "password_env_var": "MAIL_P"},
    "kafka_monitor": {"bootstrap_servers": "b:9092", "topic": "t", "group_id": "g"},
    "pubsub_monitor": {"project": "p", "subscription": "s"},
    "sqs_monitor": {"queue_url": "https://q"},
    "rabbitmq_monitor": {"host": "h", "queue_name": "q"},
    "servicebus_monitor": {"fully_qualified_namespace": "n", "queue_name": "q"},
}
QUEUES = [c for c in SETTINGS if c != "email_inbox_sensor"]


def _load(component_id):
    entry = MANIFEST[component_id]
    spec = importlib.util.spec_from_file_location(f"trigger_{component_id}", ROOT / entry["path"] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, getattr(module, entry["component_type"].rsplit(".", 1)[-1])


def _sensor(component_id, **settings):
    (sensor,) = _load(component_id)[1](sensor_name="s", **{**SETTINGS.get(component_id, {}), **settings}).build_defs(None).sensors
    return sensor


def _module(monkeypatch, name, **members):
    module = ModuleType(name)
    vars(module).update(members)
    monkeypatch.setitem(sys.modules, name, module)
    parent, _, child = name.rpartition(".")
    if parent in sys.modules:
        monkeypatch.setattr(sys.modules[parent], child, module, raising=False)


class Service:
    """One fake for every queue: each hands out `bodies` (bytes) and notes what was acknowledged."""

    def __init__(self, bodies):
        self.bodies, self.done = bodies, []
        self.is_closed = False

    # kafka
    partitions_for_topic = lambda self, _: {0}
    assign = seek = seek_to_beginning = close = lambda self, *_: None

    def __iter__(self):
        return iter([SimpleNamespace(partition=0, offset=i, key=None, value=b, timestamp=1) for i, b in enumerate(self.bodies)])

    # pub/sub
    def pull(self, **_):
        return SimpleNamespace(received_messages=[SimpleNamespace(ack_id=i, message=SimpleNamespace(
            message_id=str(i), data=b, attributes={}, publish_time=NOW)) for i, b in enumerate(self.bodies)])

    def acknowledge(self, request):
        self.done += request["ack_ids"]

    # sqs (its bodies are text already)
    def receive_message(self, **_):
        return {"Messages": [{"MessageId": str(i), "ReceiptHandle": i, "Body": b.decode("utf-8", "replace")} for i, b in enumerate(self.bodies)]}

    def delete_message_batch(self, QueueUrl, Entries):
        self.done += [e["ReceiptHandle"] for e in Entries]

    # rabbitmq
    channel = lambda self: self

    def basic_get(self, **_):
        self.at = getattr(self, "at", 0) + 1
        if self.at > len(self.bodies):
            return None, None, None
        return SimpleNamespace(delivery_tag=self.at, routing_key="", exchange=""), SimpleNamespace(), self.bodies[self.at - 1]

    def basic_ack(self, delivery_tag):
        self.done.append(delivery_tag)

    # service bus
    __enter__ = lambda self: self
    __exit__ = lambda self, *_: None
    get_queue_receiver = lambda self, **_: self

    def receive_messages(self, **_):
        return [SimpleNamespace(message_id=None, body=iter([b[:3], b[3:]]), subject="", content_type="", enqueued_time_utc=NOW, sequence_number=next(SENT)) for b in self.bodies]

    def complete_message(self, msg):
        self.done.append(msg)


# what `resource_key` names for each sensor, as far as the sensor uses it
def _connection(component_id, service):
    if component_id == "kafka_monitor":
        return SimpleNamespace(bootstrap_servers="b", get_consumer=lambda **_: service)
    if component_id == "pubsub_monitor":
        return SimpleNamespace(_ensure_creds_env=lambda: None)
    return SimpleNamespace(get_client=lambda: service, get_connection=lambda: service)


@pytest.fixture
def queue(monkeypatch):
    def start(*bodies):
        service = Service(list(bodies))
        made = lambda *_, **__: service
        _module(monkeypatch, "kafka", KafkaConsumer=made, TopicPartition=lambda t, p: SimpleNamespace(partition=p))
        _module(monkeypatch, "kafka.errors", KafkaError=Exception)
        for name in ("google", "google.cloud", "azure"):
            if name not in sys.modules:
                _module(monkeypatch, name, __path__=[])
        _module(monkeypatch, "google.cloud.pubsub_v1", SubscriberClient=made)
        _module(monkeypatch, "boto3", client=made)
        _module(monkeypatch, "pika", BlockingConnection=made, PlainCredentials=made, ConnectionParameters=made)
        _module(monkeypatch, "azure.servicebus", ServiceBusClient=made)
        _module(monkeypatch, "azure.identity", DefaultAzureCredential=made)
        return service
    return start


def _tick(sensor, cursor=None, resources=None):
    with dg.build_sensor_context(cursor=cursor, resources=resources) as context:
        return sensor(context)


@pytest.mark.parametrize("shared", [False, True], ids=["own login", "resource_key"])
@pytest.mark.parametrize("component_id", QUEUES)
def test_each_message_starts_the_assets_with_its_text(component_id, shared, queue):
    service = queue("héllo".encode(), b"bad \xff byte \x00")
    settings, resources = {}, None
    if shared:
        settings, resources = {"resource_key": "shared"}, {"shared": _connection(component_id, service)}
    result = _tick(_sensor(component_id, asset_keys=["agent/answer"], **settings), resources=resources)
    assert [r.tags["agentic/input"] for r in result.run_requests] == ["héllo", "bad \ufffd byte "], result.skip_reason
    assert [r.asset_selection for r in result.run_requests] == [[dg.AssetKey(["agent", "answer"])]] * 2
    assert not any(r.run_config for r in result.run_requests)
    assert len({r.run_key for r in result.run_requests}) == 2
    assert len(service.done) == (0 if component_id == "kafka_monitor" else 2)  # kafka keeps its place in the cursor


@pytest.mark.parametrize("component_id", QUEUES)
def test_a_job_gets_the_message_and_its_text_only_when_asked(component_id, queue):
    queue(b"hello")
    (run,) = _tick(_sensor(component_id, job_name="j")).run_requests
    assert "hello" in run.tags["sensor/event"] and set(run.tags) == {"sensor/event"} and not run.run_config and run.asset_selection is None
    queue(b"hello")
    (run,) = _tick(_sensor(component_id, job_name="j", event_payload_tag="my/message")).run_requests
    assert "hello" in run.tags["sensor/event"] and run.tags["my/message"] == "hello"


def test_a_kafka_resource_that_is_polled_works_too():
    client = SimpleNamespace(poll=lambda *_: [{"id": "0-1", "ts": 1, "payload": {"a": 1}}])
    (run,) = _tick(_sensor("kafka_monitor", asset_keys=["a"], resource_key="mine"), resources={"mine": client}).run_requests
    assert run.tags == {"agentic/input": '{"a": 1}'} and not run.run_config


def test_rabbitmq_messages_without_an_id_are_new_on_every_tick(queue):
    sensor = _sensor("rabbitmq_monitor", asset_keys=["a"])
    keys = []
    for _ in range(2):
        queue(b"x")
        keys += [r.run_key for r in _tick(sensor).run_requests]
    assert len(set(keys)) == 2


def test_a_long_message_is_cut_and_says_so(queue):
    queue(b"x" * 5000)
    (run,) = _tick(_sensor("sqs_monitor", asset_keys=["a"])).run_requests
    text = run.tags["agentic/input"]
    assert len(text) == 4000 and text.endswith("x\n[cut: 5000 characters in all]")


@pytest.mark.parametrize("component_id", [*SETTINGS, "webhook_inbox_sensor"])
def test_exactly_one_of_job_name_and_asset_keys(component_id):
    extra = {"inbox_path": "x"} if component_id.startswith("webhook") else {}
    with pytest.raises(ValueError, match="set either job_name or asset_keys"):
        _sensor(component_id, **extra)
    with pytest.raises(ValueError, match="set only one of job_name or asset_keys"):
        _sensor(component_id, job_name="j", asset_keys=["a"], **extra)


def test_helper_copies_are_identical():
    pattern = re.compile(r"# BEGIN message trigger helpers.*?# END message trigger helpers", re.S)
    copies = {pattern.search((ROOT / MANIFEST[c]["path"] / "component.py").read_text(encoding="utf-8")).group(0) for c in SETTINGS}
    assert len(copies) == 1
    pattern = re.compile(r"# BEGIN run tag text.*?# END run tag text", re.S)
    users = [*SETTINGS, "failed_run_agent_sensor", "github_pull_request_agent_sensor"]
    copies = {pattern.search((ROOT / MANIFEST[c]["path"] / "component.py").read_text(encoding="utf-8")).group(0) for c in users}
    assert len(copies) == 1


# --- mail ---

class Mailbox:
    """An IMAP server that, like a real one, marks a mail as read when it is fetched without PEEK."""

    def __init__(self, mails, broken=()):
        self.mails, self.broken, self.seen, self.fetched = mails, set(broken), set(), []
        self.untagged_responses = {"UIDVALIDITY": [b"1"]}

    login = select = close = logout = lambda self, *_: ("OK", [b""])

    def uid(self, command, *args):
        if command == "search":
            return "OK", [" ".join(map(str, self.mails)).encode()]
        uid = int(args[0])
        if command == "store":
            self.seen.add(uid)
            return "OK", [b""]
        what = args[1]
        self.fetched.append((uid, what))
        if "PEEK" not in what:
            self.seen.add(uid)
        if what == "(BODY.PEEK[])" and uid in self.broken:
            raise OSError("connection lost")
        raw = self.mails[uid].as_bytes()
        return "OK", [b"noise", (b"1 (UID", raw.split(b"\n\n")[0] + b"\n\n" if "HEADER" in what else raw), b")"]


def _mail(subject="Héllo", text=None, html=None):
    mail = EmailMessage()
    mail["From"], mail["Subject"] = "Ann <ann@example.com>", subject
    if text is not None:
        mail.set_content(text)
    if html is not None:
        (mail.add_alternative if text is not None else mail.set_content)(html, subtype="html")
    return mail


@pytest.fixture
def mailbox(monkeypatch):
    monkeypatch.setenv("MAIL_U", "u")
    monkeypatch.setenv("MAIL_P", "p")

    def start(mails, **kw):
        box = Mailbox(mails, **kw)
        monkeypatch.setattr("imaplib.IMAP4_SSL", lambda *_: box)
        return box
    return start


def test_a_mail_is_passed_on_as_text(mailbox):
    both = _mail(text="Naïve plan\n", html="<p>not this</p>")
    both.add_attachment("secret notes", filename="notes.txt")
    html = _mail(html="<style>p{}</style><p>One &amp; two</p><p>Three<br>four</p><script>x()</script>")
    box = mailbox({1: both, 2: html})
    runs = _tick(_sensor("email_inbox_sensor", asset_keys=["a"])).run_requests
    head = "From: Ann <ann@example.com>\nSubject: Héllo\n\n"
    assert [r.tags["agentic/input"] for r in runs] == [head + "Naïve plan", head + "One & two\nThree\nfour"]
    assert not any(r.run_config for r in runs)
    assert box.seen == set()  # reading the text doesn't mark the mail as read


def test_mark_as_read_and_only_wanted_mails_are_read_whole(mailbox):
    box = mailbox({1: _mail("Invoice", "a"), 2: _mail("Lunch", "b")})
    _tick(_sensor("email_inbox_sensor", asset_keys=["a"], subject_pattern="Invoice", mark_as_read=True))
    assert box.seen == {1}
    assert [uid for uid, what in box.fetched if "HEADER" not in what] == [1]


def test_a_job_reads_only_the_headers(mailbox):
    box = mailbox({1: _mail(text="a")})
    (run,) = _tick(_sensor("email_inbox_sensor", job_name="j")).run_requests
    assert json.loads(run.tags["sensor/event"])["subject"] == "Héllo" and set(run.tags) == {"email_subject", "sensor/event"}
    assert box.fetched == [(1, "(BODY.PEEK[HEADER])")]


def test_a_mail_that_cannot_be_read_is_tried_again(mailbox):
    mails = {1: _mail(text="one"), 2: _mail(text="two"), 3: _mail(text="three")}
    mailbox(mails, broken=[2])
    sensor = _sensor("email_inbox_sensor", asset_keys=["a"])
    first = _tick(sensor)
    assert len(first.run_requests) == 1
    mailbox(mails)
    assert [r.tags["agentic/input"][-3:] for r in _tick(sensor, cursor=first.cursor).run_requests] == ["two", "ree"]


# --- webhooks ---

def _webhook_run(tmp_path, **settings):
    inbox = tmp_path / "inbox.jsonl"
    inbox.write_text(json.dumps({"path": "/h", "body": {"id": "e1", "q": "hi"}}) + "\n", encoding="utf-8")
    (run,) = _tick(_sensor("webhook_inbox_sensor", inbox_path=str(inbox), asset_keys=["a/b"], **settings)).run_requests
    return run


def test_a_webhook_starts_the_assets_with_its_event(tmp_path):
    run = _webhook_run(tmp_path)
    assert run.asset_selection == [dg.AssetKey(["a", "b"])] and not run.run_config
    assert json.loads(run.tags["agentic/input"])["body"] == {"id": "e1", "q": "hi"}


def test_a_webhook_can_still_send_only_its_id(tmp_path):
    run = _webhook_run(tmp_path, per_event_runs=True)
    assert run.tags["webhook/event_id"] == "e1" and "agentic/input" not in run.tags


# --- end to end: message -> sensor -> run -> prompt ---

@pytest.mark.parametrize("per_step_ops", [False, True])
def test_the_agent_gets_the_message(per_step_ops, queue, monkeypatch):
    prompts = []

    def completion(**kwargs):
        prompts.append(kwargs["messages"][-1]["content"])
        message = SimpleNamespace(content="ok", tool_calls=[], reasoning_content=None, provider_specific_fields=None)
        usage = SimpleNamespace(total_tokens=2, prompt_tokens=1, completion_tokens=1, model_dump=dict)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=usage)

    _module(monkeypatch, "litellm", completion=completion, completion_cost=lambda **_: 0.0, drop_params=False)
    monkeypatch.setenv("LLM_KEY", "k")
    agent = _load("agentic_pipeline")[1](
        asset_name_prefix="triage", source={"kind": "literal", "text": "{input}"}, per_step_ops=per_step_ops,
        steps=[{"id": "answer", "op": "llm_call", "model": "gpt-4o-mini", "api_key_env_var": "LLM_KEY", "prompt_template": "Do: {text}"}],
        outputs={"assets": ["answer"]}).build_defs(None)
    queue(b"restart the export")
    sensor = _sensor("sqs_monitor", asset_keys=["triage_answer"])
    project = dg.Definitions.merge(agent, dg.Definitions(sensors=[sensor]))
    with dg.DagsterInstance.ephemeral() as instance:
        with dg.build_sensor_context(instance=instance, definitions=project) as context:
            (run,) = sensor.evaluate_tick(context).run_requests  # what the daemon calls: it checks the assets are the sensor's own
        job = project.get_repository_def().get_implicit_job_def_for_assets(run.asset_selection)
        assert job.execute_in_process(instance=instance, tags=run.tags, run_config=run.run_config).success
        assert prompts == ["Do: restart the export"]


def test_kafka_can_start_one_run_for_everything_it_finds(queue):
    queue(b"one", b'{"a": 2}')
    result = _tick(_sensor("kafka_monitor", asset_keys=["a"], one_run_per_check=True))
    (run,) = result.run_requests
    assert json.loads(run.tags["agentic/input"]) == ["one", '{"a": 2}'] and run.run_key == "t-up-to-0-2" and result.cursor == '{"0": 2}'
    queue()
    assert not _tick(_sensor("kafka_monitor", asset_keys=["a"], one_run_per_check=True)).run_requests
