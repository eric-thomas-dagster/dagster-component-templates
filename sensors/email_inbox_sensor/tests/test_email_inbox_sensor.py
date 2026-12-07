"""EmailInboxSensorComponent: new matching message fires a RunRequest with cursor advance,
a non-matching message does not fire, the cursor persists across ticks (same message isn't
re-fired), and mark_as_read issues the right IMAP command only when enabled and only for
messages that actually fired.

Mocks imaplib.IMAP4_SSL only -- the real network boundary -- never the sensor's own cursor
or pattern-matching logic. The fake connection's response shapes (UID SEARCH / UID FETCH /
UID STORE / UIDVALIDITY via untagged_responses) were confirmed live against a throwaway
IMAP4 socket server using the real stdlib imaplib client before writing this component.
"""
import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


def _raw_message(subject, from_addr, uid):
    return (
        f"Subject: {subject}\r\n"
        f"From: {from_addr}\r\n"
        f"To: support@example.com\r\n"
        f"Date: Mon, 1 Dec 2025 12:00:00 +0000\r\n"
        f"Message-ID: <msg-{uid}@example.com>\r\n"
        "\r\n"
        "body text\r\n"
    ).encode()


class FakeImapConnection:
    """Stands in for imaplib.IMAP4_SSL. Response shapes match the real client exactly
    (confirmed live): UID SEARCH -> (typ, [b'<space-separated uids>']); UID FETCH ->
    (typ, [(b'<envelope>', b'<raw rfc822 bytes>'), b')']); UID STORE -> (typ, [b'...']).
    """

    # Class-level registry so a test can inspect a connection after the sensor closes it.
    instances = []

    def __init__(self, host, port, *, messages=None, uidvalidity="1111"):
        self.host = host
        self.port = port
        self.messages = messages if messages is not None else dict(_DEFAULT_MESSAGES)
        self.uidvalidity = uidvalidity
        self.untagged_responses = {}
        self.marked_read = set()
        self.logged_in = False
        self.closed = False
        self.logged_out = False
        FakeImapConnection.instances.append(self)

    def login(self, user, password):
        self.logged_in = True
        return ("OK", [b"LOGIN completed"])

    def select(self, mailbox):
        self.mailbox = mailbox
        self.untagged_responses["UIDVALIDITY"] = [self.uidvalidity.encode()]
        return ("OK", [str(len(self.messages)).encode()])

    def uid(self, command, *args):
        command = command.lower()
        if command == "search":
            uids = sorted(self.messages.keys())
            return ("OK", [" ".join(str(u) for u in uids).encode()])
        if command == "fetch":
            uid = int(args[0])
            raw = self.messages.get(uid)
            if raw is None:
                return ("NO", [None])
            envelope = f"1 (UID {uid} RFC822 {{{len(raw)}}}".encode()
            return ("OK", [(envelope, raw), b")"])
        if command == "store":
            uid = int(args[0])
            if "\\Seen" in args:
                self.marked_read.add(uid)
            return ("OK", [f"1 (UID {uid} FLAGS (\\Seen))".encode()])
        raise AssertionError(f"unexpected uid command {command!r}")

    def close(self):
        self.closed = True

    def logout(self):
        self.logged_out = True
        return ("BYE", [b"logging out"])


_DEFAULT_MESSAGES = {
    101: _raw_message("Invoice #42", "billing@vendor.example.com", 101),
    102: _raw_message("lunch tomorrow?", "friend@personal.example.com", 102),
}


def _sensor(mod, monkeypatch, env, messages=None, uidvalidity="1111", **attrs):
    monkeypatch.setenv("TEST_IMAP_USER", env.get("user", "bot@example.com"))
    monkeypatch.setenv("TEST_IMAP_PASS", env.get("password", "secret"))

    def fake_conn_cls(host, port):
        return FakeImapConnection(host, port, messages=messages, uidvalidity=uidvalidity)

    monkeypatch.setattr(mod.imaplib, "IMAP4_SSL", fake_conn_cls)
    component = mod.EmailInboxSensorComponent(
        sensor_name="inbox_watch",
        host="imap.example.com",
        username_env_var="TEST_IMAP_USER",
        password_env_var="TEST_IMAP_PASS",
        job_name="process_email_job",
        **attrs,
    )
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_new_matching_message_fires_run_request_and_advances_cursor(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {101: _raw_message("Invoice #42", "billing@vendor.example.com", 101)}
    sensor = _sensor(mod, monkeypatch, {}, messages=messages, subject_pattern=r"(?i)invoice")

    result = _tick(sensor, instance)

    assert len(result.run_requests) == 1
    rr = result.run_requests[0]
    assert rr.run_config["ops"]["config"]["config"]["uid"] == 101
    assert rr.run_config["ops"]["config"]["config"]["subject"] == "Invoice #42"
    import json
    cursor = json.loads(result.cursor)
    assert cursor["last_uid"] == 101
    assert cursor["uidvalidity"] == "1111"


def test_message_not_matching_subject_pattern_does_not_fire(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {102: _raw_message("lunch tomorrow?", "friend@personal.example.com", 102)}
    sensor = _sensor(mod, monkeypatch, {}, messages=messages, subject_pattern=r"(?i)invoice")

    result = _tick(sensor, instance)

    assert result.run_requests == []
    assert "No messages matched" in result.skip_reason.skip_message
    # the cursor still advances past uid 102 so it is never re-evaluated
    import json
    assert json.loads(result.cursor)["last_uid"] == 102


def test_message_not_matching_from_pattern_does_not_fire(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {101: _raw_message("Invoice #42", "billing@vendor.example.com", 101)}
    sensor = _sensor(mod, monkeypatch, {}, messages=messages, from_pattern=r"@other\.example\.com$")

    result = _tick(sensor, instance)

    assert result.run_requests == []


def test_cursor_persists_across_ticks_same_message_is_not_refired(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {101: _raw_message("Invoice #42", "billing@vendor.example.com", 101)}
    sensor = _sensor(mod, monkeypatch, {}, messages=messages)

    first = _tick(sensor, instance)
    assert len(first.run_requests) == 1

    # Re-poll the SAME mailbox state (the message is still there, e.g. mark_as_read=False)
    # with the cursor carried forward -- it must not fire again.
    again = _tick(sensor, instance, cursor=first.cursor)
    assert again.run_requests == []
    assert "No new messages" in again.skip_reason.skip_message

    # A brand-new message with a higher UID still fires.
    messages[103] = _raw_message("Invoice #43", "billing@vendor.example.com", 103)
    second = _tick(sensor, instance, cursor=first.cursor)
    assert len(second.run_requests) == 1
    assert second.run_requests[0].run_config["ops"]["config"]["config"]["uid"] == 103


def test_mark_as_read_issues_store_seen_only_for_fired_messages(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {
        101: _raw_message("Invoice #42", "billing@vendor.example.com", 101),
        102: _raw_message("lunch tomorrow?", "friend@personal.example.com", 102),
    }
    sensor = _sensor(mod, monkeypatch, {}, messages=dict(messages), subject_pattern=r"(?i)invoice", mark_as_read=True)

    _tick(sensor, instance)

    conn = FakeImapConnection.instances[-1]
    assert conn.marked_read == {101}  # only the matching, fired message
    assert 102 not in conn.marked_read


def test_mark_as_read_false_issues_no_store_command(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {101: _raw_message("Invoice #42", "billing@vendor.example.com", 101)}
    sensor = _sensor(mod, monkeypatch, {}, messages=messages, mark_as_read=False)

    _tick(sensor, instance)

    conn = FakeImapConnection.instances[-1]
    assert conn.marked_read == set()


def test_uidvalidity_change_resets_cursor_instead_of_misreading_stale_uids(mod, instance, monkeypatch):
    FakeImapConnection.instances.clear()
    messages = {5: _raw_message("Invoice #new", "billing@vendor.example.com", 5)}
    # Cursor from a PRIOR mailbox incarnation claims uid 101 was already seen under a
    # different UIDVALIDITY -- the new mailbox's uid 5 must still fire since the old
    # last_uid no longer applies.
    import json
    stale_cursor = json.dumps({"uidvalidity": "1111", "last_uid": 101})

    sensor = _sensor(mod, monkeypatch, {}, messages=messages, uidvalidity="2222")
    result = _tick(sensor, instance, cursor=stale_cursor)

    assert len(result.run_requests) == 1
    assert result.run_requests[0].run_config["ops"]["config"]["config"]["uid"] == 5


def test_credentials_missing_skips_without_connecting(mod, instance, monkeypatch):
    monkeypatch.delenv("TEST_IMAP_USER_MISSING", raising=False)
    component = mod.EmailInboxSensorComponent(
        sensor_name="inbox_watch",
        host="imap.example.com",
        username_env_var="TEST_IMAP_USER_MISSING",
        password_env_var="TEST_IMAP_PASS_MISSING",
        job_name="process_email_job",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    result = _tick(sensor, instance)
    assert "credentials missing" in result.skip_reason.skip_message
