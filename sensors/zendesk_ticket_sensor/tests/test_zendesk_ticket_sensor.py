"""ZendeskTicketSensorComponent against a faked `requests.get` (same response shape as Zendesk's
/api/v2/incremental/tickets.json). Pins the default output, then the per-event mode: one RunRequest
per ticket carrying the ticket id and the ticket itself."""
import importlib.util
import json
import pathlib
import sys
import types

import dagster as dg
import pytest


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("zendesk_ticket_sensor_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


TICKETS = [
    {"id": 101, "subject": "Refund not received", "description": "I was charged twice. " * 20, "status": "new",
     "priority": "high", "updated_at": "2026-12-15T10:05:12Z", "requester_id": 9},
    {"id": 102, "subject": "Login fails", "description": "SSO loop", "status": "open",
     "priority": None, "updated_at": "2026-12-15T10:07:40Z", "requester_id": 10},
    {"id": 103, "subject": "Closed one", "description": "-", "status": "closed",
     "priority": "low", "updated_at": "2026-12-15T10:08:00Z", "requester_id": 11},
]


class _Resp:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


@pytest.fixture(autouse=True)
def calls(monkeypatch):
    seen = []

    def fake_get(url, params=None, auth=None, timeout=None):
        seen.append({"url": url, "params": params, "auth": auth})
        return _Resp({"tickets": json.loads(json.dumps(TICKETS)), "end_time": 1765793280})

    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(get=fake_get))
    monkeypatch.setenv("ZENDESK_API_TOKEN", "t")
    return seen


def _run(cursor=None, **kw):
    attrs = {"sensor_name": "zd", "asset_keys": ["agent"], "subdomain": "acme", "email": "bot@acme.com",
                 "statuses": ["new", "open"]}
    attrs.update(kw)
    sensor_def = _load().ZendeskTicketSensorComponent(**attrs).build_defs(None).sensors[0]
    ctx = dg.build_sensor_context(cursor=cursor)
    return sensor_def(ctx), ctx


def test_default_config_output_is_unchanged(calls):
    out, ctx = _run()
    assert calls[0]["url"] == "https://acme.zendesk.com/api/v2/incremental/tickets.json"
    assert calls[0]["params"] == {"start_time": 0}
    assert calls[0]["auth"] == ("bot@acme.com/token", "t")
    assert [r.run_key for r in out.run_requests] == ["101", "102"]  # 'closed' filtered out
    assert [r.tags for r in out.run_requests] == [{"status": "new", "priority": "high"},
                                                  {"status": "open", "priority": "none"}]
    assert all(r.partition_key is None and r.run_config == {} for r in out.run_requests)
    assert not out.dynamic_partitions_requests
    assert ctx.cursor == "1765793280"


def test_per_event_runs_tag_the_ticket_and_carry_it_as_agentic_input():
    out, _ = _run(per_event_runs=True, event_payload_target=["tag"])
    assert len(out.run_requests) == 2
    r = out.run_requests[0]
    assert r.run_key == "101"
    assert r.tags["zendesk/ticket_id"] == "101"
    assert r.tags["zendesk/url"] == "https://acme.zendesk.com/agent/tickets/101"
    assert r.tags["zendesk/subject"] == "Refund not received"
    assert r.tags["zendesk/status"] == "new" and r.tags["zendesk/priority"] == "high"
    assert r.tags["zendesk/updated_at"] == "2026-12-15T10:05:12Z"
    assert r.tags["status"] == "new"  # the pre-existing tags stay
    assert json.loads(r.tags["agentic/input"]) == TICKETS[0]
    assert out.run_requests[1].tags["zendesk/priority"] == ""


def test_per_event_runs_without_a_target_tags_ids_only():
    out, _ = _run(per_event_runs=True)
    r = out.run_requests[0]
    assert r.tags["zendesk/ticket_id"] == "101"
    assert "agentic/input" not in r.tags and r.partition_key is None and r.run_config == {}


def test_retrigger_on_update_adds_updated_at_to_the_run_key():
    out, _ = _run(per_event_runs=True, retrigger_on_update=True)
    assert [r.run_key for r in out.run_requests] == ["101:2026-12-15T10:05:12Z", "102:2026-12-15T10:07:40Z"]


def test_dynamic_partition_and_run_config_targets():
    out, _ = _run(per_event_runs=True, event_payload_target=["dynamic_partition", "run_config"],
                  dynamic_partition_name="zendesk_tickets", event_payload_op="triage",
                  payload_fields=["id", "subject"])
    assert [r.partition_key for r in out.run_requests] == ["101", "102"]
    [add] = out.dynamic_partitions_requests
    assert add.partitions_def_name == "zendesk_tickets" and list(add.partition_keys) == ["101", "102"]
    assert out.run_requests[0].run_config == {
        "ops": {"triage": {"config": {"event_id": "101", "event": {"id": 101, "subject": "Refund not received"}}}}}


def test_oversized_ticket_is_truncated_to_an_envelope_pointing_at_the_ticket_api():
    out, _ = _run(per_event_runs=True, event_payload_target=["tag"], max_payload_tag_chars=300)
    env = json.loads(out.run_requests[0].tags["agentic/input"])
    assert len(out.run_requests[0].tags["agentic/input"]) <= 300
    assert env["truncated"] is True and env["event_id"] == "101"
    assert env["full_event_at"] == "https://acme.zendesk.com/api/v2/tickets/101.json"
    assert env["preview"].startswith('{"id":101')
    assert json.loads(out.run_requests[1].tags["agentic/input"]) == TICKETS[1]  # a small one is whole


def test_target_without_per_event_runs_fails_at_load():
    with pytest.raises(ValueError, match="per_event_runs"):
        _run(event_payload_target=["tag"])
