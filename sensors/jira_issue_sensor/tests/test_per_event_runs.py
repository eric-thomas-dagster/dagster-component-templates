"""Per-event mode (per_event_runs + event_payload_target): one RunRequest per issue carrying the issue
itself. `requests.get` is faked with Jira's /rest/api/3/search/jql response shape; the sensor runs for
real. Also pins that the default config's output is unchanged."""
import importlib.util
import json
import pathlib
import sys
import types

import dagster as dg
import pytest


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("jira_issue_sensor_component_per_event", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ISSUES = [
    {"key": "OPS-7", "id": "10007", "fields": {"summary": "Orders ingest stuck", "description": "since 9am. " * 30,
                                               "updated": "2026-12-15T10:05:12.000+0000",
                                               "status": {"name": "Open"}, "priority": {"name": "High"}}},
    {"key": "OPS-8", "id": "10008", "fields": {"summary": "Disk full", "description": "x \"quoted\" " * 40,
                                               "updated": "2026-12-15T10:07:40.000+0000",
                                               "status": {"name": "Open"}, "priority": None}},
]


class _Resp:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


@pytest.fixture(autouse=True)
def fake_jira(monkeypatch):
    def fake_get(url, params=None, auth=None, timeout=None):
        return _Resp({"issues": json.loads(json.dumps(ISSUES)), "isLast": True})

    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(get=fake_get))
    monkeypatch.setenv("JIRA_API_TOKEN", "t")


def _run(**kw):
    attrs = {"sensor_name": "jira", "asset_keys": ["agent"], "base_url": "https://acme.atlassian.net",
                 "email": "bot@acme.com", "jql": "project = OPS"}
    attrs.update(kw)
    sensor_def = _load().JiraIssueSensorComponent(**attrs).build_defs(None).sensors[0]
    return sensor_def(dg.build_sensor_context())


def test_default_config_output_is_unchanged():
    out = _run()
    assert [r.run_key for r in out.run_requests] == ["OPS-7:2026-12-15T10:05:12.000+0000",
                                                      "OPS-8:2026-12-15T10:07:40.000+0000"]
    r7 = out.run_requests[0]
    assert r7.tags == {"status": "Open", "priority": "High", "jira/issue_key": "OPS-7",
                       "jira/url": "https://acme.atlassian.net/browse/OPS-7", "jira/summary": "Orders ingest stuck",
                       "jira/status": "Open", "jira/priority": "High"}
    assert r7.partition_key is None
    assert r7.run_config == {}
    assert not out.dynamic_partitions_requests


def test_tag_target_puts_the_whole_issue_in_agentic_input():
    out = _run(per_event_runs=True, event_payload_target=["tag"])
    assert len(out.run_requests) == 2
    r7 = out.run_requests[0]
    assert json.loads(r7.tags["agentic/input"]) == ISSUES[0]
    assert r7.tags["jira/issue_key"] == "OPS-7"
    assert r7.tags["jira/updated"] == "2026-12-15T10:05:12.000+0000"
    assert r7.run_key == "OPS-7:2026-12-15T10:05:12.000+0000"  # retrigger_on_update unset keeps Jira's default


def test_payload_fields_keep_only_the_listed_paths():
    out = _run(per_event_runs=True, event_payload_target=["tag"], payload_fields=["key", "fields.summary", "fields.nope"])
    assert json.loads(out.run_requests[0].tags["agentic/input"]) == {"key": "OPS-7", "fields": {"summary": "Orders ingest stuck"}}


def test_oversized_payload_becomes_a_valid_envelope_with_a_pointer():
    out = _run(per_event_runs=True, event_payload_target=["tag"], max_payload_tag_chars=256)
    for r in out.run_requests:
        value = r.tags["agentic/input"]
        assert len(value) <= 256
        env = json.loads(value)
        assert env["truncated"] is True
        assert env["full_event_at"] == f"https://acme.atlassian.net/rest/api/3/issue/{r.tags['jira/issue_key']}"
        assert env["event_id"] == r.tags["jira/issue_key"]
        assert env["original_chars"] > 256


def test_dynamic_partition_target_adds_and_requests_the_issue_partition():
    out = _run(per_event_runs=True, event_payload_target=["dynamic_partition"], dynamic_partition_name="jira_issues")
    assert [r.partition_key for r in out.run_requests] == ["OPS-7", "OPS-8"]
    [add] = out.dynamic_partitions_requests
    assert add.partitions_def_name == "jira_issues"
    assert list(add.partition_keys) == ["OPS-7", "OPS-8"]
    assert "agentic/input" not in out.run_requests[0].tags


def test_run_config_target_and_custom_tag():
    out = _run(per_event_runs=True, event_payload_target=["run_config", "tag"], event_payload_op="triage",
               event_payload_tag="my/event")
    r7 = out.run_requests[0]
    assert r7.run_config == {"ops": {"triage": {"config": {"event_id": "OPS-7", "event": ISSUES[0]}}}}
    assert json.loads(r7.tags["my/event"])["key"] == "OPS-7"
    assert "agentic/input" not in r7.tags


def test_retrigger_on_update_false_keys_runs_by_issue_only():
    out = _run(per_event_runs=True, retrigger_on_update=False)
    assert [r.run_key for r in out.run_requests] == ["OPS-7", "OPS-8"]


@pytest.mark.parametrize("kw, match", [
    ({"event_payload_target": ["tag"]}, "per_event_runs"),
    ({"per_event_runs": True, "event_payload_target": ["run_config"]}, "event_payload_op"),
    ({"per_event_runs": True, "event_payload_target": ["dynamic_partition"]}, "dynamic_partition_name"),
    ({"per_event_runs": True, "max_payload_tag_chars": 10}, "max_payload_tag_chars"),
])
def test_misconfiguration_fails_at_load(kw, match):
    with pytest.raises(ValueError, match=match):
        _run(**kw)
