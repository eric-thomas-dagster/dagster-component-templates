"""Per-incident partitions and tags (opt-in) for PagerDutyIncidentSensorComponent."""
import importlib.util
import pathlib

from dagster import AssetKey

_spec = importlib.util.spec_from_file_location(
    "pd_sensor_component", pathlib.Path(__file__).resolve().parents[1] / "component.py"
)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

INCIDENTS = [
    {
        "id": "PABC123", "incident_number": 42, "title": "API latency high", "status": "triggered",
        "urgency": "high", "html_url": "https://acme.pagerduty.com/incidents/PABC123",
        "service": {"summary": "checkout-api"}, "created_at": "2026-12-16T10:00:00Z",
    },
    {"id": "PDEF456", "status": "triggered", "urgency": "low", "service": None, "created_at": "2026-12-16T10:05:00Z"},
]
TARGETS = [AssetKey("incident_triage")]


def test_default_is_unchanged():
    res = mod._build_result(INCIDENTS, TARGETS, None, False)
    assert [r.run_key for r in res.run_requests] == ["PABC123", "PDEF456"]
    assert all(r.partition_key is None for r in res.run_requests)
    assert not res.dynamic_partitions_requests
    assert res.run_requests[0].tags == {"status": "triggered", "urgency": "high", "service": "checkout-api"}
    assert res.run_requests[1].tags["service"] == ""


def test_dynamic_partitions():
    res = mod._build_result(INCIDENTS, TARGETS, "incident_ids", False)
    assert [r.partition_key for r in res.run_requests] == ["PABC123", "PDEF456"]
    (req,) = res.dynamic_partitions_requests
    assert req.partitions_def_name == "incident_ids"
    assert list(req.partition_keys) == ["PABC123", "PDEF456"]


def test_incident_tags():
    res = mod._build_result(INCIDENTS, TARGETS, None, True)
    t = res.run_requests[0].tags
    assert t["pagerduty/incident_id"] == "PABC123"
    assert t["pagerduty/incident_number"] == "42"
    assert t["pagerduty/summary"] == "API latency high"
    assert t["pagerduty/url"].endswith("/PABC123")
    assert t["pagerduty/service"] == "checkout-api"
    # missing fields become empty strings, never None (Dagster tags must be strings)
    t2 = res.run_requests[1].tags
    assert t2["pagerduty/incident_number"] == "" and t2["pagerduty/summary"] == ""
    assert all(isinstance(v, str) for v in t2.values())


def test_component_accepts_new_fields_and_builds():
    comp = mod.PagerDutyIncidentSensorComponent(
        sensor_name="s", asset_keys=["incident_triage"], dynamic_partitions_name="incident_ids", incident_tags=True
    )
    assert comp.dynamic_partitions_name == "incident_ids" and comp.incident_tags is True
    defs = comp.build_defs(None)
    assert [s.name for s in defs.sensors] == ["s"]
