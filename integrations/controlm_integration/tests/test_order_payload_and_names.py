"""CM1-CM4: odate as YYYYMMDD (odate_format), ctm_server separate from host, partition_type:
none / partition_end_offset, name_prefix, verify_ssl / ca_bundle_path, demo_mode default."""
import datetime

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()
C = mod.ControlMIntegrationComponent

JOB = {"job_name": "EOD_BATCH", "asset_name": "eod_batch", "folder": "DAILY", "host": "agent-01"}


class _Resp:
    def __init__(self, data, text=""):
        self._data, self.text, self.ok = data, text, True

    def json(self):
        return self._data

    def raise_for_status(self):
        return None


@pytest.fixture
def fake_api(monkeypatch):
    calls = []

    def post(url, json=None, headers=None, verify=None, timeout=None):
        calls.append(("POST", url, json, verify))
        if url.endswith("/session/login"):
            return _Resp({"token": "t"})
        if url.endswith("/run/order"):
            return _Resp({"runId": "R1"})
        return _Resp({})

    def get(url, params=None, headers=None, verify=None, timeout=None):
        calls.append(("GET", url, params, verify))
        return _Resp({"statuses": [{"jobId": "R1", "status": "Ended OK"}]})

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setenv("CONTROLM_USER", "u")
    monkeypatch.setenv("CONTROLM_PASSWORD", "p")
    return calls


def _order(calls):
    (order,) = [c for c in calls if c[1].endswith("/run/order")]
    return order


def _asset(defs):
    return [a for a in defs.assets if isinstance(a, dg.AssetsDefinition)][0]


def test_odate_is_yyyymmdd_and_ctm_server_is_separate(fake_api):
    defs = C(jobs=[JOB], ctm_server="ctm-prod", endpoint="https://ctm.example/api").build_defs(None)
    assert dg.materialize([_asset(defs)], partition_key="2026-03-01").success
    _, _, payload, verify = _order(fake_api)
    assert payload["odate"] == "20260301"
    assert payload["ctm"] == "ctm-prod"
    assert verify is True  # TLS verified by default
    md = _asset(defs).metadata_by_key[dg.AssetKey("eod_batch")]
    assert md["controlm_host"] == "agent-01" and md["controlm_server"] == "ctm-prod"


def test_per_job_ctm_server_and_legacy_host_fallback(fake_api):
    defs = C(jobs=[{**JOB, "ctm_server": "ctm-job"}], ctm_server="ctm-prod").build_defs(None)
    dg.materialize([_asset(defs)], partition_key="2026-03-01")
    assert _order(fake_api)[2]["ctm"] == "ctm-job"
    fake_api.clear()
    defs = C(jobs=[JOB]).build_defs(None)
    dg.materialize([_asset(defs)], partition_key="2026-03-01")
    assert _order(fake_api)[2]["ctm"] == "agent-01"


def test_odate_format_and_ca_bundle(fake_api, tmp_path):
    ca = tmp_path / "ca.pem"
    ca.write_text("x", encoding="utf-8")
    defs = C(jobs=[JOB], odate_format="%Y-%m-%d", ca_bundle_path=str(ca)).build_defs(None)
    dg.materialize([_asset(defs)], partition_key="2026-03-01")
    _, _, payload, verify = _order(fake_api)
    assert payload["odate"] == "2026-03-01"
    assert verify == str(ca)
    assert all(c[3] == str(ca) for c in fake_api)


def test_verify_ssl_false(fake_api):
    defs = C(jobs=[JOB], verify_ssl=False).build_defs(None)
    dg.materialize([_asset(defs)], partition_key="2026-03-01")
    assert all(c[3] is False for c in fake_api)


def test_partition_type_none_orders_with_the_runs_logical_date(fake_api):
    defs = C(jobs=[JOB], partition_type="none").build_defs(None)
    a = _asset(defs)
    assert a.partitions_def is None
    dg.materialize([a], tags={"logical_date": "2026-03-16T06:00:00+00:00"})
    assert _order(fake_api)[2]["odate"] == "20260316"
    fake_api.clear()
    dg.materialize([a])  # manual run, no logical date: today
    assert _order(fake_api)[2]["odate"] == datetime.date.today().strftime("%Y%m%d")


def test_partition_end_offset_includes_today():
    defs = C(jobs=[JOB], partition_end_offset=1, partition_start_date="2026-01-01").build_defs(None)
    pd = _asset(defs).partitions_def
    assert pd.end_offset == 1


def test_bad_partition_type():
    with pytest.raises(ValueError, match="partition_type"):
        C(jobs=[JOB], partition_type="weekly").build_defs(None)


def test_name_prefix_lets_two_instances_share_a_code_location():
    a = C(jobs=[JOB], name_prefix="fin_").build_defs(None)
    b = C(jobs=[{**JOB, "asset_name": "other"}], name_prefix="ops_").build_defs(None)
    merged = dg.Definitions.merge(a, b)
    repo = merged.get_repository_def()
    names = {j.name for j in repo.get_all_jobs()}
    assert {"fin_controlm_restart_job", "ops_controlm_restart_job"} <= names
    assert {s.name for s in merged.sensors} >= {"fin_controlm_inbound_trigger", "ops_controlm_inbound_trigger"}
    assert "fin_controlm_reconciliation_schedule" in {s.name for s in merged.schedules}


def test_default_names_unchanged_without_prefix():
    defs = C(jobs=[JOB]).build_defs(None)
    assert "controlm_external_execution_monitor" in {s.name for s in defs.sensors}


def test_demo_mode_defaults_to_false():
    assert C(jobs=[JOB]).demo_mode is False
