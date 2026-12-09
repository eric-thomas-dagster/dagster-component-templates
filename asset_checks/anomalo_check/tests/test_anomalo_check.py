"""AnomaloCheckComponent: real dg.materialize()/multi_asset_check execution throughout --
only the actual HTTP calls to Anomalo's REST API are mocked (the one unavoidable network
call), never the dispatch/polling/result-mapping logic.

The request/response shapes asserted here are the REAL, confirmed `anomalo` Python client
contract (read directly from the official package's client.py -- GET .../get_table_information
to resolve table_id, POST .../run_checks with table_id+interval_id+check_ids returning
run_checks_job_id, GET .../get_run_result for both polling (each check_run's own
results_pending) and final results (each check_run's results.success) -- the same client
Anomalo's own official Airflow provider delegates all HTTP work to), not a best-effort guess."""
import os

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
AnomaloCheckComponent = mod.AnomaloCheckComponent


def _materialize(comp):
    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    defs = comp.build_defs(None)
    return dg.materialize([orders, *(defs.asset_checks or [])], raise_on_error=False)


def _evals_by_check_id(result):
    return {e.check_name: e for e in result.get_asset_check_evaluations()}


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("ANOMALO_TEST_HOST", "https://test.anomalo.com")
    monkeypatch.setenv("ANOMALO_TEST_TOKEN", "secret-token")


def _component(**overrides):
    kwargs = dict(
        asset_key="warehouse/orders",
        instance_host_env_var="ANOMALO_TEST_HOST",
        api_token_env_var="ANOMALO_TEST_TOKEN",
        table_name="warehouse.public.orders",
        check_ids=["111", "222"],
        run_date="2026-01-01",
    )
    kwargs.update(overrides)
    return AnomaloCheckComponent(**kwargs)


class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


def _check_run(check_id, success, pending=False):
    return {"check_id": check_id, "results_pending": pending, "results": {"success": success}}


def test_table_resolution_then_trigger_with_correct_payload_and_auth_header(monkeypatch):
    captured = {"get": [], "post": []}

    def fake_get(url, headers=None, params=None, timeout=None):
        captured["get"].append({"url": url, "headers": headers, "params": params})
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", True), _check_run("222", True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        captured["post"].append({"url": url, "headers": headers, "json": json})
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)

    comp = _component()
    _materialize(comp)

    table_call = captured["get"][0]
    assert table_call["url"] == "https://test.anomalo.com/api/public/v1/get_table_information"
    assert table_call["params"] == {"table_name": "warehouse.public.orders"}
    assert table_call["headers"]["X-Anomalo-Token"] == "secret-token"
    assert "Authorization" not in table_call["headers"]

    trigger_call = captured["post"][0]
    assert trigger_call["url"] == "https://test.anomalo.com/api/public/v1/run_checks"
    assert trigger_call["json"]["table_id"] == 42
    assert trigger_call["json"]["interval_id"] == "2026-01-01"
    assert trigger_call["json"]["check_ids"] == [111, 222]


def test_unqualified_table_name_fails_fast_without_an_http_call(monkeypatch):
    called = {"n": 0}
    monkeypatch.setattr(mod.requests, "get", lambda *a, **k: called.__setitem__("n", called["n"] + 1))
    monkeypatch.setattr(mod.requests, "post", lambda *a, **k: called.__setitem__("n", called["n"] + 1))

    comp = _component(table_name="warehouse.orders")  # only 1 dot
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert "fully qualified" in evals["anomalo_check_111"].metadata["error"].text
    assert called["n"] == 0


def test_polling_detects_in_progress_then_complete(monkeypatch):
    calls = {"n": 0}

    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        calls["n"] += 1
        pending = calls["n"] < 3
        return _FakeResponse({"check_runs": [_check_run("111", True, pending), _check_run("222", True, pending)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(poll_interval_seconds=0.01)
    result = _materialize(comp)

    assert calls["n"] == 3
    evals = _evals_by_check_id(result)
    assert evals["anomalo_check_111"].passed
    assert evals["anomalo_check_222"].passed


def test_polling_reports_the_real_per_check_success_field(monkeypatch):
    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", False), _check_run("222", True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component()
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert evals["anomalo_check_222"].passed


def test_one_asset_check_result_per_check_id_not_one_aggregate(monkeypatch):
    """The core design point: 3 check_ids -> 3 independent AssetCheckResults, so one bad
    check doesn't mask the others."""
    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", True), _check_run("222", False), _check_run("333", True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(check_ids=["111", "222", "333"])
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert len(evals) == 3
    assert evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed
    assert evals["anomalo_check_333"].passed


def test_must_pass_false_makes_checks_non_blocking(monkeypatch):
    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", False)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(check_ids=["111"], must_pass=False)
    defs = comp.build_defs(None)
    specs = list(defs.asset_checks[0].check_specs)
    assert specs[0].blocking is False

    comp_blocking = _component(check_ids=["111"], must_pass=True)
    defs_blocking = comp_blocking.build_defs(None)
    specs_blocking = list(defs_blocking.asset_checks[0].check_specs)
    assert specs_blocking[0].blocking is True


def test_trigger_failure_reports_a_failed_check_not_a_crashed_step(monkeypatch):
    def fake_get(url, headers=None, params=None, timeout=None):
        return _FakeResponse({"id": 42})

    def fake_post(url, headers=None, json=None, timeout=None):
        raise RuntimeError("connection refused")

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)

    comp = _component()
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed


def test_missing_check_run_for_a_check_id_is_a_failure_not_silently_skipped(monkeypatch):
    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(check_ids=["111", "222"])
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed


def test_timeout_reports_failed_checks_not_a_hang():
    comp = _component(poll_interval_seconds=0.001, timeout_seconds=0)

    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", True, pending=True), _check_run("222", True, pending=True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_checks_job_id": "job-1"})

    import unittest.mock as mock
    with mock.patch.object(mod.requests, "get", fake_get), mock.patch.object(mod.requests, "post", fake_post):
        result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed


def test_run_date_defaults_to_yesterday_when_unset(monkeypatch):
    from datetime import datetime, timedelta, timezone

    captured = {}

    def fake_get(url, headers=None, params=None, timeout=None):
        if url.endswith("/get_table_information"):
            return _FakeResponse({"id": 42})
        return _FakeResponse({"check_runs": [_check_run("111", True)]})

    def fake_post(url, headers=None, json=None, timeout=None):
        captured["interval_id"] = json["interval_id"]
        return _FakeResponse({"run_checks_job_id": "job-1"})

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.requests, "post", fake_post)

    comp = _component(check_ids=["111"], run_date=None)
    _materialize(comp)

    expected = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    assert captured["interval_id"] == expected
