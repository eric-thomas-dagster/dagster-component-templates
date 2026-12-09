"""AnomaloCheckComponent: real dg.materialize()/multi_asset_check execution throughout --
only the actual HTTP calls to Anomalo's REST API are mocked (the one unavoidable network
call), never the dispatch/polling/result-mapping logic."""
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
        table_name="warehouse.orders",
        check_ids=["111", "222"],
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


def test_triggers_run_with_correct_payload_and_auth_header(monkeypatch):
    captured = {}

    def fake_post(url, headers=None, json=None, timeout=None):
        captured["url"] = url
        captured["headers"] = headers
        captured["json"] = json
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            return _FakeResponse({"status": "complete"})
        return _FakeResponse({"results": [
            {"check_id": "111", "passed": True},
            {"check_id": "222", "passed": True},
        ]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)

    comp = _component()
    _materialize(comp)

    assert captured["url"] == "https://test.anomalo.com/api/public/v1/checks/run"
    assert captured["headers"]["Authorization"] == "Bearer secret-token"
    assert captured["json"] == {"table_name": "warehouse.orders", "check_ids": ["111", "222"]}


def test_polling_detects_in_progress_then_complete(monkeypatch):
    calls = {"n": 0}

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            calls["n"] += 1
            if calls["n"] < 3:
                return _FakeResponse({"status": "running"})
            return _FakeResponse({"status": "complete"})
        return _FakeResponse({"results": [
            {"check_id": "111", "passed": True},
            {"check_id": "222", "passed": True},
        ]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(poll_interval_seconds=0.01)
    result = _materialize(comp)

    assert calls["n"] == 3
    evals = _evals_by_check_id(result)
    assert evals["anomalo_check_111"].passed
    assert evals["anomalo_check_222"].passed


def test_polling_detects_failed_run(monkeypatch):
    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            return _FakeResponse({"status": "failed"})
        return _FakeResponse({"results": [
            {"check_id": "111", "passed": False},
            {"check_id": "222", "passed": True},
        ]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component()
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert evals["anomalo_check_222"].passed


def test_one_asset_check_result_per_check_id_not_one_aggregate(monkeypatch):
    """The core design point: 3 check_ids -> 3 independent AssetCheckResults, so one bad
    check doesn't mask the others."""
    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            return _FakeResponse({"status": "complete"})
        return _FakeResponse({"results": [
            {"check_id": "111", "passed": True},
            {"check_id": "222", "passed": False},
            {"check_id": "333", "passed": True},
        ]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(check_ids=["111", "222", "333"])
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert len(evals) == 3
    assert evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed
    assert evals["anomalo_check_333"].passed


def test_must_pass_false_makes_checks_non_blocking(monkeypatch):
    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            return _FakeResponse({"status": "complete"})
        return _FakeResponse({"results": [{"check_id": "111", "passed": False}]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)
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
    def fake_post(url, headers=None, json=None, timeout=None):
        raise RuntimeError("connection refused")

    monkeypatch.setattr(mod.requests, "post", fake_post)

    comp = _component()
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed


def test_missing_result_for_a_check_id_is_a_failure_not_silently_skipped(monkeypatch):
    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        if url.endswith("/check_runs/run-1"):
            return _FakeResponse({"status": "complete"})
        return _FakeResponse({"results": [{"check_id": "111", "passed": True}]})

    monkeypatch.setattr(mod.requests, "post", fake_post)
    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    comp = _component(check_ids=["111", "222"])
    result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed


def test_timeout_reports_failed_checks_not_a_hang():
    comp = _component(poll_interval_seconds=0.001, timeout_seconds=0)

    def fake_post(url, headers=None, json=None, timeout=None):
        return _FakeResponse({"run_id": "run-1"})

    def fake_get(url, headers=None, timeout=None):
        return _FakeResponse({"status": "running"})

    import unittest.mock as mock
    with mock.patch.object(mod.requests, "post", fake_post), mock.patch.object(mod.requests, "get", fake_get):
        result = _materialize(comp)
    evals = _evals_by_check_id(result)
    assert not evals["anomalo_check_111"].passed
    assert not evals["anomalo_check_222"].passed
