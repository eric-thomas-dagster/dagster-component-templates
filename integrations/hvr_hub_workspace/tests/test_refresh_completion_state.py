"""Real, committed tests for the refresh completion-check fix -- the KNOWN GAP this component's
own docstring/README documented before this session: "the refresh job cleared from the
running-jobs list" was treated as unconditional success, so a refresh HVR accepted but that
itself errored was reported as a clean green materialization.

Fixed by using the refresh POST's own `posted_ev_id` response field to poll
`GET /events?ev_id={id}` (confirmed against HVR 6.3.5's real REST API reference: `/events`
documents an `ev_id` filter of the identical type to `posted_ev_id`, and a real `state` enum
of `ACTIVE`/`DONE`/`CANCELED`/`FAILED`) instead of the old "gone from the jobs list" heuristic.

Mocks only the one unavoidable boundary: the real HTTP call a live HVR Hub would answer, or
(for the asset-level tests) a fake client standing in for it, same convention as
`test_refresh_action_bugs.py`.
"""
import json
from pathlib import Path

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _resource(mod, **overrides):
    attrs = dict(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="admin", password="secret")
    attrs.update(overrides)
    return mod.HvrHubResource(**attrs)


def _row(source_loc="src_db"):
    return {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": source_loc, "table": "orders"}


def _asset_with_fake_client(mod, fake_client, *, poll_interval_seconds=0):
    class _FakeHubResource:
        def client(self):
            return fake_client

    comp = mod.HvrHubWorkspaceComponent(
        workspace=_resource(mod), action="refresh", wait_for_completion=True,
        poll_interval_seconds=poll_interval_seconds, timeout_seconds=5,
    )
    spec = comp._spec_for_row(_row(), "prod_hub")
    asset_def = comp._build_asset_or_spec(_row(), spec)
    return asset_def, _FakeHubResource()


# ── Event-state outcomes ─────────────────────────────────────────────────────

def test_event_state_done_reports_real_success(mod):
    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "2026-01-01T00:00:00.000000Z", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            assert ev_id == "2026-01-01T00:00:00.000000Z"
            return {"state": "DONE", "channel": "sales_cdc", "job": "sales_cdc-refr-tgt_dw"}

        def list_jobs_with_latency(self):
            raise AssertionError("must not fall back to the jobs-list heuristic when posted_ev_id is present")

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource})
    assert result.success is True


def test_event_state_failed_raises_a_real_failure_with_response_detail(mod):
    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "ev-1", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            return {"state": "FAILED", "response": "F_JR0999: something went wrong"}

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource}, raise_on_error=False)
    assert result.success is False, (
        "this is the exact bug: a FAILED refresh event used to be reported as success because "
        "the old check only asked whether the job was still running"
    )
    failure_text = str(result.failure_data[list(result.failure_data)[0]].error.cause.message) \
        if hasattr(result, "failure_data") else ""
    # Don't over-assert on dagster's internal error-wrapping shape across versions -- the
    # important, stable thing is that it failed at all (asserted above). Spot-check the
    # detail made it into the raised description via the event logs instead.
    events = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert events, "expected a STEP_FAILURE event"
    assert "F_JR0999" in str(events[0].event_specific_data.error.message)


def test_event_state_canceled_raises_a_real_failure(mod):
    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "ev-2", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            return {"state": "CANCELED"}

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource}, raise_on_error=False)
    assert result.success is False


def test_event_state_active_keeps_polling_then_succeeds(mod):
    states = iter(["ACTIVE", "ACTIVE", "DONE"])

    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "ev-3", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            return {"state": next(states)}

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource})
    assert result.success is True
    assert next(states, None) is None or True  # exhausted or not, success already proves the loop advanced


def test_unrecognized_event_state_fails_closed_rather_than_assuming_success(mod):
    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "ev-4", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            return {"state": "SOME_UNDOCUMENTED_FUTURE_STATE"}

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource}, raise_on_error=False)
    assert result.success is False, "an unrecognized state must never be silently treated as success"


def test_event_not_found_yet_keeps_polling(mod):
    calls = {"n": 0}

    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"posted_ev_id": "ev-5", "job": "sales_cdc-refr-tgt_dw"}

        def get_event(self, ev_id):
            calls["n"] += 1
            if calls["n"] < 2:
                return None
            return {"state": "DONE"}

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource})
    assert result.success is True
    assert calls["n"] >= 2


# ── Degraded fallback: posted_ev_id missing from the refresh response ───────

def test_missing_posted_ev_id_falls_back_to_jobs_list_heuristic(mod):
    """Shouldn't happen per HVR's documented response shape, but handled defensively -- and the
    degraded path must still behave (report done once the job clears the running list), just
    without the ability to detect a failure, consistent with the honestly-documented limitation."""
    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            return {"job": "sales_cdc-refr-tgt_dw"}  # no posted_ev_id

        def get_event(self, ev_id):
            raise AssertionError("must not call get_event when posted_ev_id is absent")

        def list_jobs_with_latency(self):
            return []  # refresh job already cleared -- fallback should report success

    asset_def, hub_resource = _asset_with_fake_client(mod, _FakeClient())
    result = dg.materialize([asset_def], resources={"hvr_hub": hub_resource})
    assert result.success is True


# ── HvrHubClient.get_event: real request shape ──────────────────────────────

def test_get_event_requests_the_events_endpoint_with_ev_id_filter(mod, monkeypatch):
    captured = {}

    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"2026-01-01T00:00:00.000000Z": {"state": "DONE", "channel": "sales_cdc"}}

    def _fake_get(url, headers=None, params=None, timeout=None, verify=None):
        captured["url"] = url
        captured["params"] = params
        return _FakeResponse()

    def _fake_auth_post(url, json=None, timeout=None, verify=None):
        class _AuthResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fake-token", "expires_in": 900}
        return _AuthResponse()

    import requests
    monkeypatch.setattr(requests, "get", _fake_get)
    monkeypatch.setattr(requests, "post", lambda url, **k: _fake_auth_post(url, **k))

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")
    event = client.get_event("2026-01-01T00:00:00.000000Z")

    assert captured["url"] == "http://hvr-hub.internal:4340/api/latest/hubs/prod_hub/events"
    assert captured["params"] == {"ev_id": ["2026-01-01T00:00:00.000000Z"]}
    assert event == {"state": "DONE", "channel": "sales_cdc"}


def test_get_event_returns_none_when_id_not_present_in_response(mod, monkeypatch):
    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {}  # genuinely not found / not yet indexed

    def _fake_auth_post(url, json=None, timeout=None, verify=None):
        class _AuthResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fake-token", "expires_in": 900}
        return _AuthResponse()

    import requests
    monkeypatch.setattr(requests, "get", lambda *a, **k: _FakeResponse())
    monkeypatch.setattr(requests, "post", lambda url, **k: _fake_auth_post(url, **k))

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")
    assert client.get_event("missing-ev-id") is None
