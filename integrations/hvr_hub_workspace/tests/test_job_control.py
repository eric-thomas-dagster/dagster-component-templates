"""Real, committed tests for `job_control` -- a new, opt-in capability added at a user's
request after they pointed out HVR's REST API documents a Job Interface for starting and
suspending Capture/Integrate jobs (the continuous CDC jobs), separate from `action: refresh`
(a one-time bulk resync). Confirmed verbatim against HVR 6.3.5's real REST API reference
before writing any code:

- `POST /jobs_start` / `POST /jobs_suspend` / `POST /jobs_unsuspend` each take a bulk
  `jobs` array of job-name strings -- there is no single-job endpoint.
- They require `exec_jobs` access on the hub, a DIFFERENT permission than
  `trigger_refresh`'s `exec_refresh`.
- The reference page documents no job-naming convention at all. The Capture job name used
  here (`{channel}-cap-{source_loc}`) is a best-effort guess mirroring the pre-existing
  `_integrate_job_name` convention (`{channel}-integ-{target_loc}`), already relied on
  elsewhere in this component for the observation sensor. If wrong for a real hub, HVR
  returns a documented 404 rather than silently doing nothing -- a safe failure mode.

Since Capture/Integrate are channel/location-level continuous jobs (not per-table like the
`action: refresh` assets), job_control emits ONE asset PER CHANNEL, grouping discovered rows
by channel to recover each channel's resolved source_loc + every target_loc.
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


def _state_file(tmp_path: Path, rows) -> Path:
    p = tmp_path / "state.json"
    p.write_text(json.dumps({"hub_name": "prod_hub", "rows": rows}), encoding="utf-8")
    return p


def _two_table_rows():
    return [
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders", "columns": []},
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "customers", "columns": []},
    ]


# ── Opt-in: unset job_control changes nothing ───────────────────────────────

def test_job_control_unset_emits_no_extra_asset(mod, tmp_path):
    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    keys = {a.key for a in defs.assets}
    assert dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"]) not in keys
    assert "hvr_hub" not in defs.resources


def test_invalid_job_control_value_raises_clearly(mod, tmp_path):
    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), job_control="pause")
    with pytest.raises(ValueError, match="job_control must be"):
        comp.build_defs_from_state(context=None, state_path=state_path)


# ── One asset per CHANNEL, not per table -- grouping ─────────────────────────

def test_job_control_emits_one_asset_per_channel_not_per_table(mod, tmp_path):
    """Real gap this closes: Capture/Integrate are channel/location-level jobs, so
    this must NOT repeat per table the way the pre-fix `action: refresh` bug did."""
    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="start")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)

    job_keys = [a.key for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]
    assert len(job_keys) == 1, "two tables in the same channel must produce exactly ONE job-control asset"
    assert "hvr_hub" in defs.resources


def test_job_control_groups_multiple_target_locs_under_one_channel_asset(mod, tmp_path):
    rows = [
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders", "columns": []},
        {"channel": "sales_cdc", "target_loc": "tgt_dw2", "source_loc": "src_db", "table": "orders", "columns": []},
    ]
    state_path = _state_file(tmp_path, rows)
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="start")

    calls = []

    class _FakeClient:
        def start_jobs(self, jobs, **kw):
            calls.append(jobs)
            return {}

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    (asset_def,) = [a for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]
    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()})
    assert result.success is True
    assert calls == [["sales_cdc-cap-src_db", "sales_cdc-integ-tgt_dw", "sales_cdc-integ-tgt_dw2"]], (
        "one Capture job + one Integrate job PER target_loc, all in a single bulk call"
    )


# ── start / suspend dispatch to the right client method ─────────────────────

def test_job_control_start_calls_start_jobs_with_resolved_names(mod, tmp_path):
    calls = []

    class _FakeClient:
        def start_jobs(self, jobs, **kw):
            calls.append(("start", jobs, kw))
            return {}

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="start")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    (asset_def,) = [a for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()})
    assert result.success is True
    assert calls == [("start", ["sales_cdc-cap-src_db", "sales_cdc-integ-tgt_dw"], {})]


def test_job_control_suspend_calls_suspend_jobs_not_start_jobs(mod, tmp_path):
    calls = []

    class _FakeClient:
        def start_jobs(self, jobs, **kw):
            raise AssertionError("job_control='suspend' must not call start_jobs")

        def suspend_jobs(self, jobs):
            calls.append(jobs)

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="suspend")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    (asset_def,) = [a for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()})
    assert result.success is True
    assert calls == [["sales_cdc-cap-src_db", "sales_cdc-integ-tgt_dw"]]


def test_job_control_start_fails_when_hvr_reports_not_started(mod, tmp_path):
    """jobs_start's documented response shape surfaces a per-job 'not_started' reason --
    this must become a real Dagster failure, not a silent success."""
    class _FakeClient:
        def start_jobs(self, jobs, **kw):
            return {jobs[0]: {"not_started": "Job already running"}, jobs[1]: {"trigger_ctrl_id": "abc"}}

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    state_path = _state_file(tmp_path, _two_table_rows())
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="start")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    (asset_def,) = [a for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()}, raise_on_error=False)
    assert result.success is False
    events = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert events and "Job already running" in str(events[0].event_specific_data.error.message)


def test_job_control_asset_fails_clearly_when_source_loc_unresolved(mod, tmp_path):
    """Mirrors action: refresh's own discipline -- refuse to send an incomplete/guessed
    request rather than silently controlling only half the channel's jobs."""
    rows = [
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": None, "table": "orders", "columns": []},
    ]
    state_path = _state_file(tmp_path, rows)
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop", job_control="start")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    (asset_def,) = [a for a in defs.assets if a.key == dg.AssetKey(["hvr", "prod_hub", "sales_cdc", "jobs"])]

    class _FakeHubResource:
        def client(self):
            raise AssertionError("must fail before making any HTTP call")

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()}, raise_on_error=False)
    assert result.success is False


# ── HvrHubClient: real request shapes for the three Job Interface endpoints ──

def test_start_jobs_sends_jobs_array_and_optional_flags(mod, monkeypatch):
    captured = {}

    def _fake_auth_post(url, json=None, timeout=None, verify=None):  # noqa: A002
        class _AuthResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fake-token", "expires_in": 900}
        return _AuthResponse()

    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"sales_cdc-cap-src_db": {"trigger_ctrl_id": "abc"}}

    def _dispatch_post(url, headers=None, json=None, params=None, timeout=None, verify=None):  # noqa: A002
        if url.endswith("/auth/v1/password"):
            return _fake_auth_post(url, json=json, timeout=timeout, verify=verify)
        captured["url"] = url
        captured["body"] = json
        return _FakeResponse()

    import requests
    monkeypatch.setattr(requests, "post", _dispatch_post)

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")
    result = client.start_jobs(["sales_cdc-cap-src_db"], unsuspend=True)

    assert captured["url"] == "http://hvr-hub.internal:4340/api/latest/hubs/prod_hub/jobs_start"
    assert captured["body"] == {"jobs": ["sales_cdc-cap-src_db"], "unsuspend": True}
    assert result == {"sales_cdc-cap-src_db": {"trigger_ctrl_id": "abc"}}


def test_suspend_jobs_sends_jobs_array_only_and_tolerates_empty_response(mod, monkeypatch):
    captured = {}

    def _fake_auth_post(url, json=None, timeout=None, verify=None):  # noqa: A002
        class _AuthResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fake-token", "expires_in": 900}
        return _AuthResponse()

    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            raise ValueError("no body")  # the docs say suspend has "No response body"

    def _dispatch_post(url, headers=None, json=None, params=None, timeout=None, verify=None):  # noqa: A002
        if url.endswith("/auth/v1/password"):
            return _fake_auth_post(url, json=json, timeout=timeout, verify=verify)
        captured["url"] = url
        captured["body"] = json
        return _FakeResponse()

    import requests
    monkeypatch.setattr(requests, "post", _dispatch_post)

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")
    client.suspend_jobs(["sales_cdc-cap-src_db", "sales_cdc-integ-tgt_dw"])

    assert captured["url"] == "http://hvr-hub.internal:4340/api/latest/hubs/prod_hub/jobs_suspend"
    assert captured["body"] == {"jobs": ["sales_cdc-cap-src_db", "sales_cdc-integ-tgt_dw"]}


def test_capture_job_name_mirrors_the_integrate_job_name_convention(mod):
    assert mod._capture_job_name("sales_cdc", "src_db") == "sales_cdc-cap-src_db"
    assert mod._integrate_job_name("sales_cdc", "tgt_dw") == "sales_cdc-integ-tgt_dw"
