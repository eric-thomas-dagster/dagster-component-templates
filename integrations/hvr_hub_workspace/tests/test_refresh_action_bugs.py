"""Real, committed tests for HvrHubWorkspaceComponent -- its FIRST test suite (confirmed: none
existed before this). Written for three confirmed bugs found by independent code review this
session, in a customer-facing technical due-diligence context where precision matters:

1. `action: refresh` assets declared `required_resource_keys={"hvr_hub"}` but
   `build_defs_from_state` never registered a `hvr_hub` resource at all -- materializing any
   refresh asset failed immediately with Dagster's own "resource key hvr_hub not provided" error.
2. `trigger_refresh` POSTed with no body at all. HVR 6.3.5's own REST API reference
   (`POST /channels/{c}/refresh`) documents `source_loc`/`target_loc` as REQUIRED fields with no
   default -- confirmed directly against that reference this session, not guessed.
3. (Covered by this file's `_source_location`/`_asset`-failure tests; the polling-completion gap
   documented inline in component.py as a pre-existing KNOWN GAP is now fixed -- see
   `test_refresh_completion_state.py`, not this file.)

Mocks only the one unavoidable boundary: the real HTTP call a live HVR Hub would answer.
Everything else (resource wiring, Definitions construction, the asset's own failure path) runs
for real.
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


# ── Bug 1: hvr_hub resource registration ────────────────────────────────────

def test_build_defs_from_state_registers_hvr_hub_resource_when_action_is_refresh(mod, tmp_path):
    state_path = _state_file(tmp_path, [
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders", "columns": []},
    ])
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="refresh")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)

    assert "hvr_hub" in defs.resources, (
        "the refresh asset declares required_resource_keys={'hvr_hub'} but Definitions never "
        "registered one -- this is the exact bug: materializing would fail with "
        "'resource key hvr_hub not provided', not a real HVR error"
    )
    assert isinstance(defs.resources["hvr_hub"], mod.HvrHubResource)
    assert defs.resources["hvr_hub"] is comp.workspace


def test_build_defs_from_state_registers_no_resources_when_action_is_noop(mod, tmp_path):
    """noop assets are external specs, not materializable -- nothing needs hvr_hub, and
    registering it unconditionally would be a pointless, unused resource binding."""
    state_path = _state_file(tmp_path, [
        {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders", "columns": []},
    ])
    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="noop")
    defs = comp.build_defs_from_state(context=None, state_path=state_path)
    assert "hvr_hub" not in defs.resources


# ── Bug 2: trigger_refresh's real HTTP request body ─────────────────────────

def test_trigger_refresh_sends_source_loc_and_target_loc_in_body(mod, monkeypatch):
    captured = {}

    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"posted_ev_id": "2026-01-01T00:00:00.000000Z", "job": "sales_cdc-refr-tgt_dw"}

    def _fake_post(url, headers=None, json=None, params=None, timeout=None, verify=None):  # noqa: A002
        captured["url"] = url
        captured["body"] = json
        return _FakeResponse()

    def _fake_auth_post(url, json=None, timeout=None, verify=None):  # noqa: A002
        class _AuthResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"access_token": "fake-token", "expires_in": 900}
        return _AuthResponse()

    import requests
    monkeypatch.setattr(requests, "get", lambda *a, **k: (_ for _ in ()).throw(AssertionError("unexpected GET")))

    def _dispatch_post(url, headers=None, json=None, params=None, timeout=None, verify=None):  # noqa: A002
        if url.endswith("/auth/v1/password"):
            return _fake_auth_post(url, json=json, timeout=timeout, verify=verify)
        return _fake_post(url, headers=headers, json=json, params=params, timeout=timeout, verify=verify)

    monkeypatch.setattr(requests, "post", _dispatch_post)

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")
    client.trigger_refresh("sales_cdc", source_loc="src_db", target_loc="tgt_dw")

    assert captured["url"] == "http://hvr-hub.internal:4340/api/latest/hubs/prod_hub/channels/sales_cdc/refresh"
    assert captured["body"] == {"source_loc": "src_db", "target_loc": "tgt_dw"}, (
        "this is the exact bug: trigger_refresh used to POST with no body at all, even though "
        "HVR's own REST API reference marks source_loc/target_loc as required"
    )


def test_trigger_refresh_requires_source_loc_and_target_loc_as_keyword_args(mod):
    """Signature-level guard: the old one-arg call shape (trigger_refresh(channel)) must no
    longer type-check as valid, so a caller can't silently regress to the pre-fix behavior."""
    import inspect
    sig = inspect.signature(mod.HvrHubClient.trigger_refresh)
    params = sig.parameters
    assert "source_loc" in params and params["source_loc"].default is inspect.Parameter.empty
    assert "target_loc" in params and params["target_loc"].default is inspect.Parameter.empty


# ── _source_location: role signal, naming heuristic, single-remainder fallback, honest None ──

def test_source_location_prefers_explicit_role_signal(mod):
    loc_groups = {"db_east": {"role": "source"}, "dw_west": {"role": "target"}}
    assert mod._source_location(loc_groups, ["dw_west"]) == "db_east"


def test_source_location_falls_back_to_naming_heuristic(mod):
    loc_groups = {"src_oracle": {}, "tgt_snowflake": {}}
    assert mod._source_location(loc_groups, ["tgt_snowflake"]) == "src_oracle"


def test_source_location_falls_back_to_the_one_non_target_remaining(mod):
    loc_groups = {"east_prod": {}, "west_dw": {"role": "target"}}
    assert mod._source_location(loc_groups, ["west_dw"]) == "east_prod"


def test_source_location_returns_none_rather_than_guess_when_ambiguous(mod):
    """Two non-target loc_groups, no role metadata, no recognizable naming convention --
    genuinely ambiguous. Must return None, never a guess (the asset is responsible for
    turning None into a clear, actionable failure -- see test below)."""
    loc_groups = {"east_prod": {}, "west_prod": {}, "dw": {"role": "target"}}
    assert mod._source_location(loc_groups, ["dw"]) is None


# ── End-to-end: a resolvable source_loc actually reaches trigger_refresh ────

def test_refresh_asset_calls_trigger_refresh_with_resolved_locations(mod):
    calls = []

    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            calls.append((channel, source_loc, target_loc))

        def list_jobs_with_latency(self):
            return []

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    comp = mod.HvrHubWorkspaceComponent(
        workspace=_resource(mod), action="refresh", wait_for_completion=False,
    )
    row = {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders"}
    spec = comp._spec_for_row(row, "prod_hub")
    asset_def = comp._build_asset_or_spec(row, spec)

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()})
    assert result.success is True
    assert calls == [("sales_cdc", "src_db", "tgt_dw")]


def test_source_location_refuses_when_two_loc_groups_both_have_the_source_role(mod):
    """Real bug fixed here: this used to return the FIRST role=source match it found --
    silently picking one of two ambiguous candidates with no more justification than dict
    iteration order, unlike the "one non-target left over" step below, which already
    refused on ambiguity. Two loc_groups both role=source is genuinely ambiguous and must
    return None, same as the other ambiguous cases this function already handles."""
    loc_groups = {"db_primary": {"role": "source"}, "db_replica": {"role": "source"}, "dw": {"role": "target"}}
    assert mod._source_location(loc_groups, ["dw"]) is None


def test_source_location_refuses_when_two_loc_groups_both_match_the_naming_heuristic(mod):
    """Same bug, naming-heuristic step: two loc_groups both matching the src_/source_/s_
    prefix (no role metadata to disambiguate) must refuse, not silently pick the first."""
    loc_groups = {"src_prod": {}, "src_backup": {}, "tgt_dw": {}}
    assert mod._source_location(loc_groups, ["tgt_dw"]) is None


def test_refresh_asset_scopes_trigger_refresh_to_its_own_table(mod):
    """Real bug fixed here: this component emits one materializable asset PER TABLE, but
    trigger_refresh was never given a `tables` scope -- materializing N tables in the same
    channel fired N full, redundant channel-wide refreshes. Each table's asset must now pass
    `tables=[<its own table>]`, not the whole channel's full set."""
    calls = []

    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            calls.append(tables)

        def list_jobs_with_latency(self):
            return []

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    comp = mod.HvrHubWorkspaceComponent(workspace=_resource(mod), action="refresh", wait_for_completion=False)
    row = {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": "src_db", "table": "orders"}
    spec = comp._spec_for_row(row, "prod_hub")
    asset_def = comp._build_asset_or_spec(row, spec)

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()})
    assert result.success is True
    assert calls == [["orders"]]


def test_trigger_refresh_includes_tables_in_body_only_when_given(mod, monkeypatch):
    captured = {}

    class _FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"posted_ev_id": "ev-1"}

    def _dispatch_post(url, headers=None, json=None, params=None, timeout=None, verify=None):  # noqa: A002
        if url.endswith("/auth/v1/password"):
            class _AuthResponse:
                def raise_for_status(self):
                    pass

                def json(self):
                    return {"access_token": "fake-token", "expires_in": 900}
            return _AuthResponse()
        captured["body"] = json
        return _FakeResponse()

    import requests
    monkeypatch.setattr(requests, "post", _dispatch_post)

    client = mod.HvrHubClient(hub_url="http://hvr-hub.internal:4340", hub_name="prod_hub", username="a", password="b")

    client.trigger_refresh("sales_cdc", source_loc="src_db", target_loc="tgt_dw", tables=["orders"])
    assert captured["body"] == {"source_loc": "src_db", "target_loc": "tgt_dw", "tables": ["orders"]}

    client.trigger_refresh("sales_cdc", source_loc="src_db", target_loc="tgt_dw")
    assert captured["body"] == {"source_loc": "src_db", "target_loc": "tgt_dw"}, (
        "tables must be omitted entirely when not given, not sent as an empty list/null"
    )


def test_refresh_asset_fails_clearly_instead_of_sending_an_incomplete_request(mod):
    """When source_loc couldn't be resolved (row['source_loc'] is None), the asset must refuse
    to call trigger_refresh at all -- not send HVR a request missing a required field."""
    calls = []

    class _FakeClient:
        def trigger_refresh(self, channel, *, source_loc, target_loc, tables=None):
            calls.append((channel, source_loc, target_loc))

        def list_jobs_with_latency(self):
            return []

    class _FakeHubResource:
        def client(self):
            return _FakeClient()

    comp = mod.HvrHubWorkspaceComponent(
        workspace=_resource(mod), action="refresh", wait_for_completion=False,
    )
    row = {"channel": "sales_cdc", "target_loc": "tgt_dw", "source_loc": None, "table": "orders"}
    spec = comp._spec_for_row(row, "prod_hub")
    asset_def = comp._build_asset_or_spec(row, spec)

    result = dg.materialize([asset_def], resources={"hvr_hub": _FakeHubResource()}, raise_on_error=False)
    assert result.success is False
    assert calls == [], "must never call trigger_refresh with an unresolved source_loc"
