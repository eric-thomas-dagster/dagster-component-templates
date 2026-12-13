"""Optional status (synchronous call), pool, dry_run, and raw (XML) trigger bodies.

The external boundary faked here is httpx.Client.request -- nothing leaves the process.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("http_external_asset_component_sync", _HERE / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


@pytest.fixture
def fake_httpx(monkeypatch):
    import httpx

    calls = []
    responses = []

    def fake_request(self, method, url, **kwargs):
        calls.append({"method": method, "url": str(url), **kwargs})
        status, kw = responses.pop(0) if responses else (200, {"json": {}})
        return httpx.Response(status, request=httpx.Request(method, url), **kw)

    monkeypatch.setattr(httpx.Client, "request", fake_request)
    return calls, responses


def _component(**kw):
    asset = {"key": "ext/job", "trigger": {"method": "POST", "path": "/run"}}
    asset.update(kw.pop("asset", {}))
    return mod.HttpExternalAssetComponent(base_url="https://api.example.com", assets=[asset], **kw)


def _materialization_metadata(result):
    ev = next(e for e in result.all_events if e.event_type_value == "ASSET_MATERIALIZATION")
    return ev.event_specific_data.materialization.metadata


def test_no_status_block_is_a_synchronous_call(fake_httpx):
    calls, responses = fake_httpx
    responses.append((200, {"json": {"result": "done", "id": "r-1"}}))
    comp = _component(asset={"trigger": {"method": "POST", "path": "/run", "run_id": {"jsonpath": "$.id"}}})
    result = dg.materialize(list(comp.build_defs(None).assets))
    assert result.success
    assert len(calls) == 1 and calls[0]["url"] == "https://api.example.com/run"
    meta = _materialization_metadata(result)
    assert meta["http_status_code"].value == 200
    assert meta["external_run_id"].value == "r-1"
    assert meta["response_preview"].value == {"result": "done", "id": "r-1"}


def test_synchronous_call_fails_on_http_error(fake_httpx):
    calls, responses = fake_httpx
    responses.append((404, {"text": "nope"}))
    comp = _component()
    result = dg.materialize(list(comp.build_defs(None).assets), raise_on_error=False)
    assert not result.success
    assert len(calls) == 1


def test_logs_without_status_is_rejected():
    with pytest.raises(Exception, match="logs needs a status"):
        _component(asset={"logs": {"path": "/logs/{run_id}"}})


def test_dry_run_makes_no_http_call(fake_httpx):
    calls, _ = fake_httpx
    comp = _component(
        dry_run=True,
        asset={
            "trigger": {"method": "POST", "path": "/run", "body": {"x": 1}, "run_id": {"jsonpath": "$.id"}},
            "status": {"path": "/runs/{run_id}", "is_terminal": {"jsonpath": "$.done", "truthy": True}},
        },
    )
    result = dg.materialize(list(comp.build_defs(None).assets))
    assert result.success
    assert calls == []
    meta = _materialization_metadata(result)
    assert meta["dry_run"].value is True
    assert meta["trigger_url"].value == "https://api.example.com/run"
    assert meta["trigger_body_preview"].value == {"x": 1}


def test_pool_component_level_and_per_asset_override():
    comp = mod.HttpExternalAssetComponent(
        base_url="https://api.example.com", pool="http_jobs",
        assets=[
            {"key": "a", "trigger": {"path": "/a"}},
            {"key": "b", "trigger": {"path": "/b"}, "pool": "special"},
        ],
    )
    pools = {}
    for a in comp.build_defs(None).assets:
        for key in a.keys:
            pools[key.to_user_string()] = a.op.pool
    assert pools == {"a": "http_jobs", "b": "special"}


def test_no_pool_by_default():
    a = list(_component().build_defs(None).assets)[0]
    assert a.op.pool is None


def test_raw_xml_string_body_is_sent_verbatim(fake_httpx):
    calls, responses = fake_httpx
    responses.append((200, {"text": "<ok/>"}))
    xml = '<?xml version="1.0"?><job name="{{ asset_key }}"/>'
    comp = _component(asset={"trigger": {
        "method": "POST", "path": "/soap", "body": xml, "headers": {"Content-Type": "application/xml"},
    }})
    result = dg.materialize(list(comp.build_defs(None).assets))
    assert result.success
    assert calls[0]["content"] == b'<?xml version="1.0"?><job name="ext/job"/>'
    assert calls[0]["headers"]["Content-Type"] == "application/xml"
    assert "json" not in calls[0]
