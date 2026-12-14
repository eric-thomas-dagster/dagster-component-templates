"""Per-asset run-window fields + on_window_closed. The external boundary faked here is
httpx.Client.request -- nothing leaves the process."""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("http_external_asset_component_window", _HERE / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

_CLOSED = "00:00-00:00 UTC"  # an empty window: always closed


@pytest.fixture
def calls(monkeypatch):
    import httpx

    seen = []

    def fake_request(self, method, url, **kwargs):
        seen.append(str(url))
        return httpx.Response(200, request=httpx.Request(method, url), json={"ok": True})

    monkeypatch.setattr(httpx.Client, "request", fake_request)
    return seen


def _assets(**asset_kw):
    asset = {"key": "ext/job", "trigger": {"method": "POST", "path": "/run"}, **asset_kw}
    return list(mod.HttpExternalAssetComponent(base_url="https://api.example.com", assets=[asset]).build_defs(None).assets)


def _materializations(result):
    return [e.event_specific_data.materialization for e in result.all_events if e.event_type_value == "ASSET_MATERIALIZATION"]


def test_closed_window_sends_nothing_and_skips_downstream(calls):
    result = dg.materialize(_assets(run_window=_CLOSED))
    assert result.success
    assert calls == []
    assert _materializations(result) == []


def test_closed_window_continue_materializes_skipped(calls):
    result = dg.materialize(_assets(run_window=_CLOSED, on_window_closed="continue"))
    (m,) = _materializations(result)
    assert m.metadata["skipped"].value is True
    assert m.metadata["skip_reason"].value == "window_closed"
    assert calls == []


def test_open_window_calls(calls):
    result = dg.materialize(_assets(run_window="00:00-24:00 UTC"))
    assert calls == ["https://api.example.com/run"]
    assert len(_materializations(result)) == 1


def test_no_window_keeps_a_required_output(calls):
    (asset_def,) = _assets()
    assert all(out.is_required for out in asset_def.op.outs.values())
    (windowed,) = _assets(run_window="09:00-17:00 UTC")
    assert not any(out.is_required for out in windowed.op.outs.values())


def test_bad_rule_rejected():
    with pytest.raises(Exception):
        _assets(run_window_only_on=["someday"])
