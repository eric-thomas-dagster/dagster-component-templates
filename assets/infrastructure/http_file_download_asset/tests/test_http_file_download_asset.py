"""HttpFileDownloadAssetComponent against a real local http.server -- nothing leaves the machine."""
import json

import dagster as dg
import fsspec
import pytest

_PAYLOAD = bytes(range(256)) * 40
_TICK = {"dagster/scheduled_execution_time": "2026-01-03T06:00:00+00:00"}


def _run(mod, resources=None, tags=None, **kw):
    component = mod.HttpFileDownloadAssetComponent(asset_name="dl", **kw)
    return dg.materialize(component.build_defs(context=None).assets, resources=resources or {}, tags=tags, raise_on_error=False)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_get_streams_bytes_to_a_local_path(mod, server, tmp_path):
    base, _seen = server
    dest = tmp_path / "landing" / "data.bin"
    result = _run(mod, url=f"{base}/files/data.bin", dest_url=str(dest), chunk_size_bytes=1000)
    assert result.success
    assert dest.read_bytes() == _PAYLOAD
    md = _md(result)
    assert md["bytes_written"].value == len(_PAYLOAD) and md["status_code"].value == 200
    assert md["content_type"].value == "application/octet-stream"


def test_post_with_json_body_headers_and_query(mod, server, tmp_path):
    base, seen = server
    dest = tmp_path / "echo.json"
    result = _run(
        mod, url=f"{base}/echo", method="POST", body={"report": "cases"}, headers={"X-Client": "dagster", "X-Num": 7},
        query_params={"day": "2026-01-03"}, dest_url=str(dest),
    )
    assert result.success
    echoed = json.loads(dest.read_text(encoding="utf-8"))
    assert echoed["method"] == "POST" and echoed["path"] == "/echo?day=2026-01-03"
    assert json.loads(echoed["body"]) == {"report": "cases"}
    assert seen[0]["headers"]["X-Client"] == "dagster" and seen[0]["headers"]["X-Num"] == "7"
    assert seen[0]["headers"]["Content-Type"] == "application/json"


def test_string_body_is_sent_raw(mod, server, tmp_path):
    base, seen = server
    assert _run(mod, url=f"{base}/echo", method="PUT", body="<q/>", headers={"Content-Type": "application/xml"}, dest_url=str(tmp_path / "o")).success
    assert seen[0]["body"] == b"<q/>"


def test_error_status_fails_and_writes_nothing(mod, server, tmp_path):
    base, _ = server
    result = _run(mod, url=f"{base}/missing", dest_url=str(tmp_path / "x.bin"))
    assert not result.success
    assert not (tmp_path / "x.bin").exists()
    assert _run(mod, url=f"{base}/missing", dest_url=str(tmp_path / "y.bin"), success_status_codes=[404]).success
    assert (tmp_path / "y.bin").read_bytes() == b"not here"


def test_overwrite_false_fails_before_requesting(mod, server, tmp_path):
    base, seen = server
    (tmp_path / "exists.bin").write_bytes(b"old")
    assert not _run(mod, url=f"{base}/f", dest_url=str(tmp_path / "exists.bin"), overwrite=False).success
    assert seen == [] and (tmp_path / "exists.bin").read_bytes() == b"old"


def test_template_vars_render_url_and_destination(mod, server, tmp_path):
    base, seen = server
    result = _run(
        mod, url=f"{base}/exports/{{ds_nodash}}.csv", dest_url=str(tmp_path / "{ds}" / "cases.csv"), template_vars=True, tags=_TICK,
    )
    assert result.success
    assert seen[0]["path"] == "/exports/20260103.csv"
    assert (tmp_path / "2026-01-03" / "cases.csv").exists()


def test_http_resource_supplies_auth_and_base_url(mod, http_resource_mod, server, tmp_path):
    base, seen = server
    resource = http_resource_mod.HTTPResource(base_url=base, auth_type="bearer", auth_token="test-token-not-secret")
    result = _run(mod, resources={"api": resource}, resource_key="api", url="/files/a.bin", dest_url=str(tmp_path / "a.bin"))
    assert result.success
    assert seen[0]["path"] == "/files/a.bin"
    assert seen[0]["headers"]["Authorization"] == "Bearer test-token-not-secret"


def test_fsspec_destination_with_env_var_options(mod, server, monkeypatch):
    base, _ = server
    seen = {}
    real = fsspec.core.url_to_fs

    def spy(url, **kw):
        seen.update(kw)
        return real(url)

    monkeypatch.setattr(fsspec.core, "url_to_fs", spy)
    monkeypatch.setenv("DL_TEST_KEY", "AKIA-test")
    result = _run(mod, url=f"{base}/f", dest_url="memory://dl/out.bin", dest_storage_options={"region_name": "eu-west-1"},
                  dest_storage_options_env_vars={"key": "DL_TEST_KEY"})
    assert result.success
    assert fsspec.filesystem("memory").cat("/dl/out.bin") == _PAYLOAD
    assert seen == {"key": "AKIA-test", "client_kwargs": {"region_name": "eu-west-1"}}


def test_verify_ssl_and_ca_bundle_reach_requests(mod, monkeypatch, tmp_path):
    import requests

    calls = []

    class _Resp:
        status_code = 200
        headers = {}
        text = ""

        def iter_content(self, chunk_size):
            yield b"ok"

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_request(self, method, url, **kw):
        calls.append(kw["verify"])
        return _Resp()

    monkeypatch.setattr(requests.Session, "request", fake_request)
    for kw, expected in (({}, True), ({"verify_ssl": False}, False), ({"ca_bundle_path": "/etc/ca.pem"}, "/etc/ca.pem")):
        assert _run(mod, url="https://self-signed.test/f", dest_url=str(tmp_path / "o"), **kw).success
        assert calls[-1] == expected


def test_dry_run_sends_nothing_and_needs_no_resource(mod, server, tmp_path):
    base, seen = server
    result = _run(mod, url="/relative", resource_key="api", dest_url=str(tmp_path / "o"), dry_run=True)
    assert result.success and _md(result)["dry_run"].value is True
    assert seen == [] and not (tmp_path / "o").exists()


def test_relative_url_needs_a_resource(mod):
    with pytest.raises(Exception, match="absolute"):
        mod.HttpFileDownloadAssetComponent(asset_name="dl", url="/x", dest_url="/tmp/x")
