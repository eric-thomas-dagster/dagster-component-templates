"""dry_run, request_interval_seconds and ADF's variable rule keys (AbsoluteUrl.{v} / QueryParameters.{v} /
Headers.{v}), against the same real local http.server as the ADF pagination tests."""
from urllib.parse import parse_qs, urlparse

import dagster as dg
import pytest

from .conftest import load_component_module
from .test_adf_pagination_as_received import _Handler, _ids, _paths, _run, server  # noqa: F401


@pytest.fixture()
def mod():
    return load_component_module()


def test_query_parameters_variable_form(mod, server):  # noqa: F811
    res = _run(mod, api_url=f"{server}/range", params={"limit": "2", "offset": "{offset}"}, json_path="data",
               output_format="json", pagination={"rules": {"QueryParameters.{offset}": "RANGE:0:4:2"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert [parse_qs(urlparse(p).query)["offset"][0] for p in _paths()] == ["0", "2", "4"]


def test_absolute_url_variable_form(mod, server):  # noqa: F811
    res = _run(mod, api_url=f"{server}/items/{{page}}", json_path="data", output_format="json",
               pagination={"rules": {"AbsoluteUrl.{page}": "RANGE:1:3:1"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert _paths() == ["/items/1", "/items/2", "/items/3"]


def test_headers_variable_form(mod, server):  # noqa: F811
    res = _run(mod, api_url=f"{server}/hdr", headers={"X-Page-Token": "{tok}"}, json_path="data",
               output_format="json", pagination={"rules": {"Headers.{tok}": "RANGE:0:4:2"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert [s["headers"].get("X-Page-Token") for s in _Handler.seen] == ["0", "2", "4"]


def test_request_interval_seconds_sleeps_between_pages_only(mod, server, monkeypatch):  # noqa: F811
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format="json",
         pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}}, request_interval_seconds=1.5)
    assert len(_Handler.seen) == 3
    assert sleeps == [1.5, 1.5]


def test_no_sleep_by_default(mod, server, monkeypatch):  # noqa: F811
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format="json",
         pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}})
    assert sleeps == []


@pytest.mark.parametrize("fmt,empty", [("json", []), ("csv", "")])
def test_dry_run_sends_nothing(mod, server, fmt, empty):  # noqa: F811
    res = _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format=fmt,
               headers={"Authorization": "Bearer secret"}, dry_run=True,
               pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}})
    assert _Handler.seen == []
    assert res.output_for_node("items") == empty
    md = res.asset_materializations_for_node("items")[0].metadata
    assert md["dry_run"].value is True


def test_dry_run_dataframe_returns_empty_frame(mod):
    comp = mod.RestApiIngestionComponent(asset_name="items", api_url="http://127.0.0.1:9/never", dry_run=True,
                                         output_format="dataframe")
    res = dg.materialize([comp.build_defs(context=None).assets[0]], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success and len(res.output_for_node("items")) == 0


def test_negative_interval_rejected(mod):
    with pytest.raises(ValueError, match="request_interval_seconds"):
        mod.RestApiIngestionComponent(asset_name="x", api_url="http://x", request_interval_seconds=-1)
