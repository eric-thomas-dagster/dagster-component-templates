"""DataframeToBasinStreamComponent against made-up answers in the shapes Cloudflare documents. No Cloudflare is called."""
import datetime
import json
from types import SimpleNamespace

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()
pd = pytest.importorskip("pandas")

FIELDS = [
    {"name": "id", "type": "int64", "required": True}, {"name": "amount", "type": "float64", "required": False}, {"name": "at", "type": "timestamp", "required": False},
    {"name": "tags", "type": "list", "required": False, "items": {"type": "string"}}, {"name": "who", "type": "struct", "required": False, "fields": [{"name": "name", "type": "string", "required": True}]},
    {"name": "raw", "type": "binary", "required": False}, {"name": "ok", "type": "bool", "required": False},
]


@pytest.fixture
def stream(cloudflare, monkeypatch):
    one = {"id": "s1", "name": "events", "endpoint": "https://s1.ingest.cloudflare.com", "http": {"enabled": True, "authentication": True}, "format": {"type": "json"}, "schema": {"fields": FIELDS}}
    cloudflare.answers[("GET", "pipelines/v1/streams")] = [one]
    one["sent"], one["status"] = [], [200]

    def post(url, data, headers, timeout):
        one["sent"].append((url, json.loads(data), headers))
        response = requests.Response()
        response.status_code, response._content = one["status"].pop(0) if len(one["status"]) > 1 else one["status"][0], b"answer"
        return response

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return one


def send(frame, **more):
    component = mod.DataframeToBasinStreamComponent(**{"asset_name": "sent", "upstream_asset_key": "rows", "stream": "events", "account_id": "acc", "api_token_env_var": "CF_TOKEN", **more})

    @dg.asset
    def rows():
        return frame

    result = dg.materialize([rows, *component.build_defs(SimpleNamespace(path=".")).assets])
    return {k: v.value for k, v in result.asset_materializations_for_node("sent")[0].metadata.items()}


def test_values_are_sent_as_the_schema_asks(stream):
    frame = pd.DataFrame({"id": [1.0, 2.0], "amount": [1.5, None], "at": [pd.Timestamp("2026-01-01 02:00", tz="Europe/Amsterdam"), pd.NaT], "tags": [["a"], None], "who": [{"name": "x", "extra": 1}, None], "raw": [b"\x00\x01", None], "ok": [True, None], "other": [1, 2]})
    metadata = send(frame)
    ((url, events, headers),) = stream["sent"]
    assert url == "https://s1.ingest.cloudflare.com" and headers["Authorization"] == "Bearer t0ken"
    assert events == [{"id": 1, "amount": 1.5, "at": "2026-01-01T01:00:00Z", "tags": ["a"], "who": {"name": "x"}, "raw": "AAE=", "ok": True}, {"id": 2}]
    assert metadata["dagster/row_count"] == 2 and metadata["basin/columns_not_sent"] == "other"


@pytest.mark.parametrize("column, value", [("id", None), ("id", 1.5), ("id", "x"), ("id", 2**63), ("amount", "many"), ("at", "someday"), ("tags", "a"), ("who", {"nick": "x"}), ("raw", "text"), ("ok", "yes"), ("amount", float("inf"))])
def test_rows_basin_would_drop_are_caught(stream, column, value):
    frame = pd.DataFrame({"id": pd.Series([1, 2], dtype="object"), column: pd.Series([{"id": 1}.get(column), value], dtype="object")})
    with pytest.raises(dg.Failure, match="1 of 2 rows"):
        send(frame)
    assert not stream["sent"]
    metadata = send(frame, on_bad_rows="skip")
    assert metadata["dagster/row_count"] == 1 and metadata["basin/rows_left_out"] == 1


def test_milliseconds_and_streams_without_a_schema(stream):
    frame = pd.DataFrame({"id": [1], "at": [datetime.datetime(2026, 1, 1)]})
    stream["format"]["timestamp_format"] = "unix_millis"
    send(frame)
    assert stream["sent"][-1][1] == [{"id": 1, "at": 1767225600000}]
    stream["format"] = {"type": "json", "unstructured": True}
    stream["http"]["authentication"] = False
    send(frame)
    assert stream["sent"][-1][1] == [{"id": 1, "at": "2026-01-01T00:00:00"}] and "Authorization" not in stream["sent"][-1][2]


def test_requests_stay_under_the_limits(stream, monkeypatch):
    assert send(pd.DataFrame({"id": range(5)}), batch_rows=2)["basin/requests"] == 3
    stream["sent"].clear()
    monkeypatch.setattr(mod, "_MOST_BYTES", 25)  # {"id": 1}, is 10 bytes
    assert send(pd.DataFrame({"id": [1, 2, 3]}))["basin/requests"] == 2
    assert [len(e) for _, e, _ in stream["sent"]] == [2, 1]


def test_tries_again_only_when_nothing_was_taken_in(stream):
    stream["status"] = [429, 200]
    assert send(pd.DataFrame({"id": [1]}))["dagster/row_count"] == 1 and len(stream["sent"]) == 2
    stream["sent"].clear()
    stream["status"] = [502]
    with pytest.raises(dg.Failure, match="502 after 0 rows"):
        send(pd.DataFrame({"id": [1]}))
    assert len(stream["sent"]) == 1


def test_a_stream_that_is_not_there_or_closed(stream):
    with pytest.raises(dg.Failure, match="Found: events"):
        send(pd.DataFrame({"id": [1]}), stream="nope")
    stream["http"]["enabled"] = False
    with pytest.raises(dg.Failure, match="over HTTP"):
        send(pd.DataFrame({"id": [1]}))


def test_no_rows_sends_nothing(stream):
    assert send(pd.DataFrame({"id": []}))["basin/requests"] == 0 and not stream["sent"]
