"""ADF-style pagination rules (`pagination: {rules: {...}}`) and the
`as_received` file sink, against a real local http.server (no mocks of requests)."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import dagster as dg
import pytest

from .conftest import load_component_module

# Gapped / heterogeneous records: a DataFrame would add missing keys as null
# and turn the int column into floats.
ROWS = [
    {"id": 1, "qty": 5, "name": "a"},
    {"id": 2, "name": "b"},
    {"id": 3, "qty": 7, "extra": {"k": [1, 2]}},
    {"id": 4, "qty": None, "name": "d"},
    {"id": 5, "qty": 9, "name": "e"},
]


@pytest.fixture()
def mod():
    return load_component_module()


class _Handler(BaseHTTPRequestHandler):
    seen: list = []

    def log_message(self, *a):
        pass

    def _send(self, body, headers=None):
        raw = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):  # noqa: N802
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        type(self).seen.append({"path": self.path, "headers": dict(self.headers)})
        if u.path == "/range":  # offset/limit; ADF RANGE drives offset
            off, lim = int(q.get("offset", 0)), int(q.get("limit", 2))
            page = ROWS[off:off + lim]
            self._send({"data": page, "hasMore": off + lim < len(ROWS)})
        elif u.path.startswith("/items/"):  # {page} placeholder in the URL path
            p = int(u.path.rsplit("/", 1)[1])
            self._send({"data": ROWS[(p - 1) * 2:(p - 1) * 2 + 2]})
        elif u.path == "/hdr":  # next page token in a response header, sent back as a header
            tok = int(self.headers.get("X-Page-Token") or 0)
            nxt = tok + 2
            extra = {"X-Next-Token": str(nxt)} if nxt < len(ROWS) else {}
            self._send({"data": ROWS[tok:tok + 2]}, extra)
        elif u.path == "/abs":  # next URL in the body, end when it's missing
            p = int(q.get("page", 1))
            body = {"data": ROWS[(p - 1) * 2:(p - 1) * 2 + 2]}
            if p < 3:
                body["links"] = {"next": f"/abs?page={p + 1}"}
            self._send(body)
        elif u.path == "/hdrurl":  # next URL in a response header
            p = int(q.get("page", 1))
            self._send({"data": ROWS[(p - 1) * 2:(p - 1) * 2 + 2]},
                       {"X-Next": f"/hdrurl?page={p + 1}"} if p < 3 else {})
        else:
            self.send_response(404)
            self.end_headers()


@pytest.fixture()
def server():
    _Handler.seen = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def _run(mod, **kw):
    comp = mod.RestApiIngestionComponent(asset_name="items", **kw)
    res = dg.materialize([comp.build_defs(context=None).assets[0]], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return res


def _ids(res):
    out = res.output_for_node("items")
    return [r["id"] for r in out] if isinstance(out, list) else list(out["id"])


def _paths():
    return [s["path"] for s in _Handler.seen]


# ── RANGE ─────────────────────────────────────────────────────────────────
def test_range_query_parameter_with_end(mod, server):
    res = _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format="json",
               pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert [parse_qs(urlparse(p).query)["offset"][0] for p in _paths()] == ["0", "2", "4"]


def test_range_open_ended_stops_on_end_condition_const(mod, server):
    res = _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format="json",
               pagination={"rules": {"QueryParameters['offset']": "RANGE:0::2", "EndCondition:$.hasMore": "Const:false"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert len(_Handler.seen) == 3


def test_range_url_placeholder_with_end_condition_empty(mod, server):
    res = _run(mod, api_url=f"{server}/items/{{page}}", json_path="data", output_format="json",
               pagination={"rules": {"{page}": "RANGE:1::1", "EndCondition:$.data": "Empty"}, "stop_on_empty": False})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert _paths() == ["/items/1", "/items/2", "/items/3", "/items/4"]


def test_max_request_number_caps_requests(mod, server):
    res = _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data", output_format="json",
               pagination={"rules": {"QueryParameters.offset": "RANGE:0::2", "MaxRequestNumber": "2"}})
    assert _ids(res) == [1, 2, 3, 4]
    assert len(_Handler.seen) == 2


# ── values from the response ──────────────────────────────────────────────
def test_header_sourced_value_sent_back_as_request_header(mod, server):
    res = _run(mod, api_url=f"{server}/hdr", json_path="data", output_format="json",
               pagination={"rules": {"Headers.X-Page-Token": "Headers.X-Next-Token"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert [s["headers"].get("X-Page-Token") for s in _Handler.seen] == [None, "2", "4"]


def test_absolute_url_from_body_with_nonexist_end(mod, server):
    res = _run(mod, api_url=f"{server}/abs", params={"page": "1"}, json_path="data", output_format="json",
               pagination={"rules": {"AbsoluteUrl": "$.links.next", "EndCondition:$.links.next": "NonExist"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert _paths() == ["/abs?page=1", "/abs?page=2", "/abs?page=3"]


def test_absolute_url_from_response_header(mod, server):
    res = _run(mod, api_url=f"{server}/hdrurl", json_path="data",
               pagination={"rules": {"AbsoluteUrl": "Headers['X-Next']"}})
    assert _ids(res) == [1, 2, 3, 4, 5]
    assert len(_Handler.seen) == 3


# ── as_received file sink ─────────────────────────────────────────────────
def test_as_received_jsonl_keeps_missing_keys_and_ints(mod, server, tmp_path):
    out = tmp_path / "items.jsonl"
    _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data",
         pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}},
         sinks=[{"kind": "file", "path": str(out), "as_received": True}])
    lines = out.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == ROWS
    assert '"qty": 5,' in lines[0] and "5.0" not in out.read_text(encoding="utf-8")
    assert "qty" not in json.loads(lines[1])


def test_as_received_json_array_with_json_output(mod, server, tmp_path):
    out = tmp_path / "items.json"
    _run(mod, api_url=f"{server}/range", params={"limit": "5"}, json_path="data", output_format="json",
         sinks=[{"kind": "file", "path": str(out), "as_received": "records"}])
    assert json.loads(out.read_text(encoding="utf-8")) == ROWS


def test_as_received_responses_writes_whole_page_bodies(mod, server, tmp_path):
    out = tmp_path / "pages.jsonl"
    _run(mod, api_url=f"{server}/range", params={"limit": "2"}, json_path="data",
         pagination={"rules": {"QueryParameters.offset": "RANGE:0:4:2"}},
         sinks=[{"kind": "file", "path": str(out), "as_received": "responses"}])
    pages = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
    assert [p["hasMore"] for p in pages] == [True, True, False]
    assert [r for p in pages for r in p["data"]] == ROWS


def test_dataframe_file_sink_is_unchanged_by_default(mod, server, tmp_path):
    out = tmp_path / "items.jsonl"
    _run(mod, api_url=f"{server}/range", params={"limit": "5"}, json_path="data",
         sinks=[{"kind": "file", "path": str(out)}])
    second = json.loads(out.read_text(encoding="utf-8").splitlines()[1])
    assert "qty" in second and second["qty"] is None  # the DataFrame path fills missing keys


def test_as_received_rejects_csv(mod, server, tmp_path):
    comp = mod.RestApiIngestionComponent(
        asset_name="items", api_url=f"{server}/range", json_path="data",
        sinks=[{"kind": "file", "path": str(tmp_path / "x.csv"), "as_received": True}],
    )
    res = dg.materialize([comp.build_defs(context=None).assets[0]],
                         resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not res.success


# ── validation ───────────────────────────────────────────────────────────
@pytest.mark.parametrize("pg,match", [
    ({"rules": {"QueryParameters.offset": "RANGE:0::2"}}, "open-ended RANGE"),
    ({"rules": {"Bogus": "$.x"}}, "unknown rule key"),
    ({"rules": {"AbsoluteUrl": "RANGE:0:10:1"}}, "not RANGE"),
    ({"rules": {"QueryParameters.a": "RANGE:0:4:1", "QueryParameters.b": "RANGE:0:4:1"}}, "one RANGE"),
    ({"rules": {"EndCondition:$.x": "Maybe", "AbsoluteUrl": "$.n"}}, "condition must be"),
    ({"rules": {"QueryParameters.offset": "not-a-value"}}, "value must be"),
    ({"rules": {"MaxRequestNumber": 3}}, "nothing advances"),
    ({"rules": {"AbsoluteUrl": "$.n"}, "page_param": "p"}, "exactly one"),
    ({"rules": {"AbsoluteUrl": "$.n"}, "has_more_path": "x"}, "only with stop_on_empty"),
])
def test_rules_are_validated_at_load(mod, pg, match):
    with pytest.raises(Exception, match=match):
        mod.RestApiIngestionComponent(asset_name="a", api_url="http://x", pagination=pg)
