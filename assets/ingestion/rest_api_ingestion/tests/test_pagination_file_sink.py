"""Pagination (next URL in body / header, offset, page, cursor) and the
`kind: file` sink, against a real local http.server (no mocks of requests)."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

ROWS = [{"id": i, "name": f"r{i}"} for i in range(1, 6)]


@pytest.fixture()
def mod():
    return load_component_module()


class _Handler(BaseHTTPRequestHandler):
    seen: list = []

    def log_message(self, *a):  # keep pytest output quiet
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
        type(self).seen.append(self.path)
        if u.path == "/next":  # next URL in the body (relative on page 1, absolute-path on 2)
            if q.get("page") == "2":
                self._send({"data": ROWS[3:], "next": None})
            else:
                self._send({"data": ROWS[:3], "next": "/next?page=2"})
        elif u.path == "/link":  # RFC 8288 Link header
            if q.get("page") == "2":
                self._send(ROWS[3:])
            else:
                self._send(ROWS[:3], {"Link": '</link?page=2>; rel="next", </link?page=1>; rel="first"'})
        elif u.path == "/offset":
            off, lim = int(q.get("offset", 0)), int(q.get("limit", 2))
            self._send({"items": ROWS[off:off + lim]})
        elif u.path == "/page":
            p = int(q.get("p", 1))
            self._send({"items": ROWS[(p - 1) * 2:(p - 1) * 2 + 2]})
        elif u.path == "/cursor":
            c = int(q.get("cursor", 0))
            nxt = c + 2 if c + 2 < len(ROWS) else None
            self._send({"items": ROWS[c:c + 2], "meta": {"cursor": nxt}, "has_more": nxt is not None})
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
    asset_def = comp.build_defs(context=None).assets[0]
    res = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return res


def test_next_url_path_with_jsonl_file_sink_holds_both_pages(mod, server, tmp_path):
    out = tmp_path / "out" / "items.jsonl"
    res = _run(
        mod, api_url=f"{server}/next", json_path="data",
        pagination={"next_url_path": "next"},
        sinks=[{"kind": "file", "path": str(out)}],
    )
    df = res.output_for_node("items")
    assert list(df["id"]) == [1, 2, 3, 4, 5]
    lines = out.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["id"] for line in lines] == [1, 2, 3, 4, 5]
    mat = res.asset_materializations_for_node("items")[0]
    assert mat.metadata["pages"].value == 2
    assert len(_Handler.seen) == 2


def test_link_header_pagination(mod, server):
    res = _run(mod, api_url=f"{server}/link", pagination={"next_url_header": "Link"})
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3, 4, 5]


def test_offset_pagination_stops_on_short_page(mod, server):
    res = _run(
        mod, api_url=f"{server}/offset", json_path="items",
        pagination={"offset_param": "offset", "limit_param": "limit", "page_size": 2},
    )
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3, 4, 5]
    assert len(_Handler.seen) == 3  # 2 + 2 + 1 (short page ends it)


def test_page_number_pagination_stops_on_empty_page(mod, server):
    res = _run(mod, api_url=f"{server}/page", json_path="items", pagination={"page_param": "p"})
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3, 4, 5]
    assert len(_Handler.seen) == 4  # pages 1-3 + empty page 4


def test_cursor_pagination_with_has_more(mod, server):
    res = _run(
        mod, api_url=f"{server}/cursor", json_path="items",
        pagination={"cursor_path": "meta.cursor", "cursor_param": "cursor", "has_more_path": "has_more"},
    )
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3, 4, 5]
    assert len(_Handler.seen) == 3


def test_max_pages_caps_requests(mod, server):
    res = _run(mod, api_url=f"{server}/page", json_path="items", pagination={"page_param": "p", "max_pages": 2})
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3, 4]


def test_no_pagination_is_one_request(mod, server):
    res = _run(mod, api_url=f"{server}/next", json_path="data")
    assert list(res.output_for_node("items")["id"]) == [1, 2, 3]
    assert len(_Handler.seen) == 1


def test_json_output_with_csv_file_sink(mod, server, tmp_path):
    out = tmp_path / "items.csv"
    res = _run(
        mod, api_url=f"{server}/next", json_path="data", output_format="json",
        pagination={"next_url_path": "next"}, sinks=[{"kind": "file", "path": str(out)}],
    )
    assert len(res.output_for_node("items")) == 5
    assert list(pd.read_csv(out)["id"]) == [1, 2, 3, 4, 5]


def test_file_sink_append(mod, server, tmp_path):
    out = tmp_path / "items.jsonl"
    for _ in range(2):
        _run(mod, api_url=f"{server}/next", json_path="data",
             sinks=[{"kind": "file", "path": str(out), "if_exists": "append"}])
    assert len(out.read_text(encoding="utf-8").splitlines()) == 6


def test_pagination_config_is_validated(mod):
    with pytest.raises(Exception, match="unknown key"):
        mod.RestApiIngestionComponent(asset_name="a", api_url="http://x", pagination={"nxt": "a"})
    with pytest.raises(Exception, match="exactly one"):
        mod.RestApiIngestionComponent(
            asset_name="a", api_url="http://x", pagination={"next_url_path": "n", "page_param": "p"}
        )
    with pytest.raises(Exception, match="text/html"):
        mod.RestApiIngestionComponent(
            asset_name="a", api_url="http://x", output_format="text", pagination={"page_param": "p"}
        )
