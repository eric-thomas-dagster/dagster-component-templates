"""newest_file (glob by modified time / name, or date_probe over http(s)) and download_cache_dir. Real files and a
real loopback HTTP server; nothing mocked."""
import http.server
import os
import threading
import time
from datetime import datetime

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(comp):
    (asset_def,) = comp.build_defs(None).assets
    res = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return res.output_for_node(asset_def.node_def.name)


@pytest.fixture()
def server(tmp_path):
    root = tmp_path / "www"
    root.mkdir()
    hits = []

    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(root), **kw)

        def do_GET(self):
            hits.append(("GET", self.path))
            return super().do_GET()

        def do_HEAD(self):
            hits.append(("HEAD", self.path))
            return super().do_HEAD()

        def log_message(self, *a):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    yield root, f"http://127.0.0.1:{httpd.server_address[1]}", hits
    httpd.shutdown()


def test_newest_by_name_and_modified(mod, tmp_path):
    for name, v in [("orders_2024-01.csv", 1), ("orders_2024-03.csv", 3), ("orders_2024-02.csv", 2)]:
        (tmp_path / name).write_text(f"v\n{v}\n", encoding="utf-8")
    old = time.time() - 1000
    os.utime(tmp_path / "orders_2024-03.csv", (old, old))  # newest name, oldest mtime
    pattern = str(tmp_path / "orders_*.csv")
    assert mod._newest_file(pattern, "name").endswith("orders_2024-03.csv")
    assert not mod._newest_file(pattern, "modified").endswith("orders_2024-03.csv")
    df = _materialize(mod.FileIngestionComponent(asset_name="orders", file_path=pattern, newest_file="name"))
    assert list(df["v"]) == [3]


def test_no_match_raises(mod, tmp_path):
    with pytest.raises(FileNotFoundError):
        mod._newest_file(str(tmp_path / "nope_*.csv"), "name")


def test_date_probe_over_http_steps_back_to_the_latest_published(mod, server):
    root, base, hits = server
    (root / "trips_2024-01.csv").write_text("v\n1\n", encoding="utf-8")
    (root / "trips_2024-02.csv").write_text("v\n2\n", encoding="utf-8")
    url = mod._newest_file(f"{base}/trips_%Y-%m.csv", "date_probe", now=datetime(2024, 4, 15))
    assert url == f"{base}/trips_2024-02.csv"
    assert [p for m, p in hits if m == "HEAD"] == ["/trips_2024-04.csv", "/trips_2024-03.csv", "/trips_2024-02.csv"]
    with pytest.raises(FileNotFoundError):
        mod._newest_file(f"{base}/trips_%Y-%m.csv", "date_probe", now=datetime(2025, 6, 1), probe_limit=2)


def test_glob_modes_refuse_http(mod):
    with pytest.raises(ValueError, match="date_probe"):
        mod._newest_file("https://example.invalid/x_*.csv", "name")


def test_download_cache_dir_fetches_once(mod, server, tmp_path):
    root, base, hits = server
    (root / "data.csv").write_text("v\n7\n", encoding="utf-8")
    comp = mod.FileIngestionComponent(asset_name="d", file_path=f"{base}/data.csv", download_cache_dir=str(tmp_path / "cache"))
    assert list(_materialize(comp)["v"]) == [7]
    assert list(_materialize(comp)["v"]) == [7]
    assert [p for m, p in hits if m == "GET"] == ["/data.csv"]
    assert len(os.listdir(tmp_path / "cache")) == 1


def test_defaults_unchanged(mod):
    c = mod.FileIngestionComponent(asset_name="d", file_path="x.csv")
    assert c.newest_file == "none" and c.download_cache_dir is None
