"""Shared dlt-ingestion contract fields for SitemapCrawlerIngestionComponent: `pool`, and the
partition row filter (`partition_date_column` / `partition_static_column`) on the returned pages."""
import dagster as dg
import pandas as pd

from .conftest import FakeResponse, install_fake_dlt, install_fake_requests, load_component_module

SITEMAP = """<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>https://example.com/a</loc><lastmod>2024-01-01</lastmod></url>
</urlset>
"""

PAGES = pd.DataFrame({
    "doc_id": ["a", "b", "c"],
    "url": ["https://example.com/a", "https://example.com/b", "https://example.com/c"],
    "section": ["docs", "blog", "docs"],
    "updated_at": ["2024-01-01T10:00:00", "2024-01-02T10:00:00", "2024-01-02T12:00:00"],
})


def _fake_get(url, headers=None, timeout=None):
    if url.endswith("/robots.txt"):
        return FakeResponse(status_code=404)
    if url.endswith("sitemap.xml"):
        return FakeResponse(content=SITEMAP.encode("utf-8"))
    return FakeResponse(text="<html><head><title>A</title></head><body><p>Body</p></body></html>")


def _component(mod, **kw):
    return mod.SitemapCrawlerIngestionComponent(
        asset_name="docs_pages", sitemap_url="https://example.com/sitemap.xml",
        include_preview_metadata=False, request_delay_seconds=0, **kw,
    )


def test_pool_reaches_the_asset_definition():
    mod = load_component_module()
    assert _component(mod, pool="crawl_pool").build_defs(context=None).assets[0].op.pool == "crawl_pool"
    assert _component(mod).build_defs(context=None).assets[0].op.pool is None


def test_partition_date_column_filters_the_returned_pages_to_the_partition(monkeypatch):
    mod = load_component_module()
    install_fake_requests(monkeypatch, mod, get=_fake_get)
    install_fake_dlt(monkeypatch, mod, table_rows={"pages": PAGES})
    asset = _component(mod, partition_type="daily", partition_start="2024-01-01",
                       partition_date_column="updated_at").build_defs(context=None).assets[0]
    result = dg.materialize([asset], partition_key="2024-01-02", resources={"io_manager": dg.InMemoryIOManager()})
    assert sorted(result.output_for_node("docs_pages")["doc_id"]) == ["b", "c"]


def test_partition_static_column_filters_and_unpartitioned_runs_are_unchanged(monkeypatch):
    mod = load_component_module()
    install_fake_requests(monkeypatch, mod, get=_fake_get)
    install_fake_dlt(monkeypatch, mod, table_rows={"pages": PAGES})
    asset = _component(mod, partition_type="static", partition_values="docs,blog",
                       partition_static_column="section").build_defs(context=None).assets[0]
    result = dg.materialize([asset], partition_key="docs", resources={"io_manager": dg.InMemoryIOManager()})
    assert sorted(result.output_for_node("docs_pages")["doc_id"]) == ["a", "c"]
    plain = _component(mod, partition_date_column="updated_at").build_defs(context=None).assets[0]
    result = dg.materialize([plain], resources={"io_manager": dg.InMemoryIOManager()})
    assert len(result.output_for_node("docs_pages")) == 3
