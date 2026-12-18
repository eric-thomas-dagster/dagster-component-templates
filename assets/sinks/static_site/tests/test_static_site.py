"""Every site type renders, escapes, feeds, archives, keeps the template in sync, and materializes in Dagster."""
import datetime as dt
import json
from pathlib import Path

import pandas as pd
import pytest

NOW = dt.datetime(2026, 12, 10, 9, 0)


def _site(mod, tmp_path, **kw):
    kw.setdefault("asset_name", "site")
    kw.setdefault("output_dir", str(tmp_path / "site"))
    return mod.StaticSiteComponent(**kw)


def _read(tmp_path, rel):
    return (tmp_path / "site" / rel).read_text(encoding="utf-8")


def test_blog_posts_feed_sitemap_and_archive(mod, tmp_path):
    rows = pd.DataFrame([
        {"headline": "Rainy week dinners", "date": "2026-12-08", "body": "## Soup\nUse **San Marzano**.\n\n- garlic\n- cream",
         "summary": "Soups & gnocchi", "tags": "weeknight, comfort"},
        {"headline": "Tapas <night>", "date": "2026-12-01", "body": "<script>alert(1)</script> hi"},
    ])
    c = _site(mod, tmp_path, site_type="blog", upstream_asset_key="posts", columns={"title": "headline"},
              site_title="Dinner Dates", base_url="https://x.github.io/d/")
    res = c.write(rows, now=NOW)
    assert res["pages"] == 3 and "feed.xml" in res["files"] and "sitemap.xml" in res["files"]
    index = _read(tmp_path, "index.html")
    assert index.index("Rainy week dinners") < index.index("Tapas &lt;night&gt;")
    post = _read(tmp_path, "posts/2026-12-08-rainy-week-dinners.html")
    assert "<h3>Soup</h3>" in post and "<strong>San Marzano</strong>" in post and "<li>garlic</li>" in post
    assert "Tapas &lt;night&gt; &rarr;" not in post and "&larr; Tapas &lt;night&gt;" in post
    other = _read(tmp_path, "posts/2026-12-01-tapas-night.html")
    assert "<script>alert" not in other and "&lt;script&gt;" in other
    feed = _read(tmp_path, "feed.xml")
    assert "<link>https://x.github.io/d/posts/2026-12-08-rainy-week-dinners.html</link>" in feed
    # next week's run adds a post and keeps the old ones
    c.write(pd.DataFrame([{"headline": "Holiday roast", "date": "2026-12-15", "body": "x"}]), now=NOW)
    assert [p["title"] for p in json.loads(_read(tmp_path, "data.json"))["posts"]] == ["Holiday roast", "Rainy week dinners", "Tapas <night>"]


def test_directory_filters_sort_rank_and_detail_pages(mod, tmp_path):
    rows = pd.DataFrame([
        {"title": "Pine Lake", "category": "Outdoors", "votes": 40, "price": 1450, "url": "javascript:alert(1)"},
        {"title": "Code Camp", "category": "STEM", "votes": 95, "price": 890, "url": "https://code.example"},
        {"title": "Arts", "category": "Arts", "votes": None, "price": 620},
    ])
    c = _site(mod, tmp_path, site_type="directory", upstream_asset_key="camps", filters=["category"], sort_by=["price"],
        fields=["price"], rank_by="votes", detail_pages=True, noun="camps")
    res = c.write(rows, now=NOW)
    html = _read(tmp_path, "index.html")
    assert html.index("#1</span>Code Camp") < html.index("#2</span>Pine Lake") < html.index("#3</span>Arts")
    assert '<span class="rank">#1</span>Code Camp' in html
    assert 'data-category="STEM"' in html and 'data-sort-price="890"' in html and 'data-value="Outdoors"' in html
    assert "Search 3 camps" in html and "1,450" in html
    assert "items/pine-lake.html" in res["files"]
    detail = _read(tmp_path, "items/code-camp.html")
    assert 'href="https://code.example"' in detail and 'href="../index.html"' in detail
    assert "javascript:" not in _read(tmp_path, "items/pine-lake.html")


def test_landing_from_document_and_form_rules(mod, tmp_path):
    doc = {"hero": {"headline": "Best week of summer", "subhead": "Ages 8-14", "cta": {"label": "Register", "href": "#signup"}},
           "features": [{"title": "Canoeing", "body": "Every **morning**"}],
           "form": {"action": "https://formspree.io/f/x", "fields": [{"name": "email", "label": "Email", "type": "email", "required": True},
                                                                    {"name": "week", "label": "Week", "type": "select", "options": ["June 8"]}]},
           "faq": [{"q": "Bring?", "a": "A list"}]}
    c = _site(mod, tmp_path, site_type="landing", content_asset_key="doc", site_title="Pine Lake")
    c.write(None, {"text": "```json\n" + json.dumps(doc) + "\n```"}, now=NOW)
    html = _read(tmp_path, "index.html")
    assert "Best week of summer" in html and "<strong>morning</strong>" in html
    assert 'action="https://formspree.io/f/x"' in html and 'type="email" required' in html and "<option>June 8</option>" in html
    doc["form"]["action"] = "http://insecure.example"
    with pytest.raises(ValueError, match="https"):
        c.write(None, doc, now=NOW)


def test_changelog_groups_and_map_points(mod, tmp_path):
    rows = pd.DataFrame([{"version": "v1.1", "date": "2026-12-09", "type": "Added", "text": "Dark mode"},
                         {"version": "v1.0", "date": "2026-11-01", "type": "fixed", "text": "Export"},
                         {"version": "v1.1", "date": "2026-12-09", "type": "fixed", "text": "Zeros"}])
    c = _site(mod, tmp_path, site_type="changelog", upstream_asset_key="changes", base_url="https://a.example/")
    c.write(rows, now=NOW)
    entries = json.loads(_read(tmp_path, "data.json"))["entries"]
    assert [e["version"] for e in entries] == ["v1.1", "v1.0"] and len(entries[0]["changes"]) == 2
    assert 'class="ctype added"' in _read(tmp_path, "index.html") and "index.html#v1-1" in _read(tmp_path, "feed.xml")

    pts = pd.DataFrame([{"name": "Fitzgerald", "latitude": 46.99, "longitude": -85.11, "depth": 162},
                        {"name": "Nowhere", "latitude": None, "longitude": 1}, {"name": "Bad", "latitude": 200, "longitude": 1}])
    m = _site(mod, tmp_path, site_type="map", upstream_asset_key="wrecks", columns={"title": "name", "lat": "latitude", "lon": "longitude"},
              fields=["depth"])
    m.write(pts, now=NOW)
    html = _read(tmp_path, "index.html")
    assert "leaflet" in html and '"title": "Fitzgerald"' in html and "Nowhere" not in html and "Depth: 162" in html


def test_validation_style_and_template_sync(mod, tmp_path):
    with pytest.raises(ValueError, match="upstream_asset_key"):
        _site(mod, tmp_path, site_type="blog")
    with pytest.raises(ValueError, match="colors"):
        _site(mod, tmp_path, site_type="blog", upstream_asset_key="x", colors={"nope": "#000"})
    with pytest.raises(ValueError, match="<"):
        _site(mod, tmp_path, site_type="blog", upstream_asset_key="x", custom_css="</style><script>")
    c = _site(mod, tmp_path, site_type="changelog", upstream_asset_key="x", theme="auto", theme_toggle=True,
              colors={"accent": "#ff0000"}, font_family="Georgia, serif", custom_css=".x{color:red}")
    c.write(pd.DataFrame([{"version": "v1", "text": "x"}]), now=NOW)
    html = _read(tmp_path, "index.html")
    assert "--accent:#ff0000" in html and "Georgia, serif" in html and ".x{color:red}" in html
    assert "prefers-color-scheme: dark" in html and 'id="theme-btn"' in html
    published = (Path(mod.__file__).parent / "template.html.j2").read_text(encoding="utf-8")
    assert published.rstrip() == mod.SITE_TEMPLATE.rstrip()


def test_template_url_and_dagster_materialize(mod, tmp_path, monkeypatch):
    import dagster as dg
    monkeypatch.setattr(mod, "fetch_template", lambda url, env=None: "<p>{{ site.title }}: {{ posts|length }}</p>")
    c = _site(mod, tmp_path, site_type="blog", upstream_asset_key="posts", site_title="T", template_url="https://raw.example/t.j2")
    c.write(pd.DataFrame([{"title": "a", "body": "b"}]), now=NOW)
    assert _read(tmp_path, "index.html") == "<p>T: 1</p>"

    @dg.asset
    def posts():
        return pd.DataFrame([{"title": "Hello", "date": "2026-12-01", "body": "World"}])

    site = _site(mod, tmp_path, site_type="blog", upstream_asset_key="posts", asset_name="blog_site", keep_posts=False)
    defs = site.build_defs(None)
    result = dg.materialize([posts, *defs.assets])
    assert result.success
    out = result.output_for_node("blog_site")
    assert out["pages"] == 2 and Path(out["index_path"]).is_file()


CHAT = {"graphql_url": "https://acme.dagster.cloud/prod/graphql", "location_name": "bot", "asset_key": "web_answer",
        "run_tags": {"dagster/priority": 10}, "run_url_base": "https://acme.dagster.cloud/prod",
        "examples": ["What is an asset?"], "welcome": "Ask me about **Dagster**."}


def test_chat_page_and_function_hold_no_token(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("DAGSTER_API_TOKEN", "secret-token-value")
    with pytest.raises(ValueError, match="chat block"):
        _site(mod, tmp_path, site_type="chat")
    c = _site(mod, tmp_path, site_type="chat", chat=CHAT, site_title="Ask Dagster")
    out = c.write(now=NOW)
    assert sorted(out["files"]) == ["api/_who.js", "api/ask.js", "index.html", "vercel.json"]
    html, js = _read(tmp_path, "index.html"), _read(tmp_path, "api/ask.js")
    assert 'id="askform"' in html and "What is an asset?" in html and "<strong>Dagster</strong>" in html and "api/ask" in html
    assert "secret-token-value" not in html + js and "DAGSTER_API_TOKEN" in js
    cfg = json.loads(js.split("const CFG = ", 1)[1].split(";\n", 1)[0])
    assert cfg["asset_key"] == ["web_answer"] and cfg["run_tags"] == {"dagster/priority": "10", "dagster/isolation": "disabled"}
    assert cfg["in_process"] is True and cfg["graphql_url"].endswith("/graphql")


def test_dates_render_readably_and_other_change_type_has_no_badge(mod, tmp_path):
    import datetime as dt
    assert mod._fmt("2026-11-06 13:08:22+00:00") == "Nov 6, 2026"
    assert mod._fmt("2026-12-01T12:39:22Z") == "Dec 1, 2026"
    assert mod._fmt(dt.date(2026, 3, 9)) == "Mar 9, 2026"
    assert mod._fmt("v1.13.33") == "v1.13.33" and mod._fmt(47888) == "47,888"
    doc = {"entries": [{"version": "1.0", "date": "2026-12-10", "changes": [{"text": "Faster ticks"}, {"type": "fixed", "text": "A bug"}]}]}
    out = mod.StaticSiteComponent(asset_name="c", site_type="changelog", output_dir=str(tmp_path / "c"), site_title="C",
                                  content_asset_key="doc").write(content=doc)
    html = open(out["index_path"], encoding="utf-8").read()
    assert 'class="ctype fixed"' in html and 'class="ctype other"' not in html and "Faster ticks" in html


def test_long_fields_span_the_card_and_empty_cta_is_hidden(mod, tmp_path):
    rows = [{"title": "AWS MCP", "install": "dagster-component add aws_api_mcp_server", "stars": 3}]
    out = mod.StaticSiteComponent(asset_name="d", site_type="directory", output_dir=str(tmp_path / "d"), site_title="D",
                                  upstream_asset_key="r", fields=["install", "stars"]).write(rows=rows)
    html = open(out["index_path"], encoding="utf-8").read()
    assert '<div class="f wide"><div class="l">Install</div>' in html and '<div class="f"><div class="l">Stars</div>' in html
    doc = {"hero": {"headline": "Hi"}, "cta": {"href": "https://example.com"}}
    out = mod.StaticSiteComponent(asset_name="l", site_type="landing", output_dir=str(tmp_path / "l"), site_title="L",
                                  content_asset_key="doc").write(content=doc)
    assert 'class="cta-band"' not in open(out["index_path"], encoding="utf-8").read()
