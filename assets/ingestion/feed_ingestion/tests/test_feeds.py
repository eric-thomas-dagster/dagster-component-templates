from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import dagster as dg
import pytest
import json

pytest.importorskip("feedparser")
from ..component import FeedIngestionComponent, article_text, direct_link, google_news_feed, plain_text  # noqa: E402

NOW = datetime.now(timezone.utc)


def _rss(title, *items):
    body = "".join(f"<item><title>{t}</title><link>https://x.test/{i}</link><guid>{t}</guid>"
                   + (f"<pubDate>{format_datetime(NOW - timedelta(days=age))}</pubDate>" if age is not None else "")
                   + f"<description>&lt;p&gt;About {t}&lt;/p&gt;</description></item>" for i, (t, age) in enumerate(items))
    return f'<?xml version="1.0"?><rss version="2.0"><channel><title>{title}</title>{body}</channel></rss>'


PAGES = {
    "https://a.test/feed": _rss("A", ("old apples", 40), ("new apples", 1), ("undated pears", None)),
    "https://b.test/": '<html><head><link rel="alternate" type="application/rss+xml" href="/rss"></head></html>',
    "https://b.test/rss": _rss("B", ("fresh plums", 0)),
    "https://c.test/": "<html><body>No feed here</body></html>",
    "https://empty.test/": _rss("Quiet"),
}


@pytest.fixture(autouse=True)
def web(monkeypatch):
    class Answer:
        def __init__(self, url):
            self.url, self.text, self.status_code = url, PAGES.get(url), 200

        content = property(lambda self: self.text.encode("utf-8"))

        def raise_for_status(self):
            if self.text is None:
                raise OSError("404")

    monkeypatch.setattr("requests.get", lambda url, **kw: Answer(url))


def _run(**settings):
    defs = FeedIngestionComponent(asset_name="news", **settings).build_defs(None)
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    return result.output_for_node("news")


def test_newest_first_from_a_feed_and_from_a_page_that_points_to_one():
    out = _run(feeds=["https://a.test/feed", "https://b.test/"])
    assert list(out["title"]) == ["fresh plums", "new apples", "old apples", "undated pears"]
    assert list(out["feed"]) == ["B", "A", "A", "A"] and out["text"][0] == "About fresh plums"


def test_only_recent_items_and_the_words_asked_for():
    assert list(_run(feeds=["https://a.test/feed"], newer_than_days=7)["title"]) == ["new apples", "undated pears"]
    assert list(_run(feeds=["https://a.test/feed"], keywords=["PEARS", " "])["title"]) == ["undated pears"]
    assert list(_run(feeds=["https://a.test/feed"], max_items_per_feed=1)["title"]) == ["new apples"]


def test_one_broken_feed_does_not_stop_the_others():
    assert len(_run(feeds=["https://gone.test/", "https://c.test/", "https://b.test/rss"])) == 1
    with pytest.raises(Exception, match="gone.test"):
        _run(feeds=["https://gone.test/", "https://b.test/rss"], on_error="fail")
    with pytest.raises(Exception, match="doesn't say where its feed is"):
        _run(feeds=["https://c.test/"])


def test_a_quiet_feed_is_an_empty_table():
    out = _run(feeds=["https://empty.test/"])
    assert len(out) == 0 and "title" in out.columns


def test_addresses_are_checked():
    with pytest.raises(Exception, match="isn't a web address"):
        FeedIngestionComponent(asset_name="n", feeds=["dagster.io/blog"])
    with pytest.raises(Exception, match="at least one"):
        FeedIngestionComponent(asset_name="n", feeds=[" "])


def test_plain_text():
    assert plain_text("<p>One &amp; two</p><script>x()</script><ul><li>three</li></ul>") == "One & two\nthree"


def test_a_news_search_gives_the_article_itself():
    assert direct_link("http://www.bing.com/news/apiclick.aspx?ref=x&url=https%3a%2f%2fpaper.test%2fa%3fb%3d1&c=2") == "https://paper.test/a?b=1"
    assert direct_link("https://paper.test/a?url=https://other.test") == "https://paper.test/a?url=https://other.test"


ARTICLE = "<nav><p>Buy our paper today, it is the very best paper there is.</p></nav><article>" + "<p>The city bought seven hundred new buses this week.</p>" + "<p>" + "They run on batteries and are quiet. " * 9 + "</p></article>"


def test_google_news_gives_the_articles_themselves(monkeypatch):
    feed = google_news_feed("electric buses", "da-DK", 6.5)
    assert feed == "https://news.google.com/rss/search?q=electric%20buses%20when%3A7d&hl=da-DK&gl=DK&ceid=DK:da"
    item = '<item><title>City buys buses - The Paper</title><link>https://news.google.com/rss/articles/{0}?oc=5</link><guid>{0}</guid><description>City buys buses</description><source url="https://paper.test">The Paper</source></item>'
    monkeypatch.setitem(PAGES, feed, f'<?xml version="1.0"?><rss version="2.0"><channel><title>x</title>{item.format("AAA")}{item.format("BBB")}</channel></rss>')
    monkeypatch.setitem(PAGES, "https://news.google.com/rss/articles/AAA?oc=5", '<div data-n-a-sg="sig" data-n-a-ts="17"></div>')
    monkeypatch.setitem(PAGES, "https://paper.test/buses", ARTICLE)

    class Reply:
        text = ")]}\'\n\n" + json.dumps([["wrb.fr", "Fbv4je", json.dumps(["garturlres", "https://paper.test/buses", 1]), None, None, None, "0"], ["di", 5]])

        def raise_for_status(self):
            pass

    monkeypatch.setattr("requests.post", lambda *a, **k: Reply())
    out = _run(news_about=["electric buses"], news_language="da-DK", newer_than_days=6.5, read_articles=True).sort_values("id")
    assert list(out["link"]) == ["https://paper.test/buses", "https://news.google.com/rss/articles/BBB?oc=5"]
    assert list(out["title"]) == ["City buys buses"] * 2 and list(out["author"]) == ["The Paper"] * 2 and set(out["feed"]) == {"electric buses"}
    assert list(out["text"])[0].startswith("The city bought") and "best paper" not in list(out["text"])[0] and list(out["text"])[1] == ""


def test_article_text_without_an_article_on_the_page():
    assert article_text("<div><p>short</p><p>This is a paragraph with enough words to be part of it.</p></div>") == "This is a paragraph with enough words to be part of it."
