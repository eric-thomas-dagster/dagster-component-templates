"""Read what is new from blogs, news sites, podcasts, YouTube channels and release pages.

They all publish a feed (RSS or Atom). Give the feed's address, or the address of the page itself: most pages say where
their feed is, and this looks it up. Give it a subject, and it looks that up in Google News. One row per item, newest
first, with its title, link, text and date.
"""
import html
import json
import math
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from typing import Any, Dict, List, Literal, Optional
from urllib.parse import parse_qs, quote, urljoin, urlsplit

import dagster as dg
import pandas as pd
from pydantic import Field, field_validator, model_validator

COLUMNS = ["feed", "title", "link", "text", "author", "published", "id", "feed_url"]
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; feed reader)", "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, text/html;q=0.8, */*;q=0.5"}


def direct_link(link: str) -> str:
    """The article itself, when a news search (Bing) sends its readers there through an address of its own."""
    at = urlsplit(link)
    if at.netloc.lower().endswith("bing.com") and at.path.lower().endswith("/apiclick.aspx"):
        return (parse_qs(at.query).get("url") or [link])[0]
    return link


class _FeedLinks(HTMLParser):
    """The feeds a web page says it has."""

    def __init__(self):
        super().__init__()
        self.found: List[str] = []

    def handle_starttag(self, tag, attrs):
        a = {k: v or "" for k, v in attrs}
        if tag == "link" and "alternate" in a.get("rel", "").lower() and re.search(r"(rss|atom)\+xml", a.get("type", "").lower()) and a.get("href"):
            self.found.append(a["href"])


def plain_text(value: str) -> str:
    """Text without the markup feeds put around it."""
    value = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", value or "")
    value = re.sub(r"(?i)<br\s*/?>|</(p|div|li|h[1-6]|tr)>", "\n", value)
    value = html.unescape(re.sub(r"<[^>]+>", " ", value))
    lines = (re.sub(r"[^\S\n]+", " ", line).strip() for line in value.split("\n"))
    return "\n".join(line for line in lines if line)


GOOGLE_NEWS = "https://news.google.com"


def google_news_feed(subject: str, language: str = "en-US", days: Optional[float] = None) -> str:
    """The feed of a Google News search. `days` is part of the search, so its 100 places go to recent articles."""
    lang, _, country = language.partition("-")
    country = (country or "US").upper()
    words = subject.strip() + (f" when:{math.ceil(days)}d" if days else "")
    return f"{GOOGLE_NEWS}/rss/search?q={quote(words)}&hl={lang}-{country}&gl={country}&ceid={country}:{lang}"


def google_news_addresses(links: List[str], timeout: float) -> Dict[str, str]:
    """{Google News link: the article's own address}. Google News only gives links to itself, so ask it where each one
    goes, as its pages do. A link it doesn't answer for is left out, and once it says it is asked too often, this stops."""
    import requests

    stopped: List[bool] = []

    def details(link: str) -> Optional[tuple]:
        if stopped:
            return None
        try:
            article = urlsplit(link).path.rsplit("/", 1)[-1]
            page = requests.get(link, headers=_HEADERS, timeout=timeout)
            if page.status_code == 429:
                stopped.append(True)
                return None
            page.raise_for_status()
            stamp, signature = (re.search(f'data-n-a-{k}="([^"]+)"', page.text) for k in ("ts", "sg"))
            return (link, article, int(stamp[1]), signature[1]) if stamp and signature else None
        except (requests.RequestException, OSError, ValueError):
            return None

    with ThreadPoolExecutor(3) as pool:
        known = [d for d in pool.map(details, links) if d]
    found: Dict[str, str] = {}
    for start in range(0, len(known), 25):
        some = known[start:start + 25]
        where = ["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None, None, None, 0, 1]
        asked = [["Fbv4je", json.dumps(["garturlreq", [where, "X", "X", 1, [1, 1, 1], 1, 1, None, 0, 0, None, 0], article, stamp, signature]), None, str(n)]
                 for n, (_, article, stamp, signature) in enumerate(some)]
        try:
            answer = requests.post(f"{GOOGLE_NEWS}/_/DotsSplashUi/data/batchexecute", data={"f.req": json.dumps([asked])}, headers=_HEADERS, timeout=timeout)
            answer.raise_for_status()
            for line in answer.text.splitlines():
                for part in json.loads(line) if line.startswith("[[") else []:
                    if part[0] == "wrb.fr" and part[2]:
                        address = json.loads(part[2])[1]
                        if isinstance(address, str) and address.startswith("http"):
                            found[some[int(part[-1])][0]] = address
        except (requests.RequestException, OSError, ValueError, IndexError, TypeError):
            continue
    return found


class _Paragraphs(HTMLParser):
    """The paragraphs of a page, and which of them are in its <article>."""
    _SKIP = {"script", "style", "nav", "footer", "aside", "form", "figure", "noscript"}

    def __init__(self):
        super().__init__()
        self.skip, self.article, self.open, self.parts = 0, 0, None, []

    def handle_starttag(self, tag, attrs):
        self.skip += tag in self._SKIP
        self.article += tag == "article"
        if tag == "p":
            self._close()
            self.open = [] if not self.skip else None

    def handle_endtag(self, tag):
        self.skip = max(0, self.skip - (tag in self._SKIP))
        if tag in ("p", "article"):
            self._close()
        self.article = max(0, self.article - (tag == "article"))

    def handle_data(self, data):
        if self.open is not None and not self.skip:
            self.open.append(data)

    def _close(self):
        text = re.sub(r"\s+", " ", "".join(self.open or [])).strip()
        if len(text) > 40:
            self.parts.append((bool(self.article), text))
        self.open = None


def article_text(page: str) -> str:
    """The text of the article on a page."""
    reader = _Paragraphs()
    reader.feed(page)
    inside = [t for in_article, t in reader.parts if in_article]
    return "\n".join(dict.fromkeys(inside if sum(map(len, inside)) > 300 else [t for _, t in reader.parts]))


def _when(entry: Any) -> Optional[datetime]:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    try:
        return datetime(*parsed[:6], tzinfo=timezone.utc) if parsed else None
    except (TypeError, ValueError):
        return None


def read_feed(url: str, timeout: float) -> Any:
    """The feed at this address, or the one the page at this address points to."""
    import feedparser
    import requests

    def get(address: str) -> Any:
        response = requests.get(address, headers=_HEADERS, timeout=timeout)
        response.raise_for_status()
        return response

    response = get(url)
    feed = feedparser.parse(response.content)
    if feed.entries or feed.version:
        return feed
    links = _FeedLinks()
    links.feed(response.text)
    if not links.found:
        raise ValueError("this isn't a feed, and the page doesn't say where its feed is")
    feed = feedparser.parse(get(urljoin(response.url, links.found[0])).content)
    if not feed.entries and not feed.version:
        raise ValueError("the page points to a feed that can't be read")
    return feed


class FeedIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Read the newest items of blogs, news sites, podcasts, YouTube channels and other feeds into one table.

    Example:
        ```yaml
        type: dagster_community_components.FeedIngestionComponent
        attributes:
          asset_name: news
          feeds:
            - https://dagster.io/rss.xml
            - https://github.com/dagster-io/dagster/releases.atom
          newer_than_days: 7
        ```
    """

    asset_name: str = Field(description="Output asset name.")
    feeds: Optional[List[str]] = Field(default=None, description="The feeds to read (RSS or Atom), or the pages they belong to: a blog, a YouTube channel, a podcast. When a page says where its feed is, that feed is read. Leave empty to only follow news_about.")
    news_about: Optional[List[str]] = Field(default=None, description="Subjects to follow in Google News, e.g. 'electric buses' or '\"Acme Coffee\" -recipe'. Up to 100 articles each, with the paper's name and the article's own address.")
    news_language: str = Field(default="en-US", description="Language and country of the news, like en-US, en-GB, de-DE or da-DK.")
    read_articles: bool = Field(default=False, description="Also open each article and take its text, when the feed only has a line or none. Google News has none. Articles that can't be read, like those behind a paywall, keep what the feed says.")
    max_items_per_feed: int = Field(default=20, ge=1, le=1000, description="The most items to take from each feed or subject, newest first.")
    newer_than_days: Optional[float] = Field(default=None, gt=0, description="Only items from the last so many days. Items without a date are kept. Leave empty for everything the feed has.")
    keywords: Optional[List[str]] = Field(default=None, description="Only items that mention one of these, in the title or the text. Leave empty for all of them.")
    max_text_characters: int = Field(default=5000, ge=0, description="Cut each item's text after this many characters. 0 keeps all of it.")
    on_error: Literal["skip", "fail"] = Field(default="skip", description="When one feed can't be read: 'skip' goes on with the others (it still fails when none could be read). 'fail' stops at the first one.")
    timeout_seconds: float = Field(default=30, gt=0, description="Seconds to wait for each address to answer.")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @field_validator("feeds", mode="after")
    @classmethod
    def _addresses(cls, value: Optional[List[str]]) -> List[str]:
        urls = list(dict.fromkeys(u.strip() for u in value or [] if u.strip()))
        wrong = [u for u in urls if not re.match(r"https?://", u, re.I)]
        if wrong:
            raise ValueError(f"feeds: {wrong[0]!r} isn't a web address. It has to start with https://")
        return urls

    @field_validator("news_language")
    @classmethod
    def _language(cls, value: str) -> str:
        if not re.fullmatch(r"[a-z]{2,3}(-[A-Za-z]{2})?", value.strip()):
            raise ValueError("news_language: give a language and a country, like en-US or da-DK")
        return value.strip()

    @model_validator(mode="after")
    def _something_to_read(self) -> "FeedIngestionComponent":
        if not self.feeds and not any(s.strip() for s in self.news_about or []):
            raise ValueError("Give at least one address in feeds, or one subject in news_about")
        return self

    def _sources(self) -> Dict[str, str]:
        """{address: what to call it}: the feeds go by the name they have, a subject by its own words."""
        subjects = dict.fromkeys(s.strip() for s in self.news_about or [] if s.strip())
        return {**{u: "" for u in self.feeds or []},
                **{google_news_feed(s, self.news_language, self.newer_than_days): s for s in subjects}}

    def _finish(self, rows: List[Dict[str, Any]], log: Any) -> None:
        """What takes a request for each item: where Google News links go, and the text of the articles."""
        import requests

        google = [r for r in rows if r["link"].startswith(f"{GOOGLE_NEWS}/")]
        if google:
            found = google_news_addresses([r["link"] for r in google], self.timeout_seconds)
            for r in google:
                r["link"] = found.get(r["link"], r["link"])
            if len(found) < len(google):
                log.warning(f"Google News didn't say where {len(google) - len(found)} of its {len(google)} links go, which happens when it is asked often. Those keep the Google News link.")
        if not self.read_articles:
            return

        def read(row: Dict[str, Any]) -> bool:
            try:
                page = requests.get(row["link"], headers=_HEADERS, timeout=self.timeout_seconds)
                page.raise_for_status()
                text = article_text(page.text)
            except (requests.RequestException, OSError, ValueError):
                return False
            if len(text) > len(row["text"]):
                row["text"] = text[: self.max_text_characters] if self.max_text_characters else text
            return bool(text)

        short = [r for r in rows if len(r["text"]) < 600 and r["link"].startswith("http") and not r["link"].startswith(f"{GOOGLE_NEWS}/")]
        with ThreadPoolExecutor(8) as pool:
            done = sum(pool.map(read, short))
        log.info(f"Read {done} of {len(short)} articles.")

    def _rows(self, url: str, now: datetime, name: str = "") -> List[Dict[str, Any]]:
        feed = read_feed(url, self.timeout_seconds)
        rows = []
        for entry in feed.entries:
            when = _when(entry)
            if self.newer_than_days and when and when < now - timedelta(days=self.newer_than_days):
                continue
            title = plain_text(entry.get("title", ""))
            body = max([c.get("value") or "" for c in entry.get("content") or []] + [entry.get("summary") or ""], key=len)
            text = plain_text(body)
            if self.keywords and not any(k.strip().lower() in f"{title}\n{text}".lower() for k in self.keywords if k.strip()):
                continue
            link = entry.get("link") or next((e.get("href") for e in entry.get("enclosures") or [] if e.get("href")), "")
            link = direct_link(link)
            source = entry.get("source") or {}  # a news search names the paper here
            if link.startswith(f"{GOOGLE_NEWS}/"):  # its text is only the headline again, which ends in the paper's name
                title, text = title.removesuffix(f" - {source.get('title')}"), ""
            rows.append({
                "feed": name or plain_text(feed.feed.get("title", "")) or url, "title": title, "link": link,
                "text": text[: self.max_text_characters] if self.max_text_characters else text,
                "author": entry.get("author") or source.get("title") or entry.get("news_source") or "", "published": when, "id": entry.get("id") or link or title, "feed_url": url,
            })
        rows.sort(key=lambda r: r["published"] or datetime.min.replace(tzinfo=timezone.utc), reverse=True)
        return rows[: self.max_items_per_feed]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), group_name=self.group_name, kinds={"python"},
            description=self.description or "The newest items of the feeds, newest first.",
        )
        def _asset(context: dg.AssetExecutionContext) -> pd.DataFrame:
            now = datetime.now(timezone.utc)
            rows: List[Dict[str, Any]] = []
            failed: Dict[str, str] = {}
            sources = component._sources()
            for url, name in sources.items():
                try:
                    mine = component._rows(url, now, name)
                except Exception as e:
                    if component.on_error == "fail":
                        raise RuntimeError(f"{url} could not be read: {e}") from e
                    failed[url] = str(e)
                    context.log.warning(f"{url} could not be read, so it was left out: {e}")
                    continue
                context.log.info(f"{name or url}: {len(mine)} items")
                rows += mine
            if len(failed) == len(sources):
                raise RuntimeError("None of the feeds could be read. " + "; ".join(f"{u}: {e}" for u, e in list(failed.items())[:3]))
            rows = list({r["id"]: r for r in reversed(rows)}.values())[::-1]
            component._finish(rows, context.log)
            out = pd.DataFrame(rows, columns=COLUMNS)
            out["published"] = pd.to_datetime(out["published"], utc=True)
            out = out.sort_values("published", ascending=False, na_position="last").reset_index(drop=True)
            context.add_output_metadata({
                "dagster/row_count": len(out), "feeds": len(sources), "feeds_that_failed": len(failed),
                "preview": dg.MetadataValue.md(out[["published", "feed", "title", "link"]].head(20).to_markdown(index=False) if len(out) else "Nothing new."),
            })
            return out

        return dg.Definitions(assets=[_asset])
