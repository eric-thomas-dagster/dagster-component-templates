"""Scheduled report delivery: on a cron schedule, send a snapshot of a site page (a static_site dashboard, workbook
or summary, or any web page) by email and / or to Slack and Microsoft Teams.

Each delivery carries:

- a rendered **image (PNG) or PDF** of the page, taken in headless Chromium with Playwright (`render: png | pdf`);
  `render: none` skips the browser (the lighter path: no Chromium needed on the run host),
- the **headline numbers** inline, computed in Python from the same rows the page is built from (`upstream_asset_key`
  + `headlines`), each with its change since the previous period when `period` is set,
- a **link to the live page**, with the delivery's filters encoded the way the page reads them, so "this dashboard,
  filtered to team X" opens on exactly what was sent.

Filters (`filters`, `search`, `ranges`, `date_from` / `date_to`, `tab`) are applied three ways at once: to the page
that is rendered, to the link, and to the rows the headline numbers come from. A static_site dashboard reads them
from the query string (`?f.team=X|Y&r.cost=0~100&from=2026-01-01`), a workbook from `#v=<base64 JSON>`; `page_type:
auto` picks the encoding from the page itself.

What is rendered:

- `site_asset_key` (a static_site asset built earlier in the same run, or kept on persistent storage) or `site_dir`
  (a folder): the folder is served on 127.0.0.1 for the length of the render, and `page_path` (e.g. `dashboard`) is
  opened in it. Pages that fetch files (a workbook's data.parquet) need this rather than file://.
- otherwise `page_url`, the published page (Vercel, Netlify, GitHub Pages...). `render_header_env_vars` adds headers
  from env vars, e.g. a deployment-protection bypass token.

Channels (each optional; every secret is an env var NAME, read at run time):

- `email`: provider `smtp` (host / port / STARTTLS, username and password env vars), `resend` or `sendgrid` (API key
  env var). HTML body with the headline cards, the image inline (cid) and the PNG / PDF attached.
- `slack`: an incoming-webhook URL env var (Block Kit message; the image shows when `snapshot_base_url` makes it
  public), or a bot token env var + channel (the image is uploaded to the message's thread).
- `teams`: a Teams Workflows / incoming-webhook URL env var (an Adaptive Card; the image shows when public).

`dry_run: true` builds everything (the snapshot, the email as a .eml file, the Slack and Teams JSON) into
`output_dir` and sends nothing.
"""
import base64
import functools
import html
import http.server
import json
import math
import mimetypes
import os
import re
import smtplib
import threading
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import make_msgid
from typing import Any, Dict, List, Literal, Optional, Tuple, Union
from urllib.parse import quote, urlencode, urlsplit, urlunsplit

import dagster as dg
from pydantic import Field, model_validator


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


# ---------------------------------------------------------------------------- rows, filters, headline numbers

_PERIOD_DAYS = {"day": 1, "week": 7, "month": 30, "quarter": 90}


def to_records(value: Any) -> List[Dict[str, Any]]:
    """A DataFrame (pandas / polars), a list of dicts, or {rows: [...]} -> list of dicts."""
    if value is None:
        return []
    if hasattr(value, "to_dicts"):  # polars
        return list(value.to_dicts())
    if hasattr(value, "to_dict") and hasattr(value, "columns"):  # pandas
        return list(value.to_dict(orient="records"))
    if isinstance(value, dict):
        for k in ("rows", "records", "data", "items"):
            if isinstance(value.get(k), list):
                return [dict(r) for r in value[k] if isinstance(r, dict)]
        return [value]
    if isinstance(value, (list, tuple)):
        return [dict(r) for r in value if isinstance(r, dict)]
    raise TypeError(f"rows: expected a DataFrame or a list of dicts, got {type(value).__name__}")


def _is_null(v: Any) -> bool:
    return v is None or v == "" or (isinstance(v, float) and math.isnan(v)) or (hasattr(v, "__class__") and v.__class__.__name__ in ("NaTType", "NAType"))


def parse_time(v: Any) -> Optional[datetime]:
    """A datetime, date, pandas Timestamp, epoch seconds / ms, or an ISO string -> aware UTC datetime."""
    if _is_null(v):
        return None
    if hasattr(v, "to_pydatetime"):
        v = v.to_pydatetime()
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if hasattr(v, "year") and hasattr(v, "month") and hasattr(v, "day"):  # a date
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc)
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / 1000 if v > 1e12 else v, tz=timezone.utc)
    s = str(v).strip().replace("Z", "+00:00")
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def resolve_date(value: Optional[str], now: Optional[datetime] = None) -> Optional[str]:
    """'2026-01-31' stays; a preset like 30d / 12w / 6m / 1y becomes the date that far back (UTC), as the dashboard's presets do."""
    if not value:
        return None
    m = re.fullmatch(r"\s*(\d+)\s*([dwmy])\s*", str(value))
    if not m:
        return str(value).strip()
    now = now or datetime.now(timezone.utc)
    n, unit = int(m.group(1)), m.group(2)
    if unit == "d":
        d = now - timedelta(days=n)
    elif unit == "w":
        d = now - timedelta(weeks=n)
    elif unit == "m":
        month = now.month - n
        year = now.year + (month - 1) // 12
        month = (month - 1) % 12 + 1
        d = now.replace(year=year, month=month, day=min(now.day, 28))
    else:
        d = now.replace(year=now.year - n)
    return d.date().isoformat()


def _key(v: Any) -> str:
    return "(empty)" if _is_null(v) else str(v)


def _as_list(v: Any) -> List[Any]:
    if v is None:
        return []
    return list(v) if isinstance(v, (list, tuple, set)) else [v]


def filter_rows(rows: List[Dict[str, Any]], *, filters: Optional[Dict[str, Any]] = None, search: Optional[Dict[str, str]] = None,
                ranges: Optional[Dict[str, List[Optional[float]]]] = None, time_column: Optional[str] = None,
                date_from: Optional[str] = None, date_to: Optional[str] = None) -> List[Dict[str, Any]]:
    """The rows a static_site dashboard shows for these filters: value lists ('(empty)' matches a blank), case-insensitive
    contains, inclusive numeric ranges, and an inclusive date range on time_column (date_to covers that whole day)."""
    fsets = {c: {_key(x) if x is not None else "(empty)" for x in _as_list(v)} for c, v in (filters or {}).items() if _as_list(v)}
    qs = {c: str(t).lower() for c, t in (search or {}).items() if t not in (None, "")}
    rs = {c: (r + [None, None])[:2] for c, r in ((c, _as_list(r)) for c, r in (ranges or {}).items())}
    lo = parse_time(resolve_date(date_from)) if date_from else None
    hi = parse_time(resolve_date(date_to)) + timedelta(days=1) - timedelta(microseconds=1) if date_to else None
    out = []
    for r in rows:
        if time_column and (lo or hi):
            t = parse_time(r.get(time_column))
            if t is None or (lo and t < lo) or (hi and t > hi):
                continue
        if any(_key(r.get(c)) not in s for c, s in fsets.items()):
            continue
        if any(q not in ("" if _is_null(r.get(c)) else str(r.get(c))).lower() for c, q in qs.items()):
            continue
        ok = True
        for c, (a, b) in rs.items():
            try:
                x = float(r.get(c))
            except (TypeError, ValueError):
                ok = False
                break
            if math.isnan(x) or (a is not None and x < float(a)) or (b is not None and x > float(b)):
                ok = False
                break
        if ok:
            out.append(r)
    return out


def matches_where(r: Dict[str, Any], where: Optional[Dict[str, Any]]) -> bool:
    return all(_key(r.get(c)) in {_key(x) for x in _as_list(v)} for c, v in (where or {}).items())


def aggregate(rows: List[Dict[str, Any]], agg: str = "count", value: Optional[str] = None,
              where: Optional[Dict[str, Any]] = None) -> Optional[float]:
    """count / count_distinct / sum / avg / min / max over rows matching where, as the dashboard aggregates
    (blank and non-numeric values are skipped; count counts rows)."""
    sel = [r for r in rows if matches_where(r, where)]
    if agg == "count":
        return float(len(sel)) if value is None else float(sum(1 for r in sel if not _is_null(r.get(value))))
    if agg == "count_distinct":
        return float(len({_key(r.get(value)) for r in sel if not _is_null(r.get(value))}))
    nums = []
    for r in sel:
        try:
            x = float(r.get(value))
        except (TypeError, ValueError):
            continue
        if not math.isnan(x):
            nums.append(x)
    if agg == "sum":
        return float(sum(nums))
    if not nums:
        return None
    return {"avg": sum(nums) / len(nums), "min": min(nums), "max": max(nums)}[agg]


def period_windows(rows: List[Dict[str, Any]], time_column: str, period: str, anchor: str = "now",
                   now: Optional[datetime] = None) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], datetime]:
    """(this period's rows, the previous period's rows, the anchor): the last day / 7 / 30 / 90 days ending now (or at
    the newest row with anchor latest) and the same length before that."""
    times = [(parse_time(r.get(time_column)), r) for r in rows]
    if anchor == "latest":
        known = [t for t, _ in times if t is not None]
        end = max(known) if known else (now or datetime.now(timezone.utc))
        end = end + timedelta(microseconds=1)
    else:
        end = now or datetime.now(timezone.utc)
    span = timedelta(days=_PERIOD_DAYS[period])
    cur = [r for t, r in times if t is not None and end - span <= t < end]
    prev = [r for t, r in times if t is not None and end - 2 * span <= t < end - span]
    return cur, prev, end


def format_value(v: Optional[float], fmt: str = "number", currency: str = "USD") -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "–"
    if fmt == "percent":
        return f"{v * 100:.1f}%"
    if fmt == "duration":
        s = int(round(v))
        h, rem = divmod(s, 3600)
        m, sec = divmod(rem, 60)
        return f"{h}h {m}m" if h else (f"{m}m {sec}s" if m else f"{sec}s")
    if fmt == "compact":
        for div, suf in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
            if abs(v) >= div:
                return f"{v / div:.1f}{suf}"
        return f"{v:,.0f}" if float(v).is_integer() else f"{v:,.2f}"
    if fmt == "currency":
        sym = {"USD": "$", "EUR": "€", "GBP": "£", "JPY": "¥"}.get(currency.upper(), currency.upper() + " ")
        return f"{'-' if v < 0 else ''}{sym}{abs(v):,.2f}"
    return f"{v:,.0f}" if float(v).is_integer() else f"{v:,.2f}"


def change_text(cur: Optional[float], prev: Optional[float], good: str = "up") -> Tuple[str, str]:
    """('+12.5%', 'good' | 'bad' | 'flat') for the change from prev to cur."""
    if cur is None or prev is None:
        return "", "flat"
    if prev == 0:
        if cur == 0:
            return "0%", "flat"
        pct_text, up = "new", cur > 0
    else:
        pct = (cur - prev) / abs(prev) * 100
        if abs(pct) < 0.05:
            return "0%", "flat"
        pct_text, up = f"{pct:+.1f}%", pct > 0
    tone = "flat" if good == "none" else ("good" if up == (good == "up") else "bad")
    return pct_text, tone


# ---------------------------------------------------------------------------- the page link

def dashboard_query(filters: Optional[Dict[str, Any]] = None, search: Optional[Dict[str, str]] = None,
                    ranges: Optional[Dict[str, List[Optional[float]]]] = None, date_from: Optional[str] = None,
                    date_to: Optional[str] = None, tab: Optional[str] = None) -> str:
    """The query string a static_site dashboard reads its filter state from: f.<col>=a|b, q.<col>=text,
    r.<col>=lo~hi, from, to, tab."""
    p: List[Tuple[str, str]] = []
    for c, v in (filters or {}).items():
        vals = ["(empty)" if x is None else str(x) for x in _as_list(v)]
        if vals:
            p.append((f"f.{c}", "|".join(vals)))
    for c, t in (search or {}).items():
        if t not in (None, ""):
            p.append((f"q.{c}", str(t)))
    for c, r in (ranges or {}).items():
        a, b = (_as_list(r) + [None, None])[:2]
        if a is not None or b is not None:
            p.append((f"r.{c}", f"{'' if a is None else _num(a)}~{'' if b is None else _num(b)}"))
    if date_from:
        p.append(("from", resolve_date(date_from) or ""))
    if date_to:
        p.append(("to", resolve_date(date_to) or ""))
    if tab:
        p.append(("tab", tab))
    return urlencode(p, quote_via=quote, safe="|~()")


def _num(x: Any) -> str:
    f = float(x)
    return str(int(f)) if f.is_integer() else str(f)


def workbook_hash(filters: Optional[Dict[str, Any]] = None, search: Optional[Dict[str, str]] = None,
                  ranges: Optional[Dict[str, List[Optional[float]]]] = None, time_column: Optional[str] = None,
                  date_from: Optional[str] = None, date_to: Optional[str] = None) -> str:
    """'v=<base64url JSON>' a static_site workbook reads its view from (only its filters, q, are set)."""
    q: Dict[str, Any] = {}
    for c, v in (filters or {}).items():
        if _as_list(v):
            q[c] = {"v": [None if x is None or x == "(empty)" else str(x) for x in _as_list(v)]}
    for c, t in (search or {}).items():
        if t not in (None, ""):
            q[c] = {"s": str(t)}
    for c, r in (ranges or {}).items():
        a, b = (_as_list(r) + [None, None])[:2]
        q[c] = {"lo": "" if a is None else a, "hi": "" if b is None else b}
    if time_column and (date_from or date_to):
        q[time_column] = {"from": resolve_date(date_from) or "", "to": resolve_date(date_to) or ""}
    raw = json.dumps({"q": q}, separators=(",", ":")).encode("utf-8")
    return "v=" + base64.b64encode(raw).decode("ascii").replace("+", "-").replace("/", "_").rstrip("=")


def with_state(url: str, page_type: str, *, filters=None, search=None, ranges=None, time_column=None, date_from=None,
               date_to=None, tab=None, extra_query: Optional[str] = None) -> str:
    """url with the filter state encoded the way that page type reads it (query string, or #v= for a workbook)."""
    parts = urlsplit(url)
    query, frag = parts.query, parts.fragment
    if page_type == "workbook":
        frag = workbook_hash(filters, search, ranges, time_column, date_from, date_to) if (filters or search or ranges or date_from or date_to) else frag
    else:
        q = dashboard_query(filters, search, ranges, date_from, date_to, tab)
        query = "&".join(x for x in (query, q) if x)
    if extra_query:
        query = "&".join(x for x in (query, extra_query.lstrip("?&")) if x)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, frag))


def detect_page_type(page_html: str) -> str:
    """dashboard / workbook from a static_site page's config block; anything else is a plain page (filters not encoded)."""
    if 'id="dashcfg"' in page_html:
        return "dashboard"
    if 'id="wbcfg"' in page_html:
        return "workbook"
    return "page"


# ---------------------------------------------------------------------------- rendering

class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):  # noqa: D401 - keep the run log clean
        pass


def serve_dir(directory: str) -> Tuple[str, http.server.ThreadingHTTPServer]:
    """Serve a folder on 127.0.0.1 (a free port) in a daemon thread; returns (base URL, server)."""
    handler = functools.partial(_QuietHandler, directory=directory)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_address[1]}/", server


def render_page(url: str, out_path: str, fmt: str = "png", *, width: int = 1280, height: int = 900, full_page: bool = True,
                scale: float = 1.0, wait_ms: int = 1500, wait_for_selector: Optional[str] = None, timeout_ms: int = 45000,
                headers: Optional[Dict[str, str]] = None, color_scheme: str = "light") -> Dict[str, Any]:
    """Open url in headless Chromium, wait for it to settle, and save a PNG or PDF. Returns render info
    (console errors, the final URL, the page title)."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError as e:  # pragma: no cover - exercised only without playwright
        raise dg.Failure("render needs playwright: pip install playwright && python -m playwright install chromium "
                         "(or set render: none to send the headline numbers and link only)") from e
    errors: List[str] = []
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            ctx = browser.new_context(viewport={"width": width, "height": height}, device_scale_factor=scale,
                                      color_scheme=color_scheme, extra_http_headers=headers or None)
            page = ctx.new_page()
            page.on("pageerror", lambda exc: errors.append(str(exc)))
            page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
            resp = page.goto(url, wait_until="load", timeout=timeout_ms)
            if resp is not None and resp.status >= 400:
                raise dg.Failure(f"{url} answered HTTP {resp.status}")
            try:
                page.wait_for_load_state("networkidle", timeout=min(timeout_ms, 8000))
            except Exception:  # a page that keeps polling never goes idle; the wait below still applies
                pass
            if wait_for_selector:
                page.wait_for_selector(wait_for_selector, timeout=timeout_ms)
            if wait_ms:
                page.wait_for_timeout(wait_ms)
            os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
            if fmt == "pdf":
                page.emulate_media(media="screen")
                page.pdf(path=out_path, width=f"{width}px", print_background=True,
                         height=f"{max(height, page.evaluate('document.documentElement.scrollHeight'))}px" if full_page else f"{height}px")
            else:
                page.screenshot(path=out_path, full_page=full_page)
            info = {"final_url": page.url, "title": page.title(), "console_errors": errors[:20]}
        finally:
            browser.close()
    return info


# ---------------------------------------------------------------------------- messages

def _md_inline(text: str, link_color: Optional[str] = None) -> str:
    """Escape, then **bold**, *italic* and [links](https://...) for the email body."""
    s = html.escape(text or "")
    s = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", s)
    s = re.sub(r"\*(.+?)\*", r"<em>\1</em>", s)
    style = f' style="color:{html.escape(link_color)}"' if link_color else ""
    return re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", rf'<a href="\2"{style}>\1</a>', s)


def filters_label(filters=None, search=None, ranges=None, date_from=None, date_to=None) -> str:
    bits = [f"{c}: {', '.join(str(x) for x in _as_list(v))}" for c, v in (filters or {}).items() if _as_list(v)]
    bits += [f"{c} contains “{t}”" for c, t in (search or {}).items() if t]
    for c, r in (ranges or {}).items():
        a, b = (_as_list(r) + [None, None])[:2]
        bits.append(f"{c} {'≥ ' + _num(a) if a is not None else ''}{' and ' if a is not None and b is not None else ''}{'≤ ' + _num(b) if b is not None else ''}")
    if date_from or date_to:
        bits.append(f"{resolve_date(date_from) or '…'} to {resolve_date(date_to) or 'now'}")
    return " · ".join(bits)


_TONE = {"good": "#15803d", "bad": "#b91c1c", "flat": "#6b7280"}


def email_html(title: str, intro: Optional[str], headlines: List[Dict[str, Any]], link: Optional[str], link_label: str,
               image_cid: Optional[str], subtitle: str, accent: str = "#4f43dd", logo: Optional[str] = None,
               font: Optional[str] = None, footer: Optional[str] = None) -> str:
    font = html.escape(font or "-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif").replace("&#x27;", "'")
    cards = "".join(
        f'<td style="padding:10px 14px;border:1px solid #e5e7eb;border-radius:8px;background:#fff;vertical-align:top">'
        f'<div style="font-size:12px;color:#6b7280">{html.escape(h["label"])}</div>'
        f'<div style="font-size:22px;font-weight:600;color:#111827">{html.escape(h["text"])}</div>'
        + (f'<div style="font-size:12px;color:{_TONE[h["tone"]]}">{html.escape(h["change"])} vs previous {html.escape(h.get("period") or "period")}</div>' if h.get("change") else "")
        + "</td><td style='width:8px'></td>" for h in headlines)
    parts = [
        '<!doctype html><html><body style="margin:0;background:#f6f7f9;font-family:' + font + '">',
        '<div style="max-width:760px;margin:0 auto;padding:24px">',
        f'<img src="{html.escape(logo)}" alt="" style="display:block;max-height:32px;max-width:100%;margin:0 0 16px;border:0">' if logo else "",
        f'<h1 style="font-size:20px;margin:0 0 4px;color:#111827">{html.escape(title)}</h1>',
        f'<div style="font-size:13px;color:#6b7280;margin-bottom:14px">{html.escape(subtitle)}</div>',
    ]
    if intro:
        parts.append(f'<p style="font-size:14px;color:#374151">{_md_inline(intro, _accent_words(accent) if accent != "#4f43dd" else None)}</p>')
    if cards:
        parts.append(f'<table role="presentation" cellspacing="0" cellpadding="0" style="margin:8px 0 16px"><tr>{cards}</tr></table>')
    if image_cid:
        img = f'<img src="cid:{image_cid}" alt="{html.escape(title)}" style="max-width:100%;border:1px solid #e5e7eb;border-radius:8px">'
        parts.append(f'<a href="{html.escape(link)}">{img}</a>' if link else img)
    if link:
        parts.append(f'<p style="margin:18px 0"><a href="{html.escape(link)}" style="background:{html.escape(accent)};color:{_on_accent(accent)};text-decoration:none;'
                     f'padding:10px 16px;border-radius:6px;font-size:14px">{html.escape(link_label)}</a></p>')
    if footer:
        parts.append(f'<p style="margin:24px 0 0;padding-top:12px;border-top:1px solid #e5e7eb;font-size:12px;color:#6b7280">{html.escape(footer)}</p>')
    parts.append("</div></body></html>")
    return "".join(parts)


def email_text(title: str, intro: Optional[str], headlines: List[Dict[str, Any]], link: Optional[str], subtitle: str) -> str:
    lines = [title, subtitle, ""]
    if intro:
        lines += [intro, ""]
    for h in headlines:
        lines.append(f"{h['label']}: {h['text']}" + (f" ({h['change']} vs previous {h.get('period') or 'period'})" if h.get("change") else ""))
    if link:
        lines += ["", f"Open: {link}"]
    return "\n".join(lines)


def slack_blocks(title: str, intro: Optional[str], headlines: List[Dict[str, Any]], link: Optional[str], link_label: str,
                 image_url: Optional[str], subtitle: str) -> List[Dict[str, Any]]:
    blocks: List[Dict[str, Any]] = [{"type": "header", "text": {"type": "plain_text", "text": title[:150]}},
                                    {"type": "context", "elements": [{"type": "mrkdwn", "text": subtitle[:300] or " "}]}]
    if intro:
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": slack_mrkdwn(intro)[:3000]}})
    fields = []
    for h in headlines[:10]:
        arrow = {"good": ":large_green_circle:", "bad": ":red_circle:", "flat": ""}[h["tone"]] if h.get("change") else ""
        fields.append({"type": "mrkdwn", "text": f"*{h['label']}*\n{h['text']}" + (f"  {arrow} {h['change']}" if h.get("change") else "")})
    if fields:
        blocks.append({"type": "section", "fields": fields})
    if image_url:
        blocks.append({"type": "image", "image_url": image_url, "alt_text": title[:2000]})
    if link:
        blocks.append({"type": "actions", "elements": [{"type": "button", "text": {"type": "plain_text", "text": link_label[:75]}, "url": link}]})
    return blocks


def slack_mrkdwn(text: str) -> str:
    """Light markdown -> Slack mrkdwn: **bold** -> *bold*, [label](url) -> <url|label>."""
    s = re.sub(r"\*\*(.+?)\*\*", r"*\1*", text or "")
    return re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r"<\2|\1>", s)


def teams_card(title: str, intro: Optional[str], headlines: List[Dict[str, Any]], link: Optional[str], link_label: str,
               image_url: Optional[str], subtitle: str) -> Dict[str, Any]:
    body: List[Dict[str, Any]] = [{"type": "TextBlock", "text": title, "size": "Large", "weight": "Bolder", "wrap": True},
                                  {"type": "TextBlock", "text": subtitle, "isSubtle": True, "spacing": "None", "wrap": True}]
    if intro:
        body.append({"type": "TextBlock", "text": intro, "wrap": True})
    if headlines:
        body.append({"type": "FactSet", "facts": [{"title": h["label"], "value": h["text"] + (f" ({h['change']})" if h.get("change") else "")} for h in headlines]})
    if image_url:
        body.append({"type": "Image", "url": image_url, "altText": title, "size": "Stretch", **({"selectAction": {"type": "Action.OpenUrl", "url": link}} if link else {})})
    card: Dict[str, Any] = {"$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard", "version": "1.4", "body": body}
    if link:
        card["actions"] = [{"type": "Action.OpenUrl", "title": link_label, "url": link}]
    return {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None, "content": card}]}


def _env(name: Optional[str], what: str) -> str:
    v = os.environ.get(name or "")
    if not v:
        raise dg.Failure(f"{what}: env var {name!r} is not set")
    return v


def _post_json(url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None, timeout: int = 30) -> Any:
    import requests
    r = requests.post(url, json=payload, headers=headers or {}, timeout=timeout)
    if r.status_code >= 400:
        raise dg.Failure(f"POST {urlsplit(url).netloc}{urlsplit(url).path} -> HTTP {r.status_code}: {r.text[:300]}")
    try:
        return r.json()
    except ValueError:
        return r.text


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


# BEGIN brand files (inlined per component; keep copies identical, see tests/test_branding.py)
def _brand_context(component, context):
    """Where this step's branding is read: a branding that follows a Git repository keeps the newest copy it fetched, settings and
    files, in the project's `.local_defs_state` folder. Without one it is the copy in the project, as for every other branding."""
    import re
    from pathlib import Path
    from types import SimpleNamespace

    if not component.branding_key:
        return context
    here = Path(context.path)
    kept = Path(".local_defs_state") / re.sub(r"[^A-Za-z0-9._-]", "__", f"Branding_{component.branding_key}")
    for root in (here, *here.parents):
        try:
            name = (root / kept / "state").read_text(encoding="utf-8").strip()
        except OSError:
            continue
        at = root / kept / "copies" / name / "defs" / "branding"
        if name and (at / "defs.yaml").is_file():
            return SimpleNamespace(path=at, also=context.path)
        break
    return context


def _project_file(path, context):
    """A file named in the settings: as it is, or looked up from this component's folder upwards (so `branding/logo.png` is the
    one in the project's defs folder, wherever the project runs)."""
    import os
    from pathlib import Path

    if not path or "://" in str(path):
        return path
    full = Path(os.path.expanduser(str(path)))
    if full.is_absolute() or full.exists():
        return str(full.absolute())
    places = [p for at in (context.path, getattr(context, "also", None)) if at for p in (Path(at), *Path(at).parents)]
    return next((str(p / full) for p in places if (p / full).is_file()), str(path))
# END brand files


# BEGIN brand settings (inlined per component; keep copies identical, see tests/test_branding.py)
def _settle_brand(own, branded, context):
    """The component with its look settled. Its own logo, whichever way it is given, goes before the one from the branding. Files are
    found wherever the project runs; a logo from the branding that isn't there is left out, so it costs nobody their page or email."""
    import logging
    import os

    update = {"logo_path": _project_file(branded.logo_path, context)}
    if own.logo_path and not own.logo_url:
        update["logo_url"] = None
    elif branded.logo_url:
        update["logo_path"] = None
    elif not own.logo_path and update["logo_path"] and not os.path.isfile(update["logo_path"]):
        logging.getLogger(__name__).warning("The logo %s of the branding %r isn't there; going on without it.", update["logo_path"], own.branding_key)
        update["logo_path"] = None
    fields = type(own).model_fields
    if getattr(branded, "font_files", None):
        update["font_files"] = [_project_file(path, context) for path in branded.font_files]
    if own.branding_key and "chart_colors" in fields and not branded.chart_colors and branded.accent != fields["accent"].default:
        update["chart_colors"] = [branded.accent]  # the other colors are made from it
    return branded.model_copy(update=update)


def _logo_data_url(path):
    """A picture file as an address that travels inside the page, so nothing has to be online."""
    import base64
    import mimetypes
    import os

    if not path:
        return None
    if not os.path.isfile(path):
        raise ValueError(f"The logo {path!r} isn't there.")
    kind = mimetypes.guess_type(path)[0] or ""
    if not kind.startswith("image/"):
        raise ValueError(f"The logo {path!r} isn't a picture.")
    with open(path, "rb") as f:
        return f"data:{kind};base64,{base64.b64encode(f.read()).decode()}"
# END brand settings


# BEGIN brand colors (inlined per component; keep copies identical, see tests/test_branding.py)
def _hex6(value):
    """'#d43' / 'd44333' -> '#dd4433'-style six digits; None for anything else."""
    text = str(value or "").strip().lstrip("#").lower()
    if len(text) == 3:
        text = "".join(c * 2 for c in text)
    return "#" + text if len(text) == 6 and not text.strip("0123456789abcdef") else None


def _linear(color):
    parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    return [p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]


def _contrast(a, b):
    lums = sorted(0.2126 * r + 0.7152 * g + 0.0722 * b_ for r, g, b_ in (_linear(a), _linear(b)))
    return (lums[1] + 0.05) / (lums[0] + 0.05)


def _mix(a, b, share):
    """`share` of color a over color b."""
    return "#" + "".join(f"{round(int(a[i:i + 2], 16) * share + int(b[i:i + 2], 16) * (1 - share)):02x}" for i in (1, 3, 5))


def _text_on(fill):
    return "#ffffff" if _contrast("#ffffff", fill) >= 3 else "#0b0b0b"


def _readable(color, ground="#ffffff"):
    """The color as text on that ground: darkened (or lightened, on a dark one) until it is easy to read."""
    share, toward = 1.0, "#000000" if _contrast(ground, "#000000") > _contrast(ground, "#ffffff") else "#ffffff"
    while _contrast(_mix(color, toward, share), ground) < 4.5 and share > 0:
        share -= 0.05
    return _mix(color, toward, max(share, 0))


def _accent_words(accent, ground="#ffffff"):
    """The accent color for links and other words on that ground: as it is where it can be read, else a darker or lighter one."""
    color = _hex6(accent)
    return accent if not color or _contrast(color, ground) >= 2.7 else _readable(color, ground)


def _on_accent(accent):
    """The color of words on a button or band in the accent color."""
    color = _hex6(accent)
    return _text_on(color) if color else "#ffffff"
# END brand colors


# BEGIN brand fonts (inlined per component; keep copies identical, see tests/test_branding.py)
def _font_facts(path):
    """(names, weight, italic, any weight) a font file says about itself. One that can't be read goes by its file name."""
    import os
    import struct

    file = os.path.basename(path).lower()
    try:
        with open(path, "rb") as f:
            data = f.read()
        tables = {data[i:i + 4]: struct.unpack(">I", data[i + 8:i + 12])[0] for i in range(12, 12 + 16 * struct.unpack(">H", data[4:6])[0], 16)}
        at, os2 = tables[b"name"], tables[b"OS/2"]
        count, strings = struct.unpack(">HH", data[at + 2:at + 6])
        names = []
        for i in range(count):
            system, _, _, kind, size, start = struct.unpack(">6H", data[at + 6 + 12 * i:at + 18 + 12 * i])
            if kind in (1, 16):
                names.append(data[at + strings + start:at + strings + start + size].decode("latin-1" if system == 1 else "utf-16-be", "ignore"))
        return names, struct.unpack(">H", data[os2 + 4:os2 + 6])[0], bool(struct.unpack(">H", data[os2 + 62:os2 + 64])[0] & 1), b"fvar" in tables
    except (OSError, KeyError, struct.error):
        return [], 700 if "bold" in file else 400, "italic" in file or "oblique" in file, False


def _brand_fonts(family, files):
    """The files that are this font's own, as (path, weight, italic, any weight)."""
    import logging
    import os

    def plain(name):
        return "".join(c for c in str(name or "").lower() if c.isalnum())

    wanted, found = plain(str(family or "").split(",")[0]), []
    for path in files or []:
        if not os.path.isfile(path):
            logging.getLogger(__name__).warning("The font file %s isn't there; going on without it.", path)
            continue
        names, *facts = _font_facts(path)
        if any(plain(n).startswith(wanted) for n in (os.path.basename(path), *names)):
            found.append((path, *facts))
        else:
            logging.getLogger(__name__).warning("The font file %s is for %s, not for %s, so it isn't used.", path, names[0] if names else "another font", family)
    return found


def _font_stack(family):
    """'DejaVu Serif' -> "DejaVu Serif, serif": a reader who doesn't have the font gets one of the same kind."""
    import re

    names = [n.strip() for n in str(family or "").split(",") if n.strip()]
    if not names:
        return None
    generic = ("serif", "sans-serif", "monospace", "cursive", "fantasy", "system-ui", "inherit")
    if names[-1].lower() not in generic and "(" not in names[-1]:
        first = names[0].lower()
        names.append("monospace" if re.search("mono|courier|code|consol", first) else "serif" if "sans" not in first and re.search(
            "serif|times|georgia|garamond|palatino|baskerville|playfair|merriweather|lora|cambria|didot|bodoni|caslon|slab", first) else "sans-serif")
    return ", ".join(n if re.fullmatch(r"[A-Za-z-]+( [A-Za-z-]+)*", n) or n[0] in "'\"" or "(" in n else "'" + n + "'" for n in names)


def _font_face(family, files):
    """Styles that carry the font's own files, so visitors see it without having it."""
    import base64
    import os

    name = str(family or "").split(",")[0].strip().strip("'\"")
    kinds = {".woff2": "woff2", ".woff": "woff", ".otf": "otf"}
    out = []
    for path, weight, italic, any_weight in _brand_fonts(family, files) if name else []:
        kind = kinds.get(os.path.splitext(path)[1].lower(), "ttf")
        with open(path, "rb") as f:
            data = base64.b64encode(f.read()).decode()
        out.append(f"@font-face{{font-family:'{name}';font-weight:{'100 900' if any_weight else weight};font-style:{'italic' if italic else 'normal'};"
                   f"font-display:swap;src:url(data:font/{kind};base64,{data})}}")
    return "\n".join(out)
# END brand fonts


# BEGIN slack functions (inlined per component; keep copies identical, see tests/test_slack_functions.py)
class SlackError(RuntimeError):
    """Slack refused a call. `error` is Slack's own word for why, such as "channel_not_found"."""

    def __init__(self, method: str, error: str, detail: str = ""):
        self.method, self.error = method, error
        super().__init__(f"Slack {method} failed: {error}{detail}")


class SlackRateLimited(SlackError):
    """Slack asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, method: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(method, "ratelimited", f" (retry after {retry_after:g}s)")


class SlackFunctions:
    """What a pipeline does with Slack, the same everywhere: the Slack connection offers these, and each Slack step uses them.

    They raise SlackError when Slack says no. When Slack asks for a pause of up to `longest_wait` seconds they wait and
    try once more; for a longer one they raise SlackRateLimited. Anything else Slack's API takes can be given by name."""

    longest_wait = 30
    # Slack posts to a channel by its name, but for these it only takes the id.
    _by_id = frozenset({"conversations_history", "conversations_replies", "reactions_add", "reactions_get", "reactions_remove", "chat_update", "files_upload_v2"})
    _known_channels = {}

    def get_client(self):
        raise NotImplementedError

    def call(self, method: str, **arguments) -> dict:
        """Any method of slack_sdk's WebClient, by name."""
        import time

        arguments = {k: v for k, v in arguments.items() if v is not None}
        if method in self._by_id and arguments.get("channel"):
            arguments["channel"] = self.channel_id(arguments["channel"])
        for k in ("oldest", "latest"):
            if len(str(arguments.get(k, "")).partition(".")[2]) > 6:   # Slack finds nothing, and doesn't say why
                arguments[k] = f"{float(arguments[k]):.6f}"
        client = self.get_client()
        for attempt in (1, 2):
            headers, answer = {}, {}
            try:
                response = getattr(client, method)(**arguments)
                data = getattr(response, "data", None)
                answer = data if isinstance(data, dict) else (response or {})
                if answer.get("ok", True) and not answer.get("error"):
                    return answer
                headers = getattr(response, "headers", None) or {}
                error = answer.get("error") or "no reason given"
            except Exception as e:  # noqa: BLE001 -- slack_sdk raises for any answer that isn't ok; the answer is on the exception
                refused = getattr(e, "response", None)
                if refused is None:
                    raise
                data = getattr(refused, "data", None)
                answer = data if isinstance(data, dict) else refused if isinstance(refused, dict) else {}
                headers = getattr(refused, "headers", None) or {}
                error = "ratelimited" if getattr(refused, "status_code", None) == 429 else answer.get("error") or str(e)
            if error != "ratelimited":
                needed = answer.get("needed")
                raise SlackError(method, error, f" (the app needs the {needed} scope)" if needed else "")
            try:
                pause = float(headers.get("Retry-After") or (answer.get("response_metadata") or {}).get("retry_after") or 1)
            except (TypeError, ValueError):
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise SlackRateLimited(method, pause)
            time.sleep(pause)

    def channel_id(self, channel: str) -> str:
        """The id of a channel given by its name. An id is returned as it is. Only channels the app is in are looked at: it can't read others."""
        import re

        name = str(channel).strip().lstrip("#")
        if re.fullmatch(r"[CDGUW][A-Z0-9]*", name):
            return name
        known = (getattr(self.get_client(), "token", None), name.lower())
        if known not in self._known_channels:
            unread, cursor = "", None
            types = "public_channel,private_channel"
            while True:
                try:
                    answer = self.call("users_conversations", types=types, exclude_archived=True, limit=200, cursor=cursor)
                except SlackError as e:
                    if e.error != "missing_scope":
                        raise
                    if types == "public_channel":
                        raise SlackError("users_conversations", "missing_scope", f": to find {channel} by its name, the app needs the channels:read scope (groups:read for a private channel). Or give the channel's id.") from e
                    types, cursor, unread = "public_channel", None, " For a private channel, the app also needs the groups:read scope."
                    continue
                for c in answer.get("channels") or []:
                    if c.get("name"):
                        self._known_channels[(known[0], c["name"].lower())] = c["id"]
                cursor = (answer.get("response_metadata") or {}).get("next_cursor")
                if known in self._known_channels or not cursor:
                    break
            if known not in self._known_channels:
                raise SlackError("users_conversations", "channel_not_found", f": the app isn't in a channel called {channel}. Invite it there, or give the channel's id.{unread}")
        return self._known_channels[known]

    def same_channel(self, one: str, other: str) -> bool:
        """Whether both are the same channel, each by its name or its id."""
        try:
            return bool(one and other) and (one == other or self.channel_id(one) == self.channel_id(other))
        except SlackError:
            return False

    def post_message(self, channel: str, text: str = None, **more) -> dict:
        """Returns Slack's answer: `ts` identifies the message and `channel` is the channel's id."""
        return self.call("chat_postMessage", channel=channel, text=text, **more)

    def reply(self, channel: str, thread_ts: str, text: str = None, **more) -> dict:
        """Post in a message's thread."""
        return self.post_message(channel, text, thread_ts=thread_ts, **more)

    def update_message(self, channel: str, ts: str, text: str = None, **more) -> dict:
        return self.call("chat_update", channel=channel, ts=ts, text=text, **more)

    def iter_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = None, **more):
        """A channel's own messages (no thread replies), newest first, asking Slack for the next page only when it is needed.
        `oldest` leaves out that message and any before it. `limit` is per page."""
        page, cursor = 0, None
        while max_pages is None or page < max(max_pages, 1):
            answer = self.call("conversations_history", channel=channel, oldest=oldest, limit=min(max(limit, 1), 200), cursor=cursor, **more)
            yield from answer.get("messages") or []
            page, cursor = page + 1, (answer.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def read_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = 10, **more) -> list:
        """The same as iter_channel, as a list of at most `max_pages` pages."""
        return list(self.iter_channel(channel, oldest, limit, max_pages, **more))

    def read_thread(self, channel: str, thread_ts: str, oldest: str = None, limit: int = 200, **more) -> list:
        """One page of a thread, oldest first. Slack always includes the message the thread started from."""
        return self.call("conversations_replies", channel=channel, ts=thread_ts, oldest=oldest, limit=min(max(limit, 1), 200), **more).get("messages") or []

    def read_message(self, channel: str, ts: str, thread_ts: str = None):
        """One message, or None when it is gone. A reply also needs the `thread_ts` it is in."""
        if thread_ts and thread_ts != ts:
            found = self.read_thread(channel, thread_ts, oldest=ts, limit=2, latest=ts, inclusive=True)
        else:
            found = self.read_channel(channel, oldest=ts, limit=1, max_pages=1, latest=ts, inclusive=True)
        return next((m for m in found if m.get("ts") == ts), None)

    def add_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot already reacted with it."""
        try:
            self.call("reactions_add", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "already_reacted":
                raise

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot hadn't reacted with it."""
        try:
            self.call("reactions_remove", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "no_reaction":
                raise

    def reactions(self, channel: str, ts: str) -> dict:
        """{emoji: [user id, ...]} on one message."""
        message = self.call("reactions_get", channel=channel, timestamp=ts, full=True).get("message") or {}
        return {r["name"]: r.get("users") or [] for r in message.get("reactions") or []}

    def user(self, user_id: str) -> dict:
        return self.call("users_info", user=user_id).get("user") or {}

    def user_email(self, user_id: str):
        """None when it can't be had, for instance without the users:read.email scope."""
        try:
            return (self.user(user_id).get("profile") or {}).get("email")
        except Exception:  # noqa: BLE001
            return None

    def user_name(self, user_id: str) -> str:
        """The name people see in Slack, or the id when it can't be had."""
        try:
            profile = self.user(user_id).get("profile") or {}
            return profile.get("display_name") or profile.get("real_name") or user_id
        except Exception:  # noqa: BLE001
            return user_id

    def find_user(self, email: str):
        """The id of the person with this email address, or None."""
        try:
            return (self.call("users_lookupByEmail", email=email).get("user") or {}).get("id")
        except SlackError as e:
            if e.error != "users_not_found":
                raise
            return None

    def bot_user_id(self):
        """This bot's own user id, or None when it can't be had."""
        try:
            return self.call("auth_test").get("user_id")
        except Exception:  # noqa: BLE001
            return None

    def upload_file(self, channel: str, path: str, name: str = None, thread_ts: str = None, comment: str = None, **more) -> dict:
        """`channel` has to be the channel's id: Slack doesn't take a name here."""
        return self.call("files_upload_v2", channel=channel, file=path, filename=name, thread_ts=thread_ts, initial_comment=comment, **more)
# END slack functions


# BEGIN slack login (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _get_slack_client(bot_token_env_var: str):
    import os

    try:
        from slack_sdk import WebClient
    except ImportError as e:
        raise ImportError("Slack steps need slack_sdk: pip install 'slack_sdk>=3.0'") from e
    token = os.environ.get(bot_token_env_var)
    if not token:
        raise RuntimeError(
            f"Slack bot token env var {bot_token_env_var!r} not set. Create an app at https://api.slack.com/apps with the scopes "
            "this component's README lists, install it to your workspace, invite it to the channel, and put its `xoxb-...` token there."
        )
    return WebClient(token=token)


def _slack(bot_token_env_var: str, longest_wait: float = 30) -> SlackFunctions:
    """The connection's functions, signed in with the token in this variable. A sensor has a minute per tick, so it waits less."""
    signed_in = _get_slack_client(bot_token_env_var)
    slack = SlackFunctions()
    slack.longest_wait, slack.get_client = longest_wait, lambda: signed_in
    return slack
# END slack login


# BEGIN slack alert (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _slack_target(target, connection, context, where="slack"):
    """The `slack` settings, signed in through the connection `slack_resource_key` names unless they have a login of their own."""
    class Login(dg.Model):
        slack_resource_key: Optional[str] = None
        bot_token_env_var: Optional[str] = None
        webhook_url_env_var: Optional[str] = None

    if connection and not (target.bot_token_env_var or target.webhook_url_env_var):
        login = _use_connection(Login(slack_resource_key=connection), context,
                                {"bot_token_env_var": "token_env_var", "webhook_url_env_var": "webhook_url_env_var"}, key="slack_resource_key")
        target = target.model_copy(update={"bot_token_env_var": login.bot_token_env_var, "webhook_url_env_var": login.webhook_url_env_var})
    if not (target.webhook_url_env_var or (target.bot_token_env_var and target.channel)):
        raise ValueError(f"{where}: set channel, to say where the bot posts." if target.bot_token_env_var else
                         f"{where}: the connection {connection!r} has neither a bot token nor a webhook.")
    return target


def _post_to_slack(target, text: str, blocks: list, longest_wait: float = 30) -> dict:
    """Post with the bot token. An alert must not get lost over a missing package, so without slack_sdk it's a plain request."""
    try:
        slack = _slack(target.bot_token_env_var, longest_wait)
    except ImportError:
        import os

        import requests
        token = os.environ.get(target.bot_token_env_var)
        if not token:
            raise RuntimeError(f"Slack bot token env var {target.bot_token_env_var!r} not set.") from None
        answer = requests.post("https://slack.com/api/chat.postMessage", json={"channel": target.channel, "text": text, "blocks": blocks},
                               headers={"Authorization": f"Bearer {token}"}, timeout=30).json()
        if not answer.get("ok"):
            raise RuntimeError(f"Slack chat.postMessage: {answer.get('error')}") from None
        return answer
    return slack.post_message(target.channel, text, blocks=blocks)
# END slack alert


# BEGIN teams alert (inlined per component; keep copies identical, see tests/test_teams_functions.py)
def _teams_target(target, connection, context, where="teams"):
    """The `teams` settings, with the webhook of the connection `teams_resource_key` names unless they have one of their own."""
    class Login(dg.Model):
        teams_resource_key: Optional[str] = None
        webhook_url_env_var: str = "MSTEAMS_WEBHOOK_URL"  # what the connection goes by when it doesn't say

    if target.webhook_url_env_var:
        return target
    if not connection:
        raise ValueError(f"{where}: set webhook_url_env_var, or teams_resource_key to a Teams connection.")
    login = _use_connection(Login(teams_resource_key=connection), context, {"webhook_url_env_var": "webhook_url_env_var"}, key="teams_resource_key")
    return target.model_copy(update={"webhook_url_env_var": login.webhook_url_env_var})
# END teams alert


# ---------------------------------------------------------------------------- config

class EmailTarget(dg.Model):
    to: List[str] = Field(description="Recipients.")
    cc: Optional[List[str]] = Field(default=None, description="Cc recipients.")
    from_addr: str = Field(description="Sender address, e.g. 'Reports <reports@example.com>' (a verified sender for resend / sendgrid).")
    provider: Literal["smtp", "resend", "sendgrid"] = Field(default="smtp", description="smtp, resend (api.resend.com) or sendgrid (v3 mail/send).")
    smtp_host: Optional[str] = Field(default=None, description="smtp: server host, e.g. smtp.office365.com.")
    smtp_port: int = Field(default=587, description="smtp: port (587 STARTTLS, 465 SSL, 25 plain).")
    smtp_security: Literal["starttls", "ssl", "none"] = Field(default="starttls", description="smtp: connection security.")
    smtp_username_env_var: Optional[str] = Field(default=None, description="smtp: env var with the username (unset: no login).")
    smtp_password_env_var: Optional[str] = Field(default=None, description="smtp: env var with the password or app password.")
    api_key_env_var: Optional[str] = Field(default=None, description="resend / sendgrid: env var with the API key "
                                                                      "(default RESEND_API_KEY / SENDGRID_API_KEY).")
    attach_snapshot: bool = Field(default=True, description="Attach the snapshot as a file (a PDF always; a PNG when it isn't shown inline).")
    inline_image: bool = Field(default=True, description="Show a PNG snapshot in the body (cid image).")


class SlackTarget(dg.Model):
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with an incoming-webhook URL. The image shows only "
                                                                          "when snapshot_base_url makes it public.")
    bot_token_env_var: Optional[str] = Field(default=None, description="Or: env var with a bot token (chat:write, files:write) to post "
                                                                       "to channel and upload the snapshot into the message's thread.")
    channel: Optional[str] = Field(default=None, description="Bot token: channel ID, e.g. C0123456789.")
    upload_snapshot: bool = Field(default=True, description="Bot token: upload the PNG / PDF to the thread.")


class TeamsTarget(dg.Model):
    webhook_url_env_var: Optional[str] = Field(default=None, description="Env var with a Teams Workflows ('Post to a channel when a webhook request is received') "
                                                 "or incoming-webhook URL. The image shows only when snapshot_base_url makes it public.")


class HeadlineMetric(dg.Model):
    label: str = Field(description="Card title, e.g. 'Failed runs'.")
    value: Optional[str] = Field(default=None, description="Column to aggregate. Unset: count rows.")
    agg: Literal["count", "count_distinct", "sum", "avg", "min", "max"] = Field(default="count", description="Aggregate of value.")
    where: Optional[Dict[str, Any]] = Field(default=None, description="Only rows matching {column: value or [values]}.")
    format: Literal["number", "compact", "percent", "currency", "duration"] = Field(default="number", description="percent: 0.12 shows as 12%; duration: seconds.")
    good: Literal["up", "down", "none"] = Field(default="up", description="Which direction of change is good (colors it).")


class ScheduledReportDeliveryComponent(dg.Component, dg.Model, dg.Resolvable):
    """Send a snapshot (PNG / PDF) of a site page, its headline numbers and a filtered link by email, Slack and / or Teams, on a cron schedule."""

    asset_name: str = Field(description="Name of the delivery asset (one materialization per send).")
    title: str = Field(description="Report title: the email subject's default and the message heading.")
    page_url: Optional[str] = Field(default=None, description="The live page, e.g. https://ops.example.com/dashboard/. The message links "
                                                              "to it (with the filters), and it is what's rendered when no site folder is given.")
    site_asset_key: Optional[str] = Field(default=None, description="A static_site asset whose output folder is rendered (served on "
                                                                    "127.0.0.1 for the render). Falls back to page_url if the folder is gone.")
    site_dir: Optional[str] = Field(default=None, description="Or: a site folder to render.")
    page_path: str = Field(default="", description="Page inside the site folder, e.g. 'dashboard' or 'workbook' (a pages site); '' = the home page.")
    page_type: Literal["auto", "dashboard", "workbook", "summary", "page"] = Field(
        default="auto", description="How filters are put in the URL: dashboard (query string), workbook (#v=), summary / page (not encoded). "
                                    "auto: read from the page when a site folder is rendered, else dashboard.")
    filters: Optional[Dict[str, Any]] = Field(default=None, description="Value filters {column: value or [values]}, e.g. {team: Data Platform}. "
                                                                        "Applied to the render, the link and the headline rows.")
    search: Optional[Dict[str, str]] = Field(default=None, description="Contains filters {column: text}.")
    ranges: Optional[Dict[str, List[Optional[float]]]] = Field(default=None, description="Numeric range filters {column: [low, high]} (either may be null).")
    date_from: Optional[str] = Field(default=None, description="Start date (YYYY-MM-DD) or a preset counted back from the send: 7d, 4w, 3m, 1y.")
    date_to: Optional[str] = Field(default=None, description="End date (YYYY-MM-DD), inclusive.")
    time_column: Optional[str] = Field(default=None, description="Date column of the rows: what date_from / date_to and period apply to "
                                                                 "(and a workbook's date filter).")
    tab: Optional[str] = Field(default=None, description="Dashboard tab to open.")
    extra_query: Optional[str] = Field(default=None, description="More query-string parameters added as they are, e.g. 't0.kind=bar'.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="The rows the page is built from (a DataFrame asset): "
                                                                                          "the headline numbers are computed from them.")
    headlines: Optional[List[HeadlineMetric]] = Field(default=None, description="Headline numbers shown inline (needs upstream_asset_key).")
    period: Optional[Literal["day", "week", "month", "quarter"]] = Field(default=None, description="With time_column: headline numbers cover the "
                                                                                                   "last day / 7 / 30 / 90 days, each with its change vs the period before.")
    anchor: Literal["now", "latest"] = Field(default="now", description="Periods end at the send time, or at the newest row (data that lags).")
    currency: str = Field(default="USD", description="Currency for format: currency.")
    intro: Optional[str] = Field(default=None, description="A line of text under the title (light markdown).")
    subject: Optional[str] = Field(default=None, description="Email subject / message title template: {title}, {date}, {filters}. Default '{title} · {date}'.")
    link_label: str = Field(default="Open the live page", description="Link button text.")
    render: Literal["png", "pdf", "none"] = Field(default="png", description="Snapshot format. none: no browser, headline numbers and the link only.")
    viewport_width: int = Field(default=1280, description="Browser width in px.")
    viewport_height: int = Field(default=900, description="Browser height in px (the image is the whole page when full_page).")
    full_page: bool = Field(default=True, description="Capture the whole scrolling page, not just the first screen.")
    device_scale_factor: float = Field(default=1.0, description="2 = sharper (retina) images, 4x the bytes.")
    color_scheme: Literal["light", "dark"] = Field(default="light", description="prefers-color-scheme for the render.")
    embed: bool = Field(default=False, description="Render with ?embed=1 (static_site pages hide their header nav and footer).")
    wait_for_selector: Optional[str] = Field(default=None, description="CSS selector to wait for before the capture (default: the "
                                                                       "page's main container for static_site pages).")
    wait_ms: int = Field(default=1500, description="Extra wait after load for charts to draw, in ms.")
    render_timeout_ms: int = Field(default=45000, description="Page load timeout, in ms.")
    render_header_env_vars: Optional[Dict[str, str]] = Field(default=None, description="Request headers for the render from env vars, "
                                                                                       "{header: ENV_VAR}, e.g. {x-vercel-protection-bypass: VERCEL_BYPASS_TOKEN}.")
    output_dir: str = Field(default="out/report_delivery", description="Folder for the snapshot (and dry-run payloads), one subfolder per send.")
    snapshot_base_url: Optional[str] = Field(default=None, description="Public URL output_dir is served at (e.g. a bucket or the published site): "
                                                                       "Slack webhooks and Teams cards show the image from <snapshot_base_url>/<file>.")
    email: Optional[EmailTarget] = Field(default=None, description="Send by email.")
    slack: Optional[SlackTarget] = Field(default=None, description="Post to Slack.")
    accent_color: str = Field(default="#4f43dd", description="email: color of the button and the links.")
    logo_url: Optional[str] = Field(default=None, description="email: web address of a logo, at the top.")
    logo_path: Optional[str] = Field(default=None, description="email: picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the email. logo_url goes first.")
    font_family: Optional[str] = Field(default=None, description="email: font, such as 'Georgia, serif'. Readers who don't have it see one of the same kind.")
    footer: Optional[str] = Field(default=None, description="email: small line at the bottom.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent_color, logo_url, logo_path, font_family, footer.",
    )
    slack_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). `slack` signs in with it unless it has a login of its own, so it only needs a channel.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams: Optional[TeamsTarget] = Field(default=None, description="Post to Microsoft Teams.")
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection in this project (a msteams_resource component). Reports go to its webhook, unless `teams` has one of its own.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    dry_run: bool = Field(default=False, description="Build the snapshot and every payload (email .eml, Slack / Teams JSON) into output_dir; send nothing.")
    fail_on_send_error: bool = Field(default=True, description="Fail the asset when a channel's send fails (otherwise record it and go on).")
    cron_schedule: Optional[str] = Field(default=None, description="Cron for the delivery, e.g. '0 8 * * 1' (Mondays 08:00). Adds a job and a schedule.")
    timezone: str = Field(default="UTC", description="Schedule timezone, e.g. America/New_York.")
    schedule_default_status: Literal["RUNNING", "STOPPED"] = Field(default="STOPPED", description="Whether the schedule starts on (RUNNING) "
                                                                                                   "or waits to be turned on in the UI (STOPPED).")
    job_selection: Optional[List[str]] = Field(default=None, description="More asset keys the scheduled job materializes before the delivery, "
                                                                         "e.g. the rows and the site, so the render sees fresh data.")
    deps: Optional[List[str]] = Field(default=None, description="Other upstream asset keys this delivery runs after.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _check(self):
        if not (self.page_url or self.site_asset_key or self.site_dir):
            raise ValueError("set page_url, site_asset_key or site_dir")
        if self.headlines and not self.upstream_asset_key:
            raise ValueError("headlines need upstream_asset_key (the rows the page is built from)")
        if self.period and not self.time_column:
            raise ValueError("period needs time_column")
        if self.slack and not self.slack_resource_key and not (self.slack.webhook_url_env_var or (self.slack.bot_token_env_var and self.slack.channel)):
            raise ValueError("slack: set webhook_url_env_var, or bot_token_env_var + channel")
        if self.teams and not (self.teams.webhook_url_env_var or self.teams_resource_key):
            raise ValueError("teams: set webhook_url_env_var, or teams_resource_key")
        if self.email and self.email.provider == "smtp" and not self.email.smtp_host:
            raise ValueError("email provider smtp needs smtp_host")
        return self

    # ---------------------------------------------------------------- one delivery

    def headline_values(self, rows: List[Dict[str, Any]], now: Optional[datetime] = None) -> List[Dict[str, Any]]:
        rows = filter_rows(rows, filters=self.filters, search=self.search, ranges=self.ranges, time_column=self.time_column,
                           date_from=self.date_from, date_to=self.date_to)
        cur, prev = rows, None
        if self.period and self.time_column:
            cur, prev, _ = period_windows(rows, self.time_column, self.period, self.anchor, now)
        out = []
        for m in self.headlines or []:
            v = aggregate(cur, m.agg, m.value, m.where)
            pv = aggregate(prev, m.agg, m.value, m.where) if prev is not None else None
            ch, tone = change_text(v, pv, m.good) if prev is not None else ("", "flat")
            out.append({"label": m.label, "value": v, "previous": pv, "text": format_value(v, m.format, self.currency),
                        "change": ch, "tone": tone, "period": self.period})
        return out

    def link(self, page_type: str) -> Optional[str]:
        if not self.page_url:
            return None
        return with_state(self.page_url, page_type, filters=self.filters, search=self.search, ranges=self.ranges,
                          time_column=self.time_column, date_from=self.date_from, date_to=self.date_to, tab=self.tab,
                          extra_query=self.extra_query)

    def deliver(self, log, *, rows: Optional[List[Dict[str, Any]]] = None, site_value: Any = None,
                now: Optional[datetime] = None) -> Dict[str, Any]:
        now = now or datetime.now(timezone.utc)
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        run_dir = os.path.abspath(os.path.join(self.output_dir, stamp))
        os.makedirs(run_dir, exist_ok=True)

        # which page, and how its filters are encoded
        folder = self.site_dir
        if isinstance(site_value, dict) and site_value.get("output_dir"):
            folder = site_value["output_dir"]
        if folder and not os.path.isdir(folder):
            if not self.page_url:
                raise dg.Failure(f"site folder {folder} does not exist on this host and page_url is unset")
            log.warning(f"site folder {folder} is not on this host; rendering page_url instead")
            folder = None
        page_type = self.page_type
        page_file = os.path.join(folder, self.page_path, "index.html") if folder else None
        if page_type == "auto":
            page_type = "dashboard"
            if page_file and os.path.isfile(page_file):
                with open(page_file, encoding="utf-8", errors="replace") as f:
                    page_type = detect_page_type(f.read())
        link = self.link(page_type)

        headlines = self.headline_values(rows or [], now) if self.headlines else []
        flabel = filters_label(self.filters, self.search, self.ranges, self.date_from, self.date_to)
        subtitle = " · ".join(x for x in (now.strftime("%Y-%m-%d %H:%M UTC"), flabel) if x)
        subject = (self.subject or "{title} · {date}").format(title=self.title, date=now.strftime("%Y-%m-%d"), filters=flabel or "all")

        # the snapshot
        snapshot, render_info = None, {}
        if self.render != "none":
            server = None
            try:
                if folder:
                    base, server = serve_dir(folder)
                    target = base + (self.page_path.strip("/") + "/" if self.page_path.strip("/") else "")
                else:
                    target = self.page_url
                target = with_state(target, page_type, filters=self.filters, search=self.search, ranges=self.ranges,
                                    time_column=self.time_column, date_from=self.date_from, date_to=self.date_to, tab=self.tab,
                                    extra_query="&".join(x for x in (self.extra_query, "embed=1" if self.embed else None) if x) or None)
                selector = self.wait_for_selector or {"dashboard": "#dash", "workbook": "body"}.get(page_type)
                headers = {h: _env(e, f"render_header_env_vars.{h}") for h, e in (self.render_header_env_vars or {}).items()}
                snapshot = os.path.join(run_dir, f"snapshot.{self.render}")
                log.info(f"rendering {target} -> {snapshot}")
                render_info = render_page(target, snapshot, self.render, width=self.viewport_width, height=self.viewport_height,
                                          full_page=self.full_page, scale=self.device_scale_factor, wait_ms=self.wait_ms,
                                          wait_for_selector=selector, timeout_ms=self.render_timeout_ms, headers=headers,
                                          color_scheme=self.color_scheme)
            finally:
                if server is not None:
                    server.shutdown()
                    server.server_close()
        snap_bytes = open(snapshot, "rb").read() if snapshot else None
        image_url = None
        if snapshot and self.render == "png" and self.snapshot_base_url:
            image_url = self.snapshot_base_url.rstrip("/") + f"/{stamp}/{os.path.basename(snapshot)}"

        sent: List[Dict[str, Any]] = []
        payload_files: Dict[str, str] = {}

        def attempt(channel: str, fn):
            try:
                detail = fn()
                sent.append({"channel": channel, "ok": True, "dry_run": self.dry_run, **(detail or {})})
            except Exception as e:  # noqa: BLE001 - record, then fail or go on per fail_on_send_error
                sent.append({"channel": channel, "ok": False, "error": str(e)[:500]})
                if self.fail_on_send_error:
                    raise
                log.warning(f"{channel} send failed: {e}")

        if self.email:
            attempt("email", lambda: self._send_email(subject, headlines, link, subtitle, snapshot, snap_bytes, run_dir, payload_files))
        if self.slack:
            attempt("slack", lambda: self._send_slack(subject, headlines, link, subtitle, image_url, snapshot, snap_bytes, run_dir, payload_files))
        if self.teams:
            attempt("teams", lambda: self._send_teams(subject, headlines, link, subtitle, image_url, run_dir, payload_files))
        return {"snapshot": snapshot, "image_url": image_url, "link": link, "page_type": page_type, "subject": subject,
                "headlines": headlines, "sent": sent, "payload_files": payload_files, "dry_run": self.dry_run, "render": render_info}

    def _send_email(self, subject, headlines, link, subtitle, snapshot, snap_bytes, run_dir, payload_files):
        e = self.email
        cid = make_msgid(domain="report.local")[1:-1] if (snap_bytes and self.render == "png" and e.inline_image) else None
        logo = None
        if self.logo_path and not self.logo_url:  # inside the email itself: nothing has to be online
            kind, data = _logo_data_url(self.logo_path)[5:].split(";base64,")
            logo = {"cid": make_msgid(domain="report.local")[1:-1], "type": kind, "data": data, "name": os.path.basename(self.logo_path)}
        body_html = email_html(subject, self.intro, headlines, link, self.link_label, cid, subtitle, self.accent_color,
                               f"cid:{logo['cid']}" if logo else self.logo_url, _font_stack(self.font_family), self.footer)
        body_text = email_text(subject, self.intro, headlines, link, subtitle)
        fname = os.path.basename(snapshot) if snapshot else None
        ctype = (mimetypes.guess_type(fname)[0] or "application/octet-stream") if fname else None
        if e.provider == "smtp":
            msg = EmailMessage()
            msg["Subject"], msg["From"], msg["To"] = subject, e.from_addr, ", ".join(e.to)
            if e.cc:
                msg["Cc"] = ", ".join(e.cc)
            msg.set_content(body_text)
            msg.add_alternative(body_html, subtype="html")
            if cid:
                maintype, subtype = ctype.split("/")
                msg.get_payload()[1].add_related(snap_bytes, maintype=maintype, subtype=subtype, cid=f"<{cid}>", filename=fname,
                                                 disposition="inline")
            if logo:
                maintype, subtype = logo["type"].split("/")
                msg.get_payload()[1].add_related(base64.b64decode(logo["data"]), maintype=maintype, subtype=subtype, cid=f"<{logo['cid']}>",
                                                 filename=logo["name"], disposition="inline")
            if snap_bytes and e.attach_snapshot and not cid:
                maintype, subtype = ctype.split("/")
                msg.add_attachment(snap_bytes, maintype=maintype, subtype=subtype, filename=fname)
            if self.dry_run:
                path = os.path.join(run_dir, "email.eml")
                with open(path, "wb") as f:
                    f.write(bytes(msg))
                payload_files["email"] = path
                return {"to": e.to, "file": path}
            user = os.environ.get(e.smtp_username_env_var) if e.smtp_username_env_var else None
            pwd = _env(e.smtp_password_env_var, "email.smtp_password_env_var") if e.smtp_password_env_var else None
            cls = smtplib.SMTP_SSL if e.smtp_security == "ssl" else smtplib.SMTP
            with cls(e.smtp_host, e.smtp_port, timeout=60) as s:
                if e.smtp_security == "starttls":
                    s.starttls()
                if user:
                    s.login(user, pwd or "")
                s.send_message(msg, to_addrs=list(e.to) + list(e.cc or []))
            return {"to": e.to}
        b64 = base64.b64encode(snap_bytes).decode("ascii") if snap_bytes else None
        if e.provider == "resend":
            payload: Dict[str, Any] = {"from": e.from_addr, "to": e.to, "subject": subject, "html": body_html, "text": body_text}
            if e.cc:
                payload["cc"] = e.cc
            atts = []
            if cid:
                atts.append({"filename": fname, "content": b64, "content_type": ctype, "content_id": cid})
            if logo:
                atts.append({"filename": logo["name"], "content": logo["data"], "content_type": logo["type"], "content_id": logo["cid"]})
            if b64 and e.attach_snapshot and not cid:
                atts.append({"filename": fname, "content": b64, "content_type": ctype})
            if atts:
                payload["attachments"] = atts
            url, key_env = "https://api.resend.com/emails", e.api_key_env_var or "RESEND_API_KEY"
        else:
            personal: Dict[str, Any] = {"to": [{"email": x} for x in e.to]}
            if e.cc:
                personal["cc"] = [{"email": x} for x in e.cc]
            m = re.match(r"\s*(.*?)\s*<([^>]+)>\s*$", e.from_addr)
            sender = {"email": m.group(2), "name": m.group(1)} if m else {"email": e.from_addr}
            payload = {"personalizations": [personal], "from": sender, "subject": subject,
                       "content": [{"type": "text/plain", "value": body_text}, {"type": "text/html", "value": body_html}]}
            atts = []
            if cid:
                atts.append({"content": b64, "type": ctype, "filename": fname, "disposition": "inline", "content_id": cid})
            if logo:
                atts.append({"content": logo["data"], "type": logo["type"], "filename": logo["name"], "disposition": "inline", "content_id": logo["cid"]})
            if b64 and e.attach_snapshot and not cid:
                atts.append({"content": b64, "type": ctype, "filename": fname, "disposition": "attachment"})
            if atts:
                payload["attachments"] = atts
            url, key_env = "https://api.sendgrid.com/v3/mail/send", e.api_key_env_var or "SENDGRID_API_KEY"
        if self.dry_run:
            path = os.path.join(run_dir, f"email.{e.provider}.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"url": url, "api_key_env_var": key_env, "body": payload}, f, indent=2)
            payload_files["email"] = path
            return {"to": e.to, "file": path}
        _post_json(url, payload, {"Authorization": f"Bearer {_env(key_env, 'email.api_key_env_var')}"})
        return {"to": e.to}

    def _send_slack(self, subject, headlines, link, subtitle, image_url, snapshot, snap_bytes, run_dir, payload_files):
        s = self.slack
        blocks = slack_blocks(subject, self.intro, headlines, link, self.link_label, image_url, subtitle)
        text = f"{subject}" + (f" – {link}" if link else "")
        use_bot = bool(s.bot_token_env_var and s.channel)
        payload: Dict[str, Any] = {"text": text, "blocks": blocks, **({"channel": s.channel} if use_bot else {})}
        upload = bool(use_bot and s.upload_snapshot and snap_bytes)
        if self.dry_run:
            path = os.path.join(run_dir, "slack.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"via": "chat.postMessage" if use_bot else "webhook",
                           "env_var": s.bot_token_env_var if use_bot else s.webhook_url_env_var,
                           "payload": payload, "upload_to_thread": os.path.basename(snapshot) if upload else None}, f, indent=2)
            payload_files["slack"] = path
            return {"file": path}
        if not use_bot:
            import requests
            r = requests.post(_env(s.webhook_url_env_var, "slack.webhook_url_env_var"), json=payload, timeout=30)
            if r.status_code >= 400:
                raise dg.Failure(f"Slack webhook -> HTTP {r.status_code}: {r.text[:300]}")
            return {"via": "webhook"}
        if not upload:
            return {"via": "bot", "ts": _post_to_slack(s, text, blocks).get("ts")}
        slack = _slack(s.bot_token_env_var)
        posted = slack.post_message(s.channel, text, blocks=blocks)
        ts = posted.get("ts")
        slack.upload_file(posted.get("channel") or s.channel, snapshot, os.path.basename(snapshot), thread_ts=ts, title=subject)
        return {"via": "bot", "ts": ts}

    def _send_teams(self, subject, headlines, link, subtitle, image_url, run_dir, payload_files):
        payload = teams_card(subject, self.intro, headlines, link, self.link_label, image_url, subtitle)
        if self.dry_run:
            path = os.path.join(run_dir, "teams.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"env_var": self.teams.webhook_url_env_var, "payload": payload}, f, indent=2)
            payload_files["teams"] = path
            return {"file": path}
        _post_json(_env(self.teams.webhook_url_env_var, "teams.webhook_url_env_var"), payload)
        return {"via": "webhook"}

    # ---------------------------------------------------------------- definitions

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        branded = _use_connection(self, _brand_context(self, context), {"accent_color": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family", "footer": "footer"}, key="branding_key")
        look = _brand_context(self, context)
        self = _settle_brand(self, branded, look)
        if self.slack or self.slack_resource_key:
            self = self.model_copy(update={"slack": _slack_target(self.slack or SlackTarget(), self.slack_resource_key, context)})
        if self.teams or self.teams_resource_key:
            self = self.model_copy(update={"teams": _teams_target(self.teams or TeamsTarget(), self.teams_resource_key, context)})
        ins: Dict[str, dg.AssetIn] = {}
        if self.upstream_asset_key:
            ins["rows"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))
        if self.site_asset_key:
            ins["site"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.site_asset_key))
        component = self

        @dg.asset(name=self.asset_name, ins=ins, deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []],
                  group_name=self.group_name, kinds={c for c, on in (("email", self.email), ("slack", self.slack), ("teams", self.teams)) if on} or None,
                  description=self.description or f"Delivers '{self.title}' ({self.render}) by "
                                                  + ", ".join(c for c, on in (("email", self.email), ("Slack", self.slack), ("Teams", self.teams)) if on))
        def _delivery(context: dg.AssetExecutionContext, **kwargs) -> dg.MaterializeResult:
            rows = to_records(kwargs.get("rows")) if "rows" in kwargs else None
            out = component.deliver(context.log, rows=rows, site_value=kwargs.get("site"))
            md: Dict[str, Any] = {
                "link": dg.MetadataValue.url(out["link"]) if out["link"] else "",
                "subject": out["subject"],
                "page_type": out["page_type"],
                "dry_run": out["dry_run"],
                "channels": dg.MetadataValue.json(out["sent"]),
            }
            if out["snapshot"]:
                md["snapshot"] = dg.MetadataValue.path(out["snapshot"])
            if out["headlines"]:
                md["headlines"] = dg.MetadataValue.md("| metric | value | change |\n|---|---|---|\n" + "\n".join(
                    f"| {h['label']} | {h['text']} | {h['change']} |" for h in out["headlines"]))
            if out["render"].get("console_errors"):
                md["page_console_errors"] = dg.MetadataValue.json(out["render"]["console_errors"])
            for k, p in out["payload_files"].items():
                md[f"payload_{k}"] = dg.MetadataValue.path(p)
            return dg.MaterializeResult(metadata=md)

        schedules, jobs = [], []
        if self.cron_schedule:
            sel = [dg.AssetKey.from_user_string(k) for k in (self.job_selection or [])] + [dg.AssetKey([self.asset_name])]
            job = dg.define_asset_job(f"{self.asset_name}_job", selection=dg.AssetSelection.keys(*sel))
            jobs.append(job)
            schedules.append(dg.ScheduleDefinition(
                name=f"{self.asset_name}_schedule", cron_schedule=self.cron_schedule, job=job, execution_timezone=self.timezone,
                default_status=dg.DefaultScheduleStatus.RUNNING if self.schedule_default_status == "RUNNING" else dg.DefaultScheduleStatus.STOPPED))
        return dg.Definitions(assets=[_delivery], jobs=jobs, schedules=schedules)
