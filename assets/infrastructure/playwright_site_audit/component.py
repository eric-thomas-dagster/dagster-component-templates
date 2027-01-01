"""PlaywrightSiteAuditComponent -- audit a website in a real browser (Chromium, Firefox or WebKit, headless) and
land every finding as a DataFrame, with Dagster asset checks that fail when something is broken.

CRAWL (crawl: true)
  Opens pages in the browser from start_urls (plus sitemap.xml URLs if sitemap_url is set), so links JavaScript
  adds are found; follows same-origin links breadth-first up to max_pages / max_depth (robots.txt respected if
  respect_robots_txt); then checks every link it saw but didn't open -- internal and external -- with a direct
  HTTP request. Per page it can also run `page_checks`:
    seo            missing/long title, missing meta description, h1 count, noindex, missing canonical
    accessibility  images without alt, unlabeled form fields, nameless buttons/links, missing <html lang>,
                   duplicate ids (and a full axe-core run if axe_script_path points at a local axe.min.js)
    mixed_content  http:// resources loaded by an https:// page
    redirects      navigations that went through 2+ redirects
    performance    TTFB, DOMContentLoaded, load, LCP and transfer size per page (pages asset), slow_page findings
  plus console errors, uncaught JS exceptions and failed sub-resources (images, scripts, XHR) on every page.

JOURNEYS
  Named step lists, run in a fresh browser context each, optionally once per emulated device:
    - name: signup
      devices: [Desktop Chrome, iPhone 14]      # any Playwright device name; default: desktop
      steps:
        - goto: /pricing
        - click_text: Start free trial
        - fill: "#email"
          value_env: AUDIT_TEST_EMAIL            # secrets from env vars, never the YAML
        - click: "button[type=submit]"
        - expect_url: /welcome
        - extract: ".order-id"                   # save text for later steps as ${order_id}
          as: order_id
        - expect_text: "Order ${order_id}"
  Step kinds -- navigation: goto, go_back, go_forward, reload, wait_for_url, wait_for_load;
  interaction: click, click_text, click_role (+ name), dblclick, hover, fill (+ value / value_env), type (+ value,
  types key by key), press (+ key, optional selector), check, uncheck, select (+ value), upload (+ files),
  drag (+ to), scroll (selector, or "bottom"), set_viewport (+ width, height), click_new_tab (switches to the
  new tab), download (+ expect a file; saved to artifacts_dir), evaluate (JavaScript; optional equals);
  waits: wait_for (selector), wait_ms; assertions: expect_url ("re:" for a regex), expect_title, expect_text,
  expect_no_text, expect_visible, expect_hidden, expect_count (+ count), expect_value (+ value),
  expect_attribute (+ name, value), expect_status (status of the last navigation);
  other: extract (+ as), screenshot (+ name).
  Any step may add `frame: "<iframe selector>"` to act inside an iframe, `timeout_ms`, and `optional: true`
  (a failure is noted but the journey continues). A failing step stops the journey and saves a screenshot,
  and (trace_on_failure) a Playwright trace you open with `playwright show-trace`.

FINDINGS (type -> severity)
  error:   broken_page, broken_link, journey_failed, download_failed
  warning: dead_end, slow_page, timeout, console_error, page_error, failed_request, mixed_content,
           redirect_chain, seo_issue, a11y_issue, axe_violation (serious/critical impact)
  info:    journey_passed, step_skipped, axe_violation (minor/moderate impact)

ASSET CHECKS (asset_checks: true): no_broken_links, journeys_pass (ERROR); no_js_errors, no_a11y_issues (WARN).
pages_asset_name, if set, adds a second asset with one row per crawled page (status, timings, title, links).
"""
import os
import re
import time
import xml.etree.ElementTree as ET
from collections import deque
from typing import Any, Dict, List, Literal, Optional, Tuple
from urllib.parse import urldefrag, urljoin, urlparse
from urllib.robotparser import RobotFileParser

import dagster as dg
import pandas as pd
from pydantic import Field, model_validator

FINDING_COLUMNS = ["type", "severity", "url", "source_url", "status", "detail", "journey", "device", "step",
                   "screenshot", "trace"]
PAGE_COLUMNS = ["url", "final_url", "status", "depth", "title", "load_ms", "ttfb_ms", "dom_content_loaded_ms",
                "lcp_ms", "transfer_kb", "links_out", "internal_links_out", "redirects", "screenshot"]
SEVERITY = {
    "broken_page": "error", "broken_link": "error", "journey_failed": "error", "download_failed": "error",
    "dead_end": "warning", "slow_page": "warning", "timeout": "warning", "console_error": "warning",
    "page_error": "warning", "failed_request": "warning", "mixed_content": "warning", "redirect_chain": "warning",
    "seo_issue": "warning", "a11y_issue": "warning", "axe_violation": "warning",
    "journey_passed": "info", "step_skipped": "info",
}
PAGE_CHECKS = ("seo", "accessibility", "mixed_content", "redirects", "performance")
STEP_KINDS = (
    "goto", "go_back", "go_forward", "reload", "wait_for_url", "wait_for_load",
    "click", "click_text", "click_role", "dblclick", "hover", "fill", "type", "press", "check", "uncheck", "select",
    "upload", "drag", "scroll", "set_viewport", "click_new_tab", "download", "evaluate",
    "wait_for", "wait_ms",
    "expect_url", "expect_title", "expect_text", "expect_no_text", "expect_visible", "expect_hidden", "expect_count",
    "expect_value", "expect_attribute", "expect_status",
    "extract", "screenshot",
)
_NEEDS = {"fill": ("value", "value_env"), "type": ("value", "value_env"), "select": ("value", "value_env"),
          "upload": ("files",), "drag": ("to",), "expect_count": ("count",), "expect_value": ("value",),
          "expect_attribute": ("name",), "extract": ("as",), "set_viewport": ("width",)}
_SKIP_SCHEMES = ("mailto:", "tel:", "javascript:", "data:", "blob:", "about:", "sms:")
_VAR_RE = re.compile(r"\$\{(\w+)\}")

# Largest Contentful Paint is only observable from inside the page; record it from the start of every navigation.
_LCP_INIT = """(() => { try { new PerformanceObserver(l => { const e = l.getEntries(); if (e.length)
  window.__auditLcp = e[e.length - 1].startTime; }).observe({type: 'largest-contentful-paint', buffered: true}); }
  catch (e) {} })();"""

_PAGE_FACTS_JS = """() => {
  const q = s => Array.from(document.querySelectorAll(s));
  const meta = n => { const m = document.querySelector(`meta[name="${n}"]`); return m ? m.getAttribute('content') : null; };
  const ids = {}; q('[id]').forEach(e => { ids[e.id] = (ids[e.id] || 0) + 1; });
  const labelled = el => el.getAttribute('aria-label') || el.getAttribute('aria-labelledby') || el.title ||
    el.getAttribute('placeholder') || (el.id && document.querySelector(`label[for="${CSS.escape(el.id)}"]`)) || el.closest('label');
  const nav = performance.getEntriesByType('navigation')[0];
  return {
    title: document.title, meta_description: meta('description'), robots: meta('robots'),
    h1: q('h1').length, canonical: (document.querySelector('link[rel="canonical"]') || {}).href || null,
    lang: document.documentElement.getAttribute('lang'),
    img_no_alt: q('img:not([alt])').map(i => i.getAttribute('src')).slice(0, 10),
    unlabeled_fields: q('input:not([type=hidden]):not([type=submit]):not([type=button]):not([type=reset]):not([type=image]), select, textarea')
      .filter(e => !labelled(e)).map(e => e.name || e.id || e.outerHTML.slice(0, 80)).slice(0, 10),
    nameless_buttons: q('button, [role=button]').filter(b => !(b.innerText || '').trim() && !b.getAttribute('aria-label')
      && !b.getAttribute('aria-labelledby') && !b.title).map(b => b.outerHTML.slice(0, 80)).slice(0, 10),
    nameless_links: q('a[href]').filter(a => !(a.innerText || '').trim() && !a.getAttribute('aria-label')
      && !a.title && !a.querySelector('img[alt]:not([alt=""])')).map(a => a.getAttribute('href')).slice(0, 10),
    duplicate_ids: Object.keys(ids).filter(k => ids[k] > 1).slice(0, 10),
    perf: nav ? {ttfb: nav.responseStart, dcl: nav.domContentLoadedEventEnd, load: nav.loadEventEnd,
                 transfer_kb: (nav.transferSize || 0) / 1024} : null,
    lcp: window.__auditLcp || null,
  };
}"""


def normalize_url(href: str, base: str) -> Optional[str]:
    if not href or href.strip().lower().startswith(_SKIP_SCHEMES):
        return None
    url, _ = urldefrag(urljoin(base, href.strip()))
    if urlparse(url).scheme not in ("http", "https"):
        return None
    return url


def _origin(url: str) -> str:
    p = urlparse(url)
    return f"{p.scheme}://{p.netloc}".lower()


def _safe_name(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s)[:100] or "file"


def _first_line(e: Exception) -> str:
    return f"{type(e).__name__}: {(str(e).strip().splitlines() or [''])[0]}"


class SiteAuditor:
    """Runs the crawl and the journeys with Playwright's sync API. Separate from the component so it can be driven
    directly (and is tested against a local site)."""

    def __init__(self, cfg: Dict[str, Any], log=None):
        self.cfg, self.log = cfg, log
        self.findings: List[Dict[str, Any]] = []
        self.pages: Dict[str, Dict[str, Any]] = {}
        self._axe_source: Optional[str] = None
        if cfg.get("axe_script_path"):
            with open(cfg["axe_script_path"], encoding="utf-8") as f:
                self._axe_source = f.read()

    # ── plumbing ─────────────────────────────────────────────────────────────────────────────────────────────────
    def _add(self, type_: str, url: Optional[str], detail: str = "", severity: Optional[str] = None, **kw) -> None:
        row = {c: None for c in FINDING_COLUMNS}
        row.update(type=type_, severity=severity or SEVERITY[type_], url=url, detail=(detail or "")[:1000], **kw)
        self.findings.append(row)

    def _info(self, msg: str) -> None:
        if self.log is not None:
            self.log.info(msg)

    def _artifact(self, *parts: str) -> Optional[str]:
        if not self.cfg["artifacts_dir"]:
            return None
        path = os.path.join(self.cfg["artifacts_dir"], *parts)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return path

    def _new_context(self, browser, playwright, device: Optional[str], *, for_journey: bool):
        cfg = self.cfg
        kwargs: Dict[str, Any] = dict(playwright.devices[device]) if device else {}
        if not device and cfg["viewport"]:
            kwargs["viewport"] = {"width": cfg["viewport"][0], "height": cfg["viewport"][1]}
        kwargs["ignore_https_errors"] = cfg["ignore_https_errors"]
        kwargs["accept_downloads"] = True
        for k in ("user_agent", "locale", "timezone_id", "extra_http_headers", "http_credentials"):
            if cfg.get(k):
                kwargs[k] = cfg[k]
        if cfg["storage_state_path"]:
            kwargs["storage_state"] = cfg["storage_state_path"]
        if for_journey and cfg["record_video"] and cfg["artifacts_dir"]:
            kwargs["record_video_dir"] = os.path.join(cfg["artifacts_dir"], "videos")
        if cfg["block_resource_types"]:
            pass  # applied with route() below
        context = browser.new_context(**kwargs)
        context.set_default_timeout(cfg["page_timeout_ms"])
        context.add_init_script(_LCP_INIT)
        if cfg["block_resource_types"]:
            blocked = set(cfg["block_resource_types"])
            context.route("**/*", lambda route: route.abort() if route.request.resource_type in blocked else route.continue_())
        if cfg["dialogs"] != "ignore":
            context.on("page", lambda p: p.on("dialog", lambda d: d.accept() if cfg["dialogs"] == "accept" else d.dismiss()))
        return context

    def run(self) -> Tuple[pd.DataFrame, pd.DataFrame]:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError as exc:
            raise ImportError("playwright_site_audit needs Playwright: pip install playwright && "
                              "python -m playwright install chromium") from exc
        cfg = self.cfg
        with sync_playwright() as p:
            browser = getattr(p, cfg["browser"]).launch(headless=cfg["headless"])
            try:
                if cfg["crawl"]:
                    context = self._new_context(browser, p, cfg["crawl_device"], for_journey=False)
                    try:
                        self._crawl(context)
                    finally:
                        context.close()
                for journey in cfg["journeys"]:
                    for device in journey.get("devices") or cfg["journey_devices"] or [None]:
                        self._journey(browser, p, journey, device)
            finally:
                browser.close()
        findings = pd.DataFrame(self.findings, columns=FINDING_COLUMNS)
        pages = pd.DataFrame(list(self.pages.values()), columns=PAGE_COLUMNS)
        return findings, pages

    # ── crawl ─────────────────────────────────────────────────────────────────────────────────────────────────────
    def _in_scope(self, url: str) -> bool:
        cfg = self.cfg
        if cfg["same_origin_only"] and _origin(url) not in cfg["origins"]:
            return False
        if cfg["include_patterns"] and not any(re.search(p, url) for p in cfg["include_patterns"]):
            return False
        if any(re.search(p, url) for p in cfg["exclude_patterns"]):
            return False
        robots = self._robots.get(_origin(url))
        return robots is None or robots.can_fetch(cfg["robots_user_agent"], url)

    def _load_robots(self, context) -> None:
        self._robots: Dict[str, RobotFileParser] = {}
        if not self.cfg["respect_robots_txt"]:
            return
        for origin in self.cfg["origins"]:
            try:
                resp = context.request.get(origin + "/robots.txt", timeout=self.cfg["link_timeout_ms"])
                if resp.ok:
                    rp = RobotFileParser()
                    rp.parse(resp.text().splitlines())
                    self._robots[origin] = rp
            except Exception:
                continue

    def _sitemap_urls(self, context, url: str, depth: int = 0) -> List[str]:
        try:
            resp = context.request.get(url, timeout=self.cfg["link_timeout_ms"])
            if not resp.ok:
                self._add("broken_link", url, f"sitemap HTTP {resp.status}", status=resp.status)
                return []
            root = ET.fromstring(resp.body())
        except Exception as e:
            self._add("broken_link", url, f"sitemap unreadable: {_first_line(e)}")
            return []
        locs = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text]
        if root.tag.endswith("sitemapindex") and depth < 1:
            return [u for sm in locs[:20] for u in self._sitemap_urls(context, sm, depth + 1)]
        return locs

    def _crawl(self, context) -> None:
        cfg = self.cfg
        self._load_robots(context)
        seeds = list(cfg["start_urls"])
        if cfg["sitemap_url"]:
            seeds += [u for u in self._sitemap_urls(context, cfg["sitemap_url"]) if self._in_scope(u)]
        queue, queued = deque(), set()
        for u in seeds:
            u = normalize_url(u, u)
            if u and u not in queued:
                queued.add(u)
                queue.append((u, 0))
        link_sources: Dict[str, str] = {}
        page = context.new_page()
        events: List[Tuple[str, str]] = []
        page.on("console", lambda m: events.append(("console_error", m.text)) if m.type == "error" else None)
        page.on("pageerror", lambda e: events.append(("page_error", str(e))))
        page.on("requestfailed", lambda r: events.append(("failed_request", f"{r.url} ({r.failure})"))
                if r.resource_type != "document" else None)

        def on_response(r):
            if r.status >= 400 and r.request.resource_type != "document":
                events.append(("failed_request", f"{r.url} -> HTTP {r.status}"))
            if "mixed_content" in cfg["page_checks"] and page.url.startswith("https://") and r.url.startswith("http://"):
                events.append(("mixed_content", r.url))
        page.on("response", on_response)

        while queue and len(self.pages) < cfg["max_pages"]:
            url, depth = queue.popleft()
            events.clear()
            started = time.monotonic()
            status, links, redirects, facts = None, [], 0, {}
            try:
                resp = page.goto(url, wait_until=cfg["wait_until"], timeout=cfg["page_timeout_ms"])
                status = resp.status if resp is not None else None
                if resp is not None:
                    req = resp.request.redirected_from
                    while req is not None:
                        redirects, req = redirects + 1, req.redirected_from
                if cfg["settle_ms"]:
                    page.wait_for_timeout(cfg["settle_ms"])
                hrefs = page.eval_on_selector_all("a[href], area[href]", "els => els.map(e => e.getAttribute('href'))")
                links = [u for u in (normalize_url(h, page.url) for h in hrefs) if u]
                facts = page.evaluate(_PAGE_FACTS_JS)
            except Exception as e:
                kind = "timeout" if "Timeout" in type(e).__name__ else "broken_page"
                self._add(kind, url, _first_line(e), source_url=link_sources.get(url))
            load_ms = int((time.monotonic() - started) * 1000)
            final_url = page.url if status is not None else url
            ok = status is not None and status < 400

            if status is not None and status >= 400:
                self._add("broken_page", url, f"HTTP {status}", status=status, source_url=link_sources.get(url))
            if ok and load_ms > cfg["slow_page_ms"]:
                self._add("slow_page", url, f"{load_ms} ms to load (slow_page_ms={cfg['slow_page_ms']})", status=status)
            if ok and "redirects" in cfg["page_checks"] and redirects >= 2:
                self._add("redirect_chain", url, f"{redirects} redirects before {final_url}", status=status,
                          source_url=link_sources.get(url))
            internal = sorted({u for u in links if _origin(u) == _origin(final_url) and u != final_url})
            if ok and not internal:
                self._add("dead_end", url, "rendered page has no links to other pages on the site", status=status)
            if ok and facts:
                self._page_checks(page, url, facts)
            seen = set()
            for kind, detail in events:
                if kind in ("console_error", "page_error") and not cfg["report_js_errors"]:
                    continue
                if (kind, detail) not in seen:
                    seen.add((kind, detail))
                    self._add(kind, url, detail)
            shot = None
            if ok and cfg["screenshot_all_pages"]:
                shot = self._artifact("pages", _safe_name(urlparse(url).path.strip("/") or "index") + ".png")
                if shot:
                    try:
                        page.screenshot(path=shot, full_page=True)
                    except Exception:
                        shot = None
            perf = facts.get("perf") or {}
            self.pages[url] = {
                "url": url, "final_url": final_url, "status": status, "depth": depth, "title": facts.get("title"),
                "load_ms": load_ms, "ttfb_ms": _round(perf.get("ttfb")), "dom_content_loaded_ms": _round(perf.get("dcl")),
                "lcp_ms": _round(facts.get("lcp")), "transfer_kb": _round(perf.get("transfer_kb")),
                "links_out": len(set(links)), "internal_links_out": len(internal), "redirects": redirects, "screenshot": shot,
            }
            self._info(f"[{len(self.pages)}/{cfg['max_pages']}] {status} {url} ({len(links)} links)")
            for link in dict.fromkeys(links):
                link_sources.setdefault(link, url)
                if depth < cfg["max_depth"] and link not in queued and self._in_scope(link):
                    queued.add(link)
                    queue.append((link, depth + 1))
        page.close()

        if cfg["check_links"]:
            to_check = [u for u in link_sources if u not in self.pages
                        and (cfg["check_external_links"] or _origin(u) in cfg["origins"])
                        and not any(re.search(p, u) for p in cfg["exclude_patterns"])][: cfg["max_link_checks"]]
            for u in to_check:
                status, err = self._http_status(context, u)
                if err or (status is not None and status >= 400 and status not in cfg["ignore_statuses"]):
                    self._add("broken_link", u, err or f"HTTP {status}", source_url=link_sources[u], status=status)

    def _page_checks(self, page, url: str, f: Dict[str, Any]) -> None:
        checks = self.cfg["page_checks"]
        if "seo" in checks:
            title = (f.get("title") or "").strip()
            problems = []
            if not title:
                problems.append("missing <title>")
            elif len(title) > 60:
                problems.append(f"title is {len(title)} chars (search results show about 60)")
            if not (f.get("meta_description") or "").strip():
                problems.append("missing meta description")
            if f.get("h1") != 1:
                problems.append(f"{f.get('h1')} <h1> elements (expected 1)")
            if "noindex" in (f.get("robots") or "").lower():
                problems.append("meta robots noindex")
            if self.cfg["require_canonical"] and not f.get("canonical"):
                problems.append("missing canonical link")
            for p in problems:
                self._add("seo_issue", url, p)
        if "accessibility" in checks:
            for key, label in (("img_no_alt", "images without alt text"), ("unlabeled_fields", "form fields without a label"),
                               ("nameless_buttons", "buttons without an accessible name"),
                               ("nameless_links", "links without an accessible name"), ("duplicate_ids", "duplicate ids")):
                if f.get(key):
                    self._add("a11y_issue", url, f"{len(f[key])} {label}: {', '.join(str(x) for x in f[key][:5])}")
            if not f.get("lang"):
                self._add("a11y_issue", url, "<html> has no lang attribute")
            if self._axe_source:
                self._run_axe(page, url)

    def _run_axe(self, page, url: str) -> None:
        try:
            page.add_script_tag(content=self._axe_source)
            result = page.evaluate("async () => (await axe.run(document, {resultTypes: ['violations']})).violations"
                                   ".map(v => ({id: v.id, impact: v.impact, help: v.help, nodes: v.nodes.length}))")
        except Exception as e:
            self._add("a11y_issue", url, f"axe-core did not run: {_first_line(e)}")
            return
        for v in result:
            sev = "warning" if v.get("impact") in ("serious", "critical") else "info"
            self._add("axe_violation", url, f"[{v.get('impact')}] {v.get('id')}: {v.get('help')} ({v.get('nodes')} element(s))",
                      severity=sev)

    def _http_status(self, context, url: str) -> Tuple[Optional[int], Optional[str]]:
        try:
            resp = context.request.head(url, timeout=self.cfg["link_timeout_ms"], max_redirects=10)
            if resp.status in (403, 405, 501):  # many servers refuse HEAD; ask again with GET
                resp = context.request.get(url, timeout=self.cfg["link_timeout_ms"], max_redirects=10)
            return resp.status, None
        except Exception as e:
            return None, _first_line(e)

    # ── journeys ──────────────────────────────────────────────────────────────────────────────────────────────────
    def _journey(self, browser, playwright, journey: Dict[str, Any], device: Optional[str]) -> None:
        cfg, name = self.cfg, journey["name"]
        context = self._new_context(browser, playwright, device, for_journey=True)
        tracing = cfg["trace_on_failure"] and bool(cfg["artifacts_dir"])
        if tracing:
            context.tracing.start(screenshots=True, snapshots=True, sources=False)
        state = {"page": context.new_page(), "vars": {}, "last_status": None}
        js_errors: List[str] = []
        state["page"].on("pageerror", lambda e: js_errors.append(str(e)))
        tag = f"{name}" + (f"_{device}" if device else "")
        started = time.monotonic()
        failed = False
        for i, raw_step in enumerate(journey["steps"], start=1):
            step = _substitute(raw_step, state["vars"])
            kind = next(k for k in STEP_KINDS if k in step)
            label = f"{i}: {kind} {step[kind]!r}"
            try:
                self._step(state, step, kind, tag)
            except Exception as e:
                page = state["page"]
                if step.get("optional"):
                    self._add("step_skipped", page.url, _first_line(e), journey=name, device=device, step=label)
                    continue
                shot = self._artifact("journeys", _safe_name(f"{tag}_step{i}_failed") + ".png")
                if shot:
                    try:
                        page.screenshot(path=shot, full_page=True)
                    except Exception:
                        shot = None
                trace = None
                if tracing:
                    trace = self._artifact("traces", _safe_name(tag) + ".zip")
                    context.tracing.stop(path=trace)
                    tracing = False
                type_ = "download_failed" if kind == "download" else "journey_failed"
                self._add(type_, page.url, _first_line(e), journey=name, device=device, step=label, screenshot=shot, trace=trace)
                failed = True
                break
        if tracing:
            context.tracing.stop()
        if not failed:
            detail = f"{len(journey['steps'])} steps in {int((time.monotonic() - started) * 1000)} ms"
            if js_errors and cfg["report_js_errors"]:
                detail += f"; {len(js_errors)} JS error(s): {js_errors[0][:200]}"
            self._add("journey_passed", state["page"].url, detail, journey=name, device=device)
        context.close()

    def _step(self, state: Dict[str, Any], step: Dict[str, Any], kind: str, tag: str) -> None:
        cfg = self.cfg
        page = state["page"]
        v = step[kind]
        timeout = step.get("timeout_ms", cfg["page_timeout_ms"])
        root = page.frame_locator(step["frame"]) if step.get("frame") else page
        base = cfg["start_urls"][0] if cfg["start_urls"] else page.url

        def loc(sel=None):
            return root.locator(sel if sel is not None else v).first

        def value():
            if step.get("value_env"):
                val = os.environ.get(step["value_env"])
                if not val:
                    raise RuntimeError(f"env var {step['value_env']} is not set")
                return val
            return str(step.get("value", ""))

        def nav(resp):
            state["last_status"] = resp.status if resp is not None else state["last_status"]

        if kind == "goto":
            resp = page.goto(urljoin(base, v), wait_until=cfg["wait_until"], timeout=timeout)
            nav(resp)
            if resp is not None and resp.status >= 400 and not step.get("allow_error_status"):
                raise AssertionError(f"HTTP {resp.status}")
        elif kind == "go_back":
            nav(page.go_back(timeout=timeout))
        elif kind == "go_forward":
            nav(page.go_forward(timeout=timeout))
        elif kind == "reload":
            nav(page.reload(timeout=timeout))
        elif kind == "wait_for_url":
            page.wait_for_url(re.compile(v[3:]) if str(v).startswith("re:") else f"**{v}**", timeout=timeout)
        elif kind == "wait_for_load":
            page.wait_for_load_state(v or "load", timeout=timeout)
        elif kind == "click":
            loc().click(timeout=timeout)
        elif kind == "click_text":
            root.get_by_text(v, exact=step.get("exact", False)).first.click(timeout=timeout)
        elif kind == "click_role":
            root.get_by_role(v, name=step.get("name"), exact=step.get("exact", False)).first.click(timeout=timeout)
        elif kind == "dblclick":
            loc().dblclick(timeout=timeout)
        elif kind == "hover":
            loc().hover(timeout=timeout)
        elif kind == "fill":
            loc().fill(value(), timeout=timeout)
        elif kind == "type":
            loc().press_sequentially(value(), delay=step.get("delay_ms", 30), timeout=timeout)
        elif kind == "press":
            (loc(step["selector"]).press(v, timeout=timeout) if step.get("selector") else page.keyboard.press(v))
        elif kind == "check":
            loc().check(timeout=timeout)
        elif kind == "uncheck":
            loc().uncheck(timeout=timeout)
        elif kind == "select":
            loc().select_option(value(), timeout=timeout)
        elif kind == "upload":
            files = step["files"] if isinstance(step["files"], list) else [step["files"]]
            loc().set_input_files(files, timeout=timeout)
        elif kind == "drag":
            loc().drag_to(loc(step["to"]), timeout=timeout)
        elif kind == "scroll":
            if v == "bottom":
                page.mouse.wheel(0, 100000)
            else:
                loc().scroll_into_view_if_needed(timeout=timeout)
        elif kind == "set_viewport":
            page.set_viewport_size({"width": int(step["width"]), "height": int(step.get("height", 800))})
        elif kind == "click_new_tab":
            with page.context.expect_page(timeout=timeout) as info:
                loc().click(timeout=timeout)
            new_page = info.value
            new_page.wait_for_load_state(cfg["wait_until"] if cfg["wait_until"] != "commit" else "load")
            state["page"] = new_page
        elif kind == "download":
            with page.expect_download(timeout=timeout) as info:
                loc().click(timeout=timeout)
            dl = info.value
            if dl.failure():
                raise RuntimeError(f"download failed: {dl.failure()}")
            target = self._artifact("downloads", _safe_name(f"{tag}_{dl.suggested_filename}"))
            if target:
                dl.save_as(target)
            if step.get("min_bytes") and target and os.path.getsize(target) < int(step["min_bytes"]):
                raise AssertionError(f"downloaded file is {os.path.getsize(target)} bytes (< {step['min_bytes']})")
        elif kind == "evaluate":
            result = page.evaluate(v)
            if "equals" in step and result != step["equals"]:
                raise AssertionError(f"script returned {result!r}, expected {step['equals']!r}")
            if step.get("as"):
                state["vars"][step["as"]] = "" if result is None else str(result)
        elif kind == "wait_for":
            loc().wait_for(state="visible", timeout=timeout)
        elif kind == "wait_ms":
            page.wait_for_timeout(int(v))
        elif kind == "expect_url":
            deadline = time.monotonic() + timeout / 1000
            ok = (lambda u: re.search(v[3:], u)) if str(v).startswith("re:") else (lambda u: v in u)
            while not ok(page.url):
                if time.monotonic() > deadline:
                    raise AssertionError(f"URL is {page.url}, expected {v!r}")
                page.wait_for_timeout(100)
        elif kind == "expect_title":
            deadline = time.monotonic() + timeout / 1000
            while v not in page.title():
                if time.monotonic() > deadline:
                    raise AssertionError(f"title is {page.title()!r}, expected it to contain {v!r}")
                page.wait_for_timeout(100)
        elif kind == "expect_text":
            root.get_by_text(v, exact=step.get("exact", False)).first.wait_for(state="visible", timeout=timeout)
        elif kind == "expect_no_text":
            root.get_by_text(v, exact=step.get("exact", False)).first.wait_for(state="hidden", timeout=timeout)
        elif kind == "expect_visible":
            loc().wait_for(state="visible", timeout=timeout)
        elif kind == "expect_hidden":
            loc().wait_for(state="hidden", timeout=timeout)
        elif kind == "expect_count":
            deadline = time.monotonic() + timeout / 1000
            while root.locator(v).count() != int(step["count"]):
                if time.monotonic() > deadline:
                    raise AssertionError(f"{root.locator(v).count()} elements match {v!r}, expected {step['count']}")
                page.wait_for_timeout(100)
        elif kind == "expect_value":
            actual = loc().input_value(timeout=timeout)
            if actual != str(step["value"]):
                raise AssertionError(f"value is {actual!r}, expected {step['value']!r}")
        elif kind == "expect_attribute":
            actual = loc().get_attribute(step["name"], timeout=timeout)
            if "value" in step and actual != str(step["value"]):
                raise AssertionError(f"{step['name']} is {actual!r}, expected {step['value']!r}")
            if "value" not in step and actual is None:
                raise AssertionError(f"element has no {step['name']} attribute")
        elif kind == "expect_status":
            if state["last_status"] != int(v):
                raise AssertionError(f"last navigation returned {state['last_status']}, expected {v}")
        elif kind == "extract":
            state["vars"][step["as"]] = loc().inner_text(timeout=timeout).strip()
        elif kind == "screenshot":
            path = self._artifact("journeys", _safe_name(f"{tag}_{v or step.get('name') or 'step'}") + ".png")
            if path:
                page.screenshot(path=path, full_page=step.get("full_page", True))
        if cfg["settle_ms"] and kind in ("goto", "click", "click_text", "click_role", "dblclick", "press", "go_back",
                                         "go_forward", "reload"):
            state["page"].wait_for_timeout(cfg["settle_ms"])


def _round(x):
    return None if x is None else round(float(x), 1)


def _substitute(step: Dict[str, Any], variables: Dict[str, str]) -> Dict[str, Any]:
    if not variables:
        return step

    def sub(v):
        return _VAR_RE.sub(lambda m: variables.get(m.group(1), m.group(0)), v) if isinstance(v, str) else v
    return {k: sub(v) for k, v in step.items()}


class PlaywrightSiteAuditComponent(dg.Component, dg.Model, dg.Resolvable):
    """Audit a website in a real browser: crawl rendered pages, check links, SEO/accessibility/performance, and run
    scripted multi-step user journeys across devices."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per finding).")
    start_urls: List[str] = Field(description="Where crawling starts; the first is also the base for relative journey goto steps.")
    # crawl
    crawl: bool = Field(default=True, description="Crawl and link-check the site. Off: run journeys only.")
    max_pages: int = Field(default=100, description="Most pages the crawl opens in the browser.")
    max_depth: int = Field(default=5, description="Most clicks away from a start URL the crawl goes.")
    same_origin_only: bool = Field(default=True, description="Only open pages on the start URLs' origins (links elsewhere are still checked).")
    include_patterns: Optional[List[str]] = Field(default=None, description="If set, only crawl URLs matching one of these regexes.")
    exclude_patterns: Optional[List[str]] = Field(default=None, description="Never open or check URLs matching these regexes (e.g. logout, /admin, \\?sort=).")
    sitemap_url: Optional[str] = Field(default=None, description="Also seed the crawl from this sitemap.xml (sitemap indexes are followed one level).")
    respect_robots_txt: bool = Field(default=False, description="Skip pages robots.txt disallows for robots_user_agent.")
    robots_user_agent: str = Field(default="*", description="User agent matched against robots.txt rules.")
    check_links: bool = Field(default=True, description="Check every link seen but not opened with a direct HTTP request.")
    check_external_links: bool = Field(default=True, description="Include links to other sites in the link check.")
    max_link_checks: int = Field(default=500, description="Upper bound on direct link checks per run.")
    ignore_statuses: List[int] = Field(default_factory=lambda: [429], description="HTTP statuses not reported as broken links (429 = the other site rate-limited the check).")
    page_checks: List[str] = Field(
        default_factory=lambda: ["seo", "accessibility", "mixed_content", "redirects", "performance"],
        description=f"Extra checks on every crawled page. Valid: {', '.join(PAGE_CHECKS)}.")
    require_canonical: bool = Field(default=False, description="seo: report pages without a canonical link.")
    axe_script_path: Optional[str] = Field(
        default=None, description="accessibility: path to a local axe-core build (axe.min.js) to run a full WCAG scan on every page.")
    crawl_device: Optional[str] = Field(default=None, description="Emulate this Playwright device while crawling (e.g. 'iPhone 14'). Default: desktop.")
    # journeys
    journeys: Optional[List[Dict[str, Any]]] = Field(
        default=None, description="Scripted user journeys: [{name, devices?, steps: [{<step kind>: ..., ...}]}]. See README for every step kind.")
    journey_devices: Optional[List[str]] = Field(
        default=None, description="Run every journey once per device (Playwright device names, e.g. ['Desktop Chrome', 'iPhone 14', 'Pixel 7']). A journey's own `devices` wins.")
    # browser
    browser: Literal["chromium", "firefox", "webkit"] = Field(default="chromium", description="Browser engine (install it once with `python -m playwright install <browser>`).")
    headless: bool = Field(default=True, description="Run without a visible window.")
    viewport: Optional[List[int]] = Field(default=None, description="Desktop viewport [width, height]. Default: Playwright's 1280x720.")
    locale: Optional[str] = Field(default=None, description="Browser locale, e.g. de-DE, to audit a localized site.")
    timezone_id: Optional[str] = Field(default=None, description="Browser time zone, e.g. Europe/Berlin.")
    wait_until: Literal["load", "domcontentloaded", "networkidle", "commit"] = Field(
        default="load", description="When a navigation counts as done. 'networkidle' waits for JS-heavy pages but can hang on sites that poll.")
    settle_ms: int = Field(default=300, description="Extra wait after each navigation or click, for client-side rendering.")
    page_timeout_ms: int = Field(default=30000, description="Timeout for a page load or a journey step (a step's timeout_ms wins).")
    link_timeout_ms: int = Field(default=15000, description="Timeout for each direct link check.")
    slow_page_ms: int = Field(default=5000, description="Pages slower than this are reported as slow_page.")
    block_resource_types: Optional[List[str]] = Field(
        default=None, description="Don't load these resource types (e.g. [image, media, font]) -- a faster link crawl.")
    dialogs: Literal["accept", "dismiss", "ignore"] = Field(default="accept", description="What to do with alert/confirm/prompt dialogs.")
    report_js_errors: bool = Field(default=True, description="Report console errors and uncaught JS exceptions.")
    # auth
    storage_state_path: Optional[str] = Field(default=None, description="Playwright storage-state JSON (cookies/local storage) to audit as a logged-in user.")
    http_username_env_var: Optional[str] = Field(default=None, description="HTTP basic-auth user (e.g. a password-protected staging site).", json_schema_extra={"ui:widget": "env_var"})
    http_password_env_var: Optional[str] = Field(default=None, description="HTTP basic-auth password.", json_schema_extra={"ui:widget": "env_var"})
    extra_http_headers: Optional[Dict[str, str]] = Field(default=None, description="Headers sent with every request. A value 'env:VAR' is read from that env var.")
    user_agent: Optional[str] = Field(default=None, description="Custom User-Agent, e.g. to identify the audit in your logs.")
    ignore_https_errors: bool = Field(default=False, description="Allow self-signed / invalid certificates (staging sites).")
    # artifacts & outputs
    artifacts_dir: Optional[str] = Field(
        default=None, description="Where screenshots, traces, videos and downloads go. Failed journey steps always get a screenshot here when set.")
    screenshot_all_pages: bool = Field(default=False, description="Full-page screenshot of every crawled page (needs artifacts_dir).")
    trace_on_failure: bool = Field(default=True, description="Save a Playwright trace for each failed journey (needs artifacts_dir); open it with `playwright show-trace`.")
    record_video: bool = Field(default=False, description="Record a video of every journey (needs artifacts_dir).")
    pages_asset_name: Optional[str] = Field(default=None, description="If set, also create this asset: one row per crawled page with status, timings (TTFB, DCL, LCP) and links.")
    asset_checks: bool = Field(default=True, description="Add asset checks: no_broken_links, journeys_pass (ERROR); no_js_errors, no_a11y_issues (WARN).")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("start_urls", "include_patterns", "exclude_patterns", "page_checks", "journey_devices", "block_resource_types"):
                if isinstance(data.get(k), str):
                    data[k] = [s.strip() for s in data[k].split(",") if s.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        for u in self.start_urls:
            if urlparse(u).scheme not in ("http", "https"):
                raise ValueError(f"start_urls must be http(s) URLs, got {u!r}")
        bad = sorted(set(self.page_checks) - set(PAGE_CHECKS))
        if bad:
            raise ValueError(f"unknown page_checks {bad}; valid: {list(PAGE_CHECKS)}")
        names = set()
        for j in self.journeys or []:
            if not isinstance(j, dict) or not j.get("name") or not isinstance(j.get("steps"), list) or not j["steps"]:
                raise ValueError("each journey needs a name and a non-empty steps list")
            if j["name"] in names:
                raise ValueError(f"duplicate journey name {j['name']!r}")
            names.add(j["name"])
            for i, step in enumerate(j["steps"], start=1):
                kinds = [k for k in STEP_KINDS if k in (step or {})]
                if len(kinds) != 1:
                    raise ValueError(f"journey {j['name']!r} step {i}: needs exactly one of {list(STEP_KINDS)}, got {sorted(step or {})}")
                need = _NEEDS.get(kinds[0])
                if need and not any(n in step for n in need):
                    raise ValueError(f"journey {j['name']!r} step {i}: {kinds[0]} needs {' or '.join(need)}")
        for p in (self.include_patterns or []) + (self.exclude_patterns or []):
            re.compile(p)
        if not self.crawl and not self.journeys:
            raise ValueError("nothing to do: set crawl: true or add journeys")
        if self.viewport is not None and len(self.viewport) != 2:
            raise ValueError("viewport must be [width, height]")
        if self.axe_script_path and not os.path.isfile(self.axe_script_path):
            raise ValueError(f"axe_script_path {self.axe_script_path!r} does not exist")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Playwright Site Audit", editable=True)

    def config(self) -> Dict[str, Any]:
        headers = {k: (os.environ.get(v[4:], "") if isinstance(v, str) and v.startswith("env:") else v)
                   for k, v in (self.extra_http_headers or {}).items()}
        creds = None
        if self.http_username_env_var:
            creds = {"username": os.environ.get(self.http_username_env_var, ""),
                     "password": os.environ.get(self.http_password_env_var or "", "")}
        return {
            "start_urls": list(self.start_urls), "origins": {_origin(u) for u in self.start_urls}, "crawl": self.crawl,
            "max_pages": self.max_pages, "max_depth": self.max_depth, "same_origin_only": self.same_origin_only,
            "include_patterns": self.include_patterns or [], "exclude_patterns": self.exclude_patterns or [],
            "sitemap_url": self.sitemap_url, "respect_robots_txt": self.respect_robots_txt,
            "robots_user_agent": self.robots_user_agent, "check_links": self.check_links,
            "check_external_links": self.check_external_links, "max_link_checks": self.max_link_checks,
            "ignore_statuses": set(self.ignore_statuses), "page_checks": set(self.page_checks),
            "require_canonical": self.require_canonical, "axe_script_path": self.axe_script_path,
            "crawl_device": self.crawl_device, "journeys": self.journeys or [], "journey_devices": self.journey_devices,
            "browser": self.browser, "headless": self.headless, "viewport": self.viewport, "locale": self.locale,
            "timezone_id": self.timezone_id, "wait_until": self.wait_until, "settle_ms": self.settle_ms,
            "page_timeout_ms": self.page_timeout_ms, "link_timeout_ms": self.link_timeout_ms,
            "slow_page_ms": self.slow_page_ms, "block_resource_types": self.block_resource_types,
            "dialogs": self.dialogs, "report_js_errors": self.report_js_errors,
            "storage_state_path": self.storage_state_path, "http_credentials": creds,
            "extra_http_headers": headers or None, "user_agent": self.user_agent,
            "ignore_https_errors": self.ignore_https_errors, "artifacts_dir": self.artifacts_dir,
            "screenshot_all_pages": self.screenshot_all_pages, "trace_on_failure": self.trace_on_failure,
            "record_video": self.record_video,
        }

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        key = dg.AssetKey.from_user_string(self.asset_name)
        checks = [dg.AssetCheckSpec("no_broken_links", asset=key, description="No broken pages or links."),
                  dg.AssetCheckSpec("journeys_pass", asset=key, description="Every scripted journey completed."),
                  dg.AssetCheckSpec("no_js_errors", asset=key, description="No console errors or uncaught JS exceptions."),
                  dg.AssetCheckSpec("no_a11y_issues", asset=key, description="No accessibility findings.")] \
            if self.asset_checks else []
        outs = {"findings": dg.AssetOut(key=key, group_name=self.group_name, kinds={"playwright", "python"},
                                        description=self.description or f"Browser audit of {', '.join(self.start_urls)}.")}
        if self.pages_asset_name:
            outs["pages"] = dg.AssetOut(key=dg.AssetKey.from_user_string(self.pages_asset_name), group_name=self.group_name,
                                        kinds={"playwright", "python"}, description="One row per crawled page: status, timings, links.")

        @dg.multi_asset(outs=outs, check_specs=checks or None, name=_safe_name(self.asset_name).replace(".", "_") + "_audit")
        def _audit(context: dg.AssetExecutionContext):
            findings, pages = SiteAuditor(component.config(), log=context.log).run()
            counts = findings["type"].value_counts().to_dict() if len(findings) else {}
            md: Dict[str, Any] = {"pages_crawled": len(pages), "findings": dg.MetadataValue.json(counts),
                                  "errors": int((findings["severity"] == "error").sum()) if len(findings) else 0}
            problems = findings[findings["severity"] != "info"] if len(findings) else findings
            if len(problems):
                md["preview"] = dg.MetadataValue.md(
                    problems[["type", "url", "source_url", "detail", "journey"]].head(25).fillna("").to_markdown(index=False))
            if len(pages):
                md["slowest_pages"] = dg.MetadataValue.json(
                    pages.sort_values("load_ms", ascending=False).head(5)[["url", "load_ms", "lcp_ms"]].to_dict(orient="records"))
            yield dg.Output(findings, output_name="findings", metadata=md)
            if component.pages_asset_name:
                yield dg.Output(pages, output_name="pages", metadata={"dagster/row_count": len(pages), "row_count": len(pages)})
            if checks:
                def n(*types):
                    return int(findings["type"].isin(types).sum()) if len(findings) else 0
                broken, failed = n("broken_page", "broken_link"), n("journey_failed", "download_failed")
                js = n("console_error", "page_error")
                a11y = n("a11y_issue") + (int(((findings["type"] == "axe_violation") & (findings["severity"] == "warning")).sum())
                                          if len(findings) else 0)
                yield dg.AssetCheckResult(asset_key=key, check_name="no_broken_links", passed=broken == 0, metadata={"broken": broken})
                yield dg.AssetCheckResult(asset_key=key, check_name="journeys_pass", passed=failed == 0, metadata={"failed_journeys": failed})
                yield dg.AssetCheckResult(asset_key=key, check_name="no_js_errors", passed=js == 0, metadata={"js_errors": js},
                                          severity=dg.AssetCheckSeverity.WARN)
                yield dg.AssetCheckResult(asset_key=key, check_name="no_a11y_issues", passed=a11y == 0, metadata={"a11y_issues": a11y},
                                          severity=dg.AssetCheckSeverity.WARN)

        return dg.Definitions(assets=[_audit])
