# PlaywrightSiteAuditComponent

Audit a website the way a visitor sees it: in a real browser (Chromium, Firefox or WebKit, headless), with JavaScript running. It does two things, alone or together.

- **Crawl.** It opens pages from `start_urls` (and `sitemap_url`), follows same-site links, and then checks every other link it found. Because the pages are rendered, links that JavaScript adds are found too, which a plain HTTP crawler misses.
- **Journeys.** It runs scripted, multi-step user paths (sign up, search, check out) on any number of emulated devices, and stops with a screenshot and a trace at the first step that fails.

Every problem becomes a row in the asset, and asset checks fail the run's checks when something is broken. Schedule it to watch production, or point it at a staging URL after each deploy.

## What it finds

| `type` | Severity | Meaning |
|---|---|---|
| `broken_page` | error | A crawled page returned 4xx/5xx or didn't load. `source_url` is the page that linked to it. |
| `broken_link` | error | A link (internal or external) that fails a direct request. 429 is ignored by default (`ignore_statuses`). |
| `journey_failed` / `download_failed` | error | A journey step failed: `step`, `screenshot`, `trace` and `device` say where. |
| `dead_end` | warning | A rendered page with no links to anywhere else on the site. |
| `slow_page` | warning | Slower than `slow_page_ms` to load. |
| `timeout` | warning | Navigation timed out. |
| `console_error` / `page_error` | warning | `console.error` output, or an uncaught JavaScript exception. |
| `failed_request` | warning | An image, script, stylesheet or XHR on the page failed or returned 4xx/5xx. |
| `mixed_content` | warning | An https page loading http resources. |
| `redirect_chain` | warning | Two or more redirects before the page. |
| `seo_issue` | warning | Missing or overlong title, missing meta description, not exactly one `<h1>`, `noindex`, missing canonical (with `require_canonical`). |
| `a11y_issue` | warning | Images without alt text, unlabeled form fields, buttons or links without an accessible name, duplicate ids, no `<html lang>`. |
| `axe_violation` | warning / info | With `axe_script_path`: each axe-core WCAG violation. Serious and critical are warnings, the rest info. |
| `journey_passed` / `step_skipped` | info | A journey that completed, and `optional` steps that failed. |

`page_checks` picks which of `seo`, `accessibility`, `mixed_content`, `redirects` and `performance` run on each page. All run by default.

With `pages_asset_name`, a second asset gets one row per crawled page: `status`, `load_ms`, `ttfb_ms`, `dom_content_loaded_ms`, `lcp_ms` (Largest Contentful Paint), `transfer_kb`, title, link counts, redirects and screenshot.

## Asset checks

| Check | Severity | Fails when |
|---|---|---|
| `no_broken_links` | ERROR | any `broken_page` or `broken_link` |
| `journeys_pass` | ERROR | any `journey_failed` or `download_failed` |
| `no_js_errors` | WARN | any `console_error` or `page_error` |
| `no_a11y_issues` | WARN | any `a11y_issue`, or a serious or critical `axe_violation` |

Turn them off with `asset_checks: false`.

## Journeys

A journey is a name, optional `devices`, and a list of steps. Each step has exactly one action key:

| Kind | Steps |
|---|---|
| Navigation | `goto: /path` (relative to the first start URL), `go_back`, `go_forward`, `reload`, `wait_for_url: /path` (or `re:<regex>`), `wait_for_load: networkidle` |
| Interaction | `click: <css>`, `click_text: <visible text>`, `click_role: button` + `name: Sign in`, `dblclick`, `hover`, `fill: <css>` + `value` / `value_env`, `type` (key by key) + `value` / `value_env`, `press: Enter` (+ `selector`), `check`, `uncheck`, `select: <css>` + `value`, `upload: <css>` + `files`, `drag: <css>` + `to: <css>`, `scroll: <css>` or `bottom`, `set_viewport` + `width`, `height` |
| Tabs and files | `click_new_tab: <css>` (later steps run in the new tab), `download: <css>` (+ `min_bytes`; saved to `artifacts_dir/downloads`) |
| Script | `evaluate: "() => ..."` (+ `equals` to assert the result, `as` to save it) |
| Waits | `wait_for: <css>`, `wait_ms: 500` |
| Assertions | `expect_url`, `expect_title`, `expect_text`, `expect_no_text`, `expect_visible`, `expect_hidden`, `expect_count` + `count`, `expect_value` + `value`, `expect_attribute` + `name` (+ `value`), `expect_status: 200` (status of the last navigation) |
| Data | `extract: <css>` + `as: order_id` saves the element's text. Later steps use it as `${order_id}`. |
| Evidence | `screenshot: <name>` |

Any step can also take these keys:

- `frame: "<iframe css>"` acts inside an iframe.
- `timeout_ms` overrides the step's timeout.
- `optional: true` lets the step fail without stopping the journey (it's recorded as `step_skipped`).
- `exact: true` makes text matching exact.
- `goto` steps take `allow_error_status: true` so you can test a 404 page.

Secrets never go in YAML. `value_env: AUDIT_TEST_PASSWORD` reads the value from the environment at run time, and a step fails if that variable isn't set.

`journey_devices` (or a journey's own `devices`) runs each journey once per [Playwright device](https://playwright.dev/docs/emulation#devices), e.g. `Desktop Chrome`, `iPhone 14` or `Pixel 7`. That is mobile viewport, touch, user agent and pixel ratio.

## Artifacts

All of these need `artifacts_dir`:

- **Failed step screenshots.** Always taken when `artifacts_dir` is set, at `journeys/<journey>_<device>_step<N>_failed.png`.
- **Traces.** `trace_on_failure: true` (the default) saves a Playwright trace for each failed journey to `traces/`. Open it with `playwright show-trace <file>` to step through every action with DOM snapshots, network and console.
- **Videos.** `record_video: true` records every journey to `videos/`.
- **Page screenshots.** `screenshot_all_pages: true` takes a full-page screenshot of every crawled page.

## Logged-in sites and staging

| Need | Field |
|---|---|
| Audit as a signed-in user | `storage_state_path`: a Playwright storage-state JSON. Save one with `playwright codegen --save-storage=state.json <url>`, or from a login journey. |
| HTTP basic auth (staging) | `http_username_env_var`, `http_password_env_var` |
| API key / bypass header | `extra_http_headers: {X-Bypass: "env:BYPASS_TOKEN"}` |
| Self-signed certificate | `ignore_https_errors: true` |
| Localized site | `locale: de-DE`, `timezone_id: Europe/Berlin` |

## Crawl controls

- `max_pages` and `max_depth` limit the crawl.
- `same_origin_only` keeps it on your site. Links elsewhere are still checked unless `check_external_links: false`.
- `include_patterns` / `exclude_patterns` take regexes. Exclude logout links, sort/filter URLs and admin pages.
- `respect_robots_txt` skips disallowed pages.
- `block_resource_types: [image, media, font]` gives a faster link-only crawl.
- `wait_until: networkidle` and `settle_ms` give client-rendered apps time to draw.
- `max_link_checks` caps the direct link requests.

## Setup

```bash
pip install playwright
python -m playwright install chromium     # or firefox / webkit; add --with-deps on Linux
```

For a full WCAG scan, download axe-core (`npm pack axe-core`, or from a CDN) and point `axe_script_path` at `axe.min.js`. The script is injected from the local file, so the audited site never loads it from a third party.

Related: `playwright_mcp_server` lets an AI agent drive a browser itself, for exploratory testing or tasks no fixed script covers.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (one row per finding). |
| `start_urls` | `List[str]` | Where crawling starts; the first is also the base for relative journey goto steps. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `crawl` | `bool` | `true` | Crawl and link-check the site. Off: run journeys only. |
| `max_pages` | `int` | `100` | Most pages the crawl opens in the browser. |
| `max_depth` | `int` | `5` | Most clicks away from a start URL the crawl goes. |
| `same_origin_only` | `bool` | `true` | Only open pages on the start URLs' origins (links elsewhere are still checked). |
| `include_patterns` | `List[str]` | — | If set, only crawl URLs matching one of these regexes. |
| `exclude_patterns` | `List[str]` | — | Never open or check URLs matching these regexes (e.g. logout, /admin, \?sort=). |
| `sitemap_url` | `str` | — | Also seed the crawl from this sitemap.xml (sitemap indexes are followed one level). |
| `respect_robots_txt` | `bool` | `false` | Skip pages robots.txt disallows for robots_user_agent. |
| `robots_user_agent` | `str` | `"*"` | User agent matched against robots.txt rules. |
| `check_links` | `bool` | `true` | Check every link seen but not opened with a direct HTTP request. |
| `check_external_links` | `bool` | `true` | Include links to other sites in the link check. |
| `max_link_checks` | `int` | `500` | Upper bound on direct link checks per run. |
| `ignore_statuses` | `List[int]` | `lambda: [429]()` | HTTP statuses not reported as broken links (429 = the other site rate-limited the check). |
| `page_checks` | `List[str]` | `lambda: ['seo', 'accessibility', 'mixed_content', 'redirects', 'performance']()` | `f"Extra checks on every crawled page. Valid: {', '.join(PAGE_CHECKS)}."` |
| `require_canonical` | `bool` | `false` | seo: report pages without a canonical link. |
| `axe_script_path` | `str` | — | accessibility: path to a local axe-core build (axe.min.js) to run a full WCAG scan on every page. |
| `crawl_device` | `str` | — | Emulate this Playwright device while crawling (e.g. 'iPhone 14'). Default: desktop. |
| `journeys` | `List[Dict[str, Any]]` | — | Scripted user journeys: [{name, devices?, steps: [{<step kind>: ..., ...}]}]. See README for every step kind. |
| `journey_devices` | `List[str]` | — | Run every journey once per device (Playwright device names, e.g. ['Desktop Chrome', 'iPhone 14', 'Pixel 7']). A journey's own `devices` wins. |
| `browser` | `Literal['chromium', 'firefox', 'webkit']` | `"chromium"` | Browser engine (install it once with `python -m playwright install <browser>`). |
| `headless` | `bool` | `true` | Run without a visible window. |
| `viewport` | `List[int]` | — | Desktop viewport [width, height]. Default: Playwright's 1280x720. |
| `locale` | `str` | — | Browser locale, e.g. de-DE, to audit a localized site. |
| `timezone_id` | `str` | — | Browser time zone, e.g. Europe/Berlin. |
| `wait_until` | `Literal['load', 'domcontentloaded', 'networkidle', 'commit']` | `"load"` | When a navigation counts as done. 'networkidle' waits for JS-heavy pages but can hang on sites that poll. |
| `settle_ms` | `int` | `300` | Extra wait after each navigation or click, for client-side rendering. |
| `page_timeout_ms` | `int` | `30000` | Timeout for a page load or a journey step (a step's timeout_ms wins). |
| `link_timeout_ms` | `int` | `15000` | Timeout for each direct link check. |
| `slow_page_ms` | `int` | `5000` | Pages slower than this are reported as slow_page. |
| `block_resource_types` | `List[str]` | — | Don't load these resource types (e.g. [image, media, font]) -- a faster link crawl. |
| `dialogs` | `Literal['accept', 'dismiss', 'ignore']` | `"accept"` | What to do with alert/confirm/prompt dialogs. |
| `report_js_errors` | `bool` | `true` | Report console errors and uncaught JS exceptions. |
| `storage_state_path` | `str` | — | Playwright storage-state JSON (cookies/local storage) to audit as a logged-in user. |
| `http_username_env_var` | `str` | — | HTTP basic-auth user (e.g. a password-protected staging site). |
| `http_password_env_var` | `str` | — | HTTP basic-auth password. |
| `extra_http_headers` | `Dict[str, str]` | — | Headers sent with every request. A value 'env:VAR' is read from that env var. |
| `user_agent` | `str` | — | Custom User-Agent, e.g. to identify the audit in your logs. |
| `ignore_https_errors` | `bool` | `false` | Allow self-signed / invalid certificates (staging sites). |
| `artifacts_dir` | `str` | — | Where screenshots, traces, videos and downloads go. Failed journey steps always get a screenshot here when set. |
| `screenshot_all_pages` | `bool` | `false` | Full-page screenshot of every crawled page (needs artifacts_dir). |
| `trace_on_failure` | `bool` | `true` | Save a Playwright trace for each failed journey (needs artifacts_dir); open it with `playwright show-trace`. |
| `record_video` | `bool` | `false` | Record a video of every journey (needs artifacts_dir). |
| `pages_asset_name` | `str` | — | If set, also create this asset: one row per crawled page with status, timings (TTFB, DCL, LCP) and links. |
| `asset_checks` | `bool` | `true` | Add asset checks: no_broken_links, journeys_pass (ERROR); no_js_errors, no_a11y_issues (WARN). |

[//]: # (FIELDS:END)
