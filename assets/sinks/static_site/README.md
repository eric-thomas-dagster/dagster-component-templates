# StaticSiteComponent

Builds a small, good-looking static **website** from your data, with **the same design every run**. Only the content changes.

One component covers these kinds of site, picked with `site_type`:

| `site_type` | What you get | Good for |
|---|---|---|
| `blog` | An index of posts, one page per post, `feed.xml` (RSS) and an archive that grows from run to run (`keep_posts`). | A weekly newsletter or recipe post, a research digest, AI-written articles. |
| `directory` | A searchable card grid with filter chips, a sort menu, optional `#1, #2…` ranks (`rank_by`) and optional detail pages. | Vendor or tool catalogs, camp or listing finders, "Hot or Not" leaderboards, house hunts. |
| `landing` | A hero, stats, features, sections, testimonials, an FAQ, a call to action and an optional **sign-up / registration form**. | Camp registration, an event page, a product launch. |
| `changelog` | Releases with typed changes (added / fixed / changed / removed / security), plus `feed.xml`. | Release notes built from merged PRs or a tickets table. |
| `map` | Points on an interactive Leaflet + OpenStreetMap map, with a clickable side list. | Incidents, listings, store sites, shipwrecks. |
| `dashboard` | A Superset-style dashboard: 40 tile kinds (numbers, line/bar/area/pie, pivot tables, scatter, heatmaps, histograms and box plots, sankey, network and chord, treemaps and sunbursts, gauges and bullets, Gantt, choropleth and flow maps, and more) in a 4-column grid with optional **tabs**, a **filter bar** (date range with presets, multi-selects, numeric ranges, search), **cross-filtering** (click a bar, a stacked segment or legend entry, a slice or a table row), per-tile settings (type, x axis, period, split, measure) and CSV/PNG downloads. Every setting lives in the URL, so a link reopens the same view. All in the browser: no server. | Pipeline health, spend, KPIs, incident and listing explorers, anything one DataFrame describes. |
| `workbook` | A Sigma-style **spreadsheet over the rows**: a grid that scrolls through millions of rows, **formula columns** (`DateDiff("minute", [started_at], [ended_at])`, `If([status] = "FAILURE", 1, 0)`; a guided editor with a function reference, column picker, autocomplete and a live preview), **grouping** in levels with subtotals and drill-in, filters on any column, sort, hide/rename columns, a chart, CSV download. The view lives in the URL, so a link is a saved analysis. SQL runs in the browser (DuckDB-WASM) over `data.parquet` written beside the page: no server, nothing written back. Opt-in: **pivot tables**, **conditional formatting**, **SQL mode**, **joins** with more tables, **named views**. | Letting people explore a table themselves: run history, orders, events, anything too big or too open-ended for fixed tiles. |
| `summary` | A one-page **brief**: headline numbers with their change since the last period (colored by which way is good), sparklines, a *What changed* list written from the numbers, ranked lists with movers and new entries, and an optional write-up from a document (e.g. an agent's). | A weekly ops / KPI summary, the home page of a `pages` site. |
| `pages` | **Several of these as one linked site** over the same rows: e.g. a summary at `/`, a dashboard at `/dashboard/`, a workbook at `/workbook/`. A header nav links them, the summary links to the others, and the dashboard gets *Open in workbook* (filter bar and each tile) carrying its filters. One asset, one folder, one publish. | When people should land on a summary and drill into charts or rows. |
| `chat` | A chat page plus `api/ask.js`, a serverless function that either launches **one Dagster run per question** (`backend: dagster`) or answers **directly from the pgvector knowledge base in seconds** (`backend: direct`). Host it on Vercel. | An internal docs or data assistant whose every answer is a run you can open, with the same assets, evals and receipts as a Slack bot. |
| `tool` | A **form that starts one Dagster run** (file upload, URL, text, select, secret and checkbox fields), then a run page that follows it: progress, a report table (count tiles, status chips, reasons) and a **download** of the result. `api/tool.js` uploads files to a private Vercel Blob store and launches the run; the work happens in the run, usually a [`skill_run`](../../ai/skill_run/README.md) asset. Host it on Vercel. | Upload-and-convert services: a pipeline migration, a transcoder, a translator, a report builder; anything long that should be a run you can open. |
| `hitl` | A **review queue for human-in-the-loop requests**: each pending request with its question, context, choices and deadline; reviewers signed in with `vercel_signin` approve, reject, answer or edit it, and a *Decided* tab keeps the audit trail (who voted what, when, why). `api/hitl.js` reads and writes the Postgres tables [`hitl_site_gate`](../../ai/hitl_site_gate/README.md) files requests into; that component writes each decision as the same approval token Slack, Teams and file drops write. Host it on Vercel. | Teams that would rather answer approvals in one place than in chat threads: report sign-off, agent tool calls, refunds, schema changes. |

Content comes from two inputs; set at least one (a `chat`, `tool` or `hitl` site needs neither, only its own block):

- **`upstream_asset_key`**: a DataFrame (or list of dicts) with one row per post / item / change / point. Map your column names with `columns`, e.g. `{title: name, image: photo_url, lat: latitude}`.
- **`content_asset_key`**: a **site document**, usually an `agentic_pipeline` step with `op: extract`. A dict or JSON string works too. The model writes words, never HTML. A landing page needs this input.

Each run writes these files to `output_dir`:

- `index.html`, plus `posts/<slug>.html` (blog) or `items/<slug>.html` (directory with `detail_pages`).
- `feed.xml` (blog, changelog) and `sitemap.xml` (when `base_url` is set).
- `data.json`, and `posts.json` for the blog archive.

The asset value, `{output_dir, index_path, files, pages}`, feeds **`static_site_publish`**, which hosts the site on GitHub Pages, Netlify, Vercel, S3/CloudFront, GCS, Azure or a folder.

Text fields allow light markdown: `**bold**`, `*italic*`, `` `code` `` and `[links](https://…)`. Post and detail bodies also allow `##` headings, lists and `>` quotes. Everything else is HTML-escaped. Links must be http(s), mailto or relative; `javascript:` URLs are dropped.

## Site document shapes

Every key is optional. `site_title`, `tagline`, `intro`, `page_title`, `description` and `footer` override the matching fields for any site type.

```yaml
# landing
hero: {eyebrow, headline, subhead, image, cta: {label, href}, secondary: {label, href}}
stats: [{value, label}]
features_title: ...
features_intro: ...
features: [{icon, title, body}]          # icon: an emoji
sections: [{heading, body}]              # body: markdown
testimonials: [{quote, name, role}]
form:
  action: https://formspree.io/f/xxxx    # a form endpoint you own; https only
  title: Register
  intro: ...
  submit_label: Reserve a spot
  note: ...
  fields: [{name, label, type: text|email|tel|number|date|select|textarea|checkbox, options, required, full}]
faq_title: ...
faq: [{q, a}]
cta: {headline, body, label, href}

# blog:      posts: [{title, date, author, summary, body, image, tags, slug, sources: [{title, url}]}]
#            or a single post: {title, body, ...}
# directory: items: [{title, subtitle, summary, body, image, url, badge, score, tags, ...}]
# changelog: entries: [{version, date, title, summary, changes: [{type, text}]}]
# map:       points: [{title, subtitle, summary, lat, lon, url, color}]
```

Rows and document entries are combined: posts, items, changes and points from both inputs all appear.

## Recipes

**A camp finder with filters and detail pages, refreshed daily:**

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: camp_directory_site
  site_type: directory
  output_dir: out/camps_site
  upstream_asset_key: camps
  columns: {title: name, image: photo_url, url: website}
  site_title: Bay Area Summer Camps
  noun: camps
  filters: [category, city]
  sort_by: [rating, price]
  fields: [price, weeks, rating]
  detail_pages: true
```

`filters`, `sort_by` and `fields` also take one column alone (`sort_by: rating`). A card's corner shows `score`, else `badge`; when `columns` maps `badge` but not `score`, the badge shows even if the rows have a column named `score`. A detail page shows the item's image on the left and its title and fields on the right; an item with no image gets one column (title, fields, then the text).

**A leaderboard ("Hot or Not"):** a `directory` with `rank_by: votes`, `columns: {score: votes}` and `sort_by: [votes]`.

**A weekly AI-written post:** an `agentic_pipeline` step writes `{title, summary, body, tags}`. Point `content_asset_key` at it with `site_type: blog`. Keep `output_dir` on persistent storage, or publish with `static_site_publish` and restore `posts.json`, so last week's posts stay listed.

**Camp registration:** a `landing` document with a `form` block. The page is static, so the form posts to a form service you own (Formspree, Tally, Basin, a Supabase or Airtable webhook). Dagster can ingest those submissions on a schedule. Without `form.action`, the submit button stays disabled.

**A chat page that answers with Dagster runs:** each question launches one run of an agent asset, such as `anthropic_agent`, whose prompt reads the question from a run tag. The page shows the answer from the asset's output metadata (`final_answer`) and links to the run.

```yaml
# the asset each question runs
type: dagster_community_components.AnthropicAgentComponent
attributes:
  asset_name: web_answer
  mcp_servers: [{server_resource_key: docs_search_mcp}]
  prompt: |
    Earlier in this conversation (may be empty):
    {tag.chat/history}

    Question: {tag.chat/question}
---
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: chat_site
  site_type: chat
  output_dir: out/chat
  site_title: Ask Dagster
  chat:
    graphql_url: https://<org>.dagster.cloud/<deployment>/graphql
    location_name: my_project            # the code location that owns web_answer
    asset_key: web_answer
    run_tags: {dagster/priority: 10}     # jump ahead of batch runs in a full queue
    run_url_base: https://<org>.dagster.cloud/<deployment>
    examples: [How do I schedule an asset?]
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: chat_published
  upstream_asset_key: chat_site
  target: vercel                         # GitHub Pages can't run api/ask.js
  vercel_project: ask-dagster-chat
  vercel_env: {DAGSTER_API_TOKEN: DAGSTER_CHAT_API_TOKEN}
  vercel_protection: all                 # only your Vercel team can open it
```

How it works:
- **The token stays on the server.** The function reads a Dagster+ API token from its host's env (`chat.token_env_var`, default `DAGSTER_API_TOKEN`), which `static_site_publish`'s `vercel_env` copies from a Dagster env var. It never appears in the page, the YAML or the site files.
- **Visitors can launch only that one asset.** The question goes in the `chat/question` tag (earlier turns in `chat/history`), and the function only reads back runs it tagged `chat/source: web`.
- **Fast starts.** Runs are tagged `dagster/isolation: disabled` and use the in-process executor by default (`non_isolated`, `in_process`), so they start on the standing code server. On Dagster+, enable `non_isolated_runs` in the deployment settings and raise `max_concurrent_non_isolated_runs` above 1 if several people ask at once.
- **Who is asking.** With `vercel_signin`, each run also gets `chat/user` = the signed-in email, read from the verified session cookie (never from the request, and never from `run_tags`). Use it for the asker's own context: `scope_user_template: "{tag.chat/user}"` on `knowledge_search_server` (personal chunks, and `remember`/`forget` for notes), or `caller_template` on `context_sql_tool_server`. A run tagged with a person can only be read back by that person. Without sign-in there is no `chat/user`, so those tools return shared context only.
- **Private by default.** These pages are for internal use: set `vercel_protection: all` (your Vercel team), or `vercel_signin` on static_site_publish so anyone with an email at your company can sign in.
- **Why not call Dagster from the browser?** Dagster+ answers a browser's CORS preflight with a login redirect, so a page can't call its API directly, and a token in the page would be public.

**A chat page that answers in seconds (`backend: direct`):** the knowledge base is the Dagster part; the page's own function answers. It embeds the question, searches the pgvector table `context_engineering_pipeline` built (skipping chunks its `receipts:` policy flagged `feedback_quarantined`), and streams Claude's answer from those passages. First words arrive in a few seconds, against about a minute for a Dagster run. With `receipts`, each answer records a retrieval receipt in the same tables `knowledge_search_server` and `slack_reply` use, and the 👍/👎 under it records an outcome, so the next rebuild learns from web votes exactly as it does from Slack reactions.

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: chat_site
  site_type: chat
  output_dir: out/chat
  site_title: Ask Dagster
  chat:
    backend: direct
    direct:
      table: public.askdagster_docs_kb       # write_vector_store's collection_name (provider: pgvector)
      embed_model: text-embedding-3-small    # the build's embed model (embed_provider: voyage + voyage-4 also works)
      receipts: {schema: public, table_prefix: askdagster_, context_name: docs_kb}
    examples: [How do I schedule an asset?]
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: chat_published
  upstream_asset_key: chat_site
  target: vercel
  vercel_project: ask-dagster-chat
  vercel_env:                              # copied from Dagster env vars to the Vercel project; never in the files
    ANTHROPIC_API_KEY: ANTHROPIC_API_KEY
    OPENAI_API_KEY: OPENAI_API_KEY
    KB_DATABASE_URL: RECEIPTS_DB_URL
  vercel_protection: all
```

The site gets `api/ask.js`, `api/feedback.js`, `api/share.js`, a shared `api/_kb.js`, and a `package.json` (`@anthropic-ai/sdk`, `pg`) that Vercel installs. The model defaults to `claude-opus-5-5` at `effort: low`, with server-side refusal fallbacks on. A vote is accepted only for an answer this page produced, and a second vote by the same browser on the same answer replaces the first. The function's receipt and vote writes are JavaScript, not the Python writers, so `tests/test_direct_chat.py` pins them to `context_receipt_store`'s schema and outcome format.

**Sharing a conversation:** once something has been asked, two buttons appear above the input box.
- **Copy as Markdown** copies the whole conversation. It's there with either backend.
- **Share link** (backend `direct`; turn it off with `direct.share_links: false`):
  - It saves a frozen snapshot of the conversation, with its charts, to `direct.share_table` (default `public.static_site_chat_shares`, created on first use) in the same database, and copies a `?share=<id>` link.
  - Opening the link shows the conversation with a note that it was shared. The visitor can ask follow-ups to continue it; those stay in their browser and aren't added to the link.
  - The id is 128 random bits and nothing lists shares, so the link is the only way in. If your page is behind `vercel_protection`, the link inherits that protection.
  - **Stop sharing** deletes the snapshot. It uses a token kept in the sharer's browser; only the token's SHA-256 is stored.

**Daily question limits** (backend `direct`, optional): answers run on your own Claude, OpenAI or Voyage keys, so you can cap what they spend.
- `direct.daily_questions_per_person: 20` caps each person per day (UTC). A person is the email of a `static_site_publish` `vercel_signin` session. Without sign-in, it's their IP address, stored only as a hash.
- `direct.daily_questions_total: 500` caps the whole site per day, a ceiling on daily model spend.
- Counts live in `direct.usage_table` (default `public.static_site_chat_usage`, created on first use) in the same database, one row per person per day. That also gives you who asked how much.
- A question over the limit gets a message saying when it resets, and no model is called. If the count can't be recorded (database down), the question goes through and the error is logged.
- Also set a spend limit with your model provider: these caps count questions, not tokens.

**Personal context** (backend `direct`, optional; needs `static_site_publish` `vercel_signin`):
- `direct.scope_metadata_key: owner` limits every search (the first one and the agent's `search_<name>`) to chunks owned by the signed-in person, plus `direct.scope_shared_values` (e.g. `[everyone]`) and, with `direct.scope_include_unscoped` (default true), chunks with no owner. The owner field is chunk metadata your `context_engineering_pipeline` writes (`metadata_columns: [owner]`).
- The person is the email in the verified sign-in cookie, never anything the request says. Not signed in: shared chunks only.
- `direct.remember_table: ctx.personal_notes` gives Claude `remember` and `forget` tools for a signed-in person ("remember that I prefer weekly summaries"). Notes go into that table with owner = their email; it's the same table shape `knowledge_search_server`'s `remember` writes. Index it with your pipeline and the note shows up in their searches after the next run. Not signed in: the tools aren't offered and Claude says they need to sign in.
- Promoting a note to a team is changing its owner (e.g. to `team:exec`, or a value in `scope_shared_values`).

**Embedding the chat on another site** (either backend; off by default). List the sites that may embed it:

```yaml
  chat:
    embed_allowed_origins: [https://docs.example.com, https://www.example.com]
```

That gives you:
- **`embed.js`, a launcher and side panel.** One tag on the other site adds a round button in the corner. It opens a panel that slides in from the side with the chat in it, like a docs-site assistant:

  ```html
  <script src="https://chat.example.com/embed.js" data-position="right" data-title="Ask Dagster"
          data-accent="#4f43dd" data-open="false" data-width="420px" defer></script>
  ```

  The options are `data-position` (`right` or `left`), `data-title` (default: the page title), `data-accent` (default: the site's accent), `data-open` (`true` opens the panel on load) and `data-width` (default `420px`; full width on phones). The chat loads the first time the panel opens. Esc closes it, and the ↗ button opens the full page. `window.StaticSiteChat.open()`, `.close()` and `.toggle()` let your own buttons drive it.
- **A compact `?embed=1` mode of the page**, for a plain iframe: no header, nav, title or footer, and the chat fills the frame. Links in answers open in a new tab.

  ```html
  <iframe src="https://chat.example.com/?embed=1" title="Ask Dagster" allow="clipboard-write"
          style="width:100%;max-width:480px;height:640px;border:1px solid #e2e8f0;border-radius:12px"></iframe>
  ```
- **An "Embed this chat" link**, only if you also set `show_embed_link: true` (off by default). It goes under the page title and opens a dialog with both snippets filled in with the site's own URL, ready to copy. Without it, nothing on the page mentions embedding; copy the snippets above instead.
- **`frame-ancestors` in `vercel.json`.** The `Content-Security-Policy` header lets only the page itself and the listed origins frame it, so browsers refuse it anywhere else. Without `embed_allowed_origins`, it's `frame-ancestors 'self'`: no other site can frame the chat. `'*'` allows any site. The header is set on Vercel only: other hosts ignore `vercel.json`.
- **An origin check in `api/ask`.** A question is answered only if the request's `Origin` is the chat's own site or a listed origin, and the site framing the page (which the embedded page reports) is listed. Anything else gets a 403 before any model or database is called.

Two limits to know before you turn it on:
- **Vercel protection blocks embedding for most visitors.** A site behind `static_site_publish` `vercel_protection` (or `vercel_signin`) shows inside another site's frame only to a viewer who is already signed in to Vercel (or to the site) in that browser, *and* whose browser sends that sign-in cookie to a frame on another site. Many browsers block such third-party cookies, so for most visitors the panel shows a sign-in page or nothing. A public embed means turning protection off for the chat. You can also put your own gate in front of the chat endpoint instead.
- **An open embed spends your API keys.** Every question calls Claude on your Anthropic key, and the embedding model on your OpenAI or Voyage key. Once protection is off, anyone who can load an allowed page can ask questions. The origin check stops other web pages from using your endpoint, but a script outside a browser can fake the `Origin` header. So with a public embed, also set `direct.daily_questions_per_person` and `direct.daily_questions_total`, and set a spend limit with each model provider. Keep `embed_allowed_origins` to the sites you mean, rather than `'*'`.

**The same chat with agent tools:** add any of `knowledge_bases`, `skill_dir`, `mcp_servers`, `dagster_plus` or `charts` under `direct`. The docs search still runs first, so a simple question is still one Claude call. For the rest, Claude can:
- search more pgvector knowledge bases (`search_<name>`, for example a GitHub repo and its issues);
- read a bundled skill (SKILL.md goes in the system prompt, and `read_skill_file` reads its references);
- call any remote MCP server for live data: an API, a SaaS tool or your own service (`mcp_servers`; tools appear as `<name>__<tool>`). `dagster_plus` is a shorthand entry for the Dagster+ MCP server (runs, failures, assets, freshness);
- draw charts under the answer (`make_chart`; give it records and a bucket and it counts per hour, day or week, filling empty buckets with 0).

MCP tools are read-only by default. A tool is exposed when the server marks it `readOnlyHint`, or when its name starts with list/get/search/describe/find/query/count/fetch/show/read (plus any `allow` patterns); anything that launches, cancels, edits or deletes is never offered. Even so, anyone who can open the page can use these tools, so keep the page behind `vercel_protection` and give each server a read-only token. Secrets never go in the YAML: a header value like `Bearer ${GITHUB_TOKEN}` is filled in on the host from its env var (set it with `static_site_publish` `vercel_env`), and a header that looks secret without a `${...}` placeholder is rejected. Each knowledge base it searches records its own receipt, and the thumbs vote applies to all of them.

```yaml
  chat:
    backend: direct
    direct:
      table: public.askdagster_docs_kb
      receipts: {schema: public, table_prefix: askdagster_, context_name: docs_kb}
      knowledge_bases:
        - {name: github, table: public.askdagster_github_kb, context_name: github_kb,
           description: "dagster-io/dagster source and issues with their discussions: known bugs, workarounds, internals"}
      skill_dir: ../../skills/dagster-expert       # relative to this defs folder
      dagster_plus:
        organization: my-org
        url: https://mcp.agent.dagster.cloud/mcp   # EU: https://mcp.agent.eu.dagster.cloud/mcp
        token_env_var: DAGSTER_API_TOKEN           # on the host (vercel_env), sent as Authorization: Bearer
        deployment: prod
      mcp_servers:                                 # any remote MCP server, e.g. GitHub's: read-only pull request tools
        - name: github
          url: https://api.githubcopilot.com/mcp/x/pull_requests/readonly
          label: GitHub
          headers: {Authorization: "Bearer ${GITHUB_TOKEN}"}   # on the host (vercel_env)
          instructions: Recent and open pull requests in dagster-io/dagster (owner dagster-io, repo dagster).
      charts: true
```

**A pipeline-health dashboard:** an upstream asset returns one row per run (`job`, `status`, `started_at`, `duration_s`, `credits`, plus a 0/1 `failed` column). Point `upstream_asset_key` at it:

```yaml
type: dagster_component_templates.StaticSiteComponent
attributes:
  asset_name: ops_dashboard
  site_type: dashboard
  upstream_asset_key: dagster_runs
  output_dir: /tmp/ops_dashboard
  page_title: Pipeline health
  dashboard:
    time_column: started_at       # adds the date-range filter; clicking a time bar narrows to it
    default_range: 30d            # 7d, 12w, 6m, 1y... (default: all)
    # timezone: America/New_York  # opt-in: buckets, weekday/hour_of_day and shown times follow this zone (zone-less times read as UTC)
    filters: [{column: job}, {column: status}, {column: duration_s, label: Duration (s)}]
    tiles:
      - {title: Runs, kind: number, trend: true, width: 1}
      - {title: Failure rate, kind: number, value: failed, agg: avg, format: percent, width: 1}
      - {title: Credits, kind: number, value: credits, format: compact, width: 1}
      - {title: Avg run time, kind: number, value: duration_s, agg: avg, format: duration, width: 1}
      - {title: Runs per day by status, kind: bar, x: started_at, bucket: day, group: status, stacked: true, width: 4}
      - {title: Failures by job, kind: bar, x: job, value: failed}
      - {title: Credits by job, kind: pie, x: job, value: credits}
      - {title: Recent failures, kind: table, where: {status: FAILURE}, columns: [started_at, job, duration_s],
         sort_by: started_at, limit: 50, width: 4}
```

- **Every tile** takes these:
  - `x` is a time column (bucketed by `bucket`: `minute`, `5min`, `15min`, `hour`, `day`, `week` or `month`, with empty periods shown; or folded by `weekday`, `hour_of_day` or `month_of_year`) or a category (biggest first, `limit` 25).
  - `x_sort` orders a category x axis: `value` (biggest first, the default; `sort: asc` for smallest), `label` (A to Z with numbers compared as numbers, so `09:00`, `10:00` or `1-High`, `2-Med`, `10-Low` read in order; `sort: desc` reverses) or `none` (the order rows first appear in, for labels already sorted upstream). With `label` or `none`, `limit` keeps the first categories in that order; `top_n` still keeps the biggest. Heatmaps apply it to `x`; rose, polar, bullet, funnel and waffle too.
  - `value` plus `agg` is what's measured: `count`, `count_distinct`, `sum`, `avg`, `min`, `max`, `median`, or a percentile `p5`, `p10`, `p25`, `p75`, `p90`, `p95`, `p99` (linear between the nearest values, like pandas' `quantile`), e.g. `{title: p95 latency, kind: number, value: latency_ms, agg: p95}`. With no `value`, rows are counted. `agg2` takes the same choices.
  - `group` splits into series (12 at most; the rest fold into "other").
  - A table with `x` sorts by `sort_by`: the `x` column (by label) or a measure column (`count`, the `value` column, or a group's name), high to low; `sort: asc` for low to high.
  - `dashboard.timezone` (opt-in, e.g. `UTC` or `America/New_York`) is the zone day / hour / minute buckets, `weekday`, `hour_of_day` and the shown times follow, so timestamps near midnight land on the right day. Timestamps without a zone are read as UTC. Unset, times with a zone bucket in UTC and zone-less date strings reach the browser as they are (which reads them in the viewer's local time). Embedded rows only, not `live`.
  - `where` filters one tile: equal to a value, `{status: FAILURE}`, or one of a list, `{job: [etl, dbt_build]}`; or a comparison, `{duration_s: {">=": 60, "<": 300}}` (`>`, `>=`, `<`, `<=` on numbers or dates; `"!="` with a value or a list). Several columns must all match. On a date column an ISO timestamp matches that instant and a date alone (`{day: "2026-12-01"}`, or `{"<=": "2026-12-01"}`) the whole UTC day. A `where` that matches none of the rows at build time is logged as a warning, since its tile would show nothing.
  - `width` is in quarters of the page; `height` is `s`, `m` or `l`.
  - `format` is `number`, `compact`, `percent` (a ratio), `currency` or `duration` (seconds).
    Money is shown in US dollars unless `currency` says otherwise (`EUR`, `GBP`...), on a dashboard and on a summary.
  - `tab` puts the tile on a tab (see below).
- **Tile kinds** and the fields each needs:

| Group | `kind` | Needs | Options |
|---|---|---|---|
| Basics | `number` | — | `trend` (sparkline), `subtitle` |
| | `line`, `bar`, `area` | `x` | `stacked`; `horizontal` (bar); `value2` + `agg2` + `format2` for a **dual axis**; `facet` for **small multiples** |
| | `pie` | `x` | `donut` |
| | `table` | — | raw rows (`columns`, `sort_by`), or aggregated with `x` |
| | `pivot` | `rows` and/or `cols` (lists) | `totals`; drag columns between Rows and Columns in the tile menu |
| Relations | `scatter` | `x`, `y` | `group` colors points |
| | `bubble` | `x`, `y`, `size` | |
| | `heatmap` | `x`, `y` | `y_bucket`; e.g. `x: started_at, bucket: hour_of_day, y: started_at, y_bucket: weekday` |
| | `parallel` (coordinates) | `columns` (2+) | `group` |
| Distributions | `histogram`, `density` | `value` | `group`; `bins` or `bin_width`; clicking a bin sets a range filter |
| | `box`, `violin` | `value` | `x` compares groups |
| Time | `candlestick` | `value`, or `open`/`high`/`low`/`close` | per `bucket` |
| | `stream` (stream graph) | `x` (time), `group` | |
| | `fan` | `x` (time), `value` | 10/25/75/90th percentile bands, or your own `lower`/`upper` columns (a forecast) |
| | `spiral` | a time `x` (or the dashboard's) | `cycle`: one turn per `day`, `week` or `year` |
| | `gantt` | `x` (start), `end`, `y` (row) | `group`; a tape chart is a Gantt with rooms or resources as `y` |
| Parts of a whole | `rose` (Nightingale), `polar` (radial bars), `waffle`, `waterfall`, `funnel` | `x` | `funnel` keeps the order in `columns` if given |
| | `marimekko` | `x`, `group` | |
| | `radar` | `x` (spokes) or `columns` (numeric spokes) | `group` = one shape per series |
| | `gauge` | — | `bands`, `min`, `max`, `invert`; `group` for a multi-value gauge |
| | `bullet` | — | `goal` (one fixed number) or `goal_value` (a column whose `agg2` is each bar's goal; a number there is read as `goal`), `bands`, `invert` |
| | `venn` | `sets` (2-3 true/false columns), or `x` (set) + `item` | |
| | `windrose` | `x` (degrees or N/NNE/...) | `group` stacked, numeric `group` binned by `bands` |
| Flows and networks | `sankey` | `path` (2+ stages) or `source` + `target` | |
| | `graph` (network), `chord`, `arc` | `source`, `target` | |
| Hierarchies | `tree`, `treemap`, `sunburst` | `path` (the levels) | |
| | `org` (org chart) | `item`, `parent` | `y` as a subtitle |
| Maps | `map` | `lat` + `lon`, or `region` | `map_style`: `points` (`size` gives a bubble map), `cluster`, `heat`, `choropleth` (`region` with `geojson`: `world`, `us_states` or an https URL; `geo_key`), `flows` (`lat2`/`lon2`) |
| Notes | `text` (or `markdown`) | `text` | a note in markdown: headings, **bold**, *italic*, `code`, links, `-` lists. No data. |

- **Period over period.** `compare: previous_period` (the same length just before the date range) or an offset such as `7d`, `4w`, `1m`, `1y` (the same dates that much earlier) on a `number` tile shows the change under the value, e.g. **▲ +12%** vs $9,410 previous period, in green or red by `good` (`up`, the default, `down` or `none`). A ratio (`format: percent`) changes in points (+1.5 pts). On *All time* a number compares its last `compare_window` (`day`, `week` (default), `month` or `quarter`, ending at the newest row) with the one before, the way the summary page does. On a `line`, `bar` or `area` tile whose `x` is the `time_column`, `compare` overlays the earlier period as a dashed line (the total when the chart is split by a stacked `group`). Viewers can switch it from the tile menu (**Compare to**), and the choice stays in the URL. Needs `time_column`.
  ```yaml
  - {title: Revenue, kind: number, value: revenue, format: currency, compare: previous_period}
  - {title: Refund rate, kind: number, value: refunded, agg: avg, format: percent, compare: 1y, good: down}
  - {title: Revenue per week, kind: line, x: ordered_at, bucket: week, value: revenue, compare: previous_period}
  ```
- **Conditional formatting.** `format_rules` on a `number` or `table` tile colors values by thresholds. Each rule has `op` (`>`, `>=`, `<`, `<=`, `=`, `!=`, `between` with `value2`), `value`, and `color` and/or `background` (`good`, `bad`, `warn`, `muted` or a hex like `#b42318`). The first rule a value matches wins. In a table, `column` picks the column a rule checks; without it the rule checks every number.
  ```yaml
  - {title: Refund rate, kind: number, value: refunded, agg: avg, format: percent,
     format_rules: [{op: ">", value: 0.1, color: bad, background: bad}, {op: "<", value: 0.05, color: good}]}
  - {title: Orders, kind: table, columns: [ordered_at, product, status, revenue],
     format_rules: [{column: status, op: "=", value: refunded, color: bad}, {column: revenue, op: ">=", value: 500, background: good}]}
  ```
- **Top N + Other.** `top_n: 5` on a categorical `bar`, `line`, `area`, `pie`, grouped `table`, `rose`, `polar`, `funnel` or `waffle` keeps the five biggest categories and folds the rest into one *Other (n)* entry, so the total still adds up. Clicking *Other* doesn't filter. Viewers can change it from the tile menu (**Show**).
- **Drill to detail and drill by.** `drill: true` (under `dashboard`) makes a click on a bar, slice, point, cell or row open a menu instead of filtering at once:
  - **Filter the dashboard by this** does what a click does without `drill` (when `cross_filter` is on).
  - **Show rows** opens a table of the rows behind what you clicked (every filter, the tile's `where`, and the click), with a CSV download and, when the dashboard has a workbook (`site_type: pages` or `workbook_url`), **Open in workbook** with those rows already filtered. A time bucket opens there as a date range.
  - **Drill by *column*** re-splits that tile by another column, narrowed to what you clicked: *Product H* → by region. A breadcrumb under the title steps back, and drills chain (*2026-10* → by product → *Product H* → by channel). Drills stay in the URL, and *Reset tile* clears them.
  ```yaml
  dashboard:
    drill: true
    tiles: [...]
  ```
- **Cascading filters.** `depends_on: [column, ...]` on a filter narrows its options to the values left by the filters it depends on, and shows how many rows each value has. List the `time_column` to narrow by the date range too. Values already picked stay listed (with 0) so they can be cleared.
  ```yaml
  filters:
    - {column: region}
    - {column: country, depends_on: [region]}
    - {column: product, depends_on: [region, country, ordered_at]}
  ```
- **Edit mode.** `editable: true` (under `dashboard`) adds an **Edit** button to the filter bar. In edit mode every tile gets a bar to drag it (⠿) into a new place, rename it, set its width (¼ to full) and height, move it to another tab, move it left or right, or remove it. **+ Chart**, **+ Number** and **+ Text** add tiles, the ⋯ menu configures them as usual, and a text tile's markdown is edited in place. The edited layout lives in the URL (`L=`), so a link shares it. **Discard edits** goes back to the YAML layout. **Export YAML** opens the `tiles:` block for the current layout (and copies it): paste it under `dashboard:` and commit it, so the edited layout becomes the one everybody gets. Nothing is saved on a server.
  ```yaml
  dashboard:
    editable: true
    tiles: [...]
  ```
- **Ask for a tile.** `ask: {}` (under `dashboard`) adds an Ask box to the filter bar. Viewers type a question such as "revenue by region per month", and a new tile for it is added in edit mode, so they can adjust it with ⋯ and keep it with **Export YAML**. Setting `ask` turns `editable` on. The page posts the question to a serverless function written next to it: `api/dash_ask.js` for Vercel, or `netlify/functions/dash_ask.mjs` for Netlify. That function asks Claude for one tile using the host's Anthropic key, which never reaches the page. Claude sees the dashboard's columns, their types and a few of their values, plus the tile settings. The function then checks the reply: known settings, a known kind, and only this dashboard's columns. If a check fails, it asks Claude once more with what was wrong. A question the columns can't answer comes back as a short explanation. The function only answers requests from this site's own pages (the Origin must match). Each question costs a model call on your key, so put a public site behind sign-in (`static_site_publish` `vercel_signin`) if that matters. The function needs a dashboard site, or the home page of a `pages` site, because it lives in `api/` at the site root.
  ```yaml
  dashboard:
    ask:
      anthropic_api_key_env_var: ANTHROPIC_API_KEY   # the env var's NAME on the host; set the key there
      # model: claude-opus-5-5   effort: low   max_tokens: 4000   max_question_chars: 500   placeholder: "..."
    tiles: [...]
  ```
- **Text tiles.** `kind: text` with `text:` in markdown puts a note, a heading for a section, or links on the dashboard. It grows to fit its text.
- **Clicking filters.** Clicking a bar, slice, cell, node, region or row filters the other tiles. Clicking again clears the filter. The clicked tile keeps everything visible and dims what's left out.
- **Tile menu (⋯).** Every tile can change its type and its fields from this menu, and offers CSV and PNG downloads.
- **Clicks filter.** A bar, slice or table row filters by its category; a bar on a time axis narrows the date range to it. With `group`, a stacked segment or a legend entry filters by that group (e.g. status FAILURE). Click again to clear.
- **Links in tables.** `links: {column: URL template}` turns a column's cells into links; `{name}` is that row's value of any column, URL-encoded. Run IDs to Dagster+: `links: {runId: "https://acme.dagster.cloud/prod/runs/{runId}"}`. http(s) only; they open in a new tab.
- **Tabs.** Give tiles a `tab: Name` and the page gets a tab bar. Tiles without a tab show on every tab, which suits a KPI row. Filters apply across tabs, and the open tab is saved in the URL.
- **Libraries.** Chart.js draws the basic charts. ECharts draws the rest and Leaflet draws maps. Each loads from a CDN only when a tile uses it.
- **Filters** default to a date range for time columns, a min/max for numbers and a multi-select (most common first, with search) for everything else. Set `type` to `select` or `search` to change that.
- **The data** is the columns the tiles and filters use, plus up to 20 other short columns so tile settings can regroup by them. Long text is never sent. It's written into the page, so keep it under `max_rows` (200,000 by default). For more, aggregate upstream: one row per day per job with a `runs` column, charted with `value: runs`. Anyone who can open the page can read these rows.

**Live dashboards (query the database when the page opens).** Add `live` to `dashboard`, and leave out `upstream_asset_key`. The page then embeds no rows; it asks a small serverless function written next to it, and the function queries the database: Postgres (Neon, Supabase, RDS, anything `pg` reaches), Snowflake, BigQuery, Databricks or ClickHouse:

```yaml
dashboard:
  time_column: started_at
  default_range: 30d
  live:
    table: analytics.runs          # or query: "select ... from ... join ..." (one SELECT, fixed here)
    db_url_env_var: DASHBOARD_DATABASE_URL
    refresh_seconds: 60            # 0 = only when the page opens and when the date range changes
  tiles: [...]
```

- **Other warehouses:** set `dialect` and its block. Values in the YAML are identifiers, never secrets; each secret is an env var NAME, set on the host:

| `dialect` | Block | Secret (env var on the host) | Read-only and limits |
|---|---|---|---|
| `postgres` (default) | — (`db_url_env_var`) | `DASHBOARD_DATABASE_URL` | `READ ONLY` transaction, `statement_timeout` |
| `snowflake` | `snowflake: {account, user, warehouse, role, database, schema_name}` | `SNOWFLAKE_PRIVATE_KEY`: the user's PEM key pair ([key-pair auth](https://docs.snowflake.com/en/user-guide/key-pair-auth)) | a role that can only SELECT; one statement per request; `timeout` |
| `bigquery` | `bigquery: {project, location, max_bytes_billed}` | `GOOGLE_SERVICE_ACCOUNT_JSON`: the service account's JSON key (Job User + Data Viewer) | `maximumBytesBilled` (10 GB by default) caps what one query can scan |
| `databricks` | `databricks: {host, warehouse_id, catalog, schema_name}` | `DATABRICKS_TOKEN`, or `client_id_env_var` + `client_secret_env_var` for a service principal (OAuth M2M) | a principal with SELECT only; the statement is cancelled at the timeout |
| `clickhouse` | `clickhouse: {url (https), user, database}` | `CLICKHOUSE_PASSWORD` | `readonly=2` and `max_execution_time` (or the user's own read-only profile) |

  Only Postgres needs a package (`pg`); the others call the warehouse's HTTPS API with Node's built-in `fetch` and `crypto`. The adapters were tested against mocks of each documented API (signed JWTs, async polling, result partitions, pages and chunks, OAuth M2M), and the Postgres and ClickHouse ones against real servers. The date filter uses each warehouse's own syntax (BigQuery compares `CAST(column AS DATE)`, so it works for DATE, DATETIME and TIMESTAMP columns).
- **Files written:** `api/dash.js` (a Vercel function), `netlify/functions/dash.mjs` (a Netlify function at `/api/dash`), the shared `api/_dashsql.js` with the chosen warehouse's adapter, and for Postgres a `package.json` that adds `pg`. Deploy the folder to Vercel or Netlify and set the env var(s) in the project's environment variables. GitHub Pages and S3 can't run the function; use embedded rows there.
- **What the browser can do:** send a date range. The table or query, the columns (the ones the tiles, filters and `live.columns` name) and the env var name stay in the function. The page never sees them, and nothing it sends becomes SQL: the dates are bound parameters.
- **How it queries:** each request runs in a `READ ONLY` transaction with `statement_timeout_seconds` (15). It returns the newest `max_rows` (50,000) in the range; the row count turns amber when it's cut short. Identical requests are cached at the CDN for `cache_seconds` (60), so a hundred viewers make one query.
- **Warehouse cost:** every page load is a query. `cache_seconds` makes identical requests share one, `default_range` keeps the first query small, and pointing `table` at an aggregated table or view (one row per day per job) beats scanning raw events.
- **Your part:** give the function a database role that can only `SELECT` what the dashboard reads, and protect the deployment (Vercel / Netlify password or SSO) if the data isn't public.
- **Filters, clicks and tile settings** work as with embedded rows; the date range is applied in SQL, the rest in the page. `upstream_asset_key` is optional: when set, the build checks the tiles' columns against those rows (nothing is embedded).

**A workbook (explore the rows like a spreadsheet):** `site_type: workbook` writes `index.html` and `data.parquet`; the page loads DuckDB-WASM and runs every view as SQL in the browser. A million rows is about 1–10 MB of Parquet and opens in a few seconds; `max_rows` (5,000,000) refuses more.

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: run_history_workbook
  site_type: workbook
  upstream_asset_key: dagster_plus_runs
  output_dir: /tmp/run_history_workbook
  site_title: Run history
  workbook:
    columns: [runId, jobName, status, started_at, ended_at, duration_seconds]   # order; other columns follow
    exclude: [runConfigYaml]                    # left out of data.parquet
    hidden: [created_at]                        # hidden at first; viewers can show it
    labels: {jobName: Job, runId: Run}
    formulas:
      - {name: minutes, formula: 'Round([duration_seconds] / 60, 1)'}
      - {name: failed, formula: 'If([status] = "FAILURE", 1, 0)'}
    group_by: [jobName, "started_at:week"]      # levels; a time column takes a period
    summarize: {minutes: avg, failed: sum}      # shown on group rows; row counts always show
    sort_by: started_at                         # sort: desc (default) or asc
    chart: {kind: bar, x: started_at, bucket: day, group: status}
    links: {runId: 'https://acme.dagster.cloud/prod/runs/{runId}'}
```

- **Profiles** (`profile: true`, the default): a strip under the headers shows each column's shape over the filtered rows (a histogram for numbers and dates, top-value bars for text, the share that's empty); click one for min/max/average/median, distinct count and the most common values (click a value to filter to it). The **Profile** button toggles it.
- **Viewers can change everything**: add formula columns (**+ Column**, or a column's menu → *New column from this…*), group, filter, sort, hide, rename, and change the chart. **Copy link to this view** shares that exact view (filters, formulas, grouping, sort, hidden columns, chart); **Reset** goes back to the YAML's.
- **Formulas** use `[Column]` references, `+ - * / %`, `&` to join text, `= != < > <= >=`, `and / or / not`, and: If, Coalesce, Zn, IsNull, IsNotNull, Round, Floor, Ceiling, Abs, Mod, Power, Sqrt, Ln, Log10, Least, Greatest, Contains, StartsWith, EndsWith, Upper, Lower, Trim, Len, Left, Right, Mid, Replace, SplitPart, RegexpMatch, RegexpExtract, Concat, DateDiff, DateAdd, DateTrunc, DatePart, Year, Quarter, Month, Day, Hour, Minute, Weekday, DayName, MonthName, Now, Today, Number, Text, Date. A formula may use another formula. They compile to DuckDB SQL; only these functions are allowed.
- **Data**: times become UTC, lists and dicts become JSON text. Anyone who can open the page can download `data.parquet`, so `exclude` what they shouldn't see and protect the deployment if the data isn't public. Needs `pyarrow`, which `dagster-community-components` doesn't install: `uv add pyarrow` (or `pip install pyarrow`) in the project that runs it.
- **Not (yet)**: writing back.

**Workbook pivot tables (opt-in):** add a `pivot` block and the toolbar gets a **Grid | Pivot** switch. A pivot is rows × columns × values: row levels you expand and collapse (with subtotals), one column per value of the column levels, and in each cell count, count distinct, sum, average, min or max. Viewers drag nothing: **+ Row / + Column / + Value** add a level or value, a chip changes its period (time columns), aggregate or level, **×** removes it, and a column's menu has *Pivot by this column*. Click a value header to sort rows by it (high to low, low to high, off), the row header to sort by label. Filters, formula columns and the chart work as in the grid; **Download CSV** saves the pivot (every level, subtotals included); the layout, sort and collapsed rows are kept in the URL.

```yaml
  workbook:
    mode: pivot                                 # open in Pivot (default grid)
    pivot:
      rows: [jobName, status]                   # levels, with subtotals; a time column takes a period: "started_at:week"
      columns: ["started_at:quarter"]           # one column per value
      values: [{agg: count}, {column: cost_usd, agg: sum}]   # count | count_distinct | sum | avg | min | max
      row_totals: true                          # a Total column (default true)
      column_totals: true                       # a Total row (default true)
      max_columns: 50                           # the most frequent 50 column values (1-500)
```

The pivot is one DuckDB query in the browser: `GROUP BY ROLLUP` over the row levels for subtotals and the grand total, and conditional aggregation (`SUM(CASE WHEN status = 'ok' THEN cost END)`) for each column value, after a first query picks the `max_columns` most frequent column values. It shows the first 5,000 rows (totals first). `pivot: {}` turns the mode on with an empty layout (it starts from the first text column).

**Workbook conditional formatting (opt-in):** `formatting: {column: [rules]}` colors cells, and turns on *Conditional formatting…* in every column's menu, where viewers add, preview and remove rules (kept in the URL). A rule is one of:

- **a comparison**: `op` (`>`, `>=`, `<`, `<=`, `=`, `!=`, `between` with `value2`, `contains`, `empty`, `not_empty`) and `value`, with a `background` and/or text `color`. The first matching rule colors the cell.
- **a color scale**: `scale: [low, high]` or `[low, mid, high]`, over the column's numbers in the filtered rows.
- **a data bar**: `bar: accent` (or good, bad, warn, a hex), sized by the value (from 0, or from the minimum when values go negative).

Colors are `good`, `bad`, `warn`, `muted` (`white` and `accent` too) or a hex like `#b42318`. Rules color grid cells and rows under a group; on group rows and pivot totals only comparisons apply; a pivot value over a formatted column (e.g. `Average of cost_usd`) gets its scale across all its cells, a heatmap. `formatting: {}` turns the editor on with no rules.

```yaml
  workbook:
    formatting:
      duration_seconds: [{bar: accent}, {op: ">", value: 600, background: bad}]
      cost_usd: [{scale: [white, good]}]
      status: [{op: "=", value: FAILURE, color: bad}, {op: "=", value: CANCELED, background: warn}]
```

**Workbook SQL mode (opt-in):** `sql` adds **SQL** to the mode switch: a DuckDB SQL editor (like Superset's SQL Lab, but in the browser) over the workbook's rows, as the table `data`. **Run** (Ctrl+Enter) fills the grid with the result, where viewers filter, add formula columns, group, chart and **Download CSV** it as with the rows; the side panel lists the tables and columns (click to insert). A query that ran is saved into the view, so **Copy link to this view** shares it. It is read-only: one query per run (SELECT, WITH, FROM, VALUES, PIVOT, SUMMARIZE, DESCRIBE, SHOW); statements that write, attach, install or set are refused, and nothing leaves the browser.

```yaml
  workbook:
    mode: sql                                   # open in SQL mode (default grid)
    sql:
      query: |                                  # what the editor starts with (unset: a starter query)
        SELECT jobName, status, COUNT(*) AS runs, AVG(duration_seconds) AS avg_seconds
        FROM data GROUP BY ALL ORDER BY runs DESC
      max_rows: 100000                          # the most result rows kept for the grid
```

**Workbook with several tables (joins, opt-in):** `tables` names more upstream assets; each is written beside the page as its own Parquet file (`table_<name>.parquet`) and loaded only when a join or query uses it. **Join** in the toolbar joins one to the rows: pick the table, left (keep every row) or inner (only rows with a match), and the key pairs (it guesses `team_id = id` or same-named columns; add more pairs for a composite key). Joined columns are named `table.column`, so `[teams.region]` works in formulas, and they group, filter, chart and pivot like any column; a later join can key on an earlier one's column. A join shows as a chip (click to edit, × to remove) and is kept in the URL. SQL mode queries each table by its name. A workbook without `tables` is exactly as before.

```yaml
  workbook:
    tables:
      - {name: teams, upstream_asset_key: dim_teams, label: Teams, exclude: [budget]}   # the asset becomes an input of this one
      - {name: regions, upstream_asset_key: dim_regions}
    joins:                                      # joins the page opens with (optional)
      - {table: teams, on: {team_id: id}, how: left}
      - {table: regions, on: {teams.region_id: id}}
    pivot: {rows: [teams.region, teams.team], values: [{column: cost_usd, agg: sum}]}
```

Keys of different types compare as text. A left join on keys that repeat in the table repeats rows (the toolbar shows the count before joins). Outside Dagster, `write(rows, page_rows={"dim_teams": teams_df, ...})` passes the tables' rows.

**Workbook named views (opt-in):** `views` lists named views everyone sees in a **Views** menu; each is the starting view plus its own changes (filters, columns, grouping, sort, chart, pivot layout, a SQL query, joins, formatting, extra formulas). Each has a link (`…/#view=Failures%20this%20year`) that always opens the YAML's current version. With `saved_views: true` viewers also get **My views**: save the current view under a name, reopen, **rename**, **delete**, **update** it after changes (the button shows `•` when the view changed since it was opened), and **copy a link** that carries the whole view, so it opens the same for anyone. My views live in the browser's localStorage, per page; nothing is sent anywhere.

```yaml
  workbook:
    saved_views: true                           # My views (localStorage): save, rename, delete, share
    views:                                      # shared views, for everyone
      - name: Failures since June
        description: Failed runs, newest first
        filters: {status: FAILURE, started_at: {from: "2026-06-01"}}   # value, [values], {min, max}, {from, to} or {contains}
        sort_by: started_at
      - name: Cost by team and quarter          # needs pivot and tables in the workbook
        joins: [{table: teams, on: {team_id: id}}]
        pivot: {rows: [teams.team], columns: ["started_at:quarter"], values: [{column: cost_usd, agg: sum}]}
        formatting: {cost_usd: [{scale: [white, good]}]}
      - name: Slowest jobs (SQL)                # needs sql
        query: SELECT jobName, quantile_cont(duration_seconds, 0.95) AS p95 FROM data GROUP BY 1 ORDER BY 2 DESC
```

**A linked site (summary → dashboard → workbook):** `site_type: pages` builds only the pages you list, each in its own folder, from the same upstream rows. A page on its own (`site_type: workbook`, `dashboard`, `summary`) stays standalone: no nav, no links to pages that don't exist.

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: run_history_site
  site_type: pages
  upstream_asset_key: dagster_plus_runs
  content_asset_key: weekly_note          # optional: a document whose body becomes the summary's write-up
  output_dir: /tmp/run_history_site
  site_title: Run history
  pages:
    - path: ""                            # the home page
      label: Summary
      site_type: summary
      summary:
        time_column: started_at
        period: week                      # day | week (7 days) | month (30) | quarter (90), vs the one before
        metrics:
          - {label: Runs}
          - {label: Failure rate, value: is_failure, agg: avg, format: percent, good: down}
          - {label: Avg duration, value: duration_seconds, agg: avg, format: duration, good: down}
        tops:
          - {title: Jobs with the most failures, by: jobName, where: {status: FAILURE}}
    - {path: dashboard, label: Dashboard, site_type: dashboard, description: "Trends and failure rates", dashboard: {tiles: [...]}}
    - {path: workbook, label: Workbook, site_type: workbook, description: "Every run as a spreadsheet", workbook: {...}}
```

- Summary `metrics` and `tops` take the dashboard's `agg` choices (`median`, `p90` ...) and `where` shapes (lists, comparisons, dates).
- The **summary**'s *What changed* list comes from the numbers (biggest moves first, entries new to a ranked list); a `content_asset_key` document's `body` is shown under it, so an agent can add the why.
- The **dashboard** links into the workbook with its filters, date range and (from a tile) the tile's `where`; outside `pages`, set `dashboard.workbook_url` to do the same across two sites.
- The site-level `intro` and `page_title` go on the **home page** (path `""`, or the first page when none is `""`) when that page leaves its own unset; other pages show only their own.
- Pair it with one `static_site_publish`: the whole folder (all pages) is one deployment.

**Shipwrecks on a map:** `site_type: map` with `columns: {lat: latitude, lon: longitude}`. `fields: [depth_m]` adds values to each popup, and a `color` column (hex) colors each marker.

**A review site for human-in-the-loop requests (`site_type: hitl`).** One queue for every request your pipelines are
waiting on, instead of Slack or Teams threads or dropped files. Pipelines file requests with
[`hitl_site_gate`](../../ai/hitl_site_gate/README.md) (in front of a `human_approval_gate`, or watching an
`agentic_pipeline` / `durable_openai_agent` approval folder); the site lists them; that component's watcher writes each
decision back as the same approval token the other channels write, so a pipeline doesn't care which channel answered.

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: review_site
  site_type: hitl
  output_dir: /tmp/review_site
  site_title: Acme data reviews
  hitl:
    db_url_env_var: HITL_DATABASE_URL     # the Postgres URL hitl_site_gate uses (name only)
    reviewers: ["@acme.com"]              # who may decide anything here; a request's own approvers narrow it
    # sources: [report_review]            # only these hitl_site_gate asset_names (default: all)
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: review_site_publish
  upstream_asset_key: review_site
  target: vercel
  vercel_project: acme-reviews
  vercel_env: {HITL_DATABASE_URL: HITL_DATABASE_URL}
  vercel_signin: {allowed_email_domains: [acme.com]}   # redirect URI: https://acme-reviews.vercel.app/api/auth/callback
```

- **Waiting**: each request's title, where it came from (asset and partition), when it was asked, its deadline, votes
  so far, a link to the run, the question and the context (text, JSON or a DataFrame's first rows). Reviewers pick a
  choice, type an answer, or edit the content (when the request allows it), add a reason, and approve or reject.
- **Decided**: the outcome, who decided and when, the answer or edit, whether Dagster has picked it up yet, and the
  full audit trail, including decisions made in another channel.
- **Rules, enforced by `api/hitl.js`, not the page**: only a signed-in reviewer can vote (the email in the
  `vercel_signin` cookie; without sign-in the queue is read-only); `reviewers` and the request's `approvers` (emails or
  `@domain`) must both allow them; one vote per person; `required_approvers` approvals approve and as many rejections
  reject (the same rule as the Slack and Teams gates); no votes after the deadline unless `on_timeout: pending`; a
  required choice or answer must be given to approve. POST takes JSON only, so a cross-site form can't vote.
- **Store**: two tables, `hitl_requests` and `hitl_events` (votes and status changes), created on first use by either
  side. Put them in any Postgres both can reach, e.g. a Neon database.

**An app for colleagues: a form that runs one of your steps and shows its table (`site_type: tool`).** People pick
dates and choices, press the button, and get the rows as a table and a CSV file. With `fields_as: run_config` each field
is a run config value of the step, so any step that takes values works. Here a `pandas_pipeline` filters a table that
is already made:

```yaml
type: dagster_community_components.PandasPipelineComponent
attributes:
  asset_name: shop_orders_report
  parameters:
    from_date: {type: string, default: ""}
    status: {type: string, default: ""}
  steps:
    - id: found
      source: {kind: upstream, upstream_asset_key: orders}
      operations:
        - op: filter
          predicate: >-
            (@{pipeline().parameters.from_date} = '' OR ordered_on >= TRY_CAST(@{pipeline().parameters.from_date} AS DATE))
            AND (@{pipeline().parameters.status} = '' OR status = @{pipeline().parameters.status})
    - {name: result, op: lookup, input: found, first_row_only: false, max_rows: 1000}
  outputs:
    rows: "@activity('result').output.value"
    total: "@activity('found').output.rowCount"
---
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: shop_orders_app
  site_type: tool
  output_dir: out/shop_orders_app
  site_title: Shop orders report
  tool:
    graphql_url: https://acme.dagster.cloud/prod/graphql
    location_name: shop
    asset_key: shop_orders_report
    fields_as: run_config
    rows_from: rows
    source_asset_keys: [orders]   # the page is not made while this table has never been made
    total_from: total
    result_columns: [order_id, customer, item, status, ordered_on, amount]
    submit_label: Get the orders
    fields:
      - {name: from_date, label: Ordered from, type: date, default: today-30}
      - {name: status, label: Status, type: select, options: ["|Any", late, shipped, delivered]}
```

- What people type can't change the query: `@{...}` in a predicate becomes a quoted SQL value.
- Everyone gets the rows of their own run, also when two people run it at once. The rows are kept in the run's metadata,
  so keep `max_rows` modest, and don't put a table here that people who can open Dagster shouldn't see.
- Publish it with `static_site_publish` on a host that runs functions (Vercel). `vercel_env: {DAGSTER_API_TOKEN: DAGSTER_API_TOKEN}`
  copies the token from the run's environment, so there is nothing to enter on the host. GitHub Pages can't do it: it
  only serves files, and a token in a file is public.
- More than one app? Put the host, the sign-in and the Dagster+ address in one `site_hosting_resource` and give both steps
  `hosting_resource_key: site_hosting`; `graphql_url` and `location_name` can then go.
- Without a sign-in, anyone with the link can start runs and see the result. `vercel_signin` limits it to your company, and
  `daily_runs_total` caps how often it runs.

**A tool page: upload something (or give a URL), get a result from a Dagster run (`site_type: tool`).** The page
is not tied to any one job: a converter (QuickTime to MP4), an analyzer (a data-quality profile of a CSV), a downloader
or translator, or a migration. It shows the job's own fields, then whatever report the run records: a title and
summary, count tiles, pass/fail `checks` and a status table, all optional. See
[`skill_run`'s report shape](../../ai/skill_run/README.md#report-shape). The example below is a migration.

**Example: Migrate to Dagster.** The form's submit starts one run of
`tool.asset_key`, typically a [`skill_run`](../../ai/skill_run/README.md) asset that runs a skill's script on the upload.
The page then moves to its own run view (`?run=<id>`, so it can be reopened) and polls for progress, the report and the download.

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: migrate_site
  site_type: tool
  output_dir: out/migrate
  site: {title: Migrate to Dagster, description: "Upload a zip of pipeline definitions, get a Dagster project back."}
  tool:
    graphql_url: https://myorg.dagster.cloud/prod/graphql
    location_name: my_location
    asset_key: airflow_migration             # a skill_run asset (the default route)
    route_field: tool                        # the select below picks the asset: one skill_run asset per skill
    asset_routes: {airflow: airflow_migration, adf: adf_migration, streamsets: streamsets_migration,
                   snaplogic: snaplogic_migration, runmyjobs: runmyjobs_migration}
    run_url_base: https://myorg.dagster.cloud/prod
    fields:
      - {name: upload, label: Pipeline definitions (zip), type: file, required: true, accept: ".zip,.py,.json"}
      - {name: repo_url, label: "...or a GitHub repo URL", type: url, required: true}
      - {name: tool, type: select, required: true, default: airflow, options: ["airflow|Apache Airflow", "adf|Azure Data Factory",
         "streamsets|StreamSets", "snaplogic|SnapLogic", "runmyjobs|Redwood RunMyJobs"]}
      - {name: project_name, type: text, default: migrated_pipelines}
      - {name: github_token, label: GitHub token, type: secret, help: Only for a private repo.}
    daily_runs_per_person: 10
    daily_runs_total: 100
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: migrate_published
  upstream_asset_key: migrate_site
  target: vercel
  vercel_project: migrate-to-dagster
  vercel_signin: {allowed_email_domains: [example.com]}
  vercel_env: {DAGSTER_API_TOKEN: DAGSTER_API_TOKEN, BLOB_READ_WRITE_TOKEN: BLOB_READ_WRITE_TOKEN,
               SKILL_RUN_SECRET_KEY: SKILL_RUN_SECRET_KEY, DATABASE_URL: DATABASE_URL}
```

**Fields for one choice only, in a collapsed section.** `show_when: {tool: [airflow]}` shows a field only while the
`tool` select is `airflow` (several fields may be named; a checkbox's values are `true` and `false`). A hidden field is
not sent, is not required, and the host function drops its value too. `group: Options` puts fields in a collapsed
section with that title, where the group's first field is. A migration page can then offer each converter's own
options, such as Airflow's mapping and catchup or RunMyJobs's chains, only for that tool:

```yaml
      - {name: airflow_major, label: Airflow version, type: select, default: "2", options: ["2", "3"], group: Options, show_when: {tool: [airflow]}}
      - {name: catchup, label: catchup=True DAGs, type: select, default: defer, options: [defer, ignore, partitions], group: Options, show_when: {tool: [airflow]}}
      - {name: chains, label: Chains as, type: select, default: task, options: ["task|One task per chain", "assets|One asset per step"], group: Options, show_when: {tool: [runmyjobs]}}
```

**The page knows nothing about the job.** Fields are plain values defined in the YAML, and each one reaches the run as
`fields.<name>` (`SKILL_FIELD_<NAME>` in `skill_run`'s commands). The run's script decides what the values mean. With
`route_field`, a select's value also picks **which asset** to launch from the fixed `asset_routes` map. That way each job
(here, each migration skill) is its own `skill_run` asset, with its own run history, Insights counts and retries.
Another tool's form has its own fields (a target language, a video preset, ...) and its own script to read them.

How a request flows, and what keeps it private:

- **Upload.** `POST api/tool?op=upload` puts the file in the **private** Blob store under `tool/in/<owner>/<uuid>/`. The
  owner is the `vercel_signin` email, else a hash of the visitor's IP. The store also expires it after a day. Uploads
  pass through the function, so `max_upload_mb` (default 4) stays under Vercel's 4.5 MB request cap: offer a `url` field
  for anything bigger. A GitHub repo URL is fetched by the run itself.
- **Launch.** The function checks the fields (required ones, select options) and checks that the upload is under the
  caller's own prefix. It then counts the daily limits and launches the run with run config
  `{input, fields, secrets, requested_by}`, tagged `tool/source: web` and `tool/owner`.
  - **Secret fields are encrypted** (AES-256-GCM with `SKILL_RUN_SECRET_KEY`) before they reach run config, which is
    visible in the Dagster UI. Only the run decrypts them. A secret named `github_token` lets `skill_run` fetch a
    private repo URL.
- **Follow.** `GET api/tool?run_id=` returns the status and new log lines, plus `report`, `skill_commit` and
  `result_pathname` from the materialization's metadata. It answers only for runs the function launched for that same
  owner.
- **Progress bar.** The bar counts finished steps across the run, and `asset_keys` launches a chain of assets in the
  same run (the request's config goes to the first). Within a step, it follows the asset's own `progress: 40%` or
  `progress: 12/40` log lines: `skill_run` writes them from its script's `status.json`, and any other asset can log
  them with `context.log.info(...)`.
- **Download and delete.** `GET api/tool?download=<run_id>` streams the result from the private store. The page's
  *Delete the result now* removes it early; otherwise `skill_run` deletes results after `retention_hours`.
- The Dagster+ token and the Blob token stay on the host (`token_env_var`, `blob_token_env_var`), never in the page.

The site gets `api/tool.js`, `api/_tool.js` (its config), `api/_limit.js` (with daily limits), and a `package.json`
(`@vercel/blob`, plus `pg` with limits) that Vercel installs.

## Make it look the way you want

- `theme: light | dark | auto`. `auto` follows each visitor's system setting. `theme_toggle: true` adds a header switch, and the choice is saved per browser.
- `accent`, plus `colors` to override `accent, bg, surface, card, border, text, muted`.
- `font_family`, `custom_css`, `logo_url` and `nav` links.

## Your own template, e.g. hosted on GitHub

Copy [`template.html.j2`](template.html.j2), change it, commit it, and set `template_url` to its raw URL. It is fetched every run. For a private repo, set `template_token_env_var` to an env var holding a token. The template gets `kind` (`blog_index`, `article`, `directory`, `detail`, `landing`, `changelog` or `map`), `site`, `page`, the style fields and the kind's data. The filters are `md`, `rich`, `host` and `json`. The built-in template sticks to syntax that both Jinja2 and Nunjucks render, which is what lets the DCC agent show a live preview of it.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates. |
| `site_type` | `Literal['blog', 'directory', 'landing', 'changelog', 'map',…` | blog (posts + RSS), directory (searchable cards), landing (hero, features, form), changelog (releases + RSS), map (Leaflet), chat (a chat page whose api/ask function launches a Dagster run per question; host on Vercel)… _(full docs in schema.json + component README)_ |
| `output_dir` | `str` | Folder to write the site into (index.html, pages, feed.xml, sitemap.xml, data.json). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `base_url` | `str` | — | Public URL of the site, e.g. https://acme.github.io/news/ -- used for absolute links in feed.xml and sitemap.xml. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `filters` | `Union[str, List[str]]` | — | directory: columns to offer as filter chips, e.g. [category, city]. |
| `sort_by` | `Union[str, List[str]]` | — | directory: columns offered in the sort menu (numbers sort high to low); one column alone (sort_by: score) works too. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | DataFrame (or list of dicts) with one row per post / item / change / point. |
| `content_asset_key` | `str` | — | Document asset (dict / JSON / agentic_pipeline op: extract): landing page content, posts, entries, points, or intro text. Shapes are in the README. |
| `chat` | `ChatConfig` | — | site_type chat: the Dagster run each question launches. |
| `tool` | `ToolConfig` | — | site_type tool: the form and the Dagster asset each submit runs. |
| `hitl` | `HitlConfig` | — | site_type hitl: the store hitl_site_gate files requests into, and who may decide. |
| `dashboard` | `DashboardConfig` | — | site_type dashboard: tiles, filters and the time column. |
| `workbook` | `WorkbookConfig` | — | site_type workbook: starting columns, formulas, grouping and chart. Needs pyarrow (not installed by dagster-community-components): uv add pyarrow. |
| `summary` | `SummaryConfig` | — | site_type summary: the period, headline metrics and ranked lists. |
| `pages` | `List[SitePage]` | — | site_type pages: several pages over the same rows as one site, each in its own folder, with a header nav between them; a dashboard links into the workbook. Only what you list is built. |
| `columns` | `Dict[str, str]` | — | Map page fields to your column names, e.g. {title: name, image: photo_url, lat: latitude}. Fields: title, subtitle, summary, body, image, url, date, author, tags, badge, score, slug, lat, lon, color, version, type, text. |
| `site_title` | `str` | `"My site"` | Site name in the header and browser tab. |
| `tagline` | `str` | — | Small line above page titles. |
| `page_title` | `str` | — | Heading of the main page (defaults to the site title). site_type pages: the home page's heading when its page sets none. |
| `intro` | `str` | — | Intro text under the heading (markdown; the document's intro wins). site_type pages: shown on the home page (path '', else the first page) when that page sets no intro of its own. |
| `nav` | `List[NavLink]` | — | Header links: [{label, href}]. |
| `footer` | `str` | — | Footer text (markdown links allowed). |
| `logo_url` | `str` | — | Logo image URL shown next to the site title. |
| `logo_path` | `str` | — | Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page, so it doesn't have to be online. logo_url goes first. |
| `company_name` | `str` | — | Your company's name. Where the site title says the same, the logo stands alone at the top. |
| `branding_key` | `str` | — | Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, chart_colors, logo_url, logo_path, font_family, font_files, company_name, footer. |
| `noun` | `str` | — | directory: what the items are, e.g. 'camps' ('Search 42 camps…'). |
| `fields` | `Union[str, List[str]]` | — | directory/map: extra columns shown on each card as label/value. |
| `rank_by` | `str` | — | directory: rank items by this column, highest first, and show #1, #2 ... (leaderboards). |
| `detail_pages` | `bool` | `false` | directory: write a page per item (items/<slug>.html) and link cards to it. |
| `max_items` | `int` | `500` | Most rows / posts / points rendered. |
| `keep_posts` | `bool` | `true` | blog: remember posts across runs in output_dir/posts.json, so a weekly post builds up an archive. Keep output_dir on persistent storage for this. |
| `theme` | `Literal['light', 'dark', 'auto']` | `"light"` | Color theme; auto follows each visitor's system setting. |
| `theme_toggle` | `bool` | `false` | Add a light/dark switch to the header (choice saved per browser). |
| `accent` | `str` | `"#4f46e5"` | Accent color (CSS hex). |
| `chart_colors` | `List[str]` | — | Colors for charts, in order, such as ['#4136d1', '#f2a600']. Empty: the built-in ones, or the branding's. |
| `colors` | `Dict[str, str]` | — | Override colors: accent, bg, surface, card, border, text, muted. |
| `font_family` | `str` | — | CSS font-family, e.g. 'Georgia, serif'. |
| `font_files` | `List[str]` | — | The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it. |
| `custom_css` | `str` | — | Extra CSS appended to the built-in styles. |
| `template_url` | `str` | — | Fetch the template from this https URL every run (e.g. a raw GitHub link to your copy of template.html.j2). |
| `template_token_env_var` | `str` | — | template_url in a private repo: env var with a token sent as a Bearer header. |
| `timezone` | `str` | `"UTC"` | IANA timezone for the 'Updated' stamp. |
| `hosting_resource_key` | `str` | — | site_type tool or chat: the shared site hosting connection (site_hosting_resource) with the Dagster+ address and token name, so each page doesn't repeat them. The page's own settings win. |

[//]: # (FIELDS:END)
