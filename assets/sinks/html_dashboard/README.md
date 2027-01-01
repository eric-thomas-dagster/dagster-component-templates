# HtmlDashboardComponent

Renders a sleek, self-contained HTML dashboard that keeps **the same layout every run**. Only the content changes.

The look comes from a fixed template, never from an LLM. You can use the built-in dark or light theme, or your own Jinja2 file. Three inputs fill the template:

| Input | What it supplies |
|---|---|
| `content_asset_key` | A **dashboard document**: title, summary, KPI tiles, one card per item (verdict badge, sections, bullets, sources) and page-level sections. Usually an `agentic_pipeline` step with `op: extract` and the schema below; a dict or JSON string works too. |
| `item_data` | A DataFrame with one row per card, e.g. `technical_indicators` with `output: latest`. Its columns become each card's **metrics**, and its `chart_path` PNG is embedded. Rows join to the document's items on `key_column`. The numbers come from your data, not the model. |
| `tables` | DataFrames shown as tables below the cards. |

At least one input is required. Each run writes these files to `output_dir`:

- `index.html`: images are embedded, so the single file works anywhere.
- `archive/<YYYY-MM-DD>.html`, with links to the previous days.
- `data.json`.

The asset value, `{output_dir, index_path, files}`, feeds **`static_site_publish`**. That component hosts the page on S3/CloudFront, GCS, Azure, GitHub Pages, Netlify or a folder.

Text fields allow `**bold**`, `[links](https://…)` and line breaks. Everything else is HTML-escaped.

## Dashboard document schema

Use this as the `output_schema` of the agent's `extract` step. It's also importable as `DOCUMENT_SCHEMA` from the component module. `tone` is one of `positive`, `negative`, `neutral` or `warning`. A badge such as BUY, HOLD, TRIM, SELL, Bullish or Bearish is colored automatically.

```yaml
type: object
required: [items]
properties:
  title: {type: string}
  subtitle: {type: string}
  summary: {type: string}                 # 2-4 sentences at the top
  headline_metrics:                       # KPI tiles
    type: array
    items: {type: object, required: [label, value], properties: {label: {type: string}, value: {type: string}, delta: {type: string}, tone: {type: string}}}
  items:                                  # one card each
    type: array
    items:
      type: object
      required: [key, title]
      properties:
        key: {type: string}               # joins to item_data rows, e.g. the ticker
        title: {type: string}
        subtitle: {type: string}
        badge: {type: string}             # BUY / HOLD / TRIM ...
        tone: {type: string}
        summary: {type: string}           # the one-line takeaway
        sections:
          type: array
          items: {type: object, required: [heading], properties: {heading: {type: string}, body: {type: string}, bullets: {type: array, items: {type: string}}, tone: {type: string}}}
        sources:
          type: array
          items: {type: object, required: [url], properties: {title: {type: string}, url: {type: string}}}
  sections:                               # page-level, below the cards
    type: array
    items: {type: object, required: [heading], properties: {heading: {type: string}, body: {type: string}, bullets: {type: array, items: {type: string}}}}
  footer: {type: string}
```

## Recipe: a daily stock insights page, hosted, at 9:00 AM Pacific

This is a full answer to "build a stock insights dashboard for META and NVDA with price movement, analyst recommendations, social sentiment and emerging trends, a daily recommendation, refreshed every day at 9 AM PT, with the same look every day". It needs no custom Python.

```yaml
type: dagster_community_components.MarketDataIngestionComponent
attributes: {asset_name: stock_bars, symbols: [META, NVDA], provider: yfinance, interval: 1d, lookback_days: 365, group_name: stock_dashboard}
---
type: dagster_community_components.TechnicalIndicatorsComponent
attributes: {asset_name: stock_technicals, upstream_asset_key: stock_bars, output: latest, chart_dir: out/charts, chart_bars: 120, group_name: stock_dashboard}
---
type: dagster_community_components.TavilyIngestionComponent
attributes:
  asset_name: stock_research
  api_key_env_var: TAVILY_API_KEY
  upstream_asset_key: stock_technicals
  query_template: "{symbol} stock news analyst ratings price target sentiment trends"
  carry_columns: [symbol, close, change_pct, signal, patterns]
  topic: finance
  max_results: 8
  write_disposition: replace
  group_name: stock_dashboard
---
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: stock_insights
  group_name: stock_dashboard
  source: {kind: upstream_asset, upstream_asset_key: stock_research}
  steps:
    - id: document
      op: extract
      model: claude-sonnet-5-5
      api_key_env_var: ANTHROPIC_API_KEY
      max_tokens: 4000
      system_prompt: >
        You are an equity research analyst. Use ONLY the supplied research rows and indicator columns; cite their URLs
        in sources; never invent numbers. One item per symbol (key = the ticker) with sections, in this order:
        Price movement, Analyst recommendations, Social sentiment, Emerging trends. badge = BUY, HOLD or TRIM; summary =
        the one-sentence daily recommendation with its main reason and key risk.
      output_schema: {...}   # paste the document schema above
  outputs: {assets: [document]}
---
type: dagster_community_components.HtmlDashboardComponent
attributes:
  asset_name: stock_dashboard_page
  output_dir: out/stock_dashboard
  content_asset_key: stock_insights_document
  item_data:
    upstream_asset_key: stock_technicals
    metrics_columns: [close, change_pct, signal, rsi, sma_20, sma_50]
    metric_labels: {change_pct: Day change, rsi: RSI 14, sma_20: SMA 20, sma_50: SMA 50}
  title: META & NVDA Daily Stock Insights
  footer: Generated automatically from public web sources and price data. Not financial advice.
  timezone: America/Los_Angeles
  group_name: stock_dashboard
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: stock_dashboard_published
  upstream_asset_key: stock_dashboard_page
  target: github_pages            # or s3 / gcs / azure_blob / netlify / local
  repo: my-org/stock-dashboard
  public_url: https://my-org.github.io/stock-dashboard/
  group_name: stock_dashboard
---
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: stock_dashboard_daily
  cron_expression: "0 9 * * *"
  execution_timezone: America/Los_Angeles
  default_status: RUNNING
  asset_keys: [stock_bars, stock_technicals, stock_research, stock_insights_document, stock_dashboard_page, stock_dashboard_published]
```

The cards' price metrics and charts come from `technical_indicators`, so they are exact. The model writes only the words.

## Make it look the way you want

- **Theme:** `theme: dark | light`.
- **Colors:** `accent`, or `colors` to override any theme color: `bg`, `panel`, `panel2`, `border`, `text`, `muted`, `accent`, `positive`, `negative`, `warning`, `neutral`, `chart_bg`.
- **Fonts and CSS:** `font_family` for the font, and `custom_css` for anything else, appended after the built-in styles.

```yaml
  theme: dark
  colors: {bg: "#0a1630", panel: "#0f2045", panel2: "#14295a", border: "#1f3a73", accent: "#38bdf8"}
  font_family: '"IBM Plex Sans", sans-serif'
  custom_css: ".card{border-radius:4px} h1{letter-spacing:.02em}"
```

### Light and dark mode

- `theme: auto` follows each visitor's system setting.
- `theme_toggle: true` adds a **Theme** button to the header. The visitor's choice is saved in their browser.
- `alt_colors` overrides colors for the other mode, with the same keys as `colors`. With `theme: dark` or `auto`, the other mode is light; with `theme: light`, it's dark.

```yaml
  theme: auto
  theme_toggle: true
  colors: {bg: "#0a1630", panel: "#0f2045"}       # dark mode
  alt_colors: {bg: "#fdfaf3", panel: "#ffffff"}   # light mode
```

### Layout

| `layout` | Cards |
|---|---|
| `grid` (default) | Wrap into as many columns as fit, by `card_min_width`. |
| `columns` | All items side by side in one row, e.g. META and NVDA as two columns. Stacks on phones. |
| `stack` | One full-width card per item, chart on the left and sections on the right. |

For anything finer, use `custom_css`, or your own template (below).

## Interactive charts

`item_series` draws an interactive Chart.js chart in each card, with hover tooltips, a legend and zoomable labels. The data is a long DataFrame, e.g. `market_data_ingestion` bars, or `technical_indicators` with `output: all` for close plus moving averages. It replaces the static PNG from `item_data.chart_column`.

```yaml
  item_series:
    upstream_asset_key: stock_technicals_all      # technical_indicators with output: all
    y_columns: [close, sma_20, sma_50]
    last_n: 120
```

Chart.js loads from jsDelivr, and everything else is inline. When there are no series, the page has no scripts at all.

## Your own template, e.g. hosted on GitHub

The built-in template is published as [`template.html.j2`](template.html.j2). To change the layout itself, copy it and choose how to supply it:

- **`template_path`:** a file on the worker.
- **`template_url`:** fetched on every run. Use a `raw.githubusercontent.com` link to the file in your own repo or a gist. Edit it on GitHub and the next run uses it, with no redeploy. For a private repo, set `template_token_env_var` (e.g. `GITHUB_TOKEN`); its value is sent as a Bearer token.

```yaml
  template_url: https://raw.githubusercontent.com/my-org/stock-dashboard/main/template.html.j2
```

The template gets the same context as the built-in one:

| Group | Variables |
|---|---|
| Content | `title`, `subtitle`, `summary`, `headline_metrics`, `items` (each with `data_metrics`, `chart`, `series`, `sections`, `sources`), `sections`, `tables`, `footer`, `generated_at`, `history` |
| Style | `theme`, `colors`, `accent`, `font_family`, `custom_css`, `max_width`, `card_min_width`, `max_sources` |
| Flags | `has_series` |

Autoescaping is on. The filters are `rich` (light markdown), `host` and `json`. The built-in template sticks to syntax that both Jinja2 and Nunjucks render, which is what lets the DCC agent show a live preview of it in the browser.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (value: {output_dir, index_path, files}). |
| `output_dir` | `str` | Directory to write index.html (and archive/, data.json) into. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `tables` | `List[TableSpec]` | — | DataFrames rendered as tables below the cards. |
| `write_json` | `bool` | `true` | Also write data.json with the merged content. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `content_asset_key` | `str` | — | Asset holding the dashboard document: a dict, JSON text, or an agentic_pipeline step (op: extract with this component's DOCUMENT_SCHEMA as output_schema). |
| `item_data` | `ItemData` | — | DataFrame with one row per card (e.g. technical_indicators output=latest): metrics and chart per item, joined on key_column. |
| `item_series` | `ItemSeries` | — | Interactive Chart.js chart per card from a long DataFrame (e.g. price + moving averages); replaces the static chart image. |
| `title` | `str` | `"Dashboard"` | Page title (the document's title wins if it has one). |
| `subtitle` | `str` | — | Line under the title. |
| `footer` | `str` | — | Footer text, e.g. a 'not financial advice' disclaimer (the document's footer wins). |
| `theme` | `Literal['dark', 'light', 'auto']` | `"dark"` | Built-in color theme: dark, light, or auto (follows each visitor's system setting; dark otherwise). |
| `theme_toggle` | `bool` | `false` | Add a light/dark switch to the page header; the visitor's choice is remembered in their browser. |
| `alt_colors` | `Dict[str, str]` | — | Color overrides for the OTHER mode (light when theme is dark/auto, dark when theme is light), used by theme: auto and theme_toggle. Same keys as colors. |
| `layout` | `Literal['grid', 'columns', 'stack']` | `"grid"` | Card layout: grid (wraps by card_min_width), columns (all items side by side in one row), or stack (one full-width card per item, its sections in two columns). |
| `accent` | `str` | `"#7c5cff"` | Accent color (CSS hex, e.g. #7c5cff). |
| `chart_colors` | `List[str]` | — | Colors for charts, in order, such as ['#4136d1', '#f2a600']. Empty: the built-in ones, or the branding's. |
| `logo_url` | `str` | — | Web address of a logo, shown before the title. |
| `logo_path` | `str` | — | Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first. |
| `branding_key` | `str` | — | Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, chart_colors, logo_url, logo_path, font_family, font_files, footer. |
| `colors` | `Dict[str, str]` | — | Override any theme color: bg, panel, panel2, border, text, muted, accent, positive, negative, warning, neutral, chart_bg. |
| `font_family` | `str` | — | CSS font-family, e.g. 'Georgia, serif'. |
| `font_files` | `List[str]` | — | The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it. |
| `custom_css` | `str` | — | Extra CSS appended to the built-in styles (e.g. '.card{border-radius:4px}'). |
| `max_width` | `int` | `1200` | Page max width in px. |
| `card_min_width` | `int` | `380` | Minimum card width in px; cards wrap into a responsive grid. |
| `max_sources` | `int` | `6` | Most source links per card. |
| `template_path` | `str` | — | Your own Jinja2 template file, rendered with the same context as the built-in one. |
| `template_url` | `str` | — | Fetch the template from this https URL on every run, e.g. a raw.githubusercontent.com link to template.html.j2 in your own repo: edit it on GitHub and the next run uses it. |
| `template_token_env_var` | `str` | — | template_url in a private repo: env var with a token sent as a Bearer header (e.g. GITHUB_TOKEN). |
| `timezone` | `str` | `"UTC"` | IANA timezone for the 'Updated' stamp and archive file names, e.g. America/Los_Angeles. |
| `keep_history` | `bool` | `true` | Also write archive/<YYYY-MM-DD>.html and link the last history_links days in the footer. |
| `history_links` | `int` | `7` | How many previous days to link in the footer. |

[//]: # (FIELDS:END)
