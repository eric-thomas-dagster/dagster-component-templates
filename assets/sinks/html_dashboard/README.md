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

## Your own template

Set `template_path` to a Jinja2 file. It gets the same context as the built-in template:

- `title`, `subtitle`, `summary` and `headline_metrics`;
- `items`, each with `data_metrics` and `chart` (a data URI), plus `sections` and `tables`;
- `footer`, `generated_at` and `history`;
- `t` (theme colors) and `accent`.

Autoescaping is on, and the `rich` filter renders the light markdown.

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
| `title` | `str` | `"Dashboard"` | Page title (the document's title wins if it has one). |
| `subtitle` | `str` | — | Line under the title. |
| `footer` | `str` | — | Footer text, e.g. a 'not financial advice' disclaimer (the document's footer wins). |
| `theme` | `Literal['dark', 'light']` | `"dark"` | Built-in color theme. |
| `accent` | `str` | `"#7c5cff"` | Accent color (CSS). |
| `max_width` | `int` | `1200` | Page max width in px. |
| `card_min_width` | `int` | `380` | Minimum card width in px; cards wrap into a responsive grid. |
| `max_sources` | `int` | `6` | Most source links per card. |
| `template_path` | `str` | — | Your own Jinja2 template, rendered with the same context as the built-in one. |
| `timezone` | `str` | `"UTC"` | IANA timezone for the 'Updated' stamp and archive file names, e.g. America/Los_Angeles. |
| `keep_history` | `bool` | `true` | Also write archive/<YYYY-MM-DD>.html and link the last history_links days in the footer. |
| `history_links` | `int` | `7` | How many previous days to link in the footer. |

[//]: # (FIELDS:END)
