# report_tools_server

Deterministic chart / PDF / Word / Excel / PowerPoint file builders for a chat agent. Someone asks the Slack
(or Teams) bot to "chart failures over the last week" or "put this in a PDF", and gets the file
in the thread -- the model never writes plotting or document code, it fills in a schema and this
server renders it.

| Tool | Use it for |
|---|---|
| `make_chart(kind, title, series \| labels+values \| timestamps+bucket \| records+time_field, ...)` | a PNG chart (line/bar/bar_grouped/barh/area/scatter/heatmap/pie) |
| `make_infographic(kind, items, ...)` | a picture that says something at a glance: big numbers, progress, a funnel, a waterfall or a timeline |
| `make_pdf(title, sections, ...)` | a PDF report |
| `make_docx(title, sections, template, fields)` | a Word document (same `sections` shape as make_pdf) |
| `make_xlsx(sheets, template, fields)` | an Excel workbook, or your own one filled in |
| `make_pptx(title, slides, template, ...)` | a PowerPoint deck, built on your company's template if one is configured |
| `list_templates()` | your templates, their ready-made slides and what can be filled in |

No network, no credentials: every tool's output is a pure function of its own arguments.
Generated files are written under `files_dir/<dagster_run_id>/`, with a `manifest.json`
recording every file's id/name/media_type/path/size. `slack_reply` / `teams_reply` read that
manifest after the run and post every file into the thread (see those components' READMEs,
"Delivering generated files") -- the same deterministic pattern this repo already uses so a
model can never forget to post an answer.

## `make_chart`: four ways to give it data

Pass **exactly one** of:

- `series`: `[{name, x: [...], y: [...]}, ...]` -- general-purpose, any number of series.
- `labels` + `values`: one ranked/categorical series (also the shape for a pie).
- `timestamps` (+ `bucket`: `"hour"`, `"day"`, or `"week"`, optional `group_by`): hand it raw
  event times (e.g. every failed run's `created_at`) and it buckets and **zero-fills** the gaps
  itself, so a chart never has a hole where nothing happened. `group_by` (a parallel list, same
  length as `timestamps`) splits into one series per group -- e.g. one failure count line per
  `job_name`.
- `records` (+ `time_field`, optional `group_field`) + `bucket`: the same bucket-and-zero-fill
  behavior as `timestamps`/`group_by`, but fed straight from another tool's own list of objects
  (e.g. `list_recent_runs`'s result, or the Dagster+ MCP server's `list_runs`) instead of hand-
  copying two columns out of it into separate `timestamps`/`group_by` lists. `time_field`/
  `group_field` just name which key in each record to read (e.g. `time_field: "created_at"`,
  `group_field: "status"`). **Prefer this over `timestamps`+`group_by` whenever the data already
  came back as a list of objects** -- in production, a model manually transcribing a run history
  of 65-100+ rows into two parallel lists reliably drifted them out of sync (`group_by has 65
  entries but timestamps has 67`) well before anyone noticed; deriving both from the same records
  by index makes that mismatch structurally impossible.

`kind: "auto"` (default) picks a line for a time series, a sorted-descending horizontal bar for
ranked categories, and a stacked bar for more than one series/group. `kind: "pie"` with more
than 5 slices falls back to a sorted bar and says so in `warnings` -- a pie with that many
slices is unreadable, not a judgment call worth asking the model to make. Bars get direct value
labels when there are 12 or fewer of them (and then no axis, which would only repeat them). `unit`
`$` or `%` is written at every number; any other unit stands next to `y_label`. Up to four lines are
named at their ends, otherwise there is a legend. Series called `failed`, `success`, `warning` and the
like get red, green and yellow.

Bad input comes back as `{"error": "..."}` with a reason an agent can act on (e.g. `"series[1]
('failures') y has 7 values but x has 6"`) when you call `ReportTools.call(...)` directly from an
asset/op -- that path never raises (see the component docstring). Through the stdio MCP server
(`mcp_server_resource_key`, the path a chat agent actually uses), the SAME bad input instead
raises, which the `mcp` package turns into a real `isError: true` tool result -- so an agent
loop's own failed-call accounting (retries, backoff, "don't trust this answer") actually counts
it, instead of silently reading `{"error": "..."}` back as ordinary successful content.

## `make_infographic`: a picture that says it at a glance

| `kind` | Says | `items` |
|---|---|---|
| `tiles` | big numbers side by side (up to 8) | `{label, value, unit, change, good, note, trend}` |
| `progress` | how far along something is | `{label, value, target}` |
| `funnel` | how many are left after each step | `{label, value}`, in order |
| `waterfall` | how one number became another | `{label, value}`; `total: true` on a sum |
| `timeline` | what happens when | `{label, start, end, group}`; no `end` is a single moment |

```yaml
kind: tiles
title: "December at a glance"
items:
  - {label: Revenue, value: 148230, unit: "$", change: 14.2, trend: [3, 4, 5, 7]}
  - {label: Returns, value: 3.1, unit: "%", change: -0.8, good: down}   # falling is good news here
```

The `file_id` it returns works as `chart_file_id` in PDF, Word and PowerPoint files too.

## Your colors and logo

```yaml
attributes:
  files_dir: /var/dagster/report_tools_files
  accent_color: "#b87333"            # the same setting as smtp_send_asset, so an email and its attachment match
  logo_path: /opt/brand/logo.png     # optional
```

`accent_color` is the first chart color, and colors the lines, column names and title slide of every document. The
other chart colors are picked around it so that neighbouring ones stay easy to tell apart, also for color-blind readers.
To fix them yourself, list them in `chart_colors`. When somebody asks for "the same chart in green", the agent passes
`colors` for that one chart. A logo that can't be found is left out; the report is still made.

## `make_pdf` / `make_docx`: shared `sections` shape

```yaml
sections:
  - heading: "Last 7 days"
    text: "3 jobs failed more than once."
    bullets: ["orders_pipeline: 4 failures", "billing_sync: 2 failures"]
    table: {columns: ["job", "failures"], rows: [["orders_pipeline", 4], ["billing_sync", 2]]}
    chart_file_id: "a1b2c3d4e5f6"   # from an earlier make_chart call IN THE SAME RUN
```

`chart_file_id` embeds a chart made earlier in the same run -- this component looks it up in
that run's own manifest, so the id only ever has to travel through the model's own context
between tool calls, never a file path.

## `make_pptx`: slide decks on your company's template

```yaml
title: "Q3 Review"                 # makes the cover slide; omit to skip it
subtitle: "Prepared by the data team"
slides:
  - title: "Highlights"
    bullets: ["Revenue up 12%", {text: "EMEA led", level: 1}]
    notes: "Speaker notes go here"
  - title: "Revenue by region"
    bullets: ["EMEA overtook NA in August"]
    chart_file_id: "a1b2c3d4e5f6"  # from an earlier make_chart call in the same run
  - title: "Detail"
    table: {columns: ["region", "revenue"], rows: [["EMEA", 120], ["NA", 95]]}
```

Each slide takes `title`, `text`, `bullets` (strings, or `{text, level}` for nested points), one `table` **or** one `chart_file_id`, `notes` (speaker notes), and an optional `layout`. Without a `layout`, one is picked from what the slide holds:

| Slide holds | Layout used |
|---|---|
| text or bullets | `content` (Title and Content) |
| text and a chart or table | `two_content`: text on the left, the visual on the right |
| only a chart or table | `title_only` |

`layout` can also be `title`, `section` or `blank`, or the exact name of a layout in your template (for example `"Acme Quote"`). An unknown name returns an error that lists the template's real layout names, so the agent can correct itself. Charts are scaled to fit their area, never cropped. Unused placeholders are removed, so no "Click to add text" boxes are left on a slide.

Limits: 60 slides per deck and 18 table rows per slide. Over the row limit, the error tells the agent to split the table across slides.

### Using your company's design

Set `pptx_template_path` to your brand template: a `.potx` or `.pptx` exported from PowerPoint or Google Slides, or a deck exported from Claude Design as PPTX. Every generated deck is built on its slide masters and layouts, so it gets your fonts, colours, logo and footer. The template's own sample slides are dropped unless `keep_template_slides: true`.

```yaml
attributes:
  files_dir: /var/dagster/report_tools_files
  mcp_server_resource_key: report_tools_mcp
  pptx_template_path: /opt/brand/acme_master.potx
  pptx_templates:                    # optional: more templates the agent picks by name
    board: /opt/brand/acme_board.potx
    sales: /opt/brand/acme_sales.pptx
```

The template path is set by whoever configures the component. The agent can pick a configured template by name, but it can never pass a file path.

Template layouts named in the standard Office way ("Title Slide", "Title and Content", "Two Content", "Section Header", "Title Only", "Blank") are matched automatically. If your brand template renames them, layouts are matched by their placeholders instead, or the agent can use the template's own names.

## Your own templates

Bring your own files and the agent fills them in. `list_templates` shows it each one, its ready-made slides and what can be filled in.

| File | Setting | What happens |
|---|---|---|
| PowerPoint | `pptx_template_path`, `pptx_templates` | New slides on your layouts, **or your own slides picked and filled in** |
| Word | `docx_template_path`, `docx_templates` | Your styles, header and footer; `{{title}}`, `{{content}}` and your own `{{names}}` are filled in |
| Excel | `xlsx_templates` | Your workbook with its formatting, formulas and charts; the agent fills in rows, cells and `{{names}}` |
| PDF | `letterhead_path` | Your letterhead (PNG, JPG or PDF) under every page |

**Ready-made slides.** Keep several title pages, chart pages and table pages in one deck. A slide is picked by its number or its
title, as often as needed, and the template's own slides never end up in the result unless they are used:

```json
{"slides": [
  {"use": "Dark title", "title": "December review", "fill": {"Subtitle 2": "How the shop did"}},
  {"use": "Chart page", "title": "Orders", "chart": {"labels": ["Oct", "Nov", "Dec"], "series": [{"name": "Orders", "values": [120, 150, 210]}]}},
  {"use": "Table page", "title": "Best sellers", "table": {"columns": ["Item", "Sold"], "rows": [["Mug", 52], ["Bowl", 41]]}}
]}
```

- New words take the font, size and color of the words they replace. A chart or table on the slide stays a real PowerPoint chart or table.
- Write in a slide's notes when it should be used: the agent reads it.
- A template saved from Google Slides works as it is. Its slides are named by the first words of their notes ("KPI cards. Four at most."), its boxes by their example text.
- Pictures on a slide are spots for yours: `"pictures": ["ana", "bo"]` fills them in reading order. Round ones (headshots) stay round and are filled; anywhere else the whole picture shows.
- Name a text box by writing `{{client}}` in it. A box with `{{chart}}` takes a picture from `make_chart`.
- Example text nobody replaced is left out, and the result says so. A chart without numbers is refused, so example numbers never reach an audience.

**No template yet?** The same works with the built-in slides: 16 designed ones (openings, numbers, charts, a table, a quote, steps, a
comparison, a full-page picture and more) in your `accent_color`, `chart_colors`, `font_family` and logo.

**Pictures.** Anything you can design in PowerPoint can be in a template: full-page photos, textures, odd shapes. To let the agent
choose a picture per slide, name them in `pictures: {workshop: branding/workshop.jpg}`; a slide then says `"background": "workshop"`.
The picture is cut to the slide's shape, never stretched.

**Word.** With no `{{names}}` in the file, its example text is left out and the report is written in its styles. With them, the text
around them stays. `{{date}}`, `{{year}}`, `{{subtitle}}` and `{{footer}}` are filled in too; others come from `fields`.

**Excel.** `columns` are your sheet's own column names. Columns with a formula go on by themselves, an Excel table grows or shrinks with the
rows, and a chart of the example rows shows the new ones. If rows would run over something below them, the file is refused. Shapes and text boxes
drawn on a sheet are lost, because openpyxl doesn't keep them.

**PDF.** The first page of the letterhead goes under the first page, its last one under all others; `letterhead_top` and
`letterhead_bottom` keep room for what is printed on it. A PDF letterhead needs `pypdf` installed, a picture needs nothing.

To set all of this once for emails, web pages and reports as well, use [Branding](../../../resources/branding_resource/README.md) and `branding_key`.

## Setup

```yaml
type: dagster_community_components.ReportToolsServerComponent
attributes:
  mcp_server_resource_key: report_tools_mcp
  files_dir: /var/dagster/report_tools_files
```

Then, in the agent's own `mcp_servers`:

```yaml
mcp_servers:
  - server_resource_key: report_tools_mcp
```

For an inline (non-shared) `mcp_servers` entry instead of `mcp_server_resource_key`, run this
file directly as a stdio server:

```yaml
mcp_servers:
  - name: report_tools
    type: stdio
    command: [python, -m, dagster_community_components.assets.ai.report_tools_server.component]
    env:
      REPORT_TOOLS_FILES_DIR: /var/dagster/report_tools_files
```

`run_id_template` (default `"{run_id}"`) is passed through **verbatim** as the spawned server's
`REPORT_TOOLS_RUN_ID` env value -- this component never resolves the placeholder itself, the
calling agent's own `{run_id}`/`{tag.*}` substitution does, right before it launches the
subprocess. This is what scopes a run's files (and its manifest) to that run alone.

## Using it with the standard Dagster+ MCP server (not `dagster_instance_tools`)

`make_chart`'s `timestamps`/`bucket`/`group_by` mode (see above) exists specifically so you can
feed it data straight from the standard Dagster+ MCP server instead of needing
`dagster_instance_tools` for charting:

- **`list_runs(deployment_name, status, limit<=100)`** returns items with `id`, `status`,
  `created_at`, `started_at`, `ended_at` (epoch seconds), `job_name` and `tags` (including
  `dagster/failure_reason`). Pass that list straight through as `records` with
  `time_field: "created_at"` and `group_field: "job_name"` (or `"tags"` keyed further by the
  model, if it needs `dagster/failure_reason` specifically) for a per-job (or per-reason)
  breakdown -- `make_chart` buckets and zero-fills the rest itself, so failures on a day nothing
  failed still show up as a true `0`, not a gap. Don't hand-copy `created_at`/`job_name` out into
  separate `timestamps`/`group_by` lists first; see the `records` note above for why.
- **`get_deployment_metrics`/`get_job_metrics`/`get_asset_metrics`** take a metric name, a
  window (`after`/`before`), and a `granularity` (`HOURLY`/`DAILY`/`WEEKLY`/`MONTHLY`), and
  return a time series as a list of `{period` or `timestamp, value}` per entity -- reshape that
  directly into `series` (one `{name, x, y}` per entity) rather than `timestamps`+`bucket`.
- **Run- and step-failure counts ARE built-in Insights metric names**, confirmed against
  Dagster's own docs (not live-tested: every metrics tool -- `list_deployment_metric_types`,
  `list_job_metric_types`, `get_deployment_metrics` -- returned HTTP 500 against the one
  Dagster+ deployment we had access to while building this, an access/deployment issue, not
  evidence the metrics don't exist). Jobs scope: "Run failure count", "Step failures", "Step
  retries"; deployment scope: "Step failures"; assets scope: "Failure count" (failed
  materialization attempts). If your own deployment's `list_deployment_metric_types`/
  `list_job_metric_types` doesn't surface one of these (an outage, a plan tier, a naming
  difference), fall back to `list_runs` + the `timestamps`/`bucket`/`group_by` mode instead --
  it needs no metric name at all, just raw run rows.
- `dagster_instance_tools` keeps working for everyone already using it (its own
  `list_recent_runs`/`run_counts` tools are unaffected); this only means you no longer NEED it
  just to get a chart.

## Caps and retention

`max_file_bytes` (default 5 MB) and `max_files_per_run` (default 20) bound a single run; both
come back as a clear tool error rather than a huge or runaway file. `file_retention_hours`
(default 24) deletes a run's files (and its manifest) that many hours after they were written --
swept opportunistically on each tool call, not a scheduled job, since this MCP server has no way
to be told "the run finished" on its own (it is typically a fresh subprocess per run already;
retention exists for the shared `files_dir` persisting across runs, not for cleanup within one).

## What this does NOT do

- Decide *what* to chart or write -- that's the agent's job; this only renders what it's told.
- Post anything anywhere -- see `slack_reply` / `teams_reply` for delivery into a chat thread.
- Create a Slack canvas, Adaptive Card, or any rich chat-native format -- PNG/PDF/DOCX/XLSX only.
- Fetch data itself -- pass it arguments from whatever tool already returned the numbers (e.g.
  the standard Dagster+ MCP server's `list_runs`/`get_*_metrics`).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `files_dir` | `str` | Local directory root for generated files, one subfolder per dagster/run_id. Create it with write access for whichever process runs the chat agent. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"report_tools"` | Resource key the toolset is registered under |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `allow` | `List[str]` | — | `f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}."` |
| `max_file_bytes` | `int` | `5000000` | Per-file size cap in bytes. A file over this is rejected, not truncated. |
| `max_files_per_run` | `int` | `20` | Max files a single run (dagster/run_id) may generate across all tools. |
| `file_retention_hours` | `float` | `24.0` | A run's generated files (and its manifest) are deleted this many hours after they were written -- swept opportunistically on each tool call, not a scheduled job. |
| `run_id_template` | `str` | `"{run_id}"` | Template for the REPORT_TOOLS_RUN_ID env var set on the stdio MCP server (mcp_server_resource_key only) -- left as the literal string '{run_id}' here; the CALLING agent's own generic {run_id}/{tag.*} substitution resolve… _(full docs in schema.json + component README)_ |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/env shape as MCPServerResource) under this key, built from this component's own settings -- python -m this module, with REPORT_TOOLS_* env… _(full docs in schema.json + component README)_ |
| `accent_color` | `str` | `DEFAULT_ACCENT` | Your color, such as #4136d1: the first color in charts, and the lines, column names and title slide of PDF, Word, Excel and PowerPoint files. The other chart colors are picked to go with it. |
| `chart_colors` | `List[str]` | — | Your own chart colors in order, such as ['#4136d1', '#f2a600', '#00b894']. Left empty, they are picked to go with accent_color and to stay easy to tell apart, also for color-blind readers. |
| `logo_path` | `str` | — | Path to a PNG or JPG of your logo on the machine that runs the tools. Shown at the top of PDF and Word files and on slides (a PowerPoint template brings its own). |
| `pptx_template_path` | `str` | — | make_pptx: path to your company's PowerPoint template (.pptx or .potx) on the machine that runs the tools. Slides are built on its masters and layouts, so they get your fonts, colours and logo, and its own slides can be… _(full docs in schema.json + component README)_ |
| `pptx_templates` | `Dict[str, str]` | — | make_pptx: extra named templates, {name: path}. The model picks one with make_pptx's `template` argument (e.g. {board: /templates/board.potx, sales: /templates/sales.pptx}). pptx_template_path, if set, is the 'default' entry. |
| `font_family` | `str` | — | Font for Word, Excel, PowerPoint and charts, such as 'Georgia, serif'. The first name is used, and has to be on the reader's computer. Charts and PDF files take it from font_files. |
| `font_files` | `List[str]` | — | The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so charts and PDF files look right wherever the project runs. Word, Excel and PowerPoint only name the font. |
| `footer` | `str` | — | Small line at the bottom of PDF and Word files that say nothing else there, such as your company's name. |
| `company_name` | `str` | — | Your company's name, on the built-in slides where there is no logo. |
| `pictures` | `Dict[str, str]` | — | make_pptx: pictures the agent can put behind or on a ready-made slide, {name: path}, such as {workshop: branding/workshop.jpg}. |
| `docx_template_path` | `str` | — | make_docx: your company's Word template (.docx or .dotx). Reports get its styles, header and footer. Write {{title}}, {{content}} or your own {{names}} in it to say where things go; without any, its example text is left out. |
| `docx_templates` | `Dict[str, str]` | — | make_docx: more Word templates by name, {name: path}, such as {letter: branding/letter.docx}. The agent picks one by name. |
| `xlsx_templates` | `Dict[str, str]` | — | make_xlsx: Excel workbooks to fill in, {name: path}, such as {budget: branding/budget.xlsx}. Their formatting, formulas and charts stay; the agent fills in rows, cells and {{names}}. |
| `letterhead_path` | `str` | — | make_pdf: your letterhead, as a PNG, a JPG or a PDF (a PDF needs the pypdf package). Its first page goes under the first page, its last one under all others. |
| `letterhead_top` | `float` | `1.6` | make_pdf: inches kept free at the top of a letterhead. |
| `letterhead_bottom` | `float` | `1.0` | make_pdf: inches kept free at the bottom of a letterhead. |
| `branding_key` | `str` | — | Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent_color, chart_colors, logo_path, font_family, font_files, footer, company_name, pictures, pptx… _(full docs in schema.json + component README)_ |
| `keep_template_slides` | `bool` | `false` | make_pptx: keep the template's own slides at the start of each deck. Off by default: most templates ship sample slides that should not appear in generated decks. |
| `mcp_extra_env_vars` | `List[str]` | — | mcp_server_resource_key only. Extra env var NAMES to copy (read fresh every time a consumer resolves the resource) from this process into the spawned MCP server's env. |

[//]: # (FIELDS:END)

## Requirements

```
dagster
pydantic
matplotlib
reportlab
python-docx
openpyxl
mcp>=1.30,<3
```
