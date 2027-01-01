# ScheduledReportDeliveryComponent

Scheduled report delivery for site pages: on a cron schedule, send a **snapshot** of a page (a `static_site` dashboard, workbook or summary, or any web page) by **email**, to **Slack** and / or to **Microsoft Teams**. It covers what Superset's *Alerts & Reports* and Omni's *deliveries* do. For threshold alerts on the same rows, see [`metric_threshold_alert`](../metric_threshold_alert/README.md).

Each delivery carries:

- **A rendered PNG or PDF of the page**, taken in headless Chromium with Playwright. `render: none` skips the browser and sends the numbers and the link only. Use it when the run host has no Chromium.
- **Headline numbers inline**, computed in Python from the same rows the page is built from (`upstream_asset_key` + `headlines`). With `period` set, each number shows its change from the period before, colored by which direction is good.
- **A link to the live page** with the delivery's filters in it, so the reader opens exactly the view that was sent.

## Filters: "this dashboard, filtered to team X"

`filters`, `search`, `ranges`, `date_from` / `date_to` and `tab` are applied in three places at once:

| Where | How |
|---|---|
| The rendered page | encoded in the URL the browser opens |
| The link | the same URL, on `page_url` |
| The headline numbers | the same filters, applied to the rows in Python |

The encoding is the one each page type reads. `page_type: auto` picks it from the page itself:

- **dashboard**: a query string, `?f.team=Data%20Platform|Growth&q.job=ingest&r.credits=0~100&from=2026-12-01&to=2026-12-07&tab=Costs`. Anything else, such as a tile setting (`t0.kind=bar`), goes in `extra_query`.
- **workbook**: `#v=<base64url JSON>`, holding the workbook's filters (`q`).
- **summary / page**: filters aren't encoded, because the page has none. The headline numbers still use them.

`date_from` takes a date or a preset counted back from the send time: `7d`, `4w`, `3m`, `1y`.

## What gets rendered

- **`site_asset_key`** (the `static_site` asset) **or `site_dir`** (a folder): the folder is served on `127.0.0.1` for the length of the render, and `page_path` is opened in it (e.g. `dashboard` inside a `pages` site). The folder has to exist on the run host. That's true when the site is built in the same run (put the rows and the site in `job_selection`) or kept on persistent storage. Otherwise the render falls back to `page_url`.
- **`page_url`**, the published page (Vercel, Netlify, GitHub Pages...). If the deployment is protected, `render_header_env_vars` sends a header from an env var, e.g. `{x-vercel-protection-bypass: VERCEL_BYPASS_TOKEN}`.

The render waits for the page to load, then for `wait_for_selector` (default: the dashboard's `#dash` container), then `wait_ms` more for charts to draw. `full_page` captures the whole scrolling page. `embed: true` adds `?embed=1`, which makes static_site pages drop their header and footer.

## Channels

Every secret is an **env var name**, read at run time. None go in the YAML.

| Channel | Settings | What arrives |
|---|---|---|
| `email`, `provider: smtp` | `smtp_host`, `smtp_port`, `smtp_security` (starttls / ssl / none), `smtp_username_env_var`, `smtp_password_env_var` | HTML email: title, headline cards, the PNG inline (cid) and linked to the page, a button to the live page; a plain-text part; a PDF attached |
| `email`, `provider: resend` / `sendgrid` | `api_key_env_var` (default `RESEND_API_KEY` / `SENDGRID_API_KEY`) | The same, through the provider's API (inline image via `content_id`) |
| `slack`, webhook | `webhook_url_env_var` | Block Kit: header, headline fields with change, a button to the page. The image shows when `snapshot_base_url` makes it public. |
| `slack`, bot | `bot_token_env_var` (scopes `chat:write`, `files:write`), `channel` | The same message, with the PNG / PDF uploaded into its thread |
| `slack_resource_key` | | A Slack connection (`slack_resource`) to sign in with. `slack` then only needs `channel`, or nothing when the connection is a webhook |
| `teams` | `webhook_url_env_var` (a Teams Workflows "post to a channel when a webhook request is received" URL, or an incoming webhook) | An Adaptive Card: title, facts, image (when public), a button to the page |
| `teams_resource_key` | | A Microsoft Teams connection (`msteams_resource`) with a webhook to post to. `teams` can then be left out |

The email's look: `accent_color`, `logo_path` or `logo_url`, `font_family` and `footer`, or `branding_key` to take them from the project's
Branding (`branding_resource`).

`snapshot_base_url` is the public URL that `output_dir` is served at, e.g. a bucket. Each send writes into `<output_dir>/<UTC timestamp>/`, and the image URL is `<snapshot_base_url>/<timestamp>/snapshot.png`.

## Dry run

`dry_run: true` does everything but send. It renders the snapshot and writes these files into the send's folder:

- `email.eml` (SMTP; open it in any mail client) or `email.resend.json` / `email.sendgrid.json` (the API body)
- `slack.json`
- `teams.json`

The asset's metadata links each file and shows the headline table.

## Scheduling

`cron_schedule` adds a job (`<asset_name>_job`) and a schedule (`<asset_name>_schedule`) in `timezone`. The schedule starts **stopped** (`schedule_default_status: STOPPED`): turn it on in the UI once the dry run looks right. `job_selection` adds upstream assets to the job, so one run refreshes the rows, rebuilds the site and delivers it.

## Example

```yaml
type: dagster_community_components.ScheduledReportDeliveryComponent
attributes:
  asset_name: ops_weekly_report_data_platform
  title: "Pipeline ops: Data Platform"
  page_url: https://ops-site.example.com/dashboard/
  upstream_asset_key: runs
  filters: {team: Data Platform}
  date_from: 14d
  time_column: started_at
  period: week
  headlines:
    - {label: Runs}
    - {label: Failures, where: {status: FAILURE}, good: down}
    - {label: Credits, value: credits, agg: sum, format: compact, good: down}
  render: png
  email: {to: [data-platform@example.com], from_addr: Reports <reports@example.com>, provider: resend}
  slack: {bot_token_env_var: SLACK_BOT_TOKEN, channel: C0123456789}
  cron_schedule: "0 8 * * 1"
  timezone: America/New_York
```

**Rendering a site built in the same run:** set `site_asset_key: ops_site`, `page_path: dashboard` and `job_selection: [runs, ops_site]`. The scheduled run then builds the rows and the site and renders the fresh folder.

## Requirements

`dagster` and `requests`. For `render: png | pdf`, also `playwright`, and Chromium installed once on the run host with `python -m playwright install --with-deps chromium`. A host without Chromium can still use `render: none`.

## Validation

`unit`. The tests run the asset through `dg.materialize` in dry run, and run one real headless render of a local page. The full path was also run locally end to end: a `static_site` pages site was built, its dashboard was rendered filtered to one team (PNG and PDF), and the email (.eml), Slack and Teams payloads were produced. **No message has been sent to a real Slack, Teams or mail server.**
