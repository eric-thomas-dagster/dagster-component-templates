# Ingestion Monitor Site

A connector-style monitoring page for the ingestion assets in a Dagster+ (or OSS) deployment. It is live: the page asks its own
server-side functions, and they read the Dagster GraphQL API on every load. Nothing is baked in at build time.

| Page | What it shows |
|---|---|
| **Overview** | Ingestion assets, healthy and failing assets, last sync, rows from the latest syncs, run success rate, runs per day, what needs attention, recent syncs and the next scheduled syncs |
| **Connectors** | Every ingestion asset with its status, its schedule or sensor (running or paused), last sync, rows, success rate and next tick, with a filter |
| **Asset detail** | Runs and their durations, failures with the root-cause error (the innermost `cause` of the step failure), metadata of the latest materialization, upstream and downstream lineage, and a **Run now** button. After Run now, a **live log** streams the run's events (no DEBUG) until it finishes, read through `api/run.js` with the token on the server |
| **Freshness** | Per asset: expected cadence (a fixed target if set, else freshness policy, else running schedule, else its own history), last success, when it is due, late or not, breaches per day over the window and the share of syncs on time |
| **Incidents** | Failed runs grouped into incidents with start, end, duration, failures, what fixed it (retry, schedule, sensor or manual, and who) and links to the runs |
| **New pipeline** | A wizard over the registry's `assets/ingestion/*` components that is schema-driven and validated. It can also take a short request in plain words, which an agent turns into a proposal. Either way it writes `defs.yaml` and opens a pull request on your repository |

The asset writes a folder (`index.html` plus `api/*.js` server-side functions, in Vercel's format) and returns `{output_dir, index_path, files, pages, snapshot}`.
That is the shape `static_site_publish` takes, so publish it with `target: vercel`, or with `target: netlify`,
`cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`: there the same functions run through a small
adapter. See `static_site_publish`'s README.

## Security model

- **No secrets in YAML.** The YAML names environment variables (`token_env_var`, `new_pipeline.github_token_env_var`,
  `new_pipeline.anthropic_api_key_env_var`). The functions read them on the host. Neither the page nor `api/_config.json` holds a
  value, and the page doesn't even learn the variable names or the GraphQL URL.
- **Server-side only.** Run now, the GitHub calls and the agent all run in the site's server-side functions. The token goes only to `graphql_url`,
  in the `Dagster-Cloud-Api-Token` header. The GitHub token goes only to `api.github.com`.
- **Scoped.** Run now launches only assets the page monitors. New pipeline accepts only registry components under
  `assets/ingestion/`, rejects a literal value in any secret-looking field (use `{{ env.NAME }}`), refuses to overwrite an existing
  `defs.yaml`, and always opens a pull request on a new branch. It never pushes to the base branch.
- **POSTs must be same-origin.** A page on another site can't launch runs or open PRs.
- **Keep the site private.** Publish with `vercel_protection: all` so only your Vercel team can open it, or with `vercel_signin` (and `vercel_protection: off`) so anyone with an email at your company's domain can sign in. On the other hosts, set `static_site_publish`'s `protection` (company sign-in with `mode: signin` on Netlify, Lambda or Cloud Run, a password on any plan, Cloudflare Access, Entra sign-in, IAP, or your own), since Run now and Open pull request act on your behalf.

## Example

```yaml
type: dagster_community_components.IngestionMonitorSiteComponent
attributes:
  asset_name: ingestion_monitor_site
  output_dir: /tmp/ingestion_monitor
  graphql_url: https://acme.dagster.cloud/prod/graphql
  token_env_var: DAGSTER_CLOUD_API_TOKEN       # a user or agent token that can launch runs
  selection:
    groups: [ingestion]                        # or kinds / key_prefixes / keys / tags; empty = root assets
  new_pipeline:
    repo: acme/data-platform
    base_branch: main
    defs_path: projects/acme/src/acme/defs
    vendor:                                    # copy the component into the repo too
      components_path: projects/acme/src/acme/components
      module: acme.components
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: ingestion_monitor_published
  upstream_asset_key: ingestion_monitor_site
  target: vercel
  vercel_project: acme-ingestion-monitor
  vercel_token_env_var: VERCEL_TOKEN
  vercel_protection: all
  vercel_env:                                # {NAME_ON_VERCEL: ENV_VAR_IN_THE_RUN}, copied to the project
    DAGSTER_CLOUD_API_TOKEN: DAGSTER_CLOUD_API_TOKEN
    GITHUB_TOKEN: GITHUB_TOKEN
    ANTHROPIC_API_KEY: ANTHROPIC_API_KEY
```

## Selection

With no filter, the page monitors the **root** materializable assets of the deployment, meaning assets with no upstream assets.
These are usually what ingests from outside. Narrow the set with `groups`, `kinds`, `key_prefixes`, `keys` or `tags`, and drop
assets with `exclude_keys`. Set `roots_only: true` to keep only roots inside a filter.

## Run now

Run now launches `__ASSET_JOB` with only that asset selected, tagged `dagster/from_ui=true` and
`monitor/launched_by=ingestion_monitor_site`. The page then follows the run until it finishes. Set `run_now: false` to make the
page read-only.

## New pipeline

A step wizard, modeled on Dagster Designer's ingestion wizard. Each step shows only what it needs:

1. **Source**: pick a component. Search covers the registry manifest, filtered to `assets/ingestion/*`. Or describe what you want
   in plain words: with `agent: true` and an Anthropic key on the host, an agent searches the same list, reads the component's
   schema, and proposes the attributes.
2. **Connection**: the pipeline's name and the source's own fields. Secrets are entered as env var names, never values
   (`{{ env.NAME }}`, or the component's `*_env_var` field). Fields marked `x-dagster-step` / `x-dagster-secret` in a schema are
   honored.
3. **Destination**: warehouse or storage cards (Snowflake, BigQuery, Postgres, DuckDB, cloud storage…), then only that
   destination's fields.
4. **Partitions**: none, hourly, daily, weekly or monthly, plus the first partition date.
5. **Schedule**: none, or hourly, daily, weekly or cron, with a timezone. A partitioned pipeline runs once per partition. This adds a
   `cron_schedule` document to the same defs.yaml. Also on this step: freshness and retries.
6. **Review**: a summary with Edit links, the generated `defs.yaml`, and **Open pull request**. That creates the branch
   `<branch_prefix><folder>-<timestamp>`, writes `<defs_path>/<folder>/defs.yaml`, and opens a PR. With `vendor` set, it also copies
   the component (and `cron_schedule`, if used) into `components_path` and adds the re-exports. The PR body lists the env vars and
   pip packages the pipeline needs.

**Who opened it.** The PR is opened with the token in `github_token_env_var`, so GitHub shows that account (use a bot or service
account) as the author. The host's sign-in doesn't tell the function who is using the page, so the review step asks for a GitHub
username. The PR body @mentions that user and marks it as typed into the form, not verified.

The GitHub token needs `contents: write` and `pull_requests: write` on the target repository.

### Limiting what people can set up

Three optional settings narrow the wizard. The functions enforce them, and so does the agent, so a request for anything else is
refused.

```yaml
  new_pipeline:
    # ...
    components: [stripe_ingestion, hubspot_ingestion, salesforce_ingestion, postgres_ingestion]  # the sources offered
    destinations: [snowflake]                       # where data may land; add `none` to also allow the asset's output
    defaults:                                       # what the form starts with (people can change it)
      destination_credentials_env_var: SNOWFLAKE_URL
      persist_only: true
```

- `components`: registry ids. Leave it out to offer every ingestion component.
- `destinations`: values of the components' `destination` field (`snowflake`, `bigquery`, `postgres`, `redshift`, `databricks`,
  `duckdb`, `motherduck`, `athena`, `clickhouse`, `mssql`, `filesystem`). Components that can't load into one of them aren't
  offered. With a single destination, the Destination step has it picked already.
- `defaults`: field values every form starts with, for components that have the field. Env var names only: a secret-looking
  field, or a `*_env_var` value that isn't an env var name, fails when the definitions load.

Metadata entries whose label contains "preview" (for example `dagster/preview` tables) are hidden. Set `show_preview_metadata: true` to show each one as a table (from a markdown table or JSON records) in its own scrollable card.

## Expected band

Charts of values over time carry an **expected band**. For each value, it is the mean of the previous `window` values ± `sigmas`
standard deviations. The band is never narrower than ±1% of the mean, and never goes below 0 for counts. It is drawn once there are
`min_points` earlier values. A value outside its band is drawn red and flagged in the tables and the overview. The tick at the right
of each chart is the band for the next value.

```yaml
  expected_band: {window: 10, sigmas: 3, min_points: 4}   # the defaults; null turns the band off
```

Ingestion: the asset list has a row count sparkline per asset, the overview has a row count chart for every ingestion asset that reports `dagster/row_count`, and each asset page charts its last 50 syncs. `trend_points` (default 20) sets how many syncs the list and the overview read.

## Freshness and SLA

Each ingestion asset gets an **expected cadence**, from the first of:

0. a fixed target you set, when set: `freshness.targets` (minutes per asset key) or `freshness.target_minutes` (every asset), used as is;
1. its freshness policy (`internalFreshnessPolicy` fail window, or the legacy `maximumLagMinutes`), used as is;
2. a running schedule that targets it: the gap between its next ticks × `tolerance`;
3. its own history: the median gap between its syncs × `tolerance`, once there are `min_history` gaps.

An asset is **late** once the time since its last success passes that allowance, and **due** when it has passed its freshness
policy's warn window but not yet the fail window.
A **breach** is a gap between syncs (or since the last one) longer than the allowance; the strip shows which days had one. "On time"
is the share of syncs that came within the allowance of the previous one. The overview counts late assets and lists them under
Needs attention; each asset page has a Freshness card.

```yaml
  freshness: {tolerance: 1.5, min_history: 3, events: 200}   # the defaults; null turns the tab off
  # Optional fixed targets (off by default): late 2 h after the last sync, Stripe after 1 h.
  # freshness: {target_minutes: 120, targets: {"raw/stripe": 60}}
```

## Incidents

Failed runs in the window are grouped into **incidents**: consecutive failures of an asset are one incident until its next success,
and failures of different assets within `gap_minutes` of each other (or while another incident is still open) join the same one. Each
incident has its start, end, duration (or "so far" while open), the failing runs, retries, and what resolved it, read from the
resolving run's tags: a retry (`dagster/parent_run_id`), a schedule, a sensor, a backfill, or a manual launch (with the user when
Dagster+ records one).

```yaml
  incidents: {gap_minutes: 30}   # the default; null turns the tab off
```

## Rows and cost per run

When materializations report a row count (`dagster/row_count` or `row_count`) or a cost, the overview shows rows and cost per day and
each asset page lists its last 50 runs with rows, rows per minute, duration and cost. The cost is the first metadata entry whose label
is in `cost_keys`. Nothing is shown when no asset reports them.

```yaml
  volume:
    cost_keys: [cost_usd, credits_used]   # default: cost, cost_usd, dagster/cost, estimated_cost, estimated_cost_usd, credits, credits_used
    cost_label: Credits                   # default: Cost
```

If Dagster+ refuses a query these views need (an older version without the field), the views say so in a note and the rest of the
page still loads.

## Notify me

`subscriptions` adds a **Notify me** button to each asset page. A person picks one of the configured channels (and types their
email address, for a channel with `ask_email`), and the site opens a pull request that adds one
[`failure_alert_sensor`](../../../sensors/failure_alert_sensor) defs.yaml: that channel is told when the asset fails, and,
if they ticked it, when it recovers. Nothing is stored by the site: the subscription is the file in the repo, reviewed like any
change, and deleting the file unsubscribes. Preview YAML shows the file without touching GitHub.

```yaml
  subscriptions:
    repo: acme/data
    base_branch: main
    defs_path: projects/acme/src/acme/defs        # each one goes in <defs_path>/notify_<asset>_<channel>_<github user>/defs.yaml
    github_token_env_var: GITHUB_TOKEN            # contents + pull requests: write on repo; read by the function only
    channels:
      data_alerts:
        label: "#data-alerts"
        slack: {webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL, mention: "<!here>"}
      me:
        label: Email me
        ask_email: true                           # the person types their address; it goes into the YAML
        email: {from_addr: "Dagster alerts <alerts@acme.com>", provider: resend, api_key_env_var: RESEND_API_KEY}
    allowed_email_domains: [acme.com]
```

Channel blocks are failure_alert_sensor's `slack` / `teams` / `email` blocks, so env var **names** only: a key that looks like a
secret (`webhook_url`, `token`, `password`, ...) without `_env_var` fails when the definitions load, and the env var names never
reach the page. The function only accepts POSTs from the page's own origin. A subscription that already exists on the base branch
is refused. `component_type` changes the `type:` written (for a vendored copy). The env vars the channels name must be set in the
deployment that runs the sensor, not on the site.

## Options

| Field | Default | Notes |
|---|---|---|
| `graphql_url` | (required) | `https://<org>.dagster.cloud/<deployment>/graphql` |
| `token_env_var` | `DAGSTER_CLOUD_API_TOKEN` | Env var on the host holding the API token |
| `ui_url` | derived | Where "Open in Dagster+" links go |
| `selection` | roots | See above |
| `run_now` | `true` | |
| `lookback_days` / `max_runs` | `7` / `500` | Window and cap for run statistics |
| `refresh_seconds` | `60` | Auto refresh while open (0 = off) |
| `freshness` | on | `tolerance` (1.5), `min_history` (3), `events` (200), `target_minutes` / `targets` (fixed targets in minutes, off); `null` = off |
| `incidents` | on | `gap_minutes` (30); `null` = off |
| `volume` | on | `cost_keys`, `cost_label`; `null` = off. Hidden when nothing reports rows or cost |
| `new_pipeline` | off | `repo`, `base_branch`, `defs_path`, `github_token_env_var`, `branch_prefix`, `components` (allow-list of ids), `destinations` (allow-list), `defaults`, `registry_url`, `vendor`, `agent`, `anthropic_api_key_env_var`, `model` |
| `subscriptions` | off | Notify me (above): `repo`, `base_branch`, `defs_path`, `github_token_env_var`, `branch_prefix`, `folder_prefix`, `component_type`, `channels`, `notify_on_recovery`, `allowed_email_domains` |
| `site_title`, `tagline`, `accent`, `theme`, `links` | | Look and nav links, for example to the asset check monitor |
| `max_duration_seconds` | `60` | Function time limit, written to vercel.json; static_site_publish also uses it on aws_lambda and cloud_run (Netlify, Cloudflare and Azure use their own plan limits) |

## Pairs with

- `static_site_publish` (`target: vercel`, `netlify`, `cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`) publishes the site.
- `asset_check_monitor_site` is the same kind of page for asset checks. Link the two with `links`.
