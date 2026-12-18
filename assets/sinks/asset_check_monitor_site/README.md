# Asset Check Monitor Site

A data-quality monitoring page for the asset checks in a Dagster+ (or OSS) deployment. It is built around
`enhanced_data_quality_checks` but works with any asset check. It is live: the page asks its own server-side functions, and they read
the Dagster GraphQL API on every load.

| Page | What it shows |
|---|---|
| **Overview** | Checks, passing, failing (and how many of those block), warnings, errored checks (the check itself crashed), pass rate, evaluations per day, what needs attention, checks by type, recent failures and warnings |
| **Checks** | Every check with its status, its type (row_count, null_check, anomaly_detection and so on), **BLOCKING** or not, severity, observed value and thresholds, and pass rate, with filters |
| **Check detail** | What it checks and what blocking means for it, the observed value plotted against its thresholds over time, the full evaluation history with each run, every recorded metadata entry, and a **Run now** button. After Run now, a **live log** streams the run's events (no DEBUG) until it finishes, read through `api/run.js` with the token on the server |
| **Flaky** | Checks ranked by how often they flip between pass and fail, with their recent outcomes, flip rate and fail share |
| **Incidents** | Failed evaluations grouped into incidents with start, end, duration, what ran the passing evaluation (retry, schedule, sensor or manual) and links to the runs |

The asset writes a folder (`index.html` plus `api/*.js` server-side functions, in Vercel's format) and returns `{output_dir, index_path, files, pages, snapshot}`.
That is the shape `static_site_publish` takes, so publish it with `target: vercel`, or with `target: netlify`,
`cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`: there the same functions run through a small
adapter. See `static_site_publish`'s README.

## Outcomes

| Outcome | Meaning |
|---|---|
| passing | The last evaluation succeeded |
| failing | Failed with severity ERROR. A **blocking** check that fails stops downstream assets from materializing in the same run |
| warning | Failed with severity WARN: reported, not blocking |
| errored | The check's own code raised, so there's no evaluation |
| running / skipped / never | In progress, skipped, or never evaluated |

Observed values and thresholds come from the evaluation metadata that `enhanced_data_quality_checks` records. Observed values
include `current_value`, `row_count`, `null_percentage`, `anomaly_score` and `duplicate_count`. Thresholds include `threshold`,
`expected_min`/`expected_max`, `min_value`/`max_value`, `max_null_percentage` and `tolerance_pct`. Checks that record other keys
still show their history and full metadata.

## Security model

- **No secrets in YAML.** `token_env_var` names the environment variable that holds the Dagster+ token. Only the functions read it.
  The page never sees the token, the variable name or the GraphQL URL.
- **Server-side only.** Run now is a server-side function, and it executes only checks the page monitors. A check that must run with its
  asset (`REQUIRES_MATERIALIZATION`) launches together with that asset.
- **Keep the site private.** Publish with `vercel_protection: all` (your Vercel team), or `vercel_signin` with `allowed_email_domains` and `vercel_protection: off` (anyone at your company). On the other hosts, set `static_site_publish`'s `protection` (company sign-in with `mode: signin` on Netlify, Lambda or Cloud Run, a password on any plan, Cloudflare Access, Entra sign-in, IAP, or your own), since Run now and Open pull request act on your behalf.
- **New check** (when on) reads the GitHub token from `github_token_env_var` on the host. Previews never call GitHub.

## Example

```yaml
type: dagster_community_components.AssetCheckMonitorSiteComponent
attributes:
  asset_name: data_quality_site
  output_dir: /tmp/data_quality
  graphql_url: https://acme.dagster.cloud/prod/graphql
  token_env_var: DAGSTER_CLOUD_API_TOKEN
  selection:
    groups: [ingestion, marts]        # assets whose checks to show; plus name_patterns (regex) and exclude_checks ("asset:name")
  links:
    - label: Ingestion
      href: https://acme-ingestion-monitor.vercel.app
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: data_quality_published
  upstream_asset_key: data_quality_site
  target: vercel
  vercel_project: acme-data-quality
  vercel_token_env_var: VERCEL_TOKEN
  vercel_protection: all
  vercel_env:
    DAGSTER_CLOUD_API_TOKEN: DAGSTER_CLOUD_API_TOKEN
```

Metadata entries whose label contains "preview" (for example `dagster/preview` tables) are hidden. Set `show_preview_metadata: true` to show each one as a table (from a markdown table or JSON records) in its own scrollable card.

## Expected band

Charts of values over time carry an **expected band**. For each value, it is the mean of the previous `window` values ± `sigmas`
standard deviations. The band is never narrower than ±1% of the mean, and never goes below 0 for counts. It is drawn once there are
`min_points` earlier values. A value outside its band is drawn red and flagged in the tables and the overview. The tick at the right
of each chart is the band for the next value.

```yaml
  expected_band: {window: 10, sigmas: 3, min_points: 4}   # the defaults; null turns the band off
```

Checks: values are compared across past evaluations (runs), not per partition. Each check page charts its observed value with the configured thresholds dashed, and also gives every other numeric value the check records in its metadata (counts, percentages, durations…) a chart of its own. The check list shows each check's trend and flags a value outside its band.

## Flaky checks

A check is **flaky** when its outcome flips between pass and fail at least `min_flips` times in its history (`history` evaluations).
A check that fails every time is not flaky, it is broken, and shows under Needs attention instead. Errors count as fails; warnings
count as fails unless `warnings_pass`. The Flaky tab ranks them by flips, and each check page has a Stability card with its outcomes.

```yaml
  flaky: {min_flips: 2, warnings_pass: false}   # the defaults; null turns the tab off
```

## Incidents

Failed and errored evaluations in the window are grouped into **incidents**: consecutive failures of a check are one incident until
it passes, and failures of different checks within `gap_minutes` of each other join the same one. Each incident has its start, end,
duration (or "so far" while open), the failing runs and what ran the passing evaluation, read from that run's tags (a retry, a
schedule, a sensor, a backfill, or a manual launch). `include_warnings: true` counts warnings as failures.

```yaml
  incidents: {gap_minutes: 30, include_warnings: false}   # the defaults; null turns the tab off
```

Check histories are read 10 checks per query: Dagster+ refuses a field that appears more than 10 times in one query.

## Notify me

`subscriptions` adds a **Notify me** button to each check page. A person picks one of the configured channels (and types their
email address, for a channel with `ask_email`), and the site opens a pull request that adds one
[`failure_alert_sensor`](../../../sensors/failure_alert_sensor) defs.yaml: that channel is told when the check fails, and,
if they ticked it, when it recovers. Nothing is stored by the site: the subscription is the file in the repo, reviewed like any
change, and deleting the file unsubscribes. Preview YAML shows the file without touching GitHub.

```yaml
  subscriptions:
    repo: acme/data
    base_branch: main
    defs_path: projects/acme/src/acme/defs        # each one goes in <defs_path>/notify_<check>_<channel>_<github user>/defs.yaml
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
| `selection` | every check | `groups`, `kinds`, `key_prefixes`, `keys`, `tags` (on the asset), `name_patterns`, `exclude_checks` |
| `run_now` | `true` | |
| `history` | `20` | Evaluations read per check |
| `lookback_days` | `7` | Window for the chart and the pass rate |
| `refresh_seconds` | `60` | Auto refresh while open (0 = off) |
| `site_title`, `tagline`, `accent`, `theme`, `links` | | Look and nav links, for example to the ingestion monitor |
| `flaky` | on | `min_flips` (2), `warnings_pass` (false); `null` = off |
| `incidents` | on | `gap_minutes` (30), `include_warnings` (false); `null` = off |
| `new_check` | off | The New check tab (below): `repo`, `defs_path`, `base_branch`, `github_token_env_var`, `branch_prefix`, `vendor`, `database_resource_key`, `checks` (allow-list of check types), `connections` (allow-list of new-connection types) |
| `subscriptions` | off | Notify me (above): `repo`, `base_branch`, `defs_path`, `github_token_env_var`, `branch_prefix`, `folder_prefix`, `component_type`, `channels`, `notify_on_recovery`, `allowed_email_domains` |
| `max_duration_seconds` | `60` | Function time limit, written to vercel.json; static_site_publish also uses it on aws_lambda and cloud_run (Netlify, Cloudflare and Azure use their own plan limits) |

## New check

Set `new_check` to add a **New check** tab. It's a five-step wizard, modeled on Dagster Designer's monitor dialog:

1. **Kind**: any of the 23 check types below, grouped as Volume, Values, Statistics, Runtime and Custom. Together they cover
   every check list `enhanced_data_quality_checks` has.
2. **Target**: the asset, and how the check reads it. *Load the asset's value* hands the check whatever the asset's IO manager
   loads (a DataFrame). *Query a table* runs SQL on the table the asset writes, through a database resource from the asset's code
   location. Assets of warehouse kinds (duckdb, snowflake, postgres, dbt…) default to querying a table. With no fitting resource,
   **New connection** adds one: Postgres (and Postgres-compatible hosts) through `postgres_resource`, DuckDB through
   `duckdb_resource`, or Snowflake through `snowflake_resource`. You give the host (Snowflake: account, warehouse), database
   and user, and the *name* of the env var holding the password (Snowflake: env var names for both user and password or token). The resource goes
   in the same defs.yaml, and later checks can pick it by name. `enhanced_data_quality_checks` itself never takes credentials.
3. **Configure**: that kind's fields, with column pickers fed by the asset's column schema metadata, and what a failure does: warn,
   error, or error and block downstream assets.
4. **Schedule**: with the asset only, or also on its own (hourly, daily, weekly, cron) through `cron_schedule`.
5. **Review**: the defs.yaml, then **Open pull request**.

The function writes `<defs_path>/<check name>/defs.yaml` (one `EnhancedDataQualityChecks` entry, plus a `CronScheduleComponent`
document if scheduled, plus the connection's resource document if you added one) on a new branch. With `vendor` set, it also
copies those components into the repo when they're missing. The PR lists the env vars to set and the Python packages needed. The
check shows up here once the PR is merged and deployed.

**Who opened it.** The PR is opened with the token in `github_token_env_var`, so GitHub shows that account (use a bot or service
account) as the author. The host's sign-in doesn't tell the function who is using the page, so the review step asks for a GitHub
username. The PR body @mentions that user and marks it as typed into the form, not verified.

### Check types

| Group | Wizard id | Check | `enhanced_data_quality_checks` list |
|---|---|---|---|
| Volume | `row_count` | Row count between a minimum and a maximum | `row_count_check` |
| Volume | `anomaly` | A metric far from its history (z-score, IQR, isolation forest) | `anomaly_detection` |
| Volume | `percent_delta` | A metric moved more than N% from its recent average | `percent_delta` |
| Volume | `predicted_range` | A metric outside its forecast (moving average, regression, smoothing, ARIMA) | `predicted_range` |
| Volume | `distribution_change` | A metric's distribution shifted (KS or chi-square test) | `distribution_change` |
| Values | `not_null` | No nulls in these columns | `null_check` |
| Values | `unique` | A column is unique | `uniqueness_check` |
| Values | `unique_together` | A combination of columns is unique | `uniqueness_check` |
| Values | `range` | A numeric column between a minimum and a maximum | `range_check` |
| Values | `near_target` | A numeric column within N% of a target (or at least / at most it) | `range_check` |
| Values | `accepted_values` | Values from a fixed set | `value_set_validation` |
| Values | `pattern` | A format (email, URL, UUID, phone…) or a regex | `pattern_matching` |
| Values | `distinct` | How many distinct values, as a count or a share of rows | `distinct_check` |
| Values | `data_type` | Values parse as integer, float, string, boolean or datetime | `data_type_check` |
| Values | `metric_threshold` | Any metric (mean, sum, null %, …) inside fixed bounds | `static_threshold` |
| Statistics | `correlation` | Two columns' correlation within bounds | `correlation_check` |
| Statistics | `entropy` | How varied a column's values are | `entropy_analysis` |
| Statistics | `benford` | Leading digits follow Benford's law | `benford_law` |
| Runtime | `duration_anomaly` | A materialization much slower (or faster) than usual | `duration_anomaly_check` |
| Custom | `custom_sql` | Your own SQL on the table | `custom_sql_check` |
| Custom | `cross_table` | Row counts, values or totals match another table | `cross_table_validation` |
| Custom | `dataframe_query` | A pandas expression on the asset's DataFrame | `dataframe_query_check` |
| Custom | `custom_python` | Your own Python on the asset's DataFrame | `custom_dataframe_check` |

### Limiting what people can set up

Two optional lists narrow the wizard. The functions enforce them too, so a request for anything else is refused.

```yaml
  new_check:
    # ...
    checks: [row_count, not_null, unique, accepted_values, range_check, anomaly]  # wizard ids, or a list name for all its types
    connections: []   # no new connections: checks use the code location's own resources
```

`checks` takes wizard ids or `enhanced_data_quality_checks` list names (`range_check` offers both `range` and `near_target`).
Leave it out to offer all 23. `connections` takes `postgres`, `duckdb` and `snowflake`; `[]` offers none. An unknown name fails when the
definitions load.

## Pairs with

- `enhanced_data_quality_checks` defines the checks this page reads.
- `static_site_publish` (`target: vercel`, `netlify`, `cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`) publishes the site.
- `ingestion_monitor_site` is the same kind of page for ingestion assets.
