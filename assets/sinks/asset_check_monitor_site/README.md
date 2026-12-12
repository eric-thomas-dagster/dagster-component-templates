# Asset Check Monitor Site

A data-quality monitoring page for the asset checks in a Dagster+ (or OSS) deployment. It is built around
`enhanced_data_quality_checks` but works with any asset check. It is live: the page asks its own Vercel functions, and they read
the Dagster GraphQL API on every load.

| Page | What it shows |
|---|---|
| **Overview** | Checks, passing, failing (and how many of those block), warnings, errored checks (the check itself crashed), pass rate, evaluations per day, what needs attention, checks by type, recent failures and warnings |
| **Checks** | Every check with its status, its type (row_count, null_check, anomaly_detection and so on), **BLOCKING** or not, severity, observed value and thresholds, and pass rate, with filters |
| **Check detail** | What it checks and what blocking means for it, the observed value plotted against its thresholds over time, the full evaluation history with each run, every recorded metadata entry, and a **Run now** button. After Run now, a **live log** streams the run's events (no DEBUG) until it finishes, read through `api/run.js` with the token on the server |

The asset writes a folder (`index.html` plus `api/*.js` Vercel functions) and returns `{output_dir, index_path, files, pages, snapshot}`.
That is the shape `static_site_publish` takes, so publish it with `target: vercel`.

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
- **Server-side only.** Run now is a Vercel function, and it executes only checks the page monitors. A check that must run with its
  asset (`REQUIRES_MATERIALIZATION`) launches together with that asset.
- **Keep the site private.** Publish with `vercel_protection: all` (your Vercel team), or `vercel_signin` with `allowed_email_domains` and `vercel_protection: off` (anyone at your company).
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
| `new_check` | off | The New check tab (below): `repo`, `defs_path`, `base_branch`, `github_token_env_var`, `branch_prefix`, `vendor`, `database_resource_key` |
| `max_duration_seconds` | `60` | Vercel function time limit |

## New check

Set `new_check` to add a **New check** tab. It's a five-step wizard, modeled on Dagster Designer's monitor dialog:

1. **Kind**: row count, volume anomaly, change vs. last time, no nulls, unique, value range, accepted values, format (email, URL,
   UUID…), distinct values, metric threshold or custom SQL.
2. **Target**: the asset, and how the check reads it. *Load the asset's value* hands the check whatever the asset's IO manager
   loads (a DataFrame). *Query a table* runs SQL on the table the asset writes, through a database resource from the asset's code
   location. Assets of warehouse kinds (duckdb, snowflake, postgres, dbt…) default to querying a table. With no fitting resource,
   **New connection** adds one: Postgres (and Postgres-compatible hosts) through `postgres_resource`, or DuckDB through
   `duckdb_resource`. You give the host, database and user, and the *name* of the env var holding the password. The resource goes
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
account) as the author. Vercel protection doesn't tell the function who is using the page, so the review step asks for a GitHub
username. The PR body @mentions that user and marks it as typed into the form, not verified.

## Pairs with

- `enhanced_data_quality_checks` defines the checks this page reads.
- `static_site_publish` (`target: vercel`) publishes the site.
- `ingestion_monitor_site` is the same kind of page for ingestion assets.
