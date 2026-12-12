# Ingestion Monitor Site

A connector-style monitoring page for the ingestion assets in a Dagster+ (or OSS) deployment. It is live: the page asks its own
Vercel functions, and they read the Dagster GraphQL API on every load. Nothing is baked in at build time.

| Page | What it shows |
|---|---|
| **Overview** | Ingestion assets, healthy and failing assets, last sync, rows from the latest syncs, run success rate, runs per day, what needs attention, recent syncs and the next scheduled syncs |
| **Connectors** | Every ingestion asset with its status, its schedule or sensor (running or paused), last sync, rows, success rate and next tick, with a filter |
| **Asset detail** | Runs and their durations, failures with the root-cause error (the innermost `cause` of the step failure), metadata of the latest materialization, upstream and downstream lineage, and a **Run now** button. After Run now, a **live log** streams the run's events (no DEBUG) until it finishes, read through `api/run.js` with the token on the server |
| **New pipeline** | A wizard over the registry's `assets/ingestion/*` components that is schema-driven and validated. It can also take a short request in plain words, which an agent turns into a proposal. Either way it writes `defs.yaml` and opens a pull request on your repository |

The asset writes a folder (`index.html` plus `api/*.js` Vercel functions) and returns `{output_dir, index_path, files, pages, snapshot}`.
That is the shape `static_site_publish` takes, so publish it with `target: vercel`, or with `target: netlify`,
`cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`: there the same functions run through a small
adapter. See `static_site_publish`'s README.

## Security model

- **No secrets in YAML.** The YAML names environment variables (`token_env_var`, `new_pipeline.github_token_env_var`,
  `new_pipeline.anthropic_api_key_env_var`). The functions read them on the host. Neither the page nor `api/_config.json` holds a
  value, and the page doesn't even learn the variable names or the GraphQL URL.
- **Server-side only.** Run now, the GitHub calls and the agent all run in Vercel functions. The token goes only to `graphql_url`,
  in the `Dagster-Cloud-Api-Token` header. The GitHub token goes only to `api.github.com`.
- **Scoped.** Run now launches only assets the page monitors. New pipeline accepts only registry components under
  `assets/ingestion/`, rejects a literal value in any secret-looking field (use `{{ env.NAME }}`), refuses to overwrite an existing
  `defs.yaml`, and always opens a pull request on a new branch. It never pushes to the base branch.
- **POSTs must be same-origin.** A page on another site can't launch runs or open PRs.
- **Keep the site private.** Publish with `vercel_protection: all` so only your Vercel team can open it, or with `vercel_signin` (and `vercel_protection: off`) so anyone with an email at your company's domain can sign in. On the other hosts, set `static_site_publish`'s `protection` (a password on any plan, Cloudflare Access, Entra sign-in, IAP, or your own), since Run now and Open pull request act on your behalf.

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
account) as the author. Vercel protection doesn't tell the function who is using the page, so the review step asks for a GitHub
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
| `new_pipeline` | off | `repo`, `base_branch`, `defs_path`, `github_token_env_var`, `branch_prefix`, `components` (allow-list of ids), `destinations` (allow-list), `defaults`, `registry_url`, `vendor`, `agent`, `anthropic_api_key_env_var`, `model` |
| `site_title`, `tagline`, `accent`, `theme`, `links` | | Look and nav links, for example to the asset check monitor |
| `max_duration_seconds` | `60` | Vercel function time limit |

## Pairs with

- `static_site_publish` (`target: vercel`, `netlify`, `cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` or `cloud_run`) publishes the site.
- `asset_check_monitor_site` is the same kind of page for asset checks. Link the two with `links`.
