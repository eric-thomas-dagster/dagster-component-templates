# MetricThresholdAlertComponent

Threshold alerts on the rows a dashboard is built from. The component is an **asset check** that computes one metric, compares it with a condition, and notifies **Slack**, **Microsoft Teams** and / or **email** when the condition is crossed. A cooldown keeps it from repeating, and each message links to the dashboard filtered the same way. It covers what Superset's *Alerts* and Omni's alert deliveries do. For scheduled snapshots of the page itself, see [`scheduled_report_delivery`](../scheduled_report_delivery/README.md).

## When it runs

- **With every run that materializes `asset_key`.** Dagster runs an asset's checks with it, so the alert is evaluated right after the rows refresh.
- **On `cron_schedule`**, if you set one. This adds a job that runs only the check, reading the asset's stored value. The schedule starts stopped.
- **After a materialization made without the checks**, with `evaluate_on_asset_update: true`. This is an automation condition and needs the default automation sensor on.

While the condition holds, the check fails with `severity` WARN or ERROR, so it also shows in the asset's health. `blocking: true` stops downstream assets in the same run.

## The metric

Two ways to define it:

- **An aggregate:** `agg` (count, count_distinct, sum, avg, min or max) of `value`, over rows matching `where` (`{column: value or [values]}`).
- **SQL:** one DuckDB `SELECT` over the rows as table `rows`, returning one number. For example, `SELECT avg(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) FROM rows`.

The metric only counts rows that pass the dashboard-style filters, `filters` / `search` / `ranges`. The same filters go into the dashboard link.

With `time_column` + `period` (day / week / month / quarter = the last 1 / 7 / 30 / 90 days), the metric covers only the latest period. The period ends now, or at the newest row with `anchor: latest`, for data that lags. The period before it is the comparison for `change_*` conditions.

## Conditions

| `condition` | Crossed when |
|---|---|
| `above` / `below` | the value is above / below `threshold` |
| `change_above` / `change_below` | the value minus the previous one is above / below `threshold` (use a negative threshold for drops) |
| `pct_change_above` / `pct_change_below` | the percent change is above / below `threshold` (`pct_change_below: -20` means a drop of more than 20%) |
| `no_data` | there are no rows (in the period), or the metric is null |

What "the previous one" is: the period before, when `period` is set. Without a period, it's the value this check recorded the last time it ran.

## Cooldown and recovery

| Situation | What happens |
|---|---|
| The condition starts to hold | one notification goes out |
| It keeps holding | another notification only every `cooldown_minutes` (default 360) |
| It clears, with `notify_on_recovery: true` | a "back to normal" notification goes out |

The state (last value, firing or not, when it last notified) is written to the check result's metadata and read back from this check's own history on the next run. So it works on serverless deployments, where every run gets a fresh container, with no extra storage.

## Channels

Every secret is an **env var name**, read at run time.

| Channel | Settings |
|---|---|
| `slack` | `webhook_url_env_var`, or `bot_token_env_var` (`chat:write`) + `channel`; `mention` (e.g. `<!here>`) is put in front of alerts |
| `slack_resource_key` | A Slack connection (`slack_resource`) to sign in with. `slack` then only needs `channel`, or nothing when the connection is a webhook |
| `teams` | `webhook_url_env_var` (a Teams Workflows or incoming-webhook URL): an Adaptive Card |
| `teams_resource_key` | A Microsoft Teams connection (`msteams_resource`) with a webhook to post to. `teams` can then be left out |
| `email` | `provider: smtp` (`smtp_host`, `smtp_port`, `smtp_security`, username / password env vars), or `resend` / `sendgrid` (`api_key_env_var`) |

Each message carries:

- the value, the previous value and the change
- the row count and the filters
- a button to `dashboard_url`, with the filters and the period's start in the URL

A failed send is logged and recorded in `alert_channels`. It never hides the check result.

`dry_run: true` writes the would-be messages to `output_dir` (`<time>_slack.json`, `<time>_teams.json`, `<time>_email.eml`) and sends nothing.

## Example

```yaml
type: dagster_community_components.MetricThresholdAlertComponent
attributes:
  check_name: data_platform_failure_rate_alert
  asset_key: runs
  label: Failure rate (Data Platform)
  sql: "SELECT avg(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) FROM rows"
  filters: {team: Data Platform}
  time_column: started_at
  period: day
  condition: above
  threshold: 0.2
  format: percent
  cooldown_minutes: 240
  notify_on_recovery: true
  dashboard_url: https://ops-site.example.com/dashboard/
  slack: {webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL, mention: "<!here>"}
```

More recipes:

- **Spend jumped week over week:** `value: credits`, `agg: sum`, `time_column: started_at`, `period: week`, `condition: pct_change_above`, `threshold: 25`.
- **The feed went quiet:** `time_column: loaded_at`, `period: day`, `condition: no_data`.

## Requirements

`dagster` and `requests`; `duckdb` and `pandas` for `sql` metrics.

## Validation

`unit`. The tests evaluate the check through `dg.materialize` on an ephemeral instance: an alert, then no repeat inside the cooldown, then a recovery, read back from the check's own history. The Slack, Teams and email payloads are built in dry run. **No message has been sent to a real Slack, Teams or mail server.**
