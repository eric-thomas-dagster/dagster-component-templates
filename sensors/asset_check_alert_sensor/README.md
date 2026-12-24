# Asset Check Alert Sensor

Alert on **individual asset checks**, picked by name, and route each one where it belongs.

Dagster+ alert policies target assets (all assets, one key, or a selection), and "asset check alerts are sent for any checks
on those assets". So a team can't page on the one check that matters (a revenue reconciliation, say) without also getting
paged for every other check on that asset. This sensor is the missing filter: rules select checks by
`<asset key>:<check name>`, with globs, and send them to Slack, Microsoft Teams, PagerDuty or a webhook.

```yaml
type: dagster_community_components.AssetCheckAlertSensorComponent
attributes:
  sensor_name: asset_check_alerts
  rules:
    - name: revenue_pager
      checks: ["finance/orders:revenue_reconciliation"]
      pagerduty:
        routing_key_env_var: PAGERDUTY_FINANCE_ROUTING_KEY
    - name: dq_channel
      checks: ["*:not_null_*"]
      slack:
        webhook_url_env_var: SLACK_DQ_WEBHOOK_URL
```

## How it decides

On each tick it reads `ASSET_CHECK_EVALUATION` and `ASSET_CHECK_EVALUATION_PLANNED` events from the instance, after a
storage-id cursor. That's a few indexed queries per tick however many checks there are, with no polling per check. The
two streams are processed in storage-id order.

| Condition (`alert_on`) | When |
|---|---|
| `failed_error` | An evaluation did not pass and its severity is ERROR |
| `failed_warn` | An evaluation did not pass and its severity is WARN |
| `execution_failure` | The check was planned in a run that **failed** without evaluating it (the check raised, or its asset step failed first). Dagster calls this "Execution failed" |

The default is `[failed_error, execution_failure]`. Anything else counts as OK: a pass, or a failed severity that the rule
doesn't alert on. If the check was failing, that's a **recovery**.

- **State change by default.** You get one alert when a check starts failing. It doesn't repeat while the check keeps
  failing. Once it passes, the next failure alerts again.
- **`realert_after_minutes`**: while failing evaluations keep arriving, alert again ("still failing") once this many
  minutes have passed since the last alert.
- **`notify_on_recovery`**: also send a recovery message to Slack, Teams and the webhook.
- **PagerDuty**: triggers with `dedup_key` `dagster-check:<asset>:<check>[:<partition>]` and resolves the incident on
  recovery (`resolve_on_recovery`, default on, independent of `notify_on_recovery`).
- **Partitions** (`partition_mode`):
  - `per_partition` (default): each partition fails, alerts and recovers on its own, with its own PagerDuty dedup_key.
  - `rollup`: one alert per check while any partition is failing; it recovers when every failing partition passes.
  - The partition comes from the evaluation. Checks without their own `partitions_def` evaluate with no partition, so
    the run's `dagster/partition` tag is used instead.
- **Several rules can match the same check**: each rule alerts on its own and keeps its own state. Use `exclude_checks`
  on a catch-all rule to leave out the checks another rule pages on.
- **The first tick only sets the cursor.** Evaluations from before the sensor started never alert, and a check that is
  already failing alerts on its next failing evaluation after a pass.
- **The state lives in the cursor.** It's JSON, bounded by `max_tracked_failures`, so it survives fresh containers
  (Dagster+ serverless) with no extra storage.
- **One query for run statuses per tick.** Each tick reads planned events, then the status of the runs involved, then
  evaluations. A run that has already finished wrote all of its evaluations, so an execution failure is never reported
  for a check that actually ran.
- **Any code location.** Events are read from the instance, so the checks can live anywhere in the deployment.

## Selectors

A selector is `<asset key>:<check name>`, where the asset key is slash-separated. Both parts are matched with shell
globs (`fnmatch`, case-sensitive):

| Selector | Matches |
|---|---|
| `finance/orders:revenue_reconciliation` | That one check |
| `orders:revenue_*` | Every check on `orders` whose name starts with `revenue_` |
| `*:not_null_*` | Every `not_null_*` check on every asset |
| `finance/*:*` | Every check on every asset under `finance/` |

## Destinations

Every secret is an env var **name**, read when a message is sent. `build_defs` works with all of them unset. A value
that doesn't look like an env var name fails when the definitions load.

| Block | Fields |
|---|---|
| `slack` | `webhook_url_env_var`, or `bot_token_env_var` + `channel`. Optional `mention` (e.g. `<!here>`), never used on recoveries |
| `teams` | `webhook_url_env_var` (Workflows or incoming webhook). Sends an Adaptive Card |
| `pagerduty` | `routing_key_env_var` (Events API v2). Optional: `severity` (unset: `error`, or `warning` for WARN failures), `resolve_on_recovery` (default `true`), `source` (default `dagster`) |
| `webhook` | `url_env_var`. Optional `authorization_env_var` (sent as the `Authorization` header). The JSON body is `event` (`asset_check.failed` / `asset_check.still_failing` / `asset_check.recovered`), `rule`, `asset_key`, `check_name`, `condition`, `severity`, `partitions`, `run_id`, `description`, `metadata`, `title`, `text`, `url` and `timestamp` |

To sign in with a shared Slack connection, set `slack_resource_key` next to `rules`. Each rule's `slack` then only needs a `channel`
(or `{}` when the connection is a webhook). `teams_resource_key` does the same for Microsoft Teams: each rule's `teams` is then `{}`,
and posts to the connection's webhook.

The Slack and Teams blocks use the same field names as `failure_alert_sensor`, so you can copy a block between the two.
If one destination fails, the failure is logged and the other destinations still send.

## Messages

Each message has the asset, the check, the severity (or "execution failure"), the partition(s), the run, the rule, the
check's description and the first `metadata_max_entries` entries of the evaluation's metadata (each value cut to
`metadata_max_chars`). It also links to the check in the Dagster UI
(`<ui_url>/assets/<key>?view=checks&checkDetail=<check>`) when there is a `ui_url`. With `ui_url: auto` (the default),
the base URL is built in Dagster+ from `DAGSTER_CLOUD_DEPLOYMENT_NAME` and the instance's organization. Anywhere else,
`auto` means no link.

`dry_run: true` logs each would-be payload (no secrets in it) and sends nothing. The cursor still advances, so turning
`dry_run` off later doesn't replay old failures.

## Options

| Field | Default | Notes |
|---|---|---|
| `sensor_name` | (required) | |
| `rules` | (required) | See below |
| `ui_url` | `auto` | Dagster UI base URL for links to the check |
| `metadata_max_entries` | `5` | 0-20 |
| `metadata_max_chars` | `200` | |
| `max_events_per_tick` | `1000` | Per event type. The rest are read on the next ticks |
| `max_tracked_failures` | `2000` | Bound on the state kept in the cursor. The oldest entries are dropped beyond it |
| `dry_run` | `false` | |
| `minimum_interval_seconds` | `60` | |
| `default_status` | `stopped` | `running` or `stopped` |

Each rule:

| Field | Default | Notes |
|---|---|---|
| `name` | hash of `checks` | Shown in messages and keys the rule's state. Name your rules so that editing `checks` keeps their state |
| `checks` | (required) | Selectors |
| `exclude_checks` | | Selectors to leave out |
| `alert_on` | `[failed_error, execution_failure]` | |
| `partition_mode` | `per_partition` | Or `rollup` |
| `notify_on_recovery` | `false` | |
| `realert_after_minutes` | | Unset: alert once per failure |
| `slack` / `teams` / `pagerduty` / `webhook` | | At least one |

## Validation

Unit-tested against a real ephemeral Dagster instance. Assets with `@asset_check` checks that pass or fail with ERROR or
WARN severity (or raise) are materialized with `dg.materialize`, and the sensor is evaluated with
`build_sensor_context`. Only HTTP is faked.

The tests cover:

- Only the selected check alerts, while the asset's other failing checks stay quiet.
- Globs and excludes.
- Severity filters.
- State-change dedupe across ticks, and the re-alert interval (with the clock patched).
- Recovery and the PagerDuty resolve.
- Execution failures, including runs read out of order in small batches.
- Per-partition dedup keys and rollup, for partition-aware checks and for plain checks in partitioned runs.
- `dry_run`.
- Multiple rules routing to different destinations.
- The payload shape for each destination.

No message was sent to a real service.
