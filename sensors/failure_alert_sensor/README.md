# Failure Alert Sensor

Tells Slack, Microsoft Teams and / or email when a watched **asset** fails to materialize or a watched **asset check** fails,
and optionally when it recovers. One YAML per subscription: it is what the
[ingestion monitor](../../assets/sinks/ingestion_monitor_site) and [asset check monitor](../../assets/sinks/asset_check_monitor_site)
sites' **Notify me** button opens as a pull request, so who gets told about what is reviewed and lives in the repo.

```yaml
type: dagster_community_components.FailureAlertSensorComponent
attributes:
  sensor_name: notify_raw_orders
  assets: [raw/orders]
  checks: ["raw/orders:not_null_id"]
  notify_on_recovery: true
  ui_url: https://my-org.dagster.cloud/prod
  slack:
    webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL
```

## How it decides

On each tick it reads the runs that finished (SUCCESS or FAILURE) since its cursor, oldest first, and their event logs:

| Target | Fails when | Recovers when |
|---|---|---|
| asset | a failed run planned to materialize it and didn't | a later run materializes it |
| check | an evaluation doesn't pass (WARN severity only with `include_warnings`), or a failed run planned it and it never ran (errored) | a later evaluation passes |

- One notification when a target **starts** failing. It doesn't repeat while the target keeps failing; after it recovers, the next
  failure alerts again. `notify_on_recovery: true` also sends the recovery.
- The message has the root-cause error (the innermost cause of the step failure), the run, its job, what launched it (schedule,
  sensor, retry, backfill or a person) and a link to the run: on Dagster+ by itself, elsewhere when `ui_url` is set.
- An error that a service answered with is shown as what it said, without the exception names and JSON around it. The run has all of it.
- Which targets are failing is kept in the sensor cursor, so it survives fresh containers (Dagster+ serverless) with no storage.
- The first tick only sets the cursor: failures from before the sensor started never alert.
- Runs are read from the instance, so the watched assets can be in any code location of the deployment.
- `default_status` is `running`: merging the subscription is the opt-in. Set `stopped` to turn it on by hand.

## Channels

Same blocks, with the same field names, as `metric_threshold_alert` and `scheduled_report_delivery`. Env var **names** only;
a value that isn't an env var name fails when the definitions load.

| Block | Fields |
|---|---|
| `slack` | `webhook_url_env_var`, or `bot_token_env_var` + `channel`; `mention` (e.g. `<!here>`, not used on recoveries) |
| `teams` | `webhook_url_env_var` (Workflows or incoming webhook; an Adaptive Card) |
| `email` | `to`, `from_addr`, `provider` (`smtp` with `smtp_host`, `smtp_port`, `smtp_security`, `smtp_username_env_var`, `smtp_password_env_var`; or `resend` / `sendgrid` with `api_key_env_var`) |

A channel that fails is logged and doesn't stop the others. `dry_run: true` writes each payload (`slack.json`, `teams.json`,
`email.eml` or `email.<provider>.json`) to `output_dir` and sends nothing.

## Options

| Field | Default | Notes |
|---|---|---|
| `sensor_name` | (required) | |
| `assets` | | Asset keys, slash-separated |
| `checks` | | `<asset key>:<check name>` |
| `label` | the asset or check | Name in messages |
| `include_warnings` | `false` | Alert on WARN-severity check failures too |
| `include_check_details` | `false` | Add the partition key and the check evaluation's metadata to each message (assets get the partition key) |
| `check_details_max_metadata` | `5` | With `include_check_details`: how many metadata entries to show (0-20) |
| `notify_on_recovery` | `false` | |
| `ui_url` | | Dagster UI base for run links; found by itself on Dagster+ |
| `requested_by` | | Shown in the sensor description |
| `slack` / `teams` / `email` | | At least one |
| `slack_resource_key` | | A Slack connection (`slack_resource`) to sign in with. `slack` then only needs `channel`, or nothing when the connection is a webhook |
| `teams_resource_key` | | A Microsoft Teams connection (`msteams_resource`) with a webhook to post to. `teams` can then be left out |
| `dry_run` / `output_dir` | `false` | |
| `runs_per_tick` | `50` | Finished runs read per tick; the rest on the next ticks |
| `minimum_interval_seconds` | `60` | |
| `default_status` | `running` | `running` or `stopped` |

## Validation

Unit-tested against an ephemeral Dagster instance with real runs: an asset failing (alert with the root-cause error), failing
again (no repeat), recovering (recovery notice), a failed and an errored check, WARN checks opt-in, and the sensor built from
the component. Payloads checked in dry run. No message was sent to a real service.
