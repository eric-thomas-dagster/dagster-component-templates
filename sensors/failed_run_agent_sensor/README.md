# failed_run_agent_sensor

On a failed run, launches `asset_keys` (a bug-fixer asset + its Slack-reply asset, typically) with the failed run's id on the launched run's tags, posts an announcement to Slack, and puts the run's Slack thread on the launched run's tags so [`slack_reply`](../../assets/sinks/slack_reply) answers in it.

Built on `@dg.run_failure_sensor` (not a plain sensor) -- which only ever accepts a fixed `request_job`, never an asset selection, so this component builds its own `dg.define_asset_job(f"{sensor_name}_job", selection=asset_keys)` internally and passes that as `request_job`.

## Triage, not analyze-every-failure

A real deployment can fail 5+ times a day from just two flaky jobs -- without triage, that's 5+ Slack posts and agent runs a day for the same two underlying problems. Four independent, all-generic controls (none of them job-specific):

- **Error signature**: code location + job name + root error class + the message with ids/paths/numbers normalized + the failed step keys. A mapped step's dynamic index is stripped before hashing (`process_chunk[4]` and `process_chunk[9]` are the same step), so N parallel failures of one mapped step collapse into one signature instead of N distinct ones.
- **Cooldown**: suppress re-triaging the SAME signature for `cooldown_minutes` (or `cooldown_hours`, e.g. 168 for a week) after the first occurrence.
- **Retry rule** (`use_retry_rule`, on by default): a failed run that is itself a retry (Dagster's own `dagster/root_run_id` tag) is skipped if that retry chain was already triaged; an untriaged retry becomes the triage point for its whole chain instead, so later retries of the same attempt don't each get their own Slack post. This is a direct lineage check, not signature matching, so it still works with `cooldown_minutes: 0`.
- **Daily cap** (`max_runs_per_day`, unset by default): a GLOBAL ceiling across every signature combined, independent of `max_triage_per_hour`'s own (also global, despite the name) hourly ceiling -- for a deployment where many distinct signatures could each individually stay under the hourly cap but still add up to an unreasonable number of runs over a day.

A skipped failure always says why in the sensor tick, e.g. `Same failure analyzed in the last 168h (<signature>)`.

**Watching every location except a few.** `code_location_names` is an allow-list (only these); `exclude_code_location_names` is the opposite -- watch every code location except these, the usual case being the agents' own code location, so a fixer run's own failures don't trigger more fixer runs.

**Where the state lives.** Set `evidence_dir` for the same append-only, one-file-per-event rate-limiter [`RunFailureRemediationComponent`](../../assets/ai/run_failure_remediation) uses, under `<evidence_dir>/_state/ratelimit/` -- gives the most precise sliding-window counting, but needs a real filesystem (local or NFS-shared; not a cloud URI). Leave `evidence_dir` unset and there is no state file at all: cooldown, the daily/hourly caps, and the retry rule are all read straight from past run history instead, by querying the tags this sensor puts on every run it launches (`eng/error_signature`, `eng/sensor_name`, `eng/retry_chain_root`) -- nothing to provision, nothing lost on a restart, works the same whether the sensor's pod has local, shared, or ephemeral disk.

## Never on its own failures

A failure of the agent itself never starts it again: a run started for another failed run (it has the `eng/failed_run_id` tag, whichever of these sensors started it, retries included), a run of this sensor's own job, or a run in which one of `asset_keys` failed is skipped, and the tick says why.

## Without a chat channel

Leave `slack_channel` unset (or, with `platform: teams`, both Teams ids) and the run starts without an announcement. No chat token is needed, and the run has no thread tags.

## Tags on the launched run

`agentic/input` describes the failure in words: the full run id, job, code location, failed steps, a link when `dagster_url` is set, and the root error message. `agentic_pipeline` puts it wherever its prompts or `source.text` say `{input}`. For another tag, set `event_payload_tag`; text longer than `max_payload_tag_chars` is cut, with a note saying so.

`eng/failed_run_id`, `eng/error_signature`, `slack/channel`, `slack/thread_ts` -- read these in `asset_keys`' own assets to know which run to look into and which thread to reply in.

## Filtering

`code_location_names` / `job_names` / `required_tags` -- any combination, all optional (unset = monitor everything). A run must satisfy all three that are set.

## Staying signed in

On Teams, the sign-in is a Microsoft refresh token. It lasts 90 days, and each renewal comes with a new one. Set `teams_state_key` and the newest one is kept in Dagster's own storage:

```yaml
  teams_state_key: teams
```

- The refresh token you set up is only the starting point. If you ever sign in again, change it there and it is used by itself.
- Use one name per sign-in, the same in every step that shares it. Runs that need a new token at the same moment take turns.
- With a Teams connection, set `state_key` there instead and leave this one empty: the step takes it over.
- It works on Dagster+ and on a local Dagster with `DAGSTER_HOME` set. Self-hosted runs on several machines need
  `defs_state_storage` in `dagster.yaml` to point at shared storage. Where there is none, the log says so and the newest token
  lasts only until the process ends.
- Each deployment has its own storage, so your computer, a branch deployment and production each need their own sign-in.
- What is kept opens the account, like the refresh token itself.

If nothing may run for 90 days, renew it on a schedule with [`McpTokenRefresherComponent`](../../assets/ai/mcp_token_refresher/README.md) and `state_key: teams`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_keys` | `List[str]` | Agent asset(s) to launch on a failure (e.g. a bug-fixer asset + its Slack-reply asset). |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `sensor_name` | `str` | `"failed_run_agent_sensor"` | Unique sensor name. |
| `minimum_interval_seconds` | `int` | `30` | Minimum seconds between sensor evaluations. |
| `default_status` | `str` | `"RUNNING"` | 'RUNNING' or 'STOPPED'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `code_location_names` | `List[str]` | — | Only trigger for runs from one of these code locations. Leave unset to monitor every code location. Mutually exclusive in effect with exclude_code_location_names -- set one or the other, not both. |
| `exclude_code_location_names` | `List[str]` | — | Trigger for every code location EXCEPT these -- same naming convention as dagster_discovery_tools' own exclude_locations. The usual case is excluding the agents' own code location, so a fixer run's own failures don't tri… _(full docs in schema.json + component README)_ |
| `job_names` | `List[str]` | — | Only trigger for these job names. Leave unset to monitor every job. |
| `required_tags` | `Dict[str, Any]` | — | Only trigger when the failed run carries ALL of these tags (key=value). |
| `event_payload_tag` | `str` | `"agentic/input"` | Run tag that holds the failed run (id, job, code location, failed steps, error, link) as text. The default is the one agentic_pipeline reads as {input}. |
| `max_payload_tag_chars` | `int` | `4000` | Longest event_payload_tag value. Longer text is cut, with a note saying so. Minimum 256. |
| `platform` | `Literal['slack', 'teams']` | `"slack"` | Chat platform to announce a failed run in. 'teams' posts via Microsoft Graph instead of Slack and sets teams/team_id + teams/channel_id + teams/thread_id run tags instead of slack/channel + slack/thread_ts (so teams_repl… _(full docs in schema.json + component README)_ |
| `slack_channel` | `str` | — | platform='slack'. Channel to announce a failed run in (either `C123ABC456` id or `#channel-name`). Leave unset to start the run without announcing it (no Slack token needed). |
| `slack_resource_key` | `str` | — | Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var. |
| `slack_bot_token_env_var` | `str` | `"SLACK_BOT_TOKEN"` | platform='slack'. Env var holding the bot's `xoxb-...` token. Needs `chat:write`. |
| `teams_team_id` | `str` | — | platform='teams'. Teams team id (Teams client -> team -> ... -> Get link). Leave both Teams ids unset to start the run without announcing it. |
| `teams_channel_id` | `str` | — | platform='teams'. Teams channel id inside the team (e.g. '19:xxx@thread.tacv2'). |
| `teams_resource_key` | `str` | — | Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams… _(full docs in schema.json + component README)_ |
| `teams_tenant_id_env_var` | `str` | `"TEAMS_TENANT_ID"` | platform='teams'. Env var holding the Azure AD tenant id. |
| `teams_client_id_env_var` | `str` | `"TEAMS_CLIENT_ID"` | platform='teams'. Env var holding the Azure AD app registration client id. |
| `teams_client_secret_env_var` | `str` | `"TEAMS_CLIENT_SECRET"` | platform='teams'. Env var holding the Azure AD app registration client secret. |
| `teams_refresh_token_env_var` | `str` | `"TEAMS_REFRESH_TOKEN"` | platform='teams'. Env var holding the OAuth refresh token (see teams_agent_request_sensor's README, 'Auth'). |
| `teams_state_key` | `str` | — | platform='teams': optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at… _(full docs in schema.json + component README)_ |
| `message_template` | `str` | — | Optional custom message template. Placeholders: {run_id} (short, 8 chars), {job_name}, {url}. Default: ':beetle: Run <{url}\|{run_id}> of `{job_name}` failed. Looking into the cause.' |
| `dagster_url` | `str` | — | Base Dagster(+) URL (e.g. 'https://org.dagster.cloud/prod') used to build the run link in the Slack message. Leave unset to link just the run id with no URL. |
| `evidence_dir` | `str` | — | Directory the cooldown rate-limiter's small per-event files live under (local or NFS-shared path -- not a cloud URI; exclusive-create needs a real filesystem). Leave unset to track cooldown/rate-limit state purely from p… _(full docs in schema.json + component README)_ |
| `max_triage_per_hour` | `int` | `10` | Max failures triaged (Slack post + run launch) GLOBALLY (across every signature) per rolling hour. |
| `max_runs_per_day` | `int` | — | Max failures triaged GLOBALLY (across every signature) per rolling 24 hours -- an independent ceiling on top of max_triage_per_hour, for a deployment where many distinct failure signatures could each individually stay un… _(full docs in schema.json + component README)_ |
| `cooldown_minutes` | `float` | `60.0` | After triaging one occurrence of a (job, error signature), suppress further triage of the SAME signature for this many minutes. Ignored when cooldown_hours is set. |
| `cooldown_hours` | `float` | — | Same as cooldown_minutes, expressed in hours -- set this instead when the natural unit is days (e.g. 168 for a week of flapping). Takes precedence over cooldown_minutes when set. |
| `use_retry_rule` | `bool` | `true` | A failed run that is itself a retry of an earlier run (carries Dagster's own dagster/root_run_id tag) is skipped if that retry chain's root was already triaged; an untriaged retry becomes the triage point for its whole c… _(full docs in schema.json + component README)_ |
| `skip_in_branch_deployments` | `bool` | `true` | Skip every tick while running inside a Dagster+ branch deployment (DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor alongside the full deployment's -- without this, a branch de… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Pod memory

The run this sensor launches is an LLM agent asset -- a code location's default container memory limit (often 1G) is sized for ordinary pipeline steps, not an LLM call plus tool-use loop. An under-provisioned run gets OOMKilled (exit 137), which Dagster+ reports as "Run has not completed but K8s job has no active pods" rather than anything that looks like a memory error. Give the launched job a few GB via `container_context.k8s.run_k8s_config.container_config.resources.limits.memory` -- see [`github_pull_request_agent_sensor`'s README](../github_pull_request_agent_sensor#deployment-notes-from-a-real-dagster-hybrid-kubernetes-deployment) for the full example.

## See also

- [`run_failure_remediation`](../../assets/ai/run_failure_remediation) -- a more complete remediation pipeline (evidence gathering, a reviewed fix/retry proposal, approval, outcome tracking) for when a Slack-thread-and-launch-an-agent-asset shape isn't enough
- [`github_pr_tools`](../../assets/ai/github_pr_tools) -- the agent-facing tools (`propose_fix`, `review_pull_request`) a bug-fixer asset would typically call
