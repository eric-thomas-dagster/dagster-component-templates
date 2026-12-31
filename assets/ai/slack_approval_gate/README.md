# Slack Approval Gate

Human-in-the-loop approval via Slack reactions. Three modes, picked with `target:`:

- **`target: human_approval_gate`** (default) — composes with the existing `HumanApprovalGateComponent`: Slack side handles posting + reaction polling + quorum accounting; when quorum is reached, this component writes the same JSON approval token file the existing gate already reads. Everything downstream of the gate is unchanged.
- **`target: agentic_pipeline`** — watches `agentic_pipeline`'s own `approve` op (`mode: park`) review queue directly: no separate `HumanApprovalGateComponent` needed. See [Using with agentic_pipeline](#using-with-agentic_pipeline) below.
- **`target: run_request`** — no token file, no separate gate component at all: on quorum, the watcher fires a `RunRequest` directly. See [target: run_request](#target-run_request) below.

## `correlation_mode`: no sidecar file by default

The config of a pending approval (required approvers, allowlist, timeout, ...) used to live in a
sidecar file (`<approval_dir>/<safe_key>.slack_state.json`) written at post time and globbed on
every sensor tick. **As of `correlation_mode='message_metadata'` (the new default), it doesn't** —
that config rides inside the Slack message itself, as hidden metadata (`chat.postMessage`'s own
`metadata` parameter: invisible in the Slack UI, read back via
`conversations.history(include_all_metadata=true)` under the same scope already needed to read
channel history — no extra Slack app scope beyond what posting already needs). The watcher
discovers pending approvals by scanning the channel (bounded by `history_lookback_hours`) instead
of globbing a directory, and keeps its escalation-already-sent / already-resolved bookkeeping in
Dagster's own native sensor cursor — not a file. The posting asset is idempotent the same way: it
searches recent channel history for an already-posted message for the same partition before
posting a new one, using Slack itself (not a local file) as the source of truth. `target:
human_approval_gate` still writes the one decision-token file that component reads (that's an
intentional, documented cross-component contract); `target: run_request` writes no file at all.

Set `correlation_mode: sidecar_file` to restore the original file-based behavior — e.g. if your
Slack app can't be granted channel-history read on this channel, or you want pending state
inspectable as plain files.

## Why reactions polling (not interactive buttons)

Interactive buttons + slash commands need a public webhook Slack can POST to. That doesn't work in Dagster+ Serverless — containers are short-lived, no fixed URL. Reactions polling is pure outbound HTTPS to Slack's API and works everywhere Dagster runs. Trade-off: 30-60s approval-detection latency instead of instant. Fine for human-in-the-loop.

## What ships in one YAML

Two Dagster definitions from a single `SlackApprovalGateComponent` YAML block (target: human_approval_gate / run_request):

1. **`{asset_name}_posted` asset** — materialization posts the upstream asset's text to Slack and seeds the message with approve + reject emoji reactions (so voters see the buttons). Partitioned to match upstream.
2. **`{asset_name}_watcher` sensor** (default_status: RUNNING) — polls Slack every `poll_interval_seconds` for each still-open approval. Counts allowlisted reactions; on quorum, writes the standard JSON approval token file the existing `HumanApprovalGateComponent` reads (target: human_approval_gate), or fires a `RunRequest` directly (target: run_request).

## Slack bot setup

1. Create an app at <https://api.slack.com/apps> (from scratch)
2. Add scopes under **OAuth & Permissions**:
   - `channels:read` (`groups:read` for a private channel) — only when `slack_channel` is a name such as `#approvals`; with the channel's id it isn't needed
   - `chat:write` — post the approval message
   - `reactions:read` — poll for votes
   - `reactions:write` — seed the initial approve/reject emoji reactions
   - `channels:history` (public channels) and/or `groups:history` (private channels) — `correlation_mode: message_metadata` (the default) discovers pending approvals via `conversations.history`; not needed with `correlation_mode: sidecar_file`
3. Install to your workspace, copy the `xoxb-...` bot token
4. Invite the bot to the approval channel: `/invite @your-bot` in Slack
5. Export the token: `export SLACK_BOT_TOKEN=xoxb-...`

## Getting Slack user IDs

Right-click on a user in Slack → **View profile** → **⋮ More** → **Copy member ID**. Or via API: `slack_sdk.WebClient(token).users_lookupByEmail(email=...)`.

## Using with agentic_pipeline

`agentic_pipeline`'s own `approve` op (`mode: park`) writes a pending-review record at `<approval_dir>/pending/<key>.json` (fields include `summary`, `preview`, `fingerprint`, and `approve_by_writing`) and ends the run; a separately-generated `<asset>_approval_resume_sensor` later resumes it once a valid, correctly-fingerprinted decision token exists at `<approval_dir>/<key>.json`. A hand-written decision file (`{"approved": true, "approver": "..."}` with no `fingerprint`) is **not** honoured — by default (`reuse: until_changed`) the pipeline refuses it, since there's nothing binding it to what the reviewer was actually shown.

`target: agentic_pipeline` closes this loop without a separate `HumanApprovalGateComponent`:

```yaml
type: dagster_community_components.SlackApprovalGateComponent
attributes:
  asset_name: triage_gate
  target: agentic_pipeline
  approval_dir: /shared/approvals/triage    # the SAME approval_dir your approve step uses
  slack_channel: "#triage-approvals"
  approver_allowlist: [U1234ABCD]
  required_approvers: 1
```

This emits only `{asset_name}_pending_watcher` (no asset — there's no single upstream asset to post; the pipeline's own `approve` step is the source). Each tick:

1. Scans `<approval_dir>/pending/*.json` for records with no decision yet.
2. For a newly-seen record, posts the pipeline's own `summary` to Slack (same `message_template`/`{upstream_text}` placeholder as the other mode — `{upstream_text}` is the pending record's `summary`, falling back to its `preview`) and seeds the approve/reject reactions.
3. Once quorum is reached (or on timeout, per `on_timeout`), writes the decision by copying the pending record's `fingerprint` into the token — the same contract `agentic_pipeline`'s own `approve_pending()` reviewer-tooling helper uses — so the pipeline's resume sensor honours it.

`upstream_asset_key` is ignored in this mode. Partitioning / `kinds` / `group_name` / `tags` / `owners` / `backfill_policy` are also ignored — there's no asset for them to apply to.

## `target: run_request`

This is the way to ask for a yes about something an agent made: the agent is finished, nothing waits, and nothing is kept in a file.
A follow-up question in the thread is a new run of the same agent, which reads the thread first.

- A run that answers a Slack message in `slack_channel` asks in that message's thread, and what the yes starts (such as `slack_reply`)
  posts there too: the `slack/*` run tags go along by themselves.
- Each question is its own request, and each gate only listens to its own, so several can wait in one channel.
- `slack_reply` and `teams_reply` post the text that was approved, even when the asset holds a newer answer by then. Any other step reads
  the asset as it is at that moment.
- An empty upstream (a step that was skipped) asks nobody.


For when there's no separate gate component to hand a decision token to — just "post to Slack,
wait for a reaction, launch something":

```yaml
type: dagster_community_components.SlackApprovalGateComponent
attributes:
  asset_name: deploy_gate
  target: run_request
  upstream_asset_key: release_notes
  slack_channel: "#deploys"
  approver_allowlist: [U1234ALICE, U5678BOB]
  required_approvers: 1
  run_request_mode: asset_selection
  run_request_asset_selection: [deploy_to_prod]
```

`approval_dir` isn't needed (and can be left unset) — `target: run_request` requires
`correlation_mode: message_metadata` (the default) and writes no file at all, for either the
pending state or the decision. On quorum, the watcher fires a `dg.RunRequest` with:

- `run_key`: `{sensor_name}:{slack_channel}:{message_ts}` — Dagster's own run-key dedup (not a
  local file) is what stops a duplicate launch if the sensor processes the same resolved message
  twice.
- `run_request_mode: job` + `run_request_job_name`, or `run_request_mode: asset_selection`
  (default) + `run_request_asset_selection`.
- Tags (namespaced by `run_request_tag_prefix`, default `approval`): `approval/approved`
  (`"true"`/`"false"`), `approval/approver`, `approval/reason`, `approval/partition_key` — read
  these in the launched job/asset via `context.run.tags` to see who approved what and why.

Three options make it fit "one run per item" flows, such as an agent that proposes a fix for each ticket:

- `run_request_on_reject: false`: only an approval launches a run. A ❌ or a timeout is resolved without one.
- `run_request_forward_tags: [jira/issue_key, jira/url]`: copies those tags from the run that posted the
  approval onto the launched run, so the step that acts knows which item was approved
  (`prompt: "Run the approved fix for {tag.jira/issue_key}"` on an `anthropic_agent`).
- `approval_key_tag: jira/issue_key`: on an unpartitioned gate, keys each approval by that run tag
  (one Slack message per ticket) instead of `default`. Without it, a second run within
  `history_lookback_hours` reuses the first message instead of posting its own.

```yaml
  target: run_request
  run_request_asset_selection: [sre_action_agent]
  run_request_on_reject: false
  run_request_forward_tags: [jira/issue_key, jira/url, jira/summary]
  approval_key_tag: jira/issue_key
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Base name. Emits `{asset_name}_posted` asset + `{asset_name}_watcher` sensor (target: human_approval_gate / run_request), or `{asset_name}_pending_watcher` sensor only (target: agentic_pipeline). |
| `slack_channel` | `str` | Channel to post to (either `C123ABC456` id or `#channel-name`). |
| `approver_allowlist` | `List[str]` | Slack user IDs (`U123...`) allowed to vote. Reactions from anyone else are ignored. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `bucket_resource_key` | `str` | — | Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when `approval_dir` is a bucket of that kind. Default: the machine's own sign-in. |
| `poll_interval_seconds` | `int` | `30` | Sensor cadence — how often to poll Slack for new reactions. 30s default; lower for demos, higher (60-120s) at scale to stay under Slack rate limits. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group. |
| `kinds` | `List[str]` | — | Asset kinds. Default: ['human', 'approval', 'slack']. |
| `owners` | `List[str]` | — | Asset owners. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Extra tags. |
| `description` | `str` | — | Asset description. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' sends ONE approval request covering the whole backfill range (the range's partition keys are joined into a single request/sidecar-state key, so one approv… _(full docs in schema.json + component README)_ |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | — |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | — |
| `partition_values` | `Any` | — | — |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | — |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `target` | `Literal['human_approval_gate', 'agentic_pipeline', 'run_req…` | `"human_approval_gate"` | 'human_approval_gate' (default): post `upstream_asset_key`'s text, write a bare decision token for a separately-configured `HumanApprovalGateComponent` to consume -- unchanged from this component's original behavior. 'ag… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | target: human_approval_gate / run_request only (required there, ignored for target: agentic_pipeline). Upstream asset whose text is posted to Slack for approval. String (not AssetKey object); multi-part keys use slash notation. |
| `approval_dir` | `str` | — | Required for target: human_approval_gate / agentic_pipeline; unused (and may be left unset) for target: run_request, which writes no file at all. target: human_approval_gate -- when quorum is reached, writes `<safe_parti… _(full docs in schema.json + component README)_ |
| `resource_key` | `str` | — | Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var. |
| `slack_bot_token_env_var` | `str` | `"SLACK_BOT_TOKEN"` | Env var holding the bot's `xoxb-...` token. Bot needs the `chat:write` + `reactions:read` + `reactions:write` scopes. |
| `approve_emoji` | `str` | `"white_check_mark"` | Emoji name (no colons) approvers react with. Default `white_check_mark` (✅). |
| `reject_emoji` | `str` | `"x"` | Emoji name (no colons) for explicit rejection. Default `x` (❌). |
| `ping_users_on_post` | `List[str]` | — | Optional Slack user IDs (`U123...`) to @-mention in the initial post so they get a notification. |
| `message_template` | `str` | — | Optional custom message template. Placeholders: `{upstream_text}` (full upstream text, truncated to 2000 chars), `{approve_emoji}`, `{reject_emoji}`, `{required_approvers}`, `{n_allowlisted}`, `{partition_key}`. Default… _(full docs in schema.json + component README)_ |
| `required_approvers` | `int` | `1` | How many allowlisted approvers must react with `approve_emoji` before the token is written. |
| `timeout_hours` | `float` | — | Optional. If quorum isn't reached within this many hours, applies `on_timeout` policy. |
| `on_timeout` | `str` | `"escalate"` | `escalate` (default — ping escalate_slack_user, keep waiting) \| `reject` (write approved=false token) \| `approve` (write approved=true — use with caution). |
| `escalate_slack_user` | `str` | — | Slack user ID pinged when timeout escalates. Only used when `on_timeout: escalate`. |
| `correlation_mode` | `Literal['message_metadata', 'sidecar_file']` | `"message_metadata"` | 'message_metadata' (default): no per-pending-approval file at all. The approval's own config (required_approvers, approver_allowlist, timeout_hours, ...) rides inside the Slack message itself as hidden metadata (chat.pos… _(full docs in schema.json + component README)_ |
| `history_lookback_hours` | `float` | `168.0` | correlation_mode='message_metadata' only: how far back (hours) the watcher scans channel history for still-open approval messages, bounding the conversations.history call so a busy channel doesn't force a full-history sc… _(full docs in schema.json + component README)_ |
| `run_request_mode` | `Literal['job', 'asset_selection']` | `"asset_selection"` | target: run_request only. 'job': launch run_request_job_name. 'asset_selection': materialize run_request_asset_selection. |
| `run_request_job_name` | `str` | — | target: run_request + run_request_mode='job' (required then). Job name to launch on quorum. |
| `run_request_asset_selection` | `List[str]` | — | target: run_request + run_request_mode='asset_selection' (required then). Asset keys to materialize on quorum. |
| `run_request_run_config` | `Dict[str, Any]` | — | target: run_request only. Optional run config passed through to the launched RunRequest. |
| `run_request_tag_prefix` | `str` | `"approval"` | target: run_request only. Tag namespace on the launched run: '{prefix}/approved' ('true'/'false'), '{prefix}/approver', '{prefix}/reason', '{prefix}/partition_key'. |
| `run_request_on_reject` | `bool` | `true` | target: run_request only. True (default): a rejection (reject quorum, or a timeout with on_timeout: reject) also launches the run, tagged '{prefix}/approved: false', so the launched step must check that tag. False: only… _(full docs in schema.json + component README)_ |
| `run_request_forward_tags` | `List[str]` | — | target: run_request only. Run tags copied from the run that posted the approval onto the run the decision launches, e.g. ['jira/issue_key', 'jira/url'] so the step that acts knows which ticket was approved ({tag.jira/iss… _(full docs in schema.json + component README)_ |
| `approval_key_tag` | `str` | — | Unpartitioned gates only. A run tag whose value keys the approval (one Slack message per value) instead of the partition key, e.g. 'jira/issue_key' when each run handles one ticket. Without it an unpartitioned gate keys… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | — |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## Token shape (written on quorum)

Compatible with `HumanApprovalGateComponent`'s reader:

```json
{
  "approved": true,
  "approver": "U1234ALICE,U5678BOB",
  "reason": "Slack quorum reached: 2/2 approved",
  "timestamp": "2026-08-19T14:32:16Z",
  "source": "slack_approval_gate",
  "slack_message_ts": "1734567890.123456"
}
```

## Composed with HumanApprovalGateComponent

The full HITL pattern is two YAMLs:

```yaml
# 1. Slack-driven approval — posts + polls + writes token
type: dagster_community_components.SlackApprovalGateComponent
attributes:
  asset_name: report_approval_slack
  upstream_asset_key: mir_report
  approval_dir: /tmp/approvals
  slack_channel: "#dagster-approvals"
  required_approvers: 2
  approver_allowlist: [U1234ALICE, U5678BOB, U9012CAROL]
  partition_type: dynamic
  dynamic_partition_name: mir_investigations

# 2. Existing gate — consumes the token, blocks downstream via asset check
type: dagster_community_components.HumanApprovalGateComponent
attributes:
  asset_name: report_approval
  upstream_asset_key: mir_report
  approval_dir: /tmp/approvals             # SAME DIR
  partition_type: dynamic                  # SAME PARTITIONS
  dynamic_partition_name: mir_investigations
```

## Rate-limit considerations

Slack's `reactions.get` is Tier 3 (~50 req/min); `conversations.history` (used every tick under
`correlation_mode: message_metadata` to discover pending approvals) is also Tier 3. At 30s cadence
per partition:
- ≤50 pending partitions → fine (100 polls/min = 2 polls/partition/min)
- Approaching 100 → bump `poll_interval_seconds` to 60-120
- Sensor is per-instance (one bot). If you have many gates in one deployment sharing a bot, raise the interval.
- A busier channel benefits from a tighter `history_lookback_hours` (default 7 days) to bound how
  much history `conversations.history` has to page through each tick.

## What this does NOT do

- **Instant approval UX.** Reactions polling is 30-60s. If you need instant, use Socket Mode (requires Hybrid deploy with a long-running agent) — future component.
- **Threaded discussion feedback.** Approvers can discuss in the same thread but the discussion doesn't flow back to Dagster. The `reason` field just gets `<Slack-quorum>`.
- **Revise-and-retry on rejection.** Rejection is terminal — the gate's asset check fails ERROR and downstream stays blocked. See `rejection_feedback_loop` for the revise pattern.

## Cloud storage — `approval_dir` accepts URIs, not just local paths

Only relevant for `target: human_approval_gate` / `agentic_pipeline` (the decision-token file;
`target: run_request` writes no file at all) and `correlation_mode: sidecar_file` (the
pending-state file). Dagster+ Serverless containers don't share a local filesystem across runs or
code locations, so a production deploy of either needs cloud object storage. `approval_dir`
accepts:

| Shape | Example | Requires |
|---|---|---|
| Local path | `/tmp/approvals` | nothing (pathlib fast-path) |
| S3 | `s3://my-bucket/approvals` | `pip install fsspec s3fs` |
| GCS | `gs://my-bucket/approvals` | `pip install fsspec gcsfs` |
| Azure ADLS | `abfs://container@account.dfs.core.windows.net/approvals` | `pip install fsspec adlfs` |

Auth follows the driver's default credential chain (AWS env vars /
instance profile, GCP service account key, Azure SP creds). No YAML
changes — just swap the `approval_dir` value.

## Walkthrough demo

For a live end-to-end demo showing `target: agentic_pipeline` approving a `durable_openai_agent`
human-in-the-loop tool call — with zero changes to this component, proving its pending-record
contract is shared, not special-cased — see
[`durable_openai_agent_hitl.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/durable_openai_agent_hitl.md).
