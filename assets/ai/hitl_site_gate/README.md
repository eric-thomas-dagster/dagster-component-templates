# HITL Site Gate

Human-in-the-loop requests answered on a **review web site** instead of in Slack or Teams threads or by dropping a
file. Reviewers sign in, see one queue of everything pipelines are waiting on, and approve, reject, answer or edit each
request, with an audit trail of who decided what and when.

The site is [`static_site`](../../sinks/static_site/README.md) with `site_type: hitl`, published to Vercel by
[`static_site_publish`](../../sinks/static_site_publish/README.md) with `vercel_signin` (company Google sign-in, or any
OpenID Connect provider). This component is the Dagster side: it files requests where the site reads them and writes
each decision back as **the same approval token** the Slack, Teams and file channels write. A pipeline doesn't care
which channel answered.

```
weekly_report ──> report_review_posted ──> hitl_requests (Postgres) ──> review site: approve / reject / answer / edit
                  (files the request)                                    votes go to hitl_events (the audit trail)
report_gate <── {approval_dir}/{key}.json <── report_review_watcher (polls the store, writes the token)
   └──> downstream runs, with the reviewer's edit if there was one
```

## How HITL works in the registry (and where this fits)

Every channel ends in the same file in `approval_dir`:

| Channel | Pending request lives in | How the answer gets back |
|---|---|---|
| Drop a file | nothing (the gate's `approval_pending` check) | someone writes `{approval_dir}/{key}.json` |
| `slack_approval_gate` | the Slack message (hidden metadata) | its watcher counts reactions, writes the token |
| `teams_approval_gate` | the Teams message | its watcher reads replies/reactions, writes the token |
| **`hitl_site_gate`** | a row in `hitl_requests` (Postgres) | **its watcher reads the site's decision, writes the token** |
| `agentic_pipeline` / `durable_openai_agent` | `{approval_dir}/pending/{key}.json` | any of the above writes `{key}.json` with the record's fingerprint |

The token for `human_approval_gate` is `{"approved", "approver", "reason", "timestamp"}`; this component adds
`source: hitl_site_gate`, `request_id`, `votes`, and, when the reviewer gave them, `answer` and `edited_output`.
`HumanApprovalGateComponent` passes `edited_output` downstream in place of the upstream value (text as text, JSON
parsed for a dict/list upstream) and puts `answer` in its materialization metadata.

Why a database in the middle: the site runs as Vercel functions, which can't reach `approval_dir` (a local folder or a
bucket on the Dagster side), and Dagster+ Serverless can't take a webhook. Like the Slack and Teams watchers, this one
polls its channel and writes the token itself.

## Two modes

- **`target: human_approval_gate`** (default). Emits `{asset_name}_posted` (reads `upstream_asset_key`, files the
  request: title, question, the upstream content as context, choices, answer box, edit box, deadline, approvers) and
  `{asset_name}_watcher`. Pair it with a `HumanApprovalGateComponent` on the same `upstream_asset_key` and
  `approval_dir`. Set `rerun_asset_key` to the gate so the watcher re-runs it (same partition) the moment a token is
  written; otherwise use a `filesystem_monitor` sensor or re-materialize by hand.
- **`target: agentic_pipeline`**. Emits only the watcher. It files every `{approval_dir}/pending/*.json` record that
  `agentic_pipeline`'s `approve` op or `durable_openai_agent` writes (summary as the question, preview as the context,
  `expires_at` as the deadline) and answers it the way their own `approve_pending()` does: the token carries the
  record's `fingerprint`, so a decision binds to exactly what the reviewer saw. If the record changes before the
  decision is written, the decision is marked **stale** and the new version is asked again. If the pipeline resolves
  or expires the record itself, the request is **withdrawn** from the queue.

## What the watcher does each tick

1. (agentic) files new pending records, refreshes changed ones.
2. Writes a token for every request the site has decided and Dagster hasn't applied yet, then records `applied` in
   the audit trail and (with `rerun_asset_key`) re-runs the gate.
3. Applies `on_timeout` (`reject` / `approve`) to requests past `timeout_hours`; `pending` keeps waiting.
4. Notices tokens written by another channel (Slack, Teams, a file) and marks the request *answered in another
   channel* with who decided, so the queue stays clean. Whatever answers first wins.

**No shared disk (Dagster+ Serverless without a bucket)?** Sensors and runs run in different containers there, so a
token the watcher writes to a local folder never reaches the gate. Set `deliver: run`: the watcher launches one run
of `{asset_name}_decision` and the gate (`rerun_asset_key`) for that partition, and `{asset_name}_decision` writes
the token inside the run, just before the gate reads it. Give the gate `deps: [{asset_name}_decision]` so it runs
second. The run key is the request and its decision time, so each decision launches once.

```yaml
# hitl_site_gate                                   # human_approval_gate
deliver: run                                       deps: [report_review_decision]
rerun_asset_key: report_gate                       approval_dir: /tmp/approvals/report
approval_dir: /tmp/approvals/report
```

A re-materialized request that is still pending gets its content refreshed; once a decision is applied and the token
is deleted (to ask again), the next materialization reopens it, with earlier votes kept in the audit trail.

## Who may answer

- Only someone signed in on the site can vote (`vercel_signin`'s session cookie; there is no anonymous voting).
- The site's `hitl.reviewers` and the request's `approvers` (emails or `@domain`, empty = anyone) must both allow them.
- One vote per person. `required_approvers` approvals approve; as many rejections reject (the Slack/Teams rule).
- A request with `choices` needs a choice to approve; `answer_mode: required` needs an answer; edits only when
  `allow_edit: true`.

## Example

A daily report waits for sign-off on the site, then a gate passes it (or the reviewer's edit) downstream. Full YAML,
including the site and its publish step, in [example.yaml](example.yaml):

```yaml
type: dagster_community_components.HitlSiteGateComponent
attributes:
  asset_name: report_review
  upstream_asset_key: weekly_report
  approval_dir: s3://acme-dagster/approvals/weekly_report
  db_url_env_var: HITL_DATABASE_URL
  question: "Revenue numbers for {partition_key} are below. OK to send to the exec list?"
  choices: ["send|Send now", "monday|Hold until Monday"]
  allow_edit: true
  approvers: ["@acme.com"]
  timeout_hours: 24
  rerun_asset_key: report_gate
  partition_type: daily
  partition_start: "2026-12-01"
```

For an agent's tool calls instead:

```yaml
type: dagster_community_components.HitlSiteGateComponent
attributes:
  asset_name: refunds_review
  target: agentic_pipeline
  approval_dir: s3://acme-dagster/approvals/refunds     # the approve step's approval_dir
  answer_mode: optional
  approvers: [finance-lead@acme.com, cfo@acme.com]
```

## Setup

1. A Postgres database both sides can reach (e.g. Neon). Put its URL in `HITL_DATABASE_URL` in the Dagster deployment
   and on the Vercel project (`static_site_publish` `vercel_env: {HITL_DATABASE_URL: HITL_DATABASE_URL}`). The two
   tables (`hitl_requests`, `hitl_events`) are created on first use by either side.
2. An OAuth client for the sign-in with the redirect URI `https://<project>.vercel.app/api/auth/callback`, and
   `SIGNIN_CLIENT_ID`, `SIGNIN_CLIENT_SECRET`, `SIGNIN_SESSION_SECRET` in the deployment (see `static_site_publish`).
3. This component, the gate, the site and its publish step (see [example.yaml](example.yaml)).

## Fields

| Field | Default | What it does |
|---|---|---|
| `asset_name` | required | Base name: `{asset_name}_posted`, `{asset_name}_watcher`; request ids are `{asset_name}:{key}`. |
| `target` | `human_approval_gate` | Or `agentic_pipeline` (see above). |
| `upstream_asset_key` | — | target human_approval_gate: the asset reviewers read. |
| `approval_dir` | required | Where tokens go: the gate's or pipeline's `approval_dir` (local, `s3://`, `gs://`, `abfs://`). |
| `db_url_env_var` | `HITL_DATABASE_URL` | Env var with the Postgres URL the site also uses (name only). |
| `requests_table` / `events_table` | `hitl_requests` / `hitl_events` | Table names; the same on the site. |
| `title`, `question` | — | Shown on the site; `{partition_key}` and `{asset}` are filled in. |
| `choices` | — | Answer buttons, `value` or `value\|Label`; the value lands in the token as `answer`. |
| `answer_mode` | `none` | A free-text answer: `none`, `optional`, `required`. |
| `allow_edit` | `false` | Reviewers may edit the content; lands as `edited_output`, which the gate passes downstream. |
| `required_approvers` | `1` | Approvals needed (and rejections that reject). |
| `approvers` | anyone signed in | Emails or `@domain` who may vote on these requests. |
| `timeout_hours`, `on_timeout` | —, `reject` | Deadline, then `reject`, `approve` or `pending` (keep waiting). |
| `rerun_asset_key` | — | The gate to re-run once a token is written; a list re-runs the gate and assets after it in one run. |
| `deliver` | `sensor` | `run`: write the token inside a run of `{asset_name}_decision` + the gate (see below). |
| `run_url_base` | — | Links each request to the run that filed it. |
| `site_url` | — | Put in the posted asset's metadata and logs. |
| `context_max_chars` | `20000` | Most characters of upstream content stored. |
| `poll_interval_seconds` | `30` | Watcher interval. |
| `partition_*`, `dynamic_partition_name`, `partition_dimensions` | — | The same partitions as the gate. |
| `group_name`, `description`, `owners`, `kinds`, `tags` | — | Asset metadata. |

## Requirements

`sqlalchemy`, and `psycopg2-binary` or `psycopg` (v3; used when psycopg2 isn't installed); `fsspec` plus a driver when `approval_dir` is a cloud URI.

## A connection for the bucket

`bucket_resource_key`: name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when `approval_dir` is a bucket of that kind. Default: the machine's own sign-in.
