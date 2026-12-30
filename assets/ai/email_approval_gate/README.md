# `EmailApprovalGateComponent`

Email-native HITL approval gate. Sends the outbound approval-request email via SMTP; polls a shared mailbox via IMAP for replies matching approve/reject keywords from allowlisted approvers; writes the standard JSON approval token on quorum. Composes with [`HumanApprovalGateComponent`](../human_approval_gate) via a shared `approval_dir` — email side handles posting + reply polling + quorum; the existing gate consumes the resulting token unchanged.

## Why IMAP polling (not SES-inbound / webhook)

Interactive email delivery notifications (SES inbound → S3 → Lambda, Postmark/SendGrid inbound parse) require **public HTTPS endpoints** and provider-specific setup — a bad fit for Dagster+ Serverless where containers are ephemeral. IMAP polling works against any mailbox (Gmail, Office 365, Zoho, self-hosted Postfix) with just credentials, and is **completely outbound-plus-poll** — no incoming webhooks.

Trade-off: 30-60s approval-detection latency vs. instant push. Fine for humans.

## Reply detection

For each posted-but-unresolved partition, the sensor scans the IMAP mailbox for messages whose `In-Reply-To` or `References` header matches the outbound `Message-ID`. On match, it classifies the reply as approve / reject by:

1. **Subject tagged**: `[APPROVE ...]` or `[REJECT ...]` at the start (case-insensitive).
2. **Body first line**: `APPROVE` or `REJECT` as the first non-blank, non-quoted line.

Approvers can reply "APPROVE — LGTM" in the body OR use a subject-tagged reply from mobile without opening the thread. Both work.

## Emits

1. **`{asset_name}_posted` asset** (partitioned). Materialization sends the outbound email(s) via SMTP, stores `message_id + subject + sent_at` in a sidecar file. Idempotent on re-materialize (checks sidecar first, doesn't resend).
2. **`{asset_name}_watcher` sensor** (default_status: RUNNING). Polls IMAP every `poll_interval_seconds`, counts approve/reject replies from `approver_allowlist`, writes the JSON approval token when quorum lands.

## Storage backend

Same fsspec-based abstraction as the other approval gates. `approval_dir` accepts local paths OR cloud URIs (`s3://`, `gs://`, `abfs://`). On Dagster+ Serverless, use cloud URIs.

## Common provider recipes

### Gmail (personal or Google Workspace)

- SMTP: `smtp.gmail.com` port 587 (`smtp_use_tls: true`)
- IMAP: `imap.gmail.com` port 993 (`imap_use_ssl: true`)
- Auth: **App Password** required (Account → Security → App passwords). Regular password won't work with 2FA-enabled accounts.
- Same App Password works for both SMTP + IMAP → point `smtp_username_env_var` + `imap_username_env_var` at the same env var, ditto for the password.

### Office 365 / Outlook.com

- SMTP: `smtp-mail.outlook.com` port 587 (TLS)
- IMAP: `outlook.office365.com` port 993 (SSL)
- Personal outlook.com accounts: App Passwords still work with `auth_mode: basic`.
- Enterprise tenants with Basic Auth disabled: use `auth_mode: oauth2` (see below) — no workaround needed anymore.

### Office 365 / Exchange Online with Basic Auth disabled — `auth_mode: oauth2`

Microsoft has been deprecating Basic Auth for Exchange Online; a tenant with it disabled can't log into IMAP/SMTP with a literal username+password at all. `auth_mode: oauth2` authenticates both protocols via **SASL XOAUTH2** — a delegated Azure AD access token presented as the login credential — instead of switching this component over to the Microsoft Graph REST API. This keeps the existing IMAP/SMTP connection (and this component's own reply-correlation logic — `In-Reply-To`/`References` header search) completely unchanged; only the login mechanism changes.

**Why not rewrite around Graph's mail API instead?** Graph's message list/`$filter` semantics for matching an arbitrary reply to its parent message aren't confirmed equivalent to IMAP's header search, so that would be a far larger, riskier rewrite for uncertain benefit — XOAUTH2-over-IMAP/SMTP is Microsoft's own supported, non-deprecated modern-auth path for exactly this situation (confirmed against Microsoft's "Authenticate an IMAP, POP or SMTP connection using OAuth" documentation).

Setup:

1. Register an app at [portal.azure.com](https://portal.azure.com) → Entra ID → App registrations → New.
2. Grant it these **delegated** API permissions under the **Office 365 Exchange Online** API (not Microsoft Graph — Graph's `Mail.Read`/`Mail.Send` scopes do NOT authorize a direct IMAP/SMTP connection):
   - `IMAP.AccessAsUser.All`
   - `SMTP.Send`
   - `offline_access` (for a refresh token)
3. Create a client secret for the app.
4. Run a one-time interactive OAuth consent (e.g. MSAL's device-code flow) signed in as the dedicated mailbox account, to capture the first refresh token.
5. Export the 4 env vars (or your own configured names): tenant id, client id, client secret, refresh token.

```yaml
auth_mode: oauth2
oauth_tenant_id_env_var: EMAIL_OAUTH_TENANT_ID
oauth_client_id_env_var: EMAIL_OAUTH_CLIENT_ID
oauth_client_secret_env_var: EMAIL_OAUTH_CLIENT_SECRET
oauth_refresh_token_env_var: EMAIL_OAUTH_REFRESH_TOKEN
# smtp_password_env_var / imap_password_env_var are not needed (and ignored) in this mode.
```

Azure AD can rotate the refresh token on any use; the rotated value is persisted to `<approval_dir>/.email_oauth_state.json` and preferred over the env var's seed value from then on — same mechanism `teams_run_request_sensor` uses for its own Teams OAuth2 token. With `oauth_state_key` it is kept in Dagster's own storage instead (see "Staying signed in").

### Zoho

- SMTP: `smtp.zoho.com` port 465 (SSL — set `smtp_use_tls: false` since 465 is SSL-from-connect, not STARTTLS)
- IMAP: `imap.zoho.com` port 993

### Self-hosted Postfix + Dovecot

- Standard IMAPS 993 / SMTP 587 STARTTLS. Works out of the box.

## Staying signed in

With `auth_mode: oauth2`, the sign-in is a Microsoft refresh token. It lasts 90 days, and each renewal comes with a new one. Set `oauth_state_key` and the newest one is kept in Dagster's own storage:

```yaml
  oauth_state_key: approval_mail
```

- The refresh token you set up is only the starting point. If you ever sign in again, change it there and it is used by itself.
- Use one name per sign-in, the same in every step that shares it. Runs that need a new token at the same moment take turns.
- Mail needs a name of its own: a Teams sign-in is for another service, even with the same app.
- `approval_dir` no longer holds the token. One already kept there is taken over.
- It works on Dagster+ and on a local Dagster with `DAGSTER_HOME` set. Self-hosted runs on several machines need
  `defs_state_storage` in `dagster.yaml` to point at shared storage. Where there is none, the log says so and the newest token
  lasts only until the process ends.
- Each deployment has its own storage, so your computer, a branch deployment and production each need their own sign-in.
- What is kept opens the account, like the refresh token itself.

If nothing may run for 90 days, renew it on a schedule with [`McpTokenRefresherComponent`](../../../assets/ai/mcp_token_refresher/README.md) and `state_key: approval_mail`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Base name. Emits `{asset_name}_posted` asset + `{asset_name}_watcher` sensor. |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset whose text is emailed for approval. String (not AssetKey object); multi-part keys use slash notation. |
| `approval_dir` | `str` | Where to write the standard JSON approval token on quorum, and where the outbound message sidecar lives. Plain path or fsspec URI. |
| `smtp_server` | `str` | SMTP host, e.g. `smtp.gmail.com`. |
| `smtp_username_env_var` | `str` | Env var holding the SMTP username (usually the from-email). Required in both auth_mode values. |
| `from_email` | `str` | `From:` address on the outbound approval request. |
| `to_emails` | `List[str]` | Recipient emails. Everyone here gets the request. |
| `imap_server` | `str` | IMAP host, e.g. `imap.gmail.com`. |
| `imap_username_env_var` | `str` | Env var holding the IMAP username (often same as SMTP username). Required in both auth_mode values. |
| `approver_allowlist` | `List[str]` | Email addresses allowed to vote. Replies from anyone else are ignored. Sender email is extracted from the `From:` header (case-insensitive). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `bucket_resource_key` | `str` | — | Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when `approval_dir` is a bucket of that kind. Default: the machine's own sign-in. |
| `poll_interval_seconds` | `int` | `60` | Sensor cadence — how often to poll IMAP for new replies. 60s default; lower for demos, higher for shared corporate mailboxes with rate limits. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group. |
| `kinds` | `List[str]` | — | Asset kinds. Default: ['human', 'approval', 'email']. |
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

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `smtp_port` | `int` | `587` | SMTP port. 587=TLS, 465=SSL. |
| `smtp_use_tls` | `bool` | `true` | Use STARTTLS after connect. |
| `smtp_password_env_var` | `str` | — | auth_mode='basic' only -- env var holding the SMTP password (app password for Gmail; account password elsewhere). |
| `cc_emails` | `List[str]` | — | Optional CC list (typically escalation contacts or auditors). |
| `subject_template` | `str` | — | Outbound Subject template. Placeholders: `{partition_key}`. Default: `[Dagster] Approval needed: {partition_key}`. |
| `body_template` | `str` | — | Outbound plain-text body template. Placeholders: `{upstream_text}` (truncated to 4000 chars), `{approve_keyword}`, `{reject_keyword}`, `{required_approvers}`, `{n_allowlisted}`, `{partition_key}`. Default explains how to reply. |
| `imap_port` | `int` | `993` | IMAP port (993=SSL, 143=cleartext). |
| `imap_use_ssl` | `bool` | `true` | Use IMAPS (SSL/TLS from connect). |
| `imap_password_env_var` | `str` | — | auth_mode='basic' only -- env var holding the IMAP password (often same as SMTP password). |
| `imap_mailbox` | `str` | `"INBOX"` | Mailbox to poll (folder name). Default `INBOX`. |
| `auth_mode` | `Literal['basic', 'oauth2']` | `"basic"` | 'basic' (default): SMTP/IMAP login with smtp_password_env_var/imap_password_env_var (app password or account password). 'oauth2': Exchange Online / Office 365 modern auth -- authenticates both SMTP and IMAP via SASL XOAU… _(full docs in schema.json + component README)_ |
| `oauth_tenant_id_env_var` | `str` | — | auth_mode='oauth2' only -- env var holding the Azure AD tenant id. |
| `oauth_client_id_env_var` | `str` | — | auth_mode='oauth2' only -- env var holding the Azure AD app registration's client id. |
| `oauth_client_secret_env_var` | `str` | — | auth_mode='oauth2' only -- env var holding the Azure AD app registration's client secret. |
| `oauth_refresh_token_env_var` | `str` | — | auth_mode='oauth2' only -- env var holding the INITIAL refresh token, captured via a one-time interactive consent (e.g. MSAL device-code flow) as the dedicated mailbox account. Azure AD can rotate the refresh token on an… _(full docs in schema.json + component README)_ |
| `oauth_state_key` | `str` | — | auth_mode='oauth2' only -- optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a ne… _(full docs in schema.json + component README)_ |
| `approve_keyword` | `str` | `"APPROVE"` | Case-insensitive. Match in subject (`[APPROVE ...]`) or first body line. Ignored when `response_options` is set. |
| `reject_keyword` | `str` | `"REJECT"` | Case-insensitive. Match in subject (`[REJECT ...]`) or first body line. Ignored when `response_options` is set. |
| `response_options` | `List[str]` | — | Optional branch-selection mode (a person picks which branch runs next): instead of a binary approve/reject, the responder picks ONE of these named options (>= 2 required) -- same matching convention as approve/reject (su… _(full docs in schema.json + component README)_ |
| `required_approvers` | `int` | `1` | How many allowlisted approvers must reply approve before the token is written. |
| `timeout_hours` | `float` | — | Optional. If quorum isn't reached within this many hours, applies `on_timeout` policy. |
| `on_timeout` | `str` | `"escalate"` | `escalate` (default — CC escalation contact on a follow-up email, keep waiting) \| `reject` (auto-reject) \| `approve` (auto-approve — use with caution). |
| `escalate_email` | `str` | — | Email address CC'd on the escalation follow-up. Only used when `on_timeout: escalate`. |
| `dynamic_partition_name` | `str` | — | — |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.EmailApprovalGateComponent
attributes:
  asset_name: prod_deploy_approval
  upstream_asset_key: candidate_deploy_manifest
  approval_dir: "s3://my-org-approvals/prod-deploys/"

  # SMTP (outbound)
  smtp_server: smtp.gmail.com
  smtp_port: 587
  smtp_use_tls: true
  smtp_username_env_var: SMTP_USER
  smtp_password_env_var: SMTP_PASS
  from_email: dagster-approvals@example.com
  to_emails:
    - alice@example.com
    - bob@example.com
    - carol@example.com

  # IMAP (inbound polling — same account works if it's a shared mailbox)
  imap_server: imap.gmail.com
  imap_port: 993
  imap_use_ssl: true
  imap_username_env_var: SMTP_USER
  imap_password_env_var: SMTP_PASS

  required_approvers: 2
  approver_allowlist: [alice@example.com, bob@example.com, carol@example.com]
  timeout_hours: 24
  on_timeout: escalate
  escalate_email: platform-oncall@example.com

  partition_type: static
  partition_values: "us-east, eu-west, apac"
```

Approvers reply "APPROVE — deploy looks good" (or subject-tag `[APPROVE us-east]`) — the sensor picks it up on next tick and writes the token.

## Composes with

- **`human_approval_gate`** — downstream gate that consumes the JSON approval token this sensor writes. Point both at the same `approval_dir`.
- **`slack_approval_gate` / `teams_approval_gate` / `multi_approver_gate`** — sibling approval mechanisms. Use ONE per partition (they all write to `<safe_partition_key>.json`).

## What doesn't work in v1

- **HTML email replies** — v1 extracts plain-text body only; HTML-only replies get their tags stripped and the body scanned as text. Usually fine; occasionally an HTML-only "Approved!" click on a rich-text reply might not classify.
- **Message threading without `In-Reply-To`** — some old mail clients don't set `In-Reply-To` on replies. The sensor searches both `In-Reply-To` and `References` headers; if neither is set, the reply won't match. Ask approvers to use "Reply" not "New message with subject".
