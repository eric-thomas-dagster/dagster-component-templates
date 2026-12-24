# ZendeskTicketUpdateComponent

Writes back to Zendesk tickets from the rows of an upstream DataFrame asset: one ticket update per row (`PUT /api/v2/tickets/{id}.json`). Put it after an agent or rules step that triages tickets or drafts replies, so that step can actually reply, add an internal note, change status or priority, retag, reassign or fill custom fields.

| Column (set by field) | Default column name | Meaning |
|---|---|---|
| `ticket_id_column` | `ticket_id` | The Zendesk ticket id to update (required) |
| `comment_column` | `comment` | Comment body. Blank adds no comment |
| `public_column` | `public` | `true` / `public` = public reply; `false` / `internal` = internal note. Blank uses `default_public` |
| `status_column` | `status` | `new`, `open`, `pending`, `hold`, `solved` or `closed` |
| `priority_column` | `priority` | `low`, `normal`, `high` or `urgent` |
| `add_tags_column` | `add_tags` | Tags to add: a list or a comma/space-separated string |
| `remove_tags_column` | `remove_tags` | Tags to remove: same shapes |
| `assignee_id_column` | `assignee_id` | Zendesk user id to assign the ticket to |
| `custom_fields_column` | `custom_fields` | `{field_id: value}`, `[{"id": ..., "value": ...}]`, or the same as a JSON string |
| `idempotency_key_column` | `idempotency_key` | Your own per-row idempotency key (otherwise derived, see below) |

Only the ticket id column must exist. Every other column is read when the upstream DataFrame has it under the default name; a column name you set explicitly must exist, or the run fails before any update. Blank cells leave that part of the ticket unchanged, and a row with nothing to change is skipped (`skipped_no_changes`) without an API call.

## Output

A DataFrame with one row per input row:

| Column | Meaning |
|---|---|
| `row_index` | Index of the input row |
| `ticket_id` | The ticket updated |
| `action` | The changes requested, e.g. `public_reply; status=solved; add_tags=vip` (`none` if nothing to change) |
| `status` | `updated`, `skipped_no_changes`, `skipped_already_applied`, `dry_run` or `error` |
| `comment_public` | `True` for a public reply, `False` for an internal note, empty without a comment |
| `ticket_status` | The ticket's Zendesk status after the update |
| `idempotency_key` | The row's key (from the column or derived) |
| `marker_tag` | The `dagster-update-<hash>` tag added to the ticket |
| `error` | Error message for `error` rows |

The materialization's metadata carries `updated`, `skipped`, `errors`, `rows_total`, `public_replies`, `internal_notes`, `dry_run` and `status_counts`.

## Safety

- **Internal notes by default.** A comment is public only when its `public` cell says so, or when you set `default_public: true`.
- **Never posting twice.** Each row has an idempotency key: the `idempotency_key_column` value, or a hash of the ticket id and the full change set. With `record_idempotency_tag` (default on) the update also adds the tag `dagster-update-<hash of the key>` to the ticket, and before updating, the ticket is read and the row skipped (`skipped_already_applied`) if it already carries that tag. Retries and re-runs therefore don't post the same reply again. A row repeating a key handled earlier in the same run is skipped without an API call. Use your own key column when a reworded draft for the same ticket should still count as the same reply, or when the same text should legitimately be posted twice. Turn `record_idempotency_tag` off to apply every row unconditionally (no extra read, no marker tags).
- **Dry run.** `dry_run: true` validates and logs every row, including the full update body, and makes no Zendesk API calls; no credentials are needed. Check a dry run's output before turning it off.
- **Rate limits.** An HTTP 429 is retried after the `Retry-After` delay, up to `max_retries` times per request.

## Errors

A row that fails (a Zendesk error such as a missing or closed ticket, a blank or non-numeric ticket id, an unknown status or priority, malformed custom fields) gets `status: error` with the message in `error`, and the remaining rows are still processed:

- `fail_on_error: true` (default): once every row has been tried, the run fails, listing the first errors. Updates already applied are safe to retry because of the marker tag.
- `fail_on_error: false`: the run succeeds and the error rows stay in the output for downstream handling.

Missing credentials or a missing explicitly named column fail the run before any update.

## Auth

Zendesk API token auth, the same convention as `zendesk_ticket_sensor` and `zendesk_resource`: the agent email (`email`, or the env var named by `email_env_var`, default `ZENDESK_EMAIL`) and an API token in the env var named by `api_token_env_var` (default `ZENDESK_API_TOKEN`). The subdomain comes from `subdomain` or the env var named by `subdomain_env_var` (default `ZENDESK_SUBDOMAIN`). All are read at run time only. Comments are authored by that agent, who needs permission to edit the tickets.

## Example

```yaml
type: dagster_community_components.ZendeskTicketUpdateComponent
attributes:
  asset_name: zendesk_replies_posted
  upstream_asset_key: drafted_replies
  subdomain: mycompany
  email: support-bot@mycompany.com
  api_token_env_var: ZENDESK_API_TOKEN
  ticket_id_column: ticket_id
  comment_column: reply_text
  public_column: send_publicly
  status_column: new_status
  add_tags_column: tags_to_add
  dry_run: true
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (one row per input row: ticket id, action, status, error). |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset providing the DataFrame of ticket updates, one row per update. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Zendesk connection in this project (a zendesk_resource component). It fills in whichever of these are left empty: subdomain, email, api_token_env_var. |
| `api_token_env_var` | `str` | `"ZENDESK_API_TOKEN"` | Env var holding the Zendesk API token, read at run time. Not needed for dry_run. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `max_retries` | `int` | `3` | Retries per request on HTTP 429 (waits for the Retry-After header each time). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"zendesk"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Catalog tags. |
| `kinds` | `List[str]` | — | Asset kinds (auto-includes 'zendesk'). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `subdomain` | `str` | — | Zendesk subdomain, e.g. 'mycompany' for mycompany.zendesk.com. Unset reads the env var named by subdomain_env_var. |
| `subdomain_env_var` | `str` | `"ZENDESK_SUBDOMAIN"` | Env var holding the Zendesk subdomain, used when subdomain is unset. |
| `email` | `str` | — | Zendesk agent email used with the API token (updates and comments are authored by this agent). Unset reads the env var named by email_env_var. |
| `email_env_var` | `str` | `"ZENDESK_EMAIL"` | Env var holding the Zendesk agent email, used when email is unset. |
| `ticket_id_column` | `str` | `"ticket_id"` | Column holding the Zendesk ticket id to update (required in the upstream DataFrame). |
| `comment_column` | `str` | `"comment"` | Column holding the comment body to add. Blank cells add no comment. Used only if the column exists, unless set explicitly. |
| `public_column` | `str` | `"public"` | Column saying whether the comment is a public reply (true / public) or an internal note (false / internal). Blank cells use default_public. |
| `default_public` | `bool` | `false` | Visibility of comments whose public cell is blank or absent. Default false: comments are internal notes unless a row says otherwise. |
| `status_column` | `str` | `"status"` | Column holding the new ticket status: new, open, pending, hold, solved or closed. |
| `priority_column` | `str` | `"priority"` | Column holding the new ticket priority: low, normal, high or urgent. |
| `add_tags_column` | `str` | `"add_tags"` | Column holding tags to add: a list or a comma/space-separated string. |
| `remove_tags_column` | `str` | `"remove_tags"` | Column holding tags to remove: a list or a comma/space-separated string. |
| `assignee_id_column` | `str` | `"assignee_id"` | Column holding the Zendesk user id to assign the ticket to. |
| `custom_fields_column` | `str` | `"custom_fields"` | Column holding custom field values: a dict {field_id: value}, a list of {id, value}, or the same as a JSON string. |
| `idempotency_key_column` | `str` | `"idempotency_key"` | Column holding a per-row idempotency key. Blank or absent derives one from the ticket id + the change set, so re-running the same row never posts the same reply twice. |
| `record_idempotency_tag` | `bool` | `true` | Add a dagster-update-<hash> tag to each updated ticket and skip rows whose ticket already carries it (one ticket read per row). Turn off to apply every row unconditionally. |
| `dry_run` | `bool` | `false` | Validate and log every row but make no Zendesk API calls; rows get status dry_run. |
| `fail_on_error` | `bool` | `true` | Fail the run if any row errors (after trying the rest). Set false to finish and keep error rows in the output. |

[//]: # (FIELDS:END)

## Requirements

`dagster`, `pandas`, `requests` (imported only when the asset runs).
