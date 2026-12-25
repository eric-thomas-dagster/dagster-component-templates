# teams_chat_tools

A chat-triggered agent run (see [`teams_agent_request_sensor`](../../../sensors/teams_agent_request_sensor))
knows almost nothing on its own -- its prompt only ever carries `{tag.<key>}` identifiers (team,
channel, thread, requester), never the actual message text. `get_thread()` is how the agent
actually reads the conversation: it fetches the live Teams thread, fresh, every time it's
called. No database, no caching -- there's nothing here to go stale or leak across runs. Teams
analog of [`slack_chat_tools`](../slack_chat_tools) -- no shared code, but the same design.

## Type

```
dagster_community_components.TeamsChatToolsComponent
```

| Tool | Does |
|---|---|
| `get_thread()` | The last `max_messages` messages in the thread this run is answering (root message + replies, merged and sorted), oldest first, as `{user, text, id, created_at}` rows. **No arguments** -- it always reads THIS run's own team/channel/thread; there is no tool argument the model could use to read a different conversation. |

## Why this always reads the right conversation without the model telling it to

`get_thread` takes no parameters on purpose. The team/channel/thread identifiers come from this
server process's own environment -- `TEAMS_CHAT_TOOLS_TEAM_ID` / `_CHANNEL_ID` / `_THREAD_ID` --
set via a `{tag.<key>}` placeholder (default: `{tag.teams/team_id}` / `{tag.teams/channel_id}` /
`{tag.teams/thread_id}`) resolved by the **calling agent's own** generic tag substitution, right
before it spawns this subprocess. Same trusted, server-side mechanism `dagster_workflow_tools`'
`launch_job` uses for its requester identity -- the model never supplies the team/channel/thread
itself, so it can't be tricked into reading a different conversation.

## Setup

```yaml
type: dagster_community_components.TeamsChatToolsComponent
attributes:
  mcp_server_resource_key: teams_chat_mcp
  oauth_state_dir: /var/dagster/teams_agent_oauth_state  # can share teams_agent_request_sensor's
  max_messages: 20
```

Then, in the agent's own `mcp_servers`:

```yaml
mcp_servers:
  - server_resource_key: teams_chat_mcp
```

`team_id_template`/`channel_id_template`/`thread_id_template` default to
`"{tag.teams/team_id}"` / `"{tag.teams/channel_id}"` / `"{tag.teams/thread_id}"` and are passed
through **verbatim** as this spawned server's env -- this component never resolves the
placeholder itself, the calling agent's substitution does.

## A real design difference from Slack: two calls, not one

Slack's `conversations.replies` returns a thread's root message AND its replies in one call, so
`slack_chat_tools` never needs to special-case "is this message the root." Microsoft Graph's
`.../messages/{id}/replies` returns **only replies** (confirmed against Microsoft's own
`chatmessage-list-replies` reference) -- the root is a separate resource entirely. So this
component makes two Graph calls every time (`GET .../messages/{thread_id}` for the root,
`GET .../messages/{thread_id}/replies` for the rest) and merges them client-side, sorted by
`createdDateTime`.

## Seeing which receipts a past answer came from (`receipts_db_path`)

Set `receipts_db_path` to the SAME SQLite file a [`teams_reply`](../../sinks/teams_reply)
instance (and the agent's `knowledge_search_server`/`hybrid_knowledge_search_server`) are
configured with, and `get_thread()` attaches a `receipt_ids` list to any message in the thread
that was posted by the bot itself (`from.application` present, Teams' analog of Slack's
`bot_id`) -- looked up from the small `context_receipt_message_links` table `teams_reply`
writes after posting (`platform="teams"`), never from parsing the message text. A user message
never gets this field. See `teams_reply`'s own README ("Closing the loop") for the full design.

## What this does NOT do

- Accept a team/channel/thread override from the model -- see above; this is deliberate, not a
  gap.
- Cache or write anything across calls -- every `get_thread()` call hits the real Graph API
  fresh; `receipts_db_path` (when set) is a read-only lookup against a table `teams_reply`
  writes, never written here.
- Post anything -- see [`teams_reply`](../../sinks/teams_reply) for the deterministic reply
  step.
- Rate ANSWERS -- that's `teams_reply`'s `watch_reactions`, not this component.

## Staying signed in

The sign-in is a Microsoft refresh token. It lasts 90 days, and each renewal comes with a new one. Set `teams_state_key` and the newest one is kept in Dagster's own storage:

```yaml
  teams_state_key: teams
```

- The refresh token you set up is only the starting point. If you ever sign in again, change it there and it is used by itself.
- Use one name per sign-in, the same in every step that shares it. Runs that need a new token at the same moment take turns.
- With a Teams connection, set `state_key` there instead and leave this one empty: the step takes it over.
- `oauth_state_dir` is not needed then. A token already kept there is taken over.
- As an MCP server (`mcp_server_resource_key`) this runs in a process of its own, away from Dagster's storage. The agent's run signs in
  and hands it an access token. If a very long run outlasts that, the server signs in with the environment variable's token.
  A server you start yourself from an agent's own `mcp_servers` settings still uses `TEAMS_CHAT_TOOLS_OAUTH_STATE_DIR`.
- It works on Dagster+ and on a local Dagster with `DAGSTER_HOME` set. Self-hosted runs on several machines need
  `defs_state_storage` in `dagster.yaml` to point at shared storage. Where there is none, the log says so and the newest token
  lasts only until the process ends.
- Each deployment has its own storage, so your computer, a branch deployment and production each need their own sign-in.
- What is kept opens the account, like the refresh token itself.

If nothing may run for 90 days, renew it on a schedule with [`McpTokenRefresherComponent`](../../../assets/ai/mcp_token_refresher/README.md) and `state_key: teams`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"teams_chat_tools"` | Resource key the toolset is registered under. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `max_messages` | `int` | `20` | Most recent messages get_thread returns. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_resource_key` | `str` | — | Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams… _(full docs in schema.json + component README)_ |
| `teams_tenant_id_env_var` | `str` | `"TEAMS_TENANT_ID"` | Env var holding the Azure AD tenant id. |
| `teams_client_id_env_var` | `str` | `"TEAMS_CLIENT_ID"` | Env var holding the Azure AD app registration client id. |
| `teams_client_secret_env_var` | `str` | `"TEAMS_CLIENT_SECRET"` | Env var holding the Azure AD app registration client secret. |
| `teams_refresh_token_env_var` | `str` | `"TEAMS_REFRESH_TOKEN"` | Env var holding the INITIAL OAuth refresh token (see teams_run_request_sensor's README, 'Auth'). |
| `teams_state_key` | `str` | — | Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The… _(full docs in schema.json + component README)_ |
| `oauth_state_dir` | `str` | — | Local path or fsspec URI dedicated to this server's '.teams_oauth_state.json' (a rotated refresh token, if Microsoft ever issues one). Can be the SAME directory teams_agent_request_sensor uses -- they share nothing in co… _(full docs in schema.json + component README)_ |
| `team_id_template` | `str` | `"{tag.teams/team_id}"` | Template string for this spawned server's TEAMS_CHAT_TOOLS_TEAM_ID env value -- the calling agent's own {tag.<key>} substitution resolves it at run time. Set to a literal team id instead if every run should always read the same fixed team. |
| `channel_id_template` | `str` | `"{tag.teams/channel_id}"` | Template string for this spawned server's TEAMS_CHAT_TOOLS_CHANNEL_ID env value, same mechanism as team_id_template. |
| `thread_id_template` | `str` | `"{tag.teams/thread_id}"` | Template string for this spawned server's TEAMS_CHAT_TOOLS_THREAD_ID env value, same mechanism as team_id_template. |
| `max_result_chars` | `int` | `8000` | Upper bound on the serialized size of any tool result. |
| `receipts_db_path` | `str` | — | SQLite file path -- the SAME receipts_db_path a teams_reply instance (and the knowledge_search_server/hybrid_knowledge_search_server the agent calls) are configured with. When set, get_thread() attaches receipt_ids to an… _(full docs in schema.json + component README)_ |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/env shape as MCPServerResource) under this key, built from this component's own settings. *_template fields are passed through VERBATIM as… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Requirements

```
dagster
requests
```
