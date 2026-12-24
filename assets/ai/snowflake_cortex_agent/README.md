# Snowflake Cortex Agent

MCP client: verified with mcp 1.30.0 and 2.3.0.

> **🔑 Snowflake Cortex required.** Needs an account with Cortex enabled and a PAT or OAuth bearer token. Set `SNOWFLAKE_ACCOUNT_URL` + `SNOWFLAKE_PAT`.

Single-shot LLM agent backed by [Snowflake Cortex COMPLETE](https://docs.snowflake.com/en/user-guide/snowflake-cortex/llm-functions) — same MCP tool-calling loop as our other `*_agent` components, just routed through Snowflake's `/api/v2/cortex/inference:complete` REST endpoint instead of a vendor SDK.

## Why this exists

If you're already paying for Snowflake credits, running your agent loops inside Snowflake gets you:

- **Same governance and audit** as your data — no separate model-vendor key to manage.
- **Models served on the same account** as the warehouse the data sits on (lower network hops, especially with private connectivity).
- **Per-query Cortex cost reporting** — falls through to your existing Snowflake credit dashboards.

Pairs naturally with the existing two Snowflake Cortex components:

| Component | Shape |
|---|---|
| `snowflake_cortex_asset` | Per-row Cortex SQL function on a table (`COMPLETE`, `SUMMARIZE`, `SENTIMENT`, …) |
| `snowflake_cortex_search` | Managed RAG / vector search against a Cortex Search Service |
| **`snowflake_cortex_agent` ← this** | Single-shot agent loop with MCP tools, Cortex as the LLM |

## How it works

1. On materialization, connects to every MCP server in `mcp_servers` and registers their tools as OpenAI-format function definitions.
2. Sends the system + user prompt to `POST /api/v2/cortex/inference:complete` with auth header `Authorization: Bearer <token>` + `X-Snowflake-Authorization-Token-Type: PROGRAMMATIC_ACCESS_TOKEN` (the PAT path).
3. Cortex COMPLETE response shape matches OpenAI's — `choices[0].message.tool_calls`. We dispatch each tool call to its MCP session, append the result as `role: tool`, loop.
4. Stops when the model returns plain text or `max_iterations` is hit.

## Skills (`skill_keys`)

`skill_keys` is a separate, parallel mechanism to `mcp_servers` for the same progressive-disclosure
idea, applied to [Agent Skills](https://www.anthropic.com/news/agent-skills) instead of MCP tools.
List one or more `SkillResourceComponent` resource keys:

```yaml
skill_keys:
  - pdf_report_skill
```

Each listed skill's `name`/`description` (resolved from its `SKILL.md` front matter) are appended to
the system prompt before the first Cortex COMPLETE call — cheap, so every configured skill shows up
on turn 1. The full `SKILL.md` body is never inlined up front; it only loads if the model actually
decides to use the skill, by calling one of two tools this component adds to the same OpenAI-format
tool-calling loop the `mcp_servers` tools already go through:

- **`load_skill(name)`** — loads the skill's full `SKILL.md` text. `name` is the skill's display
  name (as shown in the listing), not the Dagster `resource_key`.
- **`read_skill_file(name, relative_path)`** — reads one bundled file from the skill's folder, by a
  path relative to it.

A `skill_keys` entry that doesn't resolve to a registered resource (or resolves to something that
isn't a `SkillResource`) raises immediately, naming the key — this is a configuration error, not a
transient one.

When `skill_keys` is set, materialization metadata includes `skills_available` (each configured
skill's `describe()`), `skills_loaded` (names actually loaded via `load_skill` during the run), and
`skill_load_count` (total `load_skill` calls, including repeats). The asset is also tagged
`dagster-community/skill` (the configured `skill_keys`, joined and sanitized — Dagster's own strict
tag-value validation only allows alpha-numeric/`_`/`-`/`.` up to 63 characters, so commas and any
other disallowed characters are replaced before the tag is set).

## Output

Same dict shape as the other `*_agent` components — `final_answer`, `iterations`, `tool_calls_made`, `tool_call_details`, `transcript`, `stopped_reason`, `model`, `mcp_servers`.

## Making sure the model actually acts (`required_tool_calls`)

Same mechanism across every `*_agent` component in this repo -- see
[`litellm_agent`'s README](../litellm_agent#making-sure-the-model-actually-acts-required_tool_calls)
for the full explanation and example. In short: `required_tool_calls` names tool(s) the model
must call at least once before finishing (a single pattern, or a list for an "any of" group); it
gets one reminder if it tries to stop without having called them, and
`on_required_tool_calls_missing` ("fail", the default, or "warn") decides what happens if it
still hasn't after that.

## Provider errors show the real reason, not an `ExceptionGroup`

Same mechanism across every `*_agent` component in this repo -- see
[`litellm_agent`'s README](../litellm_agent#provider-errors-show-the-real-reason-not-an-exceptiongroup)
for the full explanation. In short: a provider error (expired key, quota limit, rate limit) can
get wrapped by anyio's `TaskGroup` into an opaque `ExceptionGroup` during the MCP stdio client's
teardown. This component unwraps it to the real leaf error and raises a clean `dagster.Failure`
with the provider, status, and message both in the failure description and as structured
metadata, instead of leaving the real reason buried.

## Telling the agent what's deliberate (`context_notes`)

Same mechanism across every `*_agent` component in this repo -- see
[`litellm_agent`'s README](../litellm_agent#telling-the-agent-whats-deliberate-context_notes)
for the full explanation and example. In short: `context_notes` is free text appended to the
system prompt under its own heading, for saying what's deliberate in the repo/environment this
agent reviews (a demo's artificial flakiness, a test fixture that's supposed to fail) so it
doesn't get flagged as a bug.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. |
| `prompt` | `str` | User prompt sent to the model on the first turn. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Snowflake API token login in this project (a service_login_resource component). It fills in whichever of these are left empty: auth_token_env_var, account_url_env_var. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Defaults to ['llm', 'agent', 'snowflake', 'cortex']. |
| `deps` | `List[str]` | — | Lineage-only deps. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | FreshnessPolicy max lag. |
| `freshness_cron` | `str` | — | FreshnessPolicy cron. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | 'daily' \| 'weekly' \| 'monthly' \| 'hourly' \| 'static' \| 'multi' \| 'dynamic'. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | ISO date. |
| `partition_values` | `Union[str, List[str]]` | — | CSV. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis spec. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries. |
| `retry_policy_delay_seconds` | `int` | — | Delay between retries. |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | `"claude-3-5-sonnet"` | Cortex model id (claude-3-5-sonnet, llama3.1-70b, mistral-large2, etc.). See `SNOWFLAKE.CORTEX.COMPLETE` docs for the current list. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `system_prompt` | `str` | — | System prompt prepended. |
| `context_notes` | `str` | — | Free text appended to the system prompt under its own heading, naming what's deliberate in the repo/environment this agent reviews -- a demo's artificial flakiness, a test fixture that's supposed to fail, a known limitat… _(full docs in schema.json + component README)_ |
| `account_url_env_var` | `str` | `"SNOWFLAKE_ACCOUNT_URL"` | Env var with `https://<account>.snowflakecomputing.com`. |
| `auth_token_env_var` | `str` | `"SNOWFLAKE_PAT"` | Env var with the Snowflake PAT / OAuth bearer token used in the Authorization header. |
| `temperature` | `float` | `0.0` | Sampling temperature. |
| `max_tokens` | `int` | `2048` | Max tokens per model call. |
| `max_iterations` | `int` | `10` | Max tool-call rounds. |
| `mcp_servers` | `List[MCPServerSpec]` | `list()` | MCP servers to expose as tools. |
| `allowed_tools` | `List[str]` | — | Optional allowlist of namespaced tool names (e.g. 'dagster_plus__list_runs'), '*' wildcards supported (fnmatch), applied across every mcp_servers entry. Default: all discovered tools. A server can expose many tools the a… _(full docs in schema.json + component README)_ |
| `required_tool_calls` | `List[Union[str, List[str]]]` | — | Tool name(s)/fnmatch patterns the model MUST call at least once before it's allowed to finish -- a model that writes findings and then answers 'to be filed' without actually calling the filing tool is a real, repeatedly… _(full docs in schema.json + component README)_ |
| `on_required_tool_calls_missing` | `Literal['fail', 'warn']` | `"fail"` | What happens when required_tool_calls is set and still unsatisfied after the one reminder. 'fail' (default) raises, so the run fails and the reason is in the run's own failure message -- turns 'did it act' into a guarant… _(full docs in schema.json + component README)_ |
| `skill_keys` | `List[str]` | — | SkillResource resource_keys (from SkillResourceComponent) to make available to this agent. Each listed skill's name/description go into the agent's context up front; the full SKILL.md only loads if the agent actually calls load_skill. |
| `request_timeout_seconds` | `int` | `60` | HTTP request timeout. |
| `dynamic_partition_name` | `str` | — | Dynamic partition name. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.SnowflakeCortexAgentComponent
attributes:
  asset_name: dagster_plus_cortex_agent
  prompt: "Summarize the last 5 runs in this Dagster+ deployment."
  model: claude-3-5-sonnet
  account_url_env_var: SNOWFLAKE_ACCOUNT_URL
  auth_token_env_var: SNOWFLAKE_PAT
  max_iterations: 8
  mcp_servers:
    - name: dgp
      type: http
      url: https://mcp.agent.dagster.cloud/mcp/
      headers:
        Dagster-Cloud-Organization: my-org
      headers_env:
        Authorization: DAGSTER_PLUS_BEARER
  group_name: ai
```

`mcp_servers` also accepts `type: stdio` (a subprocess, `command: [...]` + optional `env:`) --
the subprocess inherits this process's own environment (tokens, `DAGSTER_*`/`ENG_*` settings),
`env:` only adds/overrides on top of that, it never replaces it; see
[`litellm_agent`'s README](../litellm_agent#mcp-server-config) for the full stdio/http/sse
reference, which is identical across every `*_agent` component in this repo.

## Validation

Currently **code-validated** (loads cleanly + `dg check defs` passes) — full live validation needs a Snowflake account with Cortex enabled. The HTTP+JSON request/response shape follows Snowflake's public Cortex Inference API docs and mirrors the working live-validated OpenAI / Anthropic / Gemini agents.

## When NOT to use this

| Use case | Right component |
|---|---|
| Per-row Cortex SQL (`COMPLETE`, `SUMMARIZE`, etc.) on a table | `snowflake_cortex_asset` |
| Managed RAG against a Cortex Search Service | `snowflake_cortex_search` |
| Multi-vendor agent (LiteLLM-routed) | `litellm_agent` |
| Vendor-specific natives (no Snowflake) | `openai_agent` / `anthropic_agent` / `gemini_agent` |
