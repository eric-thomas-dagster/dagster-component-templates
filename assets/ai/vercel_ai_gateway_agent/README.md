# vercel_ai_gateway_agent

MCP client: verified with mcp 1.30.0 and 2.3.0.

Single-shot LLM agent via **Vercel AI Gateway** — an OpenAI-compatible proxy that routes to any supported provider (OpenAI, Anthropic, Google, xAI, Groq, and more) with a single Vercel API token, unified billing, automatic fallback across models, and Vercel-side observability.

## Why route through Vercel AI Gateway

- **One key, any model.** Swap `model: openai/gpt-4o` for `anthropic/claude-sonnet-4-6` or `google/gemini-4-carbon` without changing your API key or endpoint.
- **Automatic fallback.** Set `fallback_models: [...]` — on rate-limit or provider outage, the agent retries with each in order.
- **Unified billing + observability.** All spend rolls up in your Vercel dashboard. Every call is visible in Vercel's AI Gateway analytics.
- **Same shape as native agents.** Reuses the openai SDK with a custom `base_url`; MCP tool support is identical to `openai_agent`/`anthropic_agent`.

## Example

```yaml
type: dagster_community_components.VercelAIGatewayAgentComponent
attributes:
  asset_name: research_agent
  prompt: "Summarize the top 3 news items from the last 24 hours."
  model: anthropic/claude-sonnet-4-6
  api_key_env_var: VERCEL_API_TOKEN
  max_iterations: 6

  fallback_models:
    - openai/gpt-4o
    - google/gemini-3.8-flash

  mcp_servers:
    - name: dgp
      type: http
      url: https://mcp.agent.dagster.cloud/mcp/
      headers_env:
        Authorization: DAGSTER_PLUS_BEARER
```

`mcp_servers` also accepts `type: stdio` (a subprocess, `command: [...]` + optional `env:`) --
the subprocess inherits this process's own environment (tokens, `DAGSTER_*`/`ENG_*` settings),
`env:` only adds/overrides on top of that, it never replaces it; see
[`litellm_agent`'s README](../litellm_agent#mcp-server-config) for the full stdio/http/sse
reference, which is identical across every `*_agent` component in this repo.

## Skills (`skill_keys`)

`skill_keys` is a separate, parallel mechanism to `mcp_servers` for the same progressive-disclosure
idea, applied to [Agent Skills](https://www.anthropic.com/news/agent-skills) instead of tools. List
one or more `SkillResourceComponent` resource keys:

```yaml
skill_keys:
  - pdf_report_skill
```

Each listed skill's `name`/`description` (resolved from its `SKILL.md` front matter) are appended to
the system prompt before the first model call — cheap, so every configured skill shows up on turn 1.
The full `SKILL.md` body is never inlined up front; it only loads if the model actually decides to
use the skill, by calling one of two tools this component adds to the same tool-calling loop
`mcp_servers` tools already go through:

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
`dagster-community/skill` (the configured `skill_keys`, joined — Dagster's own strict tag-value
validation doesn't allow commas, so multiple keys are `-`-joined instead).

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
| `prompt` | `str` | User prompt sent on the first turn. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Vercel AI Gateway login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var, api_base_url. |
| `api_key_env_var` | `str` | `"VERCEL_API_TOKEN"` | Env var with the Vercel API token (create at https://vercel.com/account/tokens). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds. Defaults to ['llm', 'agent', 'vercel', 'ai-gateway']. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | `"openai/gpt-5.4-mini"` | Vercel AI Gateway model string, format '<provider>/<model>'. Examples: openai/gpt-5.4-mini, anthropic/claude-sonnet-4-6, google/gemini-3.8-flash, xai/grok-4, groq/llama-3.3-70b. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `system_prompt` | `str` | — | System prompt. |
| `context_notes` | `str` | — | Free text appended to the system prompt under its own heading, naming what's deliberate in the repo/environment this agent reviews -- a demo's artificial flakiness, a test fixture that's supposed to fail, a known limitat… _(full docs in schema.json + component README)_ |
| `fallback_models` | `List[str]` | — | Optional fallback model strings. On invocation error (rate limit, provider outage), retry with each in order. |
| `api_base_url` | `str` | `"https://ai-gateway.vercel.sh/v1"` | Vercel AI Gateway base URL (rarely overridden). |
| `temperature` | `float` | `0.0` | Sampling temperature. |
| `max_tokens` | `int` | `2048` | Max tokens per model call. |
| `reasoning_effort` | `str` | — | Reasoning-model effort level: 'low' \| 'medium' \| 'high'. Forwarded to OpenAI o-series (openai/o1, openai/o3) and Gemini 2.5 and later (google/gemini-*) via the Vercel gateway. Filtered client-side by provider prefix; i… _(full docs in schema.json + component README)_ |
| `thinking_budget` | `int` | — | Max reasoning-trace tokens. Forwarded as `thinking_budget` for Gemini 2.5+ models or `thinking: {type: enabled, budget_tokens: N}` for Anthropic models routed through the gateway. Ignored for other providers. |
| `prompt_caching` | `bool` | `false` | Anthropic prompt caching. When true AND the model prefix is 'anthropic/', wraps the system prompt with `cache_control: {type: ephemeral}` so subsequent calls within ~5 min hit the cache. Ignored for non-Anthropic models… _(full docs in schema.json + component README)_ |
| `max_iterations` | `int` | `10` | Max tool-call rounds. |
| `mcp_servers` | `List[MCPServerSpec]` | `list()` | MCP servers to expose as tools. |
| `allowed_tools` | `List[str]` | — | Optional allowlist of namespaced tool names (e.g. 'dagster_plus__list_runs'), '*' wildcards supported (fnmatch), applied across every mcp_servers entry. Default: all discovered tools. A server can expose many tools the a… _(full docs in schema.json + component README)_ |
| `required_tool_calls` | `List[Union[str, List[str]]]` | — | Tool name(s)/fnmatch patterns the model MUST call at least once before it's allowed to finish -- a model that writes findings and then answers 'to be filed' without actually calling the filing tool is a real, repeatedly… _(full docs in schema.json + component README)_ |
| `on_required_tool_calls_missing` | `Literal['fail', 'warn']` | `"fail"` | What happens when required_tool_calls is set and still unsatisfied after the one reminder. 'fail' (default) raises, so the run fails and the reason is in the run's own failure message -- turns 'did it act' into a guarant… _(full docs in schema.json + component README)_ |
| `skill_keys` | `List[str]` | — | SkillResource resource_keys (from SkillResourceComponent) to make available to this agent. Each listed skill's name/description go into the agent's context up front; the full SKILL.md only loads if the agent actually calls load_skill. |

[//]: # (FIELDS:END)

## Model strings (partial catalog — see Vercel for current list)

- `openai/gpt-4o`, `openai/gpt-5.4-mini`
- `anthropic/claude-sonnet-4-6`, `anthropic/claude-haiku-4-5`
- `google/gemini-4-carbon`, `google/gemini-3.8-flash`
- `xai/grok-4`, `xai/grok-3-mini`
- `groq/llama-3.3-70b`
- `mistral/mistral-large`
- (See https://vercel.com/ai-gateway/models for the current list.)

## Output

Materialized value:

```python
{
  "final_answer": "...",
  "iterations": 3,
  "tool_calls_made": 2,
  "tool_call_details": [...],
  "transcript": [...],
  "stopped_reason": "final_answer",
  "model": "anthropic/claude-sonnet-4-6",     # model actually invoked
  "model_used": "anthropic/claude-sonnet-4-6",
  "fallback_chain": ["anthropic/claude-sonnet-4-6", "openai/gpt-4o", ...],
  "mcp_servers": ["dgp"],
}
```

Asset metadata surfaces the final answer, model requested vs used, fallback chain, tool calls, and gateway identifier.

## Auth

Create a Vercel API token at https://vercel.com/account/tokens with AI Gateway scope. The gateway auto-routes to the correct upstream provider and bills against your Vercel account.

## Requirements

```
openai>=1.0.0
mcp>=1.0.0
```

## Related

- `openai_agent` / `anthropic_agent` / `gemini_agent` — native, single-provider variants.
- `litellm_agent` — multi-provider via LiteLLM (self-hosted routing instead of Vercel-hosted).
- `langgraph_agent` — multi-step stateful graph pipeline.
