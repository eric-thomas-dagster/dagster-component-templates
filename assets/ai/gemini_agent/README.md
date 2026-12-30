# Gemini Agent

MCP client: verified with mcp 1.30.0 and 2.3.0.

> **🔑 Gemini key required.** Set `GEMINI_API_KEY` (or override `api_key_env_var`). Uses the new `google-genai` SDK (not the deprecated `google-generativeai`).

Single-shot LLM agent with Model Context Protocol (MCP) tool support, using the **Google Gen AI SDK directly** — no LiteLLM dependency. Pick this when you're a Gemini-only shop and want one less Python dep.

## How it works

Standard tool-calling loop adapted to Gemini's content/parts shape:

1. Connect to every MCP server in `mcp_servers` (stdio / streamable-http / sse).
2. List tools from each, wrap them in a single `Tool(function_declarations=[…])` (Gemini's convention — one Tool per registry).
3. Send the prompt with `system_instruction` + `tools` via `client.aio.models.generate_content`.
4. Response is a list of `Part`s — each part has either `text` or `function_call`. Dispatch every `function_call` to its MCP session.
5. Tool results go back as a single `user` Content with `Part.from_function_response` blocks (Gemini's convention).
6. Loop until the model returns text without function calls, or `max_iterations`.

## `thinking_budget` — read this if outputs are getting cut off

The model's thinking counts towards `max_output_tokens`. When it uses them all, the answer is cut off, or there is none: `stopped_reason` then says `max_output_tokens`.

This component defaults to `thinking_budget: 0` (as little as the model allows) because the **iteration loop already gives the model multi-step reasoning**: each tool round is itself a planning step. You rarely need both.

Gemini 2.5 takes the number of tokens, and 0 turns thinking off. Newer models take a level instead and always think a little:

| `thinking_budget` | Sent to Gemini 3 and later |
|---|---|
| 0 to 1024 | `low` |
| 1025 to 8192 | `medium` |
| above 8192 | `high` |
| empty | nothing: the model decides |

If your task really needs deeper reasoning per turn (e.g. complex SQL synthesis), raise it, or set `reasoning_effort: high`:

```yaml
thinking_budget: 8192
max_output_tokens: 16384   # leave room for the answer
```

## Output

Same dict shape as `litellm_agent` / `openai_agent` / `anthropic_agent`:

```python
{
    "final_answer": "...",
    "iterations": 3,
    "tool_calls_made": 2,
    "tool_call_details": [...],
    "transcript": [...],
    "stopped_reason": "final_answer" | "max_iterations",
    "model": "gemini-3.8-flash",
    "mcp_servers": ["dgp"],
    "combined_server_instructions": "## dgp\n...",  # or None
}
```

## Per-server usage guidance (`instructions`)

An MCP server's tools carry no built-in knowledge of how a company wants them used (e.g. "link
each ticket as `https://app.example.com/issues?issueNumber=<number>`", "show names, not IDs",
"this server is read-only"). Set `instructions` on an `mcp_servers` entry (inline or on the
`server_resource_key`'d `MCPServerResourceComponent`) to say this once, instead of pasting it
into every agent's own `prompt`/`system_prompt`:

```yaml
mcp_servers:
  - name: tickets
    type: http
    url: https://tickets.example.com/mcp
    instructions: "Link each ticket as https://app.example.com/issues?issueNumber=<number>."
```

This text is appended to the system prompt under a `## <server name>` heading, combined with
whatever `instructions` the server itself returns in its own `initialize()` response (if it sets
one, labeled `(server-provided)`) — every agent that connects to the same server gets the same
guidance with no copy-paste, and per-agent `system_prompt` text can still add to it. The combined
text per run is both returned (`combined_server_instructions`) and surfaced in run metadata
(`mcp_server_instructions`) so it's visible what the model was actually told.

## MCP transports

Identical config to the other native agents. A stdio server's subprocess inherits this process's
own environment (tokens, `DAGSTER_*`/`ENG_*` settings) -- `env:` only adds/overrides on top of
that, it never replaces it; see [`litellm_agent`'s README](../litellm_agent#mcp-server-config)
for why that matters in production.

```yaml
mcp_servers:
  - name: fs
    type: stdio
    command: [npx, -y, "@modelcontextprotocol/server-filesystem", /tmp]

  - name: dgp
    type: http
    url: https://mcp.agent.dagster.cloud/mcp/
    headers:
      Dagster-Cloud-Organization: my-org
    headers_env:
      Authorization: DAGSTER_PLUS_BEARER
```

## Skills (`skill_keys`)

Alongside MCP servers, this agent can also be given **skills** — Anthropic's Agent
Skills format (a `SKILL.md` with YAML front matter + markdown body, optionally with
bundled reference files), registered once via `resources/skill_resource`'s
`SkillResourceComponent` and referenced here by `resource_key`:

```yaml
skill_keys:
  - pdf_report_skill
```

Each listed skill's `name`/`description` are injected into the agent's system prompt up
front (cheap, no I/O) so the model knows what's available on turn 1. The full `SKILL.md`
body is only fetched if the model actually decides to use a skill — the same
progressive-disclosure shape Claude Code's own Skill tool uses, not inlined into every
prompt. Two tools are added to the **same** function-declaration list the MCP tools go
through, so the model can interleave calls to either on any turn:

- **`load_skill(name)`** — loads a configured skill's full `SKILL.md` content by its
  display name (the name shown in the listing, not the Dagster `resource_key`).
- **`read_skill_file(name, relative_path)`** — reads one bundled file from a skill's
  folder by a path relative to it.

A `skill_keys` entry that doesn't resolve to a registered resource (or resolves to a
resource that isn't a `SkillResource`) raises immediately, naming the key — Dagster only
binds cross-component resources at run time, so this is the earliest point this
component's own code can check it.

Output metadata adds, only when `skill_keys` is configured:

- `skills_available` — each configured skill's `describe()` (key/name/description).
- `skills_loaded` — the display names actually loaded via `load_skill` this run.
- `skill_load_count` — how many times `load_skill` was called (repeat loads of the same
  skill count too; `read_skill_file` calls don't).

The asset is also tagged `dagster-community/skill` with the configured `skill_keys`
(sanitized to Dagster's strict tag-value charset).

## When to use vs `openai_agent` / `anthropic_agent` / `litellm_agent`

- **`gemini_agent`** — Gemini-only. `google-genai`+`mcp` deps only. `gemini-3.8-flash` is the default; the Gemini 4 models have no free tier.
- **`openai_agent`** — OpenAI / Azure OpenAI. `openai`+`mcp`.
- **`anthropic_agent`** — Claude. `anthropic`+`mcp`.
- **`litellm_agent`** — Multi-vendor + model routing + fallbacks. `litellm`+`mcp`.

## When NOT to use

| Task | Right component |
|---|---|
| Per-row DataFrame enrichment via chat completion | `gemini_llm` |
| Per-row single tool/function call (no loop) | `litellm_function_calling` |
| RAG over a corpus | `rag_pipeline` |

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

## A readable outcome (`drafts` metadata)

Same mechanism across every `*_agent` component with `emit_outcome_asset` -- see
[`litellm_agent`'s README](../litellm_agent#a-readable-outcome-drafts-metadata) for the full
explanation. In short: the companion outcome asset's `drafts` metadata is one markdown blob with
the full title and body of everything filed or drafted in practice mode, readable straight from
the Dagster UI.

## First run and run pod memory

Same for every `*_agent` component: see [`litellm_agent`'s README](../litellm_agent#first-run-on-a-real-repository) for the practice-mode first run (outcome statuses `practice` -> `filed`) and for sizing the run pod's memory (a few GB; 1Gi was OOMKilled).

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
| `resource_key` | `str` | — | Name (resource_key) of a Google Gemini connection in this project (a gemini_resource component). It fills in whichever of these are left empty: api_key_env_var. |
| `api_key_env_var` | `str` | `"GEMINI_API_KEY"` | Env var with the Gemini API key. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `max_retries` | `int` | `4` | How often to ask Gemini again, for each model call, when it is busy or out of reach. It waits 2 seconds, then 4, 8 and so on. Tools that already ran are not run again. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'gemini']. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | FreshnessPolicy max lag in minutes. |
| `freshness_cron` | `str` | — | FreshnessPolicy deadline cron schedule. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | 'daily' \| 'weekly' \| 'monthly' \| 'hourly' \| 'static' \| 'multi' \| 'dynamic'. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | ISO date for time-based partitions. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static/multi. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on failure. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries. |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | `"gemini-3.8-flash"` | Gemini model id (e.g. gemini-3.8-flash, gemini-3.5-flash-lite, gemini-4-carbon). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `system_prompt` | `str` | — | System instruction. |
| `context_notes` | `str` | — | Free text appended to the system prompt under its own heading, naming what's deliberate in the repo/environment this agent reviews -- a demo's artificial flakiness, a test fixture that's supposed to fail, a known limitat… _(full docs in schema.json + component README)_ |
| `temperature` | `float` | `0.0` | Sampling temperature. Only for models before Gemini 3.5: newer ones ignore it, so it isn't sent. |
| `max_output_tokens` | `int` | `8192` | Max output tokens per model call. The model's thinking counts too, so a low limit can cut the answer off. |
| `thinking_budget` | `int` | `0` | How many tokens the model may think with before it answers; they count towards max_output_tokens. Gemini 2.5 takes the number, and 0 (the default) turns thinking off. Newer models take a level and always think a little… _(full docs in schema.json + component README)_ |
| `reasoning_effort` | `str` | — | How much the model thinks: 'low' \| 'medium' \| 'high'. Sent as the thinking level, or on Gemini 2.5 as 1024, 8192 or 24576 tokens. A `thinking_budget` above 0 is used instead. |
| `max_iterations` | `int` | `10` | Max tool-call rounds. |
| `mcp_servers` | `List[MCPServerSpec]` | `list()` | MCP servers to expose as tools. |
| `allowed_tools` | `List[str]` | — | Optional allowlist of namespaced tool names (e.g. 'dagster_plus__list_runs'), '*' wildcards supported (fnmatch), applied across every mcp_servers entry. Default: all discovered tools. A server can expose many tools the a… _(full docs in schema.json + component README)_ |
| `required_tool_calls` | `List[Union[str, List[str]]]` | — | Tool name(s)/fnmatch patterns the model MUST call at least once before it's allowed to finish -- a model that writes findings and then answers 'to be filed' without actually calling the filing tool is a real, repeatedly… _(full docs in schema.json + component README)_ |
| `on_required_tool_calls_missing` | `Literal['fail', 'warn']` | `"fail"` | What happens when required_tool_calls is set and still unsatisfied after the one reminder. 'fail' (default) raises, so the run fails and the reason is in the run's own failure message -- turns 'did it act' into a guarant… _(full docs in schema.json + component README)_ |
| `skill_keys` | `List[str]` | — | SkillResource resource_keys (from SkillResourceComponent) to make available to this agent. Each listed skill's name/description go into the agent's context up front; the full SKILL.md only loads if the agent actually calls load_skill. |
| `outcome_ledger_path` | `str` | — | Directory a ledger-aware tool server (github_pr_tools/linear_ticket_tools, its own ledger_path field pointed at this SAME directory) writes this run's consequential actions into, keyed by run_id -- read by the companion… _(full docs in schema.json + component README)_ |
| `decisions_marker` | `str` | `"decisions for you"` | Heading (case-insensitive) that starts the agent's 'decisions for a person' section at the end of its final answer. The lines under it fill the outcome asset's decisions_for_you ("none" gives nothing), and the answer tex… _(full docs in schema.json + component README)_ |
| `emit_outcome_asset` | `bool` | `false` | Build a companion '{asset_name}_outcome' asset (same partitions_def as this asset) that collapses this run's outcome-ledger entries (see outcome_ledger_path) plus this asset's own final_answer into {status, filed, would_… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition. |

[//]: # (FIELDS:END)
