# LiteLLM Agent

MCP client: verified with mcp 1.30.0 and 2.3.0.

> **🔑 API key required.** Calls an LLM provider via LiteLLM. Set the env var named by `api_key_env_var` (e.g. `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`).

Single-shot LLM **agent** with [Model Context Protocol](https://modelcontextprotocol.io) (MCP) tool support. Runs the standard tool-calling loop until the model returns a final answer or `max_iterations` is hit.

Different from the `litellm_inference_asset` / `openai_llm` / `anthropic_llm` family — those are **per-row chat completion** (one prompt → one response per DataFrame row, no tool loop). This component is **single-shot agentic** (one prompt → multi-turn tool-calling loop → final answer).

---

## How it works

1. On materialization, connects to every MCP server in `mcp_servers` (stdio subprocess or SSE HTTP).
2. Lists all tools from each server and registers them with the LLM under prefixed names (`<server_name>__<tool_name>` — no cross-server collisions).
3. Sends the system + user prompt with all tool defs to the LLM.
4. If the model emits tool calls, dispatches each to the owning MCP session and feeds the result back as a `role: tool` message. Loops up to `max_iterations`.
5. Stops when the model returns plain text (no tool calls) — that's the final answer.

## Prompt placeholders

`prompt` / `system_prompt` (and every stdio `mcp_servers[].env` value) support these
placeholders, substituted once per run:

| Placeholder | Value |
|---|---|
| `{run_id}` | This run's id. |
| `{partition_key}` | The run's partition key, if partitioned. |
| `{partition_keys.<dim>}` | One dimension of a multi-partition key. |
| `{tag.<key>}` | The Dagster run tag `<key>` -- any key, including slash-namespaced ones like `slack/thread_ts`. A tag that isn't set on the run leaves the placeholder untouched rather than substituting an empty string. |

`{tag.<key>}` is how a chat-triggered run (e.g. `slack_agent_request_sensor`) hands its own
identifiers into the prompt (`"Answer the Slack message {tag.slack/message_ts}..."`) **and** into
a spawned MCP tool's environment -- e.g. `env: {REQUESTER: "{tag.slack/user}"}` on a
`dagster_workflow_tools` server entry, so a write tool's authorization check gets the real
requester identity from a trusted, server-side source instead of a model-settable tool argument.

---

## Output

A Python dict carrying the full agent run:

| Field | Type | Description |
|---|---|---|
| `final_answer` | `str` | The model's last text response (the answer). |
| `iterations` | `int` | How many model calls were made. |
| `tool_calls_made` | `int` | Total tool invocations across all iterations. |
| `tool_call_details` | `list[dict]` | Per-call `{iteration, tool, args, result_preview, is_error}`. |
| `transcript` | `list[dict]` | Full OpenAI-shaped message list. |
| `stopped_reason` | `"final_answer" \| "max_iterations"` | Why the loop terminated. |
| `model` | `str` | Model string used. |
| `mcp_servers` | `list[str]` | Names of MCP servers that were connected. |
| `combined_server_instructions` | `str \| None` | Combined per-server usage guidance actually sent to the model this run (see "Per-server usage guidance" below). `None` when no server set any. |

Materialization metadata surfaces `final_answer` (as markdown), `iterations`, `tool_calls_made`, `tool_calls` (full JSON), `stopped_reason`, and (when set) `mcp_server_instructions` directly in the Dagster UI.

---

## `code_version` (staleness tracking)

The asset sets Dagster's `code_version` to a deterministic hash of this component's STATIC,
definition-time config: `prompt` text + `model` + the configured `mcp_servers` list (each entry's
name/transport/command/url, or just the `resource_key` string for a `server_resource_key` entry).
Editing the prompt, swapping the model, adding/removing/reordering-doesn't-matter an MCP server
entry all change this value -- so Dagster's freshness/staleness tracking, and anything downstream
keyed off `code_version` (e.g. `AutomationCondition.code_version_changed()`), correctly sees the
asset as stale the next time it runs.

**What it does NOT capture:** the live tool set an MCP server actually exposes. The real tool
list is only discovered at **run time** -- inside the agent loop, after each server's own
`initialize()`/`list_tools()` handshake completes -- never at `build_defs`/component-resolve
time, and `code_version` is a plain static string Dagster evaluates once at definition time. So if
an MCP server adds, removes, or changes a tool's schema without any change to this component's own
`prompt`/`model`/`mcp_servers` config, `code_version` will **not** change -- that drift is
invisible to this fingerprint. This matters most for `server_resource_key` entries: the hash
includes only the resource key string itself (not the shared `MCPServerResourceComponent`'s own
command/url, which isn't resolvable until `context.resources` is available at materialization
time), so two agents referencing the same key always hash identically regardless of what that
resource's server happens to expose live.

---

## MCP server config

Each entry in `mcp_servers` is one server connection:

**stdio** — most common, runs a subprocess:

```yaml
- name: fs
  type: stdio
  command:
    - npx
    - -y
    - "@modelcontextprotocol/server-filesystem"
    - /tmp
  env:                 # optional, extra env vars on the subprocess
    DEBUG: "1"
```

A stdio server's subprocess inherits this process's own environment (tokens, `DAGSTER_*`/`ENG_*`
settings, everything) -- `env:` only ADDS or overrides on top of that, it never replaces it. This
matters in production: without it, none of a Dagster+ deployment's own env vars would reach the
spawned tool server, and every tool call would fail as if those vars were never set. Don't rely
on `env:` to carry a secret, though -- a literal value there is templated into component config,
which is visible wherever that config is visible (the Dagster UI, `dg` output). A secret should
already be a real env var on the deployment (it's inherited automatically) or passed via
`headers_env` for an http/sse server.

**http** — streamable-HTTP, the modern MCP transport (what `claude mcp add --transport http` uses):

```yaml
- name: dgp
  type: http
  url: https://mcp.agent.dagster.cloud/mcp/
  headers:
    Dagster-Cloud-Organization: my-org
  headers_env:                # value read from env at materialization time
    Authorization: DAGSTER_PLUS_BEARER    # env var must hold "Bearer xyz123"
```

Use `headers` for non-secret values, `headers_env` for any header carrying a secret.

**sse** — legacy server-sent events (kept for compatibility):

```yaml
- name: time
  type: sse
  url: "http://localhost:3030/sse"
  headers: { X-Tenant: acme }
```

Reference of public MCP servers: [github.com/modelcontextprotocol/servers](https://github.com/modelcontextprotocol/servers). Includes filesystem, git, GitHub, GitLab, Postgres, SQLite, Brave Search, Puppeteer, Slack, and more. The Dagster+ MCP at `mcp.agent.dagster.cloud/mcp/` exposes 34 tools across runs, assets, deployments, alerts, issues, and metrics.

### Per-server usage guidance (`instructions`)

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

---

## Skills (`skill_keys`)

A PARALLEL mechanism to `mcp_servers`, for Agent Skills instead of MCP tools. Register a skill once with `SkillResourceComponent` (see `resources/skill_resource`), then reference it by `resource_key`:

```yaml
skill_keys:
  - pdf_report_skill
```

Each listed skill's name/description is resolved (at materialization time, via `context.resources`) and appended to the system prompt up front — cheap, no I/O. Two tools are added to the same tool-calling loop MCP tools go through:

- **`load_skill(name)`** — fetches the skill's full `SKILL.md` body. Only called once the model actually decides to use that skill (progressive disclosure, not inlining every skill's full instructions into every prompt).
- **`read_skill_file(name, relative_path)`** — reads one bundled file alongside the skill (a reference doc, template, script, ...), by path relative to the skill's folder.

A `skill_keys` entry that doesn't resolve to a registered resource (or resolves to something that isn't a `SkillResource`) raises immediately, naming the key — this is the earliest point this component's own code can check it, since Dagster only binds cross-component resources at run time.

When `skill_keys` is configured, output metadata gains:

| Field | Type | Description |
|---|---|---|
| `skills_available` | `json` | Each configured skill's `{key, name, description}`. |
| `skills_loaded` | `json` | Names of skills whose `load_skill` was actually called this run. |
| `skill_load_count` | `int` | Total `load_skill` calls made (every call counts, including repeat loads of the same skill — `read_skill_file` calls don't count toward this). |

The asset is also tagged `dagster-community/skill` (comma-joined `skill_keys`, with any character outside Dagster's strict tag-value allowlist swapped for `-`).

---

## Making sure the model actually acts (`required_tool_calls`)

A model that writes up findings and then answers "to be filed" without ever calling the filing
tool is a real, repeatedly observed failure mode -- prompt wording alone doesn't reliably prevent
it. `required_tool_calls` turns "did it act" from a hope into a guarantee:

```yaml
required_tool_calls:
  - dagster_plus__open_issue          # must be called at least once
  - [dagster_plus__propose_fix, dagster_plus__open_issue]  # "any of" group -- either satisfies it
on_required_tool_calls_missing: fail   # default; "warn" never raises, just reports it instead
```

Each entry is a namespaced tool name or fnmatch pattern (required), or a list of them (an "any
of" group, satisfied by calling any one). When the model tries to stop without having called
every required entry, it gets exactly ONE reminder message -- consuming one of `max_iterations`'
own rounds, not extra budget -- and a chance to call them before finishing. Whether a matched
call itself succeeded or errored doesn't matter, only whether it was attempted.

If it still hasn't called them after that: `on_required_tool_calls_missing: fail` (the default)
raises, so the run fails and the reason is in the run's own failure message. `warn` never raises;
instead the result -- and the `_outcome` companion asset, when `emit_outcome_asset` is on --
carries `required_tools_missing`, the list of entries still unsatisfied (empty when everything
required was called).

---

## Provider errors show the real reason, not an `ExceptionGroup`

A provider error (an expired key, a quota limit, a rate limit) raised while the agent loop's MCP
stdio client is still open gets wrapped by anyio's `TaskGroup` during the client's teardown --
without this fix, the step failure reads `ExceptionGroup: unhandled errors in a TaskGroup (1
sub-exception)`, with the real error buried one or more levels inside it and nothing in the
message pointing at the provider at all. This was reported from production: an OpenAI
`insufficient_quota` rejection on the very first request cost an hour of debugging before anyone
suspected it wasn't an MCP problem.

The asset body now unwraps any such group down to the real leaf error and raises a clean
`dagster.Failure` instead, with the provider, HTTP status, and message both in the failure
description and as structured metadata (`error_class`, `provider`, `status_code`,
`error_message`) -- visible on the run's own failure event, no digging through a nested group
required. An error that was never wrapped in the first place (most errors, outside the narrow
MCP-teardown window) passes through completely unchanged.

To catch a bad key or an exhausted quota *before* a real agent run hits it, pair this component
with [`model_provider`](../model_provider)'s live-connectivity check -- see that component's
README for how to wire it to a schedule and a Dagster+ alert.

---

## Telling the agent what's deliberate (`context_notes`)

An advisor agent once filed "disable the artificial flakiness" against a demo repository whose
whole point is the artificial flakiness. `context_notes` is free text appended to the resolved
system prompt under its own heading, for exactly that: a demo's deliberate instability, a test
fixture that's supposed to fail, a known limitation that isn't a bug.

```yaml
context_notes: |
  This is a demo repository. The flakiness in retry_handler.py is deliberate (it's the point
  of the demo) -- do not propose fixing it. test_flaky_retry failing twice before passing is
  expected, not a bug.
```

This isn't a substitute for having the agent read the repo's own README/CONTRIBUTING first --
put that instruction in `prompt` or `system_prompt` instead. `context_notes` is for the handful
of things worth saying explicitly even after that, or for a repo with no such doc at all.

---

## A readable outcome (`drafts` metadata)

When `emit_outcome_asset` is on, the companion `{asset_name}_outcome` asset's `drafts` metadata
is one markdown blob with the full title and body of everything the ledger recorded -- each
issue or PR actually filed, or drafted in `practice_mode` -- so a person can read what the agent
did (or would have done) straight from the Dagster UI, without digging through tool-call logs or
clicking through to GitHub/Linear. Built from the same ledger entries as `filed`/`would_file`;
`github_pr_tools`/`linear_ticket_tools` pass the full `title`/`body` through to the ledger even
when the underlying GitHub/Linear API response doesn't echo them back. Reads
`"Nothing was filed or drafted."` when the run's ledger is empty.

The outcome's `status` is one of: `needs_human` (a `decision_needed` ledger entry), `filed` (anything was filed),
`practice` (only `would_file` entries: practice mode drafted, nothing was filed), `refused`, or `nothing_new`
(no entries at all). Its `summary` metadata is the final answer up to a trailing `decisions_marker` section
(default "Decisions for you", 700 chars); the lines under that section are added to `decisions_for_you` as strings
("none" adds nothing) and never change `status`. (Before this, `filed` and `practice`/`nothing_new` all read `ok`.)

---

## First run on a real repository

1. Set `practice_mode_env_var` on the tool server (e.g. `github_pr_tools`) to the NAME of an env var, and set that env var in the deployment you are testing (a Dagster+ branch deployment is ideal; leave it unset in the full deployment).
2. Turn on `emit_outcome_asset` and run the agent. It reads everything for real but files nothing: the outcome's `status` is `practice`, `drafts` holds the full text of what it would have opened, and `would_file` lists each entry.
3. Read `drafts` and `would_file`, adjust the prompt or scope rules, and repeat. A run that found nothing reads `nothing_new`.
4. Unset the env var. The same YAML now acts for real and the outcome reads `filed`.

## Run pod memory

An agent run holds the model conversation, every tool result, and any MCP server subprocesses in one process, so give the run pod a few GB. A pod left at 1Gi was OOMKilled mid-run. On Kubernetes set it per code location in `dagster_cloud.yaml`:

```yaml
locations:
  - location_name: agents
    container_context:
      k8s:
        run_k8s_config:
          container_config:
            resources:
              limits:
                memory: 4Gi
              requests:
                memory: 2Gi
```

## When to use this vs. other components

| Use case | Component |
|---|---|
| Enrich each row of a DataFrame with an LLM | `litellm_inference_asset` |
| Per-row structured-output extraction with Pydantic | `litellm_structured_output` |
| Per-row single tool call (no loop) | `litellm_function_calling` |
| Embed a corpus + retrieve + generate | `rag_pipeline` |
| **Single agent run that uses tools to answer one question, multi-vendor** | **`litellm_agent` ← this component** |
| OpenAI-only agent (skip the LiteLLM dep) | `openai_agent` |
| Anthropic-only agent (skip the LiteLLM dep) | `anthropic_agent` |
| Gemini-only agent (skip the LiteLLM dep) | `gemini_agent` |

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
| `resource_key` | `str` | — | Name (resource_key) of a LiteLLM connection in this project. Its login is used instead of the connection settings here. |
| `api_key_env_var` | `str` | — | Env var holding the provider API key. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'litellm']. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |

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
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values} dicts. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on failure (transient API / network). |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries. |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | `"gpt-5.4-mini"` | LiteLLM model string (e.g. gpt-4o, claude-haiku-4-5-20251001, gemini/gemini-3.8-flash). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `system_prompt` | `str` | — | System prompt prepended to the message list. |
| `prompt_version` | `str` | — | Human-readable version label for prompt/system_prompt (e.g. 'v3' or a git sha). Surfaced as llm/prompt_version materialization metadata next to llm/model, llm/input_tokens, llm/output_tokens, llm/cost_usd and llm/calls_m… _(full docs in schema.json + component README)_ |
| `context_notes` | `str` | — | Free text appended to the system prompt under its own heading, naming what's deliberate in the repo/environment this agent reviews -- a demo's artificial flakiness, a test fixture that's supposed to fail, a known limitat… _(full docs in schema.json + component README)_ |
| `api_base_env_var` | `str` | — | Env var holding a custom API base URL (proxies, self-hosted). |
| `temperature` | `float` | `0.0` | Sampling temperature. |
| `max_tokens` | `int` | `2048` | Max tokens per model call. |
| `reasoning_effort` | `str` | — | Reasoning-model effort level: 'low' \| 'medium' \| 'high'. Forwarded to OpenAI o1/o3 and Gemini 2.5+ reasoning models (silently dropped for other providers). |
| `thinking_budget` | `int` | — | Max reasoning-trace tokens. Forwarded to Gemini 2.5+ (native `thinking_budget`) and Anthropic thinking mode (auto-mapped to `thinking: {type: enabled, budget_tokens: N}`). On Gemini, set 0 for short structured outputs to… _(full docs in schema.json + component README)_ |
| `prompt_caching` | `bool` | `false` | Anthropic prompt caching. When true AND the model is Anthropic-family (claude / anthropic / bedrock/anthropic.), wraps the system prompt with `cache_control: {type: ephemeral}` so subsequent runs within ~5 min hit the ca… _(full docs in schema.json + component README)_ |
| `max_iterations` | `int` | `10` | Max tool-call rounds before bailing. |
| `mcp_servers` | `List[MCPServerSpec]` | `list()` | List of MCP servers to expose as tools. Empty list = no tools (chat-only). |
| `allowed_tools` | `List[str]` | — | Optional allowlist of namespaced tool names (e.g. 'dagster_plus__list_runs'), '*' wildcards supported (fnmatch), applied across every mcp_servers entry. Default: all discovered tools. A server can expose many tools the a… _(full docs in schema.json + component README)_ |
| `required_tool_calls` | `List[Union[str, List[str]]]` | — | Tool name(s)/fnmatch patterns the model MUST call at least once before it's allowed to finish -- a model that writes findings and then answers 'to be filed' without actually calling the filing tool is a real, repeatedly… _(full docs in schema.json + component README)_ |
| `on_required_tool_calls_missing` | `Literal['fail', 'warn']` | `"fail"` | What happens when required_tool_calls is set and still unsatisfied after the one reminder. 'fail' (default) raises, so the run fails and the reason is in the run's own failure message -- turns 'did it act' into a guarant… _(full docs in schema.json + component README)_ |
| `skill_keys` | `List[str]` | — | SkillResource resource_keys (from SkillResourceComponent) to make available to this agent. Each listed skill's name/description go into the agent's context up front; the full SKILL.md only loads if the agent actually calls load_skill. |
| `tool_result_preview_chars` | `int` | `500` | How many characters of each tool result are kept in the run's tool_calls metadata (and result). The default keeps metadata small; raise it when something reads the results back, like a grounding check that compares answe… _(full docs in schema.json + component README)_ |
| `include_reasoning` | `bool` | `false` | Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think>. The thinking is always stripped from the transcript and final_answer; when true it is also returned as a 'reasoning' key in the result dict (all itera… _(full docs in schema.json + component README)_ |
| `outcome_ledger_path` | `str` | — | Directory a ledger-aware tool server (github_pr_tools/linear_ticket_tools, its own ledger_path field pointed at this SAME directory) writes this run's consequential actions into, keyed by run_id -- read by the companion… _(full docs in schema.json + component README)_ |
| `decisions_marker` | `str` | `"decisions for you"` | Heading (case-insensitive) that starts the agent's 'decisions for a person' section at the end of its final answer. The lines under it fill the outcome asset's decisions_for_you ("none" gives nothing), and the answer tex… _(full docs in schema.json + component README)_ |
| `emit_outcome_asset` | `bool` | `false` | Build a companion '{asset_name}_outcome' asset (same partitions_def as this asset) that collapses this run's outcome-ledger entries (see outcome_ledger_path) plus this asset's own final_answer into {status, filed, would_… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition. |

[//]: # (FIELDS:END)

## Reasoning models (Qwen3, DeepSeek-R1, ...)

Reasoning models inline their chain of thought as `<think>...</think>`. The component strips it from the model's reply *before* parsing/storing, so the output is the clean answer (non-reasoning models are unaffected). Set `include_reasoning: true` to keep the thinking: the result dict gains a `reasoning` key (all iterations joined; `null` if none) and a `reasoning` metadata entry. `ollama/...` models are routed to LiteLLM's `ollama_chat/` when MCP tools are present (the `/api/generate` route has no tool support), and `<tool_call>{...}</tool_call>` emitted as plain text is recovered into real tool calls.
