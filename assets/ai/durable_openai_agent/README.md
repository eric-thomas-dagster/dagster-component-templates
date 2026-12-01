# durable_openai_agent

Runs a real **`openai-agents` SDK** agent (`agents.Agent` / `agents.Runner` — the actual Agents
SDK, not the raw `openai` client `openai_agent`/`litellm_agent` use) wrapped in a retry-safe
**replay journal**, so a Dagster `retry_policy` retry after a mid-run crash doesn't re-bill LLM
calls — or re-fire hosted tool side effects — that already completed.

## Why

OpenAI's own docs list Airflow (via `apache-airflow-providers-common-ai`'s `run_durably_sync`)
as a preferred way to run Agents SDK agents durably. The actual mechanism: a replay journal
keyed by a fingerprint of each LLM call. On a retry, any call whose fingerprint is already
journaled is served from the journal instead of hitting the API again — only the first
genuinely new call (and everything after it) actually runs. That's a generic pattern, not an
Airflow-only trick, so it's ported here onto Dagster's own `retry_policy` using the SDK's
public `agents.models.interface.Model` extension point, with the journal stored as a plain
JSON file.

## Scope (v1, deliberate — not an oversight)

- **Hosted tools** (`enable_web_search`, `enable_code_interpreter`, `enable_file_search`) are
  fully covered by the model-response journal with zero extra code — their execution happens
  server-side, and the result arrives embedded in the same `ModelResponse` the journal already
  caches.
- **Local function tools** (`tools`, dotted `module:function` paths) get their own journal
  layer, fingerprinted by tool name + args, since their side effects run locally, not inside
  the model response.
- **MCP servers and guardrails are not supported.** MCP tool dispatch in this SDK runs through
  separate local orchestration that isn't captured by either journal above — it would need its
  own layer to be durable. Scoped out to keep this component correct and bounded rather than
  silently non-durable for that case.
- **`journal_dir` must be visible to every attempt of a retried step** — the same local disk
  (fine for an in-process/single-worker executor) or a shared/mounted path for a distributed
  step launcher that spins a fresh pod per retry. There's no cloud-bucket journal backend here;
  on a distributed executor with no shared filesystem, point `journal_dir` at a mounted shared
  volume, or this component's durability guarantee doesn't hold.

## Human-in-the-loop (HITL) tool approval

Set `tools_requiring_approval` (a subset of `tools`) + `approval_dir` and the agent pauses
instead of invoking those specific local function tools — the real `openai-agents` SDK's
`needs_approval` mechanism (`agents.function_tool(..., needs_approval=True)`). Dagster has no
native run-pause (`RunStatus` has no PAUSED), so "resume" is always a second run, same pattern
`agentic_pipeline`'s own `approve: {mode: park}` step uses: the run ends **successfully** (not a
failure) with the agent's `RunState` checkpointed to `approval_dir` and a pending-approval
record written next to it; a generated `{asset_name}_approval_resume_sensor` watches for a
decision and fires a new `RunRequest` that resumes the exact paused conversation.

**No new gate component or `target` mode needed.** The pending record is written in the SAME
shape `agentic_pipeline`'s own `approve` step uses (`key`, `fingerprint`, `summary`/`preview`,
`approve_by_writing`) — the one subset of fields [`slack_approval_gate`](../../ai/slack_approval_gate)'s
and [`teams_approval_gate`](../../ai/teams_approval_gate)'s existing `target: agentic_pipeline`
code actually reads. Point an unmodified instance of either at this component's `approval_dir`
and it approves/rejects these tool calls exactly the way it already approves parked pipeline
steps — proven by a real, passing end-to-end test in each gate's own test suite
(`test_durable_openai_agent_target.py`), not just claimed here.

```yaml
type: dagster_community_components.DurableOpenAIAgentComponent
attributes:
  asset_name: account_closure_agent
  prompt: "Close account 4821 per the customer's request."
  tools:
    - myproject.tools:close_account
  tools_requiring_approval:
    - myproject.tools:close_account
  approval_dir: /var/dagster/account_closure_approvals
  park_expires_hours: 24
  on_approval_timeout: reject
```

```yaml
# Completely unmodified slack_approval_gate -- it doesn't know or care that the pending
# records it's watching came from durable_openai_agent instead of agentic_pipeline.
type: dagster_community_components.SlackApprovalGateComponent
attributes:
  asset_name: account_closure_gate
  target: agentic_pipeline
  approval_dir: /var/dagster/account_closure_approvals
  slack_channel: C0123456789
  approver_allowlist: [U_ONCALL]
  required_approvers: 1
```

Scope: one decision (approve/reject) applies to every pending tool call shown in the SAME park
cycle — no per-call granularity within one pause. `max_resumes` bounds repeated park cycles for
one logical run (an agent that keeps requesting new approval-gated calls fails loudly instead
of parking forever). Only local function tools can be approval-gated — hosted tools have no
user-supplied callable to pause.

## `durable_openai_agent` vs `openai_agent`

Use **`durable_openai_agent`** when the agent's tools are hosted tools and/or local function
tools you list in `tools`, you're using `retry_policy`, and you want retries to not re-bill
completed turns.

Use **[`openai_agent`](../openai_agent)** when you need MCP tool servers, skills, the
outcome-ledger machinery, or hosted-code-execution file uploads — none of that is replicated
here; `openai_agent` has no replay journal, so a retry there re-runs the whole agent from
scratch.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. |
| `prompt` | `str` | User prompt sent to the agent. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `api_key_env_var` | `str` | `"OPENAI_API_KEY"` | Env var holding the OpenAI API key. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'openai']. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |
| `automation_condition` | `Any` | — | AutomationCondition for this asset. In YAML, write as a Jinja template against the dg namespace, e.g. '{{ dg.AutomationCondition.eager() }}' — Dagster's component loader resolves it to the actual AutomationCondition object. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on failure. Defines a RetryPolicy — this is what the replay journal protects. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default — same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | `"gpt-4o-mini"` | OpenAI model id (e.g. gpt-4o, gpt-4o-mini). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `instructions` | `str` | — | Agent instructions (system prompt). |
| `max_turns` | `int` | `10` | Max agent-loop turns before `agents.MaxTurnsExceeded` is raised. |
| `journal_dir` | `str` | `"/tmp/dagster_durable_openai_agent_journal"` | Directory the replay journal is written under (one subfolder per run_id). Must be visible to EVERY attempt of a retried step — the same local disk (fine for an in-process/single-worker executor) or a shared/mounted path… _(full docs in schema.json + component README)_ |
| `tools` | `List[str]` | — | Local function tools, as 'module.path:function_name' references (colon-separated). Each resolved callable is wrapped with `agents.function_tool` AND its own replay journal entry (fingerprinted by name + args), so a retry… _(full docs in schema.json + component README)_ |
| `enable_web_search` | `bool` | `false` | Enable OpenAI's hosted web_search tool. |
| `enable_code_interpreter` | `bool` | `false` | Enable OpenAI's hosted code_interpreter tool (auto-provisioned container). |
| `enable_file_search` | `bool` | `false` | Enable OpenAI's hosted file_search tool. Requires file_search_vector_store_ids. |
| `file_search_vector_store_ids` | `List[str]` | — | Vector store ids to search. Required when enable_file_search is true. |
| `tools_requiring_approval` | `List[str]` | — | Subset of `tools` (same 'module.path:function_name' strings) that pause the run for human approval instead of invoking immediately -- the real openai-agents SDK's `needs_approval` mechanism (`agents.function_tool(..., ne… _(full docs in schema.json + component README)_ |
| `approval_dir` | `str` | — | Directory for HITL pending-approval records and RunState checkpoints (local path, or 's3://'/'gs://'/'abfs://' via fsspec). Required when `tools_requiring_approval` is set. Pending records are written in the SAME shape a… _(full docs in schema.json + component README)_ |
| `park_expires_hours` | `float` | — | Hours a parked approval may wait before `on_approval_timeout` applies. Omit for no expiry. |
| `on_approval_timeout` | `Literal['reject', 'fail']` | `"reject"` | What the resume sensor does when `park_expires_hours` elapses with no decision written: 'reject' (default) resumes the run treating every pending tool call as rejected; 'fail' stops polling that approval and leaves it pa… _(full docs in schema.json + component README)_ |
| `max_resumes` | `int` | `3` | Safety bound on repeated park cycles for one logical run -- if the agent keeps requesting new approval-gated calls past this many resumes, the run fails loudly instead of parking forever. |
| `approval_poll_interval_seconds` | `int` | `30` | How often the generated `{asset_name}_approval_resume_sensor` checks `approval_dir` for a decision. Only relevant when `approval_dir` is set. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.DurableOpenAIAgentComponent
attributes:
  asset_name: support_triage_agent
  prompt: "Triage the latest support ticket and recommend a next action."
  instructions: "You are a support triage assistant. Be concise."
  model: gpt-4o-mini
  api_key_env_var: OPENAI_API_KEY
  enable_web_search: true
  journal_dir: /var/dagster/durable_openai_agent_journal
  retry_policy_max_retries: 3
  retry_policy_delay_seconds: 30
```

Local function tools:

```yaml
attributes:
  asset_name: db_lookup_agent
  prompt: "Look up account 4821 and summarize its status."
  tools:
    - myproject.tools:lookup_account
```

Each entry resolves to a plain Python callable (`def lookup_account(account_id: str) -> dict: ...`),
wrapped with `agents.function_tool` and its own replay-journal entry.
