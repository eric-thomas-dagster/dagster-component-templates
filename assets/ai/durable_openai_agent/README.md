# durable_openai_agent

Runs a real **`openai-agents` SDK** agent (`agents.Agent` / `agents.Runner` — the actual Agents
SDK, not the raw `openai` client `openai_agent`/`litellm_agent` use) wrapped in a retry-safe
**replay journal**, so a Dagster `retry_policy` retry after a mid-run crash doesn't re-bill LLM
calls — or re-fire hosted tool side effects — that already completed.

## Why

Agents SDK agents run durably with a replay journal keyed by a fingerprint of each LLM call. On a retry, any call whose fingerprint is already
journaled is served from the journal instead of hitting the API again — only the first
genuinely new call (and everything after it) actually runs. That pattern is built here onto Dagster's own `retry_policy` using the SDK's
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
- **`journal_dir` must be visible to every attempt of a retried step.** Confirmed live on
  Dagster+ Serverless (2026-12-01): a retry of the same run keeps the same local disk, so the
  plain local-path default works there, not just for an in-process/single-worker executor. A
  distributed executor that spins a genuinely fresh pod per retry attempt (rather than retrying
  within the same run worker) is still a real case this component doesn't handle on its
  own — point `journal_dir` at a mounted shared volume in that case, or use the optional
  `state_store_resource_key` backend below instead of a plain path.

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

**When the resumed run dies.** If Dagster or the machine is restarted before the resumed run
begins or while it works, the sensor notices (about 10 minutes after the run's last sign of life)
and requests another one, up to 3 times. The replay journal belongs to the approved request, not to
one run, so model calls and tools that finished aren't done again; a tool that was in the middle of
its work is. A resumed run that *fails* is not repeated by itself: approve again to retry. Every
request needs its own decision, also when the agent asks for the same call on another day.

Scope: one decision (approve/reject) applies to every pending tool call shown in the SAME park
cycle — no per-call granularity within one pause. `max_resumes` bounds repeated park cycles for
one logical run (an agent that keeps requesting new approval-gated calls fails loudly instead
of parking forever). Only local function tools can be approval-gated — hosted tools have no
user-supplied callable to pause.

## Optional: backing the journal and checkpoint with `state_store_resource_key`

By default the replay journal (`journal_dir`) and the HITL `RunState` checkpoint (a
`checkpoints/` subfolder under `approval_dir`) are plain local/fsspec JSON files. Set
`state_store_resource_key` to a [`state_store_resource`](../../../resources/state_store_resource)
instance's `resource_key` instead, and both move into that resource's `get`/`set`/`clear` store
(local path or `s3://`/`gs://`/... via fsspec, same as `journal_dir`/`approval_dir` support
today — the difference is one shared, reusable resource other components can also use, instead
of each component inlining its own file I/O).

**`approval_dir` is still required whenever `tools_requiring_approval` is set, resource or
not.** The pending-approval record itself — the thing `slack_approval_gate`/`teams_approval_gate`
read and write — always stays a real file there; those gates were not changed to know about
`state_store_resource_key`, and shouldn't need to be. Only the RunState checkpoint *blob*
(nothing outside this component ever reads it directly) moves into the resource — the pending
record's `checkpoint_path` field then holds a state-store key instead of a file path, and a new
`checkpoint_backend` field (`"file"` or `"resource"`) says which.

```yaml
type: dagster_community_components.DurableOpenAIAgentComponent
attributes:
  asset_name: account_closure_agent
  prompt: "Close account 4821 per the customer's request."
  tools:
    - myproject.tools:close_account
  tools_requiring_approval:
    - myproject.tools:close_account
  approval_dir: /var/dagster/account_closure_approvals   # still required -- the pending record stays a file here
  state_store_resource_key: durable_agent_state           # journal + RunState checkpoint move here instead
```

paired with, elsewhere in the same project's `defs/`:

```yaml
type: dagster_community_components.StateStoreResourceComponent
attributes:
  resource_key: durable_agent_state
  storage_uri: s3://my-bucket/dagster/durable-openai-agent-state
```

## Known Dagster+ Serverless compatibility note

Confirmed live (2026-12-01): deploying this component to Dagster+ Serverless hits two real
crashes caused by Serverless's own injected OpenTelemetry auto-instrumentation layer shadowing
a couple of common libraries with older copies — not a bug in this component's own code:

- **Code-server boot crash** (`VersionError: Detected incompatible Protobuf Gencode/Runtime
  versions`): the latest `dagster` pulls `protobuf` 7.x; Serverless's injected OTel layer ships
  an older protobuf *runtime* (6.33.6). Fixed by pinning `protobuf==6.33.6` (already in this
  component's `requirements.txt`) — resolves cleanly against `dagster`'s own constraint, no
  `dagster` downgrade needed.
- **First-run crash** (`ImportError: cannot import name 'sentinel' from 'typing_extensions'`,
  inside `anyio`): Serverless's injected layer also shadows `typing_extensions` with a copy
  older than 4.14.0 (when `sentinel` was added); `anyio` 4.11+ imports it internally. Fixed by
  pinning `anyio>=4.10,<4.11` (already in `requirements.txt`) — the last release before `anyio`
  started needing it.

Neither pin matters for local dev or Hybrid deployments — only Serverless's auto-instrumentation
layer causes this. If a future `openai-agents`/`openai` release needs a newer `anyio`/`protobuf`
than these pins allow, re-check whether Serverless's own OTel layer has caught up before
loosening them.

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
| `resource_key` | `str` | — | Name (resource_key) of a OpenAI connection in this project (a openai_resource component). It fills in whichever of these are left empty: api_key_env_var. |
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
| `model` | `str` | `"gpt-5.4-mini"` | OpenAI model id (e.g. gpt-4o, gpt-5.4-mini). |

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
| `state_store_resource_key` | `str` | — | Optional StateStoreResource resource_key (from StateStoreResourceComponent) to persist the replay journal and HITL RunState checkpoints in, instead of journal_dir / approval_dir's checkpoints/ subfolder. Ignored when uns… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.DurableOpenAIAgentComponent
attributes:
  asset_name: support_triage_agent
  prompt: "Triage the latest support ticket and recommend a next action."
  instructions: "You are a support triage assistant. Be concise."
  model: gpt-5.4-mini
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

## Walkthrough demo

Three live end-to-end demos, one per capability:

- [`durable_openai_agent.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/durable_openai_agent.md) — a flaky tool proving the replay journal doesn't re-bill a completed LLM turn on retry.
- [`durable_openai_agent_hitl.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/durable_openai_agent_hitl.md) — human-in-the-loop park/resume, approved via an unmodified `slack_approval_gate`/`teams_approval_gate`.
- [`durable_openai_agent_state_store.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/durable_openai_agent_state_store.md) — the same replay journal, `StateStoreResource`-backed.
