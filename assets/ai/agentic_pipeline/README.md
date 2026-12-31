# AgenticPipelineComponent

**One YAML file. Whole agentic pipeline.** Sibling of `polars_pipeline`, `warehouse_pipeline`, `pyspark_pipeline`, `snowpark_pipeline`, `ml_pipeline` — the "pipeline component" family, for LLM / agent workflows.

Standardize what an agentic pipeline looks like across your org. `source` + `steps` + `outputs`. Reviewers scan a fixed schema, CI validates against one shape, new hires learn one file and can build any agentic workflow.

**Full worked examples** (every one run for real, output genuine, not illustrative):

- [`examples/support_ticket_triage/`](examples/support_ticket_triage/README.md) — agent categorizes tickets by severity, a real existing `FilterComponent` deterministically keeps only the severe ones (via `invoke_component`, no reimplementation, no new lineage node), then `delegate` dynamically routes to whichever registered agent is actually tagged `capabilities: [triage]` — with a second, deliberately-wrong-capability agent registered alongside it to prove the filtering really works.
- [`examples/document_summarization/`](examples/document_summarization/README.md) — one `delegate` step, structured output (`summary` + `action_items`), extracted verbatim from a real sample document.
- [`examples/route_to_specialist/`](examples/route_to_specialist/README.md) — three registered specialist agents, **no** `required_capabilities` set — proves the picker LLM does genuine semantic matching (billing/technical/general question → correct specialist, verified with three different real questions).
- [`examples/debate_best_answer/`](examples/debate_best_answer/README.md) — two debater agents (shared capability tag, distinguished by semantics) + one arbitrator (distinct tag), joined with typed `inputs:` ports into a final verdict that genuinely weighs both arguments.
- [`examples/governed_invoice_matching/`](examples/governed_invoice_matching/README.md) — cascade → decide → verify → approve (exceptions only) → record, with a pipeline policy and a per-step policy; run end to end in tests with the model call scripted (not yet against a live model).
- [`examples/qwen_local_agent/`](examples/qwen_local_agent/README.md) — **new, not yet run against a live Ollama**: a local-Qwen3 `tool_use_loop` confined by a `policy:` (read-only folder, no writes, env/host allowlists, budget). Enforcement is covered by the component's tests; see the README for exactly what is and isn't verified.
- [`examples/pipeline_incident_triage/`](examples/pipeline_incident_triage/README.md) — the first `tool_use_loop` showcase: one agent, three REAL tools (a live vendor status-page check, a real `git log`, a real runbook search), iterating freely until it has enough evidence to decide "wait, don't debug" vs. actually troubleshoot. Caught Snowflake's status page actually degraded, live, mid-build.

## Reasoning models, local models (Qwen, DeepSeek-R1) and agent policy

**Reasoning output.** Models that think out loud (Qwen3, DeepSeek-R1, ...) often inline `<think>…</think>` in the reply.
Every model call now splits it off: the step's `text` is the clean answer (so JSON parsing, routing and `classify`/`extract`
keep working), and the thinking is attached as `<step>__reasoning` metadata (markdown, per model). Provider-supplied
`reasoning_content` is kept the same way. A truncated, never-closed `<think>` yields reasoning and no answer rather than a
mangled answer.

**Ollama / local models.** `model: ollama/<name>` works with any LiteLLM-reachable local server (`api_base_env_var` for a
remote one, or vLLM/LM Studio via their OpenAI-compatible URL). When tools are involved the model is routed to
`ollama_chat/` (the route with tool support) and `tool_choice: required` is downgraded to `auto`; a `<tool_call>{…}</tool_call>`
the server did not parse is recovered. See [`examples/qwen_local_agent/`](examples/qwen_local_agent/README.md).

**`policy:` -- guardrails on what the agent can do.** Omit it and nothing changes. Set it and the pipeline enforces, at its
own boundary, which env vars it may read (and hand to MCP subprocesses), which paths it may read/write, which hosts it may
call, which tools the model may see and with what arguments, which components `invoke_component` may run, and a budget
(cost / tokens / model calls / seconds). Typos in the block fail at load time. Denied tool calls are returned to the model
as an error so it can adapt; other violations raise `PolicyViolation` (or just log with `on_violation: warn`). Usage and
violations are recorded on each step as `<step>__policy_usage` / `<step>__policy_violation_detail`.

```yaml
policy:
  env:        {allow: [OPENAI_API_KEY, "MCP_*"]}
  filesystem: {read: [./data], write: [./out]}
  network:    {allow_hosts: [api.openai.com, "*.corp.example.com"]}
  tools:
    deny: ["*delete*", "*write*"]
    max_calls_per_run: 20
    arg_rules: [{tool: "fs__*", arg: path, under: [./data]}]     # also: hosts, allow_regex, deny_regex
  components: {allow: [FilterComponent]}
  budget: {max_cost_usd: 0.50, max_llm_calls: 40, max_seconds: 300}
```

### Cross-run budgets, circuit breaker, spend metadata

`budget.max_cost_usd` etc. cap ONE run. To cap spend across runs, give the budget a durable `ledger` and add per-day / month /
partition caps:

```yaml
policy:
  budget:
    max_cost_usd: 0.50                      # per run (unchanged)
    max_cost_usd_per_day: 25                # UTC day, summed over every run sharing the ledger
    max_tokens_per_day: 5000000
    max_cost_usd_per_month: 400
    max_cost_usd_per_partition: 2.00        # all runs of one partition key
    ledger: {dir: s3://my-bucket/agentic-ledger, compact_after_days: 7}   # local path or any fsspec URL
    breaker: {trip_after_violations: 3, cool_down_minutes: 60}            # optional, window_minutes defaults to the cool-down
    on_unknown_cost: warn                   # warn (default) | fail
```

- Before every LLM call the ledger total (which already includes this run's earlier calls) is checked against each cap: spent >= cap
  refuses the call; after a call, spent > cap reports "exceeded". Both go through the normal `on_violation` (`fail` raises `PolicyViolation`
  naming the cap, the spent amount and the scope key such as `day '2026-10-23'`; `warn` logs and continues). There is no `skip` mode.
- **Ledger layout / concurrency.** One small JSON file per (run, step) under `day/<date>/`, `month/<yyyy-mm>/`, `partition/<key>/`, written with
  atomic replace by that run only, so concurrent runs never lose each other's entries; readers sum the directory. Re-writing the same
  (run_id, step) is idempotent (per-field max), so a retried or re-delivered step is not double counted; the flip side is that a retry
  inside the same run that spends more than the failed attempt only adds the difference. **Read cost:** every cap check lists and reads the
  entries of up to three directories, per LLM call. `compact_after_days` folds older entries into one `_compacted-*.json` (idempotent even if two
  runs compact at once). Caps are enforced against what is in the ledger: a ledger that is unreachable fails the run (fail closed).
- **Circuit breaker.** Every budget violation (per-run or cross-run) is recorded in the ledger. After `trip_after_violations` of them within the
  window no LLM call starts until `cool_down_minutes` after the tripping violation; the error says when it re-opens. The breaker refuses even
  under `on_violation: warn`.
- **Unknown cost.** `litellm.completion_cost` has no price for some models (local, new, custom). Token caps still work. If a cost cap is set,
  such a call logs ONE warning per run (`warn`) or raises (`fail`); it is counted as `agentic_step_unknown_cost_calls` and contributes $0 to
  every total, so cost caps under-count for those models.
- Step policies may use the per-day/month/partition caps (checked against the pipeline's ledger) but not `ledger`/`breaker` themselves.

**Spend metadata (always emitted, no policy needed).** Every asset gets `agentic_step_cost_usd`, `agentic_step_tokens`,
`agentic_step_llm_calls`, `agentic_step_tool_calls`, `agentic_step_unknown_cost_calls`. The first emitted asset also carries the run totals as
numeric metadata: `agentic_cost_usd`, `agentic_tokens`, `agentic_llm_calls`, `agentic_tool_calls`, `agentic_latency_ms`,
`agentic_budget_violations`, and with a ledger `agentic_spent_today_usd` (+ `agentic_remaining_today_usd` when a daily cap is set, plus month /
partition equivalents). Those keys are the module-level `INSIGHTS_METRICS` list in `component.py` (key, unit_type, display name): register
them as Dagster+ Insights custom metrics (by metadata key) and Insights aggregates them across assets. Totals ride one asset on purpose, so summing
across assets does not multiply them. That Insights actually ingests them needs a live Dagster+ deployment and is not verified here.

**Failures.** Open-source Dagster logs no per-asset failure event, so when a step raises, every selected asset that was not yet emitted gets an `AssetObservation` with `failure_status`, `failure_reason` (`FAILED_TO_MATERIALIZE` / `POLICY_VIOLATION` / `BUDGET_EXCEEDED` / `APPROVAL_REJECTED`), `error_class`, a redacted `error_message`, `will_retry`, `failed_step`, `run_id` and the numeric `agentic_failures` = 1, and then the original exception propagates unchanged. A parked run is not a failure. See `docs/failure_observation_contract.md`.

### Prompt versions

Each LLM step carries `agentic_prompt_version` and `agentic_prompt_hash` (and every asset `agentic_prompt_versions`, a `{step: version}` map).
The hash (`p-` + 8 hex) covers the declared prompt template(s) and system prompt (placeholders unsubstituted, so no run-time data), model,
temperature and other LLM params, merged persona fields and nested sub-configs; wiring (`id`, `source`, `inputs`, `when`, `policy`) is
excluded. Name a version yourself with `version: v3` on the step (or on its `persona`); the hash is still emitted so an un-bumped edit is
detectable. `prompt_versions({"steps": [...], "personas": {...}})` is a pure module-level helper returning `{step_id: {version, hash}}`.
Each step's Dagster `code_version` hashes that step with *its own* persona resolved plus the non-budget policy, so editing one prompt (or
one persona) changes only the steps that use it, and Dagster then marks that asset stale and, once it is re-materialized, its downstream;
tuning a budget cap changes no version. The A/B experiments below key their outcomes by these versions.

This is enforcement at the component boundary, **not an OS sandbox**: an MCP stdio server still runs with the worker's OS
permissions (the policy controls its environment and which of its tools the model may call). In `per_step_ops` mode the
usage counters travel with the pipeline state, so budgets are still run-wide.

### A/B a prompt or model, judged by real outcomes

```yaml
type: ...AgenticPipelineComponent
attributes:
  asset_name_prefix: support
  partition_type: daily
  partition_start: "2026-01-01"
  source: {kind: file, path: "tickets/{partition_key}.txt"}
  steps:
    - {id: draft, op: llm_call, model: gpt-5.4-mini, prompt_template: "Reply to: {text}"}
  outputs:
    assets: [draft]
    json_sinks: [{from: draft, path: "replies/{partition_key}-{receipt_id}.json"}]   # the id feedback must carry back
  receipts:                         # ONE generation receipt per run, in your ContextReceiptStoreComponent
    resource_key: context_receipts
    outcome_signals: {approve: true}          # optional: approve decisions become outcomes automatically
  experiments:
    - name: bigger-model
      steps: [draft]                          # candidate overrides may touch ONLY these steps
      variants: {gpt4o: {draft: {model: gpt-4o, temperature: 0.2}}}   # control = the config above
      fraction: 0.3                           # share of units that get the candidate
      seed: 7                                 # same (seed, name, partition) -> same variant, forever
      min_outcomes: 30
      promote_when: {confidence: 0.9, min_outcomes: 60}
```

Feed real feedback (thumbs, edits, escalations) back with `receipt_outcome_ingestion` (`mapping.receipt_id` = the `receipt_id` the sink wrote).
The WARN check `experiment_verdict` then reads `outcome_samples_by_code_version` for the control and candidate prompt versions and reports
`verdict` (`candidate_better` / `live_better` meaning control better / `inconclusive` / `insufficient_evidence`), `diff`, `ci_low` / `ci_high`,
`p_candidate_better`, `n_control` / `n_candidate`, `ready_to_promote` (needs `promote_when`) and mean cost per variant (from the
`agentic_cost_usd` materialization metadata). It never promotes anything: you edit the base config yourself. The statistics are the same bootstrap
as `rag_pipeline`'s `shadow_vs_live` (an inlined, drift-tested copy).

Things to know:

- **Assignment** is `sha256(seed|name|unit key) < fraction`; `unit: partition` (default for partitioned pipelines) keeps a partition on one variant across
  re-runs, `unit: run` re-rolls on every run (a re-run can flip sides). Not a stratified split: small fractions of few partitions can be lopsided.
- **What is recorded.** The receipt item's `source_code_version` is the combined prompt version of the experimented steps *under the assigned variant*
  (`id=version+id=version` for several), purpose `experiment:<name>:<variant>`; without an experiment it is a hash of every LLM step's version, purpose
  `generation`. Metadata on every emitted asset: `receipt_id`, `agentic_experiment`, `agentic_experiment_variant`, `agentic_receipt_code_version`, and the
  effective `agentic_prompt_version(s)`. The assets' Dagster `code_version` is the BASE config's, so running an experiment never marks anything stale.
  Editing a step you did NOT list while the experiment runs pools both recipes under the same versions; stop and restart the experiment instead.
- **Overrides**: `model`, `prompt_template`, `system_prompt` (`system`), `temperature`, `persona`, `version`, `max_tokens`, `api_key_env_var`, `api_base_env_var`.
  A variant must change the prompt version (identical overrides are rejected at load). Steps that set the model in a nested config (`route`, `debate`, ...)
  cannot be experimented on. A `persona` override only fills fields the step does not set inline (explicit step fields always win over a persona).
  `policy` and budgets apply to both variants unchanged.
- **Outcome signals** (`receipts.outcome_signals`, opt-in): `approve` decided approved -> `accepted` (0.5) / rejected -> `escalated` (-0.7) (timeouts and
  `pending` record nothing unless you map `timeout: <value>`); `verify` pass +0.5 / fail -0.7; `eval` overall scaled from `min..max` (default `1..scale`)
  to [-1, 1]. Each carries `outcome_ref: auto:<step>:<kind>` so an op retry supersedes itself. A receipt's effective outcome is the MEAN of its outcomes, so
  auto signals average with real downstream feedback on the same receipt. `verify` / `eval` are model-judged proxies, not real outcomes; the pipeline refuses
  to experiment on the judge step whose result is the signal. `approve` human decisions are the closest thing to a real outcome the pipeline sees itself.
- **Failure**: a store error is logged and the run carries on (`receipt_id` shows `unrecorded`) unless `receipts.fail_on_error: true`.
- Not verified here: a real warehouse-backed (BigQuery/SQL) store and a real Dagster+ instance for the cost lookup (tested on SQLite and an ephemeral instance).

## Why Dagster (not just a job runner)

Any workflow tool can *run* a chain of LLM calls. What Dagster does that a job-based orchestrator or a plain script doesn't:

**Every step is a versioned asset with typed metadata.** Every step's output is a first-class asset in the catalog. Click it, see every past materialization: what the router picked, arbitrator reasoning, cost, latency, model, timestamp — **no log-grepping**. Job-based tools give you a run log; Dagster gives you a browsable, filterable decision history per asset per partition.

**Rich, typed metadata on every materialization** (all present by default — no configuration):

| Field | Type | What Dagster does with it |
|---|---|---|
| `<step>__text` | `MarkdownMetadataValue` | Renders the agent's output inline in the asset UI. |
| `<step>__cost_usd` | `FloatMetadataValue` | Promote to a **Dagster+ Insights** custom metric via the UI; once promoted, dashboards + per-metric alerts follow (`alert if cost > $10 in 1h`). |
| `<step>__latency_ms` | `IntMetadataValue` | Same — promote via UI, then plot latency over time / alert on regressions. |
| `<step>__tokens_total` | `IntMetadataValue` | Same — promote via UI, then set token budget alerts. |
| `<step>__n_llm_calls` | `IntMetadataValue` | Same — promote via UI, then track fan-out drift. |
| `<step>__model_fingerprint` | `TextMetadataValue` | e.g. `gpt-5.4-mini→gpt-4o` — spot when a partition was rerun with a different model. |
| `<step>__materialized_at` | `TimestampMetadataValue` | When the LLM call fired. Rerun-from-cache vs. fresh call is visible. |
| `<step>__op` | `TextMetadataValue` | Which pipeline op (route / debate / critique_loop / ...). |
| `<step>__partition_key` | `TextMetadataValue` | Echoes the partition for easy filtering. |
| `<step>__proposals` | `JsonMetadataValue` | (debate op) Every proposal, with its model + text. |
| `<step>__history` | `JsonMetadataValue` | (critique_loop) Full drafter/critic transcript across iterations. |
| `<step>__router_reasoning` | `TextMetadataValue` | (route op) Why the router picked this specialist. |

**Per-step kinds — filter the catalog by pipeline op.** Every asset gets its op name as a `kind` tag (`route`, `debate`, `critique_loop`, `synthesize`, `llm_call`). Filter the catalog to "show me every debate step across every pipeline" — impossible with job-based tools.

**Partitions — time-travel to any decision.** `{partition_key}` in your source text / URL / file path templates at compute time. Every partition's materialization is independently browsable. "What did the pipeline decide for `2026-03-05`?" is one click, not a log-search.

**Dagster+ Insights** (Dagster+ only). Because `cost_usd`, `latency_ms`, `tokens_total`, `n_llm_calls` ship as typed numeric metadata, you can **promote any of them into a custom Insights metric from the Dagster+ UI** — a few clicks, no code, no separate observability pipeline. Once promoted, each metric gets a dashboardable time-series and configurable alerts (`alert if any pipeline's median cost per partition exceeds $0.50`). With a job-based orchestrator you'd first instrument the numeric values yourself, then build the whole export → Grafana → alertmanager pipeline before you could even define the alert.

**Lineage — the pipeline connects to your data graph.** Use `kind: upstream_asset` on the source, and the pipeline's inputs show as parents in the asset graph. Job-based flows have no such graph. This real, step-to-step lineage — the Lineage tab showing the true chain (`classify → filter → digest`, not every step fanned off the same upstream asset), staleness propagating correctly, "materialize downstream", and automation conditions targeting a subset — only exists with the **default `per_step_ops: false`**. One op emits many assets, and `internal_asset_deps` carries the real per-asset dependencies. `per_step_ops: true` trades that real lineage away for separate per-step boxes in the Runs page's Flat view: every declared asset there shows the same flat parents regardless of which step actually reads from which, because `@dg.graph_multi_asset` (confirmed against Dagster 1.13.29) has no `internal_asset_deps`-equivalent override and doesn't derive differentiated per-output lineage from its own op graph. Pick per_step_ops for per-step Runs-page visibility; leave it off for a real asset graph.

## Quick example

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: research_bot
  source:
    kind: literal
    text: "Explain how transformer attention works."
  steps:
    - id: routed
      op: route
      router:
        model: gpt-5.4-mini
        api_key_env_var: OPENAI_API_KEY
      specialists:
        - {name: technical, description: "CS / ML questions.",
           model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "You are a senior ML engineer."}
        - {name: general,   description: "General topics.",
           model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "You are a helpful assistant."}
      fallback: general

    - id: critiqued
      op: critique_loop
      source: routed
      drafter: {model: gpt-4o, api_key_env_var: OPENAI_API_KEY}
      critic:  {model: gpt-4o, api_key_env_var: OPENAI_API_KEY}
      iterations: 2

    - id: debated
      op: debate
      source: critiqued
      proposers:
        - {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "Argue for accessibility."}
        - {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "Argue for precision."}
      arbitrator:
        model: gpt-4o
        api_key_env_var: OPENAI_API_KEY

    - id: final
      op: synthesize
      sources: [routed, critiqued, debated]
      model: gpt-4o
      api_key_env_var: OPENAI_API_KEY

  outputs:
    assets: [routed, critiqued, debated, final]
    text_sinks:
      - {from: final, path: /tmp/final.txt}
```

### Asset graph this YAML produces

Four Dagster assets (one per step in `outputs.assets:`), chained by the `source:` field on each step. The final step is a fan-in `synthesize` op that pulls text from all three prior steps:

```
   source (literal)
   "Explain how transformer attention works."
        │
        ▼
   ┌───────────────────────────┐
   │  research_bot_routed      │  op: route          (router → specialist)
   └──────────┬────────────────┘
              │
              ▼
   ┌───────────────────────────┐
   │  research_bot_critiqued   │  op: critique_loop  (drafter ↔ critic × N)
   └──────────┬────────────────┘
              │
              ▼
   ┌───────────────────────────┐
   │  research_bot_debated     │  op: debate         (proposers → arbitrator)
   └──────────┬────────────────┘
              │
              │  ┌── source: routed ──────────┐
              │  ├── source: critiqued ───────┤
              │  └── source: debated ─────────┤
              ▼                               ▼
   ┌───────────────────────────────────────────┐
   │  research_bot_final                       │  op: synthesize  (fan-in)
   └──────────┬────────────────────────────────┘
              │
              ▼
        /tmp/final.txt   (text_sink)
```

Solid arrows = `source:` field on the next step's YAML. The three source-lines into `final` = its `sources: [routed, critiqued, debated]` fan-in — synthesize merges N upstream step texts.

Each asset name is `{asset_name_prefix}_{step_id}` (`research_bot_routed`, `research_bot_critiqued`, …). All four appear in the Dagster catalog and get typed metadata on every materialization.

**Catalog-visible before anything ever runs.** Every step asset also carries a `dagster-community/agentic-pipeline` tag (value: `asset_name_prefix`) and definition-level metadata -- `pipeline`, `step`, `op`, `reads` (the step id(s) or the reserved `source` it reads from), and `partition_type` -- set at `build_defs` time, not materialization time. A pipeline that's only been defined in code, never run, is still identifiable as one (and filterable by which pipeline, not just by `dagster/kind/<op>`) from the asset's own definition.

### Scaffold this exact demo end-to-end

The walkthrough at [`examples/agentic_pipeline.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/agentic_pipeline.md) ships a one-liner that scaffolds a working `create-dagster` project with this 5-step pipeline preloaded, partitioned across 3 static partitions:

```bash
curl -fsSL https://raw.githubusercontent.com/eric-thomas-dagster/dagster-community-components-cli/main/examples/setup_agentic_pipeline_demo.sh | bash
cd agentic-pipeline-demo
uv run dg dev
```

Costs ~$0.001 per full run (10 LLM calls × `gpt-5.4-mini`). See the walkthrough for the partition demo, sink layout, and the Dagster+ Insights promotion recipe.

## Second example — chain downstream of another Dagster asset

The `upstream_asset` source is the most valuable pattern because it wires the pipeline into your existing data graph. The pipeline shows up as a downstream node of whatever asset produced the text — full lineage from raw source through the whole agentic reasoning chain to the final sink.

The cleanest way to try this is with the sibling `SyntheticPromptGeneratorComponent` — a partition-aware `str`-emitting prompt asset built specifically to snap into `source: {kind: upstream_asset, ...}`.

**Two-file project layout:**

`defs/prompts/defs.yaml` — emits a `str`-valued asset, one prompt per partition:

```yaml
type: dagster_community_components.SyntheticPromptGeneratorComponent
attributes:
  asset_name: research_topics
  prompts:
    attention: "Explain how transformer attention works in ~200 words."
    rag:       "How does retrieval-augmented generation improve LLM factuality?"
    rnn:       "Compare RNN vs Transformer architectures for sequence modeling."
```

`defs/pipeline/defs.yaml` — the agentic pipeline consumes it:

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: analysis
  source:
    kind: upstream_asset
    upstream_asset_key: research_topics       # <-- wires to the prompt asset
  steps:
    - id: routed
      op: route
      router: {model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
      specialists:
        - {name: technical, description: "CS / ML questions.",
           model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "You are a senior ML engineer."}
        - {name: general, description: "General topics.",
           model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY,
           system_prompt: "You are a helpful assistant."}
      fallback: general
    - id: critiqued
      op: critique_loop
      source: routed
      drafter: {model: gpt-4o, api_key_env_var: OPENAI_API_KEY}
      critic:  {model: gpt-4o, api_key_env_var: OPENAI_API_KEY}
      iterations: 2
  outputs:
    assets: [routed, critiqued]
    text_sinks:
      - {from: critiqued, path: "out/{partition_key}.md"}
```

Asset graph across the two defs files (both files share the same partition set — Dagster stitches the partitioned dependency automatically):

```
   research_topics                 (SyntheticPromptGeneratorComponent)
        │  static partitions: [attention, rag, rnn]
        │  each partition → the mapped prompt string
        ▼
   analysis_routed                 (AgenticPipelineComponent, op: route)
        │
        ▼
   analysis_critiqued              (op: critique_loop)
        │
        ▼
   out/{partition_key}.md          (text_sink, one file per partition)
```

Materialize one partition, then backfill all three:

```bash
uv run dg launch --assets '*' --partition attention
uv run dg launch --assets '*' --partition rag
uv run dg launch --assets '*' --partition rnn
```

Now iterating on prompts is a one-file YAML edit (add/remove/rename keys under `prompts:`) instead of a code change — and every prompt / decision / draft lives as a browsable Dagster asset with typed metadata.

**Alternative source shapes:**

- **Wikipedia / any HTTP source** — replace `SyntheticPromptGeneratorComponent` with a custom asset that returns a `str` (Wikipedia REST summary, an internal doc, a slack message body, etc.). The `upstream_asset` source accepts a `str` or a dict with a `text` key; a pandas `DataFrame` is serialized to a JSON list of records; anything else gets `str()`'d.
- **`file` source** — if the prompts already exist on disk, skip both components and use `source: {kind: file, path: "prompts/{partition_key}.txt"}` directly on the pipeline.
- **`literal` source** — one hardcoded prompt for a quickstart / smoke test (the Quick Example above).

See [`SyntheticPromptGeneratorComponent`](../../source/synthetic_prompt_generator/) for the three v1 modes (literal per-key mapping, template + topics, fixed single prompt) and the v2 roadmap (LLM- / local-ML-driven prompt synthesis).

## Op menu

| op | Shape | What it does |
|---|---|---|
| `llm_call` | 1 LLM call | Single completion over source text. Simplest possible op. **Omit `source:` and this reads the pipeline's root input, NOT the previous step** — same root-input default as every other op (see "Steps read text from a prior step by `source:` id" below). A step meant to continue from the step right before it in the YAML needs an explicit `source: <previous step's id>`. |
| `route` | 1 router LLM → 1 specialist | Router LLM picks the best specialist agent from a set; specialist answers. Multi-agent selection based on soft signal ("does this read as a bug or a question?"). |
| `conditional_route` | deterministic picker → 1 specialist | Same shape as `route` but the picker is a code path (regex / contains / equals / jsonpath), not an LLM. Cheap, testable, reviewable. Use when the branch signal is structured (a label field, a subject-line pattern). |
| `debate` | N proposers → 1 arbitrator | Each proposer writes a proposal; arbitrator picks the winner. Multi-agent consensus. |
| `critique_loop` | drafter → critic → drafter, N times | Drafter writes; critic reviews; drafter revises. Optional `until_score_gte: N` — critic scores each draft `SCORE: X/100` and the loop stops early when X ≥ N (skipping the revise step). Cost-controlled refinement. |
| `synthesize` | 1 LLM merges N upstream step texts | Combine multiple prior step outputs into one coherent response. Fan-in. |
| `mcp_call` | 1 MCP tool invocation, no LLM | Direct call to an MCP server tool over stdio / http / sse / fastmcp. `tool_args` strings support `{text}` (source) + `{port_name}` (typed inputs) + `{partition_key}` + `{partition.<name>}` substitution. Turns "grounding-data fetch" into a first-class asset with lineage + metadata. |
| `tool_use_loop` | LLM has MCP tools; iterates picks until `finalize` | Open-ended agent tool-use loop. LLM picks a tool, sees the result, picks the next tool, ... bounded by `max_iterations`. One Dagster asset materializes with the full tool-call trajectory in metadata. The shape people reach for LangGraph for, done as one first-class asset. |
| `claude_code` | The Claude Code on this machine does the step | Uses the Claude sign-in and connectors of that machine; no API key. For scheduled Claude tasks and work in a folder. |
| `claude_cloud_task` | Starts a scheduled task in Claude's own cloud | Works from anywhere, also Dagster+. Waits for the file the task saves in GitHub, because Claude doesn't report back. |
| `opencode` | The OpenCode on this machine does the step | An open source coding agent with the model you choose, also a local one. Can only read unless you allow more. |
| `codex` | OpenAI's Codex on this machine does the step | Runs on a ChatGPT plan or an API key. The way to run a scheduled task from ChatGPT here. Can only read unless you allow more. |
| `vibe` | Mistral's Vibe on this machine does the step | Runs on the plan it is signed in to or an API key. The way to run a scheduled task from Vibe here. Can only read unless you allow more. |
| `hermes` | Nous Research's Hermes Agent does the step | The one signed in on this machine, one with an API key of its own, or one on a server, which also works from Dagster+. Can search and read the web unless you allow more. |
| `handoff` | Invoke user-provided callable (LangGraph / AutoGen / CrewAI / DSPy) | Bring existing framework code as ONE step of the Dagster pipeline. Framework's internal per-node lineage lives in asset metadata; adjacent Dagster steps stay first-class. Composition over wrapping. |
| `map` | Apply an LLM call to each item in a list source | Fan-out one LLM call per item in a JSON list. Aggregate per-item outputs into one asset (metadata carries the per-item results). `max_concurrent` opt-in threading. |
| `extract` | Text → structured JSON via schema | Reliable structured extraction using tool_choice-forced JSON. Supply `output_schema` (JSON Schema object); the returned dict lands in metadata (`extracted:`) and its JSON serialization becomes `text` for downstream steps. |
| `classify` | Text → label from a fixed set | Cheapest common op. Supply `labels: [...]`; LLM picks one via tool_choice-forced enum. Optional `include_rationale: true` for one-sentence explanations. |
| `reduce` | LLM-fold over a list, chunk by chunk | Solves the "list too big for one context window" problem. `chunk_size` items per fold call; prior summary + new chunk → updated summary. |
| `self_reflect` | ONE LLM call producing draft + self-critique + revised | Cost-sensitive alternative to `critique_loop` (which is 2N+1 calls). Structured `DRAFT / CRITIQUE / REVISED` sections parsed automatically. |
| `sub_pipeline` | Invoke an inline sub-pipeline as one step | Compose / reuse common step blocks without duplicating YAML. `steps:` is a full inline sub-pipeline; `output_step_id` picks which sub-step's text flows back to this asset. Sub-state isolated from outer state. |
| `agent_call` | Invoke a pre-declared agent by name | Dispatch to an agent declared in the top-level `agents:` block. Kinds: `openai_assistant` (thread + run against OpenAI Assistants API), `remote_agent` (authenticated HTTP call to your own deployed agent — sync or async polling), `handoff` (Python callable for LangGraph/AutoGen/CrewAI). One asset materializes with the agent's reply + latency + cost. |
| `delegate` | 1 picker LLM → 1 DISCOVERED agent (MCP or HTTP) | Dynamic sibling of `route`/`agent_call`: instead of a fixed inline list, the candidate pool is discovered at build time from `AgentCardComponent` instances in the same defs folder and/or an external agent-card manifest. `required_tags`/`required_capabilities`/`input_mode` cheaply pre-filter the pool (no LLM involved) before a picker LLM matches your `task:` against each surviving candidate's declared `skills` (same forced-function-call mechanism as `route`); the pick is then invoked — over MCP (reusing this file's own `_call_mcp_tool_async`, which validates the rendered `tool_args` against the picked agent's real, server-declared `inputSchema` before calling, by default) or plain HTTP (reusing `_call_remote_agent`). Use this when the set of agents isn't known at pipeline-write time, scales to hundreds of registered agents, or changes without a YAML edit. |
| `invoke_component` | Call an EXISTING component's real asset directly, in-process | Reuse a deterministic transform already in this repo's catalog (`FilterComponent`, `SortComponent`, `UniqueDedupComponent`, ...) mid-pipeline, between two agent steps — without reimplementing its logic and without it showing up as a new node in your asset lineage. Resolves `component_type`, instantiates it with `attributes` (same shape as its own YAML config), calls its real `build_defs()`, then calls the resulting `AssetsDefinition` directly as a function with `dagster.build_asset_context()` (a real Dagster testing utility for invoking an asset's body outside of a run) and this step's data as a DataFrame. No materialization event, no graph node — pure in-process reuse of real, already-tested logic. |
| `filter` | Deterministic row filter, no LLM | Same `condition` syntax as the standalone `FilterComponent` (a pandas `.query()` expression) without the `invoke_component` overhead of instantiating/invoking another component's full `build_defs()` just to drop rows. Output is always real JSON, so it composes freely with a later `approve: {mode: park}` gate. |
| `plan` | planner → executor (± tools) → verifier → **replan** → synthesis | Plan-and-execute. The planner breaks the goal into ordered tasks; the executor does each (a plain call, or a tool loop when `executor.mcp_servers` is set) with the results so far; an optional `verifier` checks each task and a failure **replans the remaining work** (`max_replans`); a final call writes the answer. |
| `best_of_n` | N candidates → verifier/vote → 1 winner | Sample N answers (optionally across `models:`), keep the best by a `verifier` (`llm` / `regex` / `json` / `contains`) or by majority vote (self-consistency). Candidates, scores and agreement land in metadata. |
| `cascade` | models cheapest→strongest, escalate on failure | Try the cheap/local model first; escalate only when its answer fails `accept` (a verifier) or errors. `escalations` records which model answered and why earlier ones didn't. |
| `verify` | answer + evidence → verdict | Grounding check: is the answer supported by the evidence? Returns `verdict`, `score`, `passed`, `unsupported_claims`; `on_fail: fail` makes it a hard gate. The answer passes through unchanged. |
| `eval` | output (+ reference) → rubric scores | LLM-as-judge on a weighted `criteria:` rubric; `scores`, `rationales`, `overall`; `fail_below` is a hard gate. |
| `decide` | input + evidence → ONE named outcome | A decision record: pick from a fixed `outcomes:` menu with reason, confidence and quoted evidence. Off-menu answers use `default_outcome` or fail — never silently pick. Feed `when:` to branch on `outcome`. |
| `approve` | human gate with a review queue | Token `<approval_dir>/<key>.json`, **bound to what was approved** (see [Approvals](#approvals-what-a-token-is-bound-to)). Writes a pending record to `<approval_dir>/pending/` (the review queue), can wait `wait_seconds`, and applies a safe default on timeout (`on_timeout: reject`). Options `reuse` (`until_changed` default / `once` / `always`), `max_age_hours`, `bind_to`. Pair with `when:` so only exceptions reach a person. `mode: park` ends the run at the gate and resumes it from a sensor (no worker waits; see [Park an approval](#park-an-approval-mode-park-no-worker-waits)). |

## Typed named inputs (v2 — join any op from any prior op by port name)

Any op can declare `inputs: {port_name: {from: step_id} | {literal: value}}` to read from arbitrary prior steps by name. Each port name becomes a `{port_name}` placeholder in `prompt_template` and `system_prompt` (and, for `mcp_call`, in string `tool_args`). Every `system_prompt` of the step gets the ports, including its sub-configs' (`router`, `specialists`, `proposers`, `arbitrator`, `drafter`, `critic`, `executor`) and one that comes from a `persona`. Run-context placeholders (`{input}`, `{partition_key}`, `{partition.<name>}`) also reach a persona's `system_prompt`.

This is the "execution-plan graph" shape — every node has typed named I/O, edges wire specific outputs to specific inputs, joins are first-class instead of a synthesize-only special case.

```yaml
- id: preliminary
  op: synthesize
  inputs:
    issue_facts:      {from: intake}
    reproduction:     {from: reproduction}
    docs_evidence:    {from: docs_evidence}
    repo_evidence:    {from: repo_evidence}
    history_evidence: {from: history_evidence}
    triage_policy:    {literal: "defect | expected | needs-info"}
  model: gpt-4o
  api_key_env_var: OPENAI_API_KEY
  system_prompt: |
    You are the triage lead. Merge the evidence + policy into a decision.
  prompt_template: |
    ISSUE_FACTS
    ==========
    {issue_facts}

    REPRODUCTION
    ============
    {reproduction}

    ... (one section per named input)
```

**Backward compat:** `source: <id>` and `sources: [<ids>]` still work. If both are present, `inputs:` takes precedence for named substitution; `source:` continues to feed `{text}` for legacy templates.

**Supported ops:** `llm_call`, `synthesize`, `mcp_call`. The multi-agent ops (`route` / `debate` / `critique_loop`) have their own structured sub-configs — use them as-is; use `inputs:` on the join steps that consume their outputs.

## Named personas — declare LLM sub-configs once, reference by name

Instead of duplicating `system_prompt` / `model` / `temperature` across steps that share a persona, declare them once at the top of the component:

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  personas:
    security_skeptic:
      model: gpt-4o
      api_key_env_var: OPENAI_API_KEY
      system_prompt: "You are a security-focused reviewer. Challenge risks explicitly."
      temperature: 0.3
    perf_skeptic:
      model: gpt-4o
      api_key_env_var: OPENAI_API_KEY
      system_prompt: "You are performance-minded. Challenge scale assumptions."
    lead_engineer:
      model: gpt-4o
      api_key_env_var: OPENAI_API_KEY
      system_prompt: "You are a senior engineer picking the strongest critique."

  steps:
    - id: skeptic_debate
      op: debate
      proposers:
        - persona: security_skeptic
        - persona: perf_skeptic
      arbitrator:
        persona: lead_engineer
```

**Persona fields** (all optional; merged into the referencing sub-config):

    model, api_key_env_var, api_base_env_var, system_prompt, temperature, max_tokens,
    reasoning_effort, thinking_budget

**Reference sites** — a `persona: <name>` field is recognized at:

- **Step level** — `llm_call`, `classify`, `extract`, `reduce`, `self_reflect`, `map`, `tool_use_loop`
- **Sub-config level** — `route.router`, `route.specialists[*]`, `conditional_route.specialists[*]`, `debate.proposers[*]`, `debate.arbitrator`, `critique_loop.drafter`, `critique_loop.critic`

**Merge rules**: inline fields on the step ALWAYS win over persona-provided fields — the persona is a defaults-provider, not an override. Undeclared fields on the persona bundle (e.g. accidentally-declared `tools`) are silently dropped so a persona can't leak arbitrary config into unrelated sub-configs.

**Nested pipelines** — personas declared at the top level are inherited into `sub_pipeline` steps automatically.

## Named agents — call pre-built agents by name (`agent_call`)

Not every "agent" is an LLM completion. Some agents live elsewhere: an OpenAI Assistant with pre-configured tools, an HTTP endpoint you deployed to Vercel / Cloud Run / Modal, or a Python callable wired to LangGraph / AutoGen / CrewAI. Declare each one once in a top-level `agents:` block and dispatch to it with the `agent_call` op.

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  agents:
    triager_openai:
      kind: openai_assistant
      assistant_id_env_var: OPENAI_ASSISTANT_ID
      api_key_env_var: OPENAI_API_KEY
      poll_interval_seconds: 1
      poll_timeout_seconds: 60

    ops_bot:
      kind: remote_agent
      url: "https://ops-bot.internal.example.com/chat"
      method: POST
      auth_bearer_env_var: OPS_BOT_TOKEN   # → Authorization: Bearer <token>
      payload_template:
        prompt: "{prompt}"
        priority: "{extra.priority}"
      response_text_path: "$.output.text"
      # Async / long-poll (optional — only if the endpoint returns a status_url)
      poll_url_path: "$.status_url"
      poll_terminal_status_path: "$.status"
      poll_terminal_success: [completed]
      poll_interval_seconds: 2
      poll_timeout_seconds: 120

    plan_and_act:
      kind: handoff
      entry_module: mypkg.agents
      entry_callable: run_langgraph_agent
      framework: langgraph

  source: {kind: literal, text: "Look up ticket #4131 and summarize."}

  steps:
    - id: replied
      op: agent_call
      agent: ops_bot
      prompt_template: "{text}"
      extra_context:
        priority: "high"
```

**Agent kinds**:

| kind | What it is | Required fields |
|---|---|---|
| `openai_assistant` | Thread + run against OpenAI's Assistants API. The assistant's tools / files / system prompt are configured on OpenAI's side; you pass the user prompt and poll the run to completion. | `assistant_id_env_var`, `api_key_env_var` |
| `remote_agent` | Authenticated HTTP call to your own deployed agent. Supports sync (immediate JSON reply) and async (returns a `status_url`; polled until terminal status). | `url`, `method` (default `POST`), `response_text_path` (JSON path into the reply) |
| `handoff` | Python callable — for wrapping LangGraph / AutoGen / CrewAI / DSPy agents. The callable receives `(prompt, **kwargs)` and returns `{"final_answer": str, "n_llm_calls": int, "cost_usd": float}`. | `entry_module`, `entry_callable` |

**`op: agent_call` fields**:

| Field | Required | Default | Description |
|---|---|---|---|
| `agent` | ✅ | — | Name of an agent declared in the top-level `agents:` block. |
| `prompt_template` |  | `"{text}"` | Prompt sent to the agent. Supports `{text}` (source), `{port_name}` (typed inputs), and `{extra.<key>}` for values from `extra_context`. |
| `system_prompt` |  | — | For `remote_agent` / `handoff` agents that accept a system prompt (forwarded in `payload_template` / callable kwargs). |
| `extra_context` |  | — | Free-form `{key: value}` map passed into the prompt (`{extra.key}`) and into the outbound payload / callable kwargs. |
| `source` / `inputs` |  | — | Standard step-input plumbing (same shape as every other op). |

**Nested pipelines** — agents declared at the top level are inherited into `sub_pipeline` steps automatically (same as personas).

### Reasoning & governance ops, `when:` and per-step `policy:`

The ops above (`plan`, `best_of_n`, `cascade`, `verify`, `eval`, `decide`, `approve`) are about *whether to trust* a model's output and
*who is accountable* for acting on it. Two step-level keys work on **any** op:

- **`when:`** run the step only if a condition on an earlier step holds; otherwise it is recorded as `skipped: true` (no model
  call). `{source: <step id>, field: <result key — default: its text>, equals | in | contains | regex | gt | gte | lt | lte | truthy | falsy, not: true,
  on_skip: marker | empty | passthrough}`.
  This is how you "review only the exceptions": `approve` with `when: {source: decision, field: outcome, equals: needs_review}`.
  `on_skip` shapes a skipped step's own `text` (default `marker`: a structured `{_skipped: true, step_id, reason}` JSON marker, so a
  downstream step reading `.text` can't mistake a skip for a real answer) — `empty` emits `""` instead (when nothing downstream should
  read it at all), `passthrough` forwards the upstream source's text unchanged (the only pre-0.10.209 behavior; opt in only if a
  pipeline already depends on that shape). `skipped`/`skip_reason` are always set regardless of `on_skip`, so a downstream `when:`
  can branch on the skip itself either way.
- **`policy:`** a step-level policy that **narrows** the pipeline `policy:` — it can only be *more* restrictive, never less (every check must
  pass the pipeline policy first). Its `budget:` counts only what that step spends. Use it to give `triage` read-only tools and `publish` none.

Every emitted asset also carries a per-step Dagster `code_version` (a hash of the step, personas and policy) and a `<step>__pipeline_version`
metadata value, so a changed prompt marks exactly that step and what depends on it stale. See
[`examples/governed_invoice_matching/`](examples/governed_invoice_matching/README.md) for all of it in one pipeline.

### Common fields (every step)

| Field | Required | Default | Description |
|---|---|---|---|
| `id` | ✅ | — | Step id — referenced by `source:` / `sources:` on downstream steps and by `outputs.assets:`. |
| `op` | ✅ | — | Any op in the **Op menu** above. |
| `when` |  | — | Run only if a condition on an earlier step holds (see *Reasoning & governance ops*). |
| `policy` |  | — | Step-level policy that narrows the pipeline `policy:`. |
| `source` |  | Pipeline's original input | Prior step id whose text feeds this step — **not** "whatever step ran last": dependency structure is always declared, never implied by position in `steps:` (see "Every step's output..." below). `synthesize` uses `sources:` (plural, list) instead. |
| `description` |  | Pipeline-level `description:` | This step's own asset description in the Dagster UI. Without it, every step in the pipeline shows the same pipeline-level description — set this per step to tell them apart in the catalog/asset-graph pages. |

### LLM sub-config (used inside every op)

The router / specialist / drafter / critic / proposer / arbitrator / synthesizer sub-blocks all take the same shape:

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LiteLLM model string (`gpt-4o`, `claude-haiku-4-5-20251001`, `gemini/gemini-3.8-flash`, `ollama/llama3.2`, `bedrock/…`, `groq/…`, …). Optional if `persona:` on the step resolves it (the same holds for every op's top-level `model` field below — marked optional there for the same reason, even where omitting it with no persona would be a real runtime error). |
| `api_key_env_var` |  | Provider default (e.g. `OPENAI_API_KEY`) | Env var holding the provider's API key. |
| `api_base_env_var` |  | — | Env var holding a custom base URL (self-hosted, proxies, Azure OpenAI). |
| `system_prompt` |  | — | System prompt for this LLM's persona. |
| `temperature` |  | `0.0` | Sampling temperature. |
| `max_tokens` |  | `2048` | Max completion tokens. |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low` / `medium` / `high`). Forwarded to OpenAI `o1` / `o3` models via LiteLLM `reasoning_effort`. Silently dropped by models that don't accept it (LiteLLM `drop_params=true`). |
| `thinking_budget` |  | — | Max tokens the model may spend on reasoning traces before the visible answer. Forwarded to Gemini 2.5+ (`thinking_budget`) and Anthropic thinking models. Set `0` on Gemini for short structured outputs to avoid silent truncation (thinking tokens are drawn from `max_tokens`). Silently dropped by models that don't accept it. |
| `prompt_caching` |  | `false` | Anthropic models only: wraps the system prompt with `cache_control: ephemeral`. Only has a confirmed effect inside `tool_use_loop` today. |

### `op: llm_call`

Single completion. LLM sub-config lives inline on the step (no `model` nesting).

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LiteLLM model string. Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | Provider default | Env var holding API key. |
| `system_prompt` |  | — | System prompt. |
| `prompt_template` |  | `"{text}"` | Template around the source's text; `{text}` is the source text, standard `{partition_key}` etc. tokens also substituted. |
| `temperature` |  | `0.0` | Sampling temperature. |
| `max_tokens` |  | `2048` | Max completion tokens. |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

### `op: route`

Router LLM picks a specialist by name via tool-call; specialist LLM answers.

**Batch-level by default.** One router call picks ONE specialist for the entire source text. If the source is a JSON list of items (e.g. a batch of support tickets), the whole batch still gets routed as a single unit — the router picks one specialist and it answers for every item in the batch, not one specialist per item — unless `per_item: true` is set. `validate_pipeline` flags a `route`/`conditional_route` step whose source is a list and `per_item` is not set.

**`per_item: true`** parses the source as a list (same rule `map`/`invoke_component` use: a JSON array, a dict with a `data`/`items`/`results`/`values` list, else non-empty lines) and runs a fresh router decision + specialist answer for each item — two model calls per item, so prefer a cheap model for the router. `max_concurrent` thread-pools the per-item calls; `output_join` shapes the joined `text` the same way `map`'s does (`records` merges `{item, selected_specialist, router_reasoning, routing_source, text}` per item into one JSON array, directly readable by a downstream `synthesize`/`map`/`reduce`). Metadata gains `routing_counts` (`{specialist_name: count}`), `n_items`, `n_fallbacks` — `n_llm_calls`/`cost_usd`/`tokens_total`/`latency_ms` cover every router + specialist call across all items.

**Tool-using specialists.** A specialist can declare `mcp_servers: [...]` (same shape as `tool_use_loop.mcp_servers`, plus `max_iterations`, `allowed_tools`, `on_allowed_tools_unmatched`, `required_tool_calls`, `on_required_tool_calls_missing`, `finalize_tool_name` — all optional, same meaning as `tool_use_loop`'s own fields) to run as a real tool-use loop instead of a plain completion when the router picks it — the same tool-calling machinery `tool_use_loop` steps use, not a second implementation. A specialist without `mcp_servers` is unchanged: a plain completion. The result's `tool_call_trace`/`n_tool_calls` only appear when the picked specialist actually used tools.

| Field | Required | Default | Description |
|---|---|---|---|
| `router` | ✅ | — | LLM sub-config for the router — see above. |
| `specialists` | ✅ | — | List of specialist LLMs (2+). Each: `{name, description, model, ...LLM sub-config, mcp_servers?}`. `name` must be a valid identifier (used as a tool-call name); `description` seeds the router's routing decision. `mcp_servers` (optional) makes this ONE specialist a tool-using agent — see "Tool-using specialists" above. |
| `fallback` |  | — | Specialist name to fall back to if the router can't pick. If unset and the router fails, an exception is raised (`per_item`: the error names the item). |
| `include_reasoning` |  | `true` | If true, the router asks for a free-text `reasoning` field alongside the tool call and surfaces it as the `router_reasoning` metadata field. |
| `per_item` |  | `false` | Route a list source one item at a time instead of once for the whole batch. |
| `max_concurrent` |  | `1` | `per_item` only: thread-pool workers for the per-item calls. |
| `output_join` |  | `newlines` | `per_item` only: `newlines` \| `jsonl` \| `none` \| `records` — same meaning as `map`'s. |

### `op: debate`

Proposers each write a proposal; arbitrator judges + picks a winner.

| Field | Required | Default | Description |
|---|---|---|---|
| `proposers` | ✅ | — | List of LLM sub-configs (2+). Each proposer sees the source text + any `system_prompt` on it (that's where you seed each proposer's persona / argument). |
| `arbitrator` | ✅ | — | LLM sub-config for the judge. Sees the source + all proposals and picks `winner_index`. Surfaces `arbitrator_reasoning`. |

### `op: critique_loop`

Drafter writes; critic reviews; drafter revises; repeat.

| Field | Required | Default | Description |
|---|---|---|---|
| `drafter` | ✅ | — | LLM sub-config for the drafter. |
| `critic` | ✅ | — | LLM sub-config for the critic. |
| `iterations` | | `2` | Number of drafter → critic → drafter cycles. Total LLM calls = `2 * iterations + 1` (unless `until_score_gte` stops it early). |
| `until_score_gte` | | — | Early-stop: appends a scoring instruction to the critic's system prompt (`SCORE: N/100`); once the score clears this threshold (0-100), skips the final revise. `iterations` still bounds it as a hard cap. |

### `op: synthesize`

One LLM merges the outputs of N prior steps into a single response. This is the fan-in shape.

Two input modes — pick one:
- **`inputs: {port: {from: id}, ...}`** — typed named join. Each port becomes a `{port_name}` placeholder in `prompt_template` + `system_prompt`. Preferred for new pipelines.
- **`sources: [<step_ids>]`** — positional legacy shape. Each source's text is labeled and concatenated; template uses `{combined}` + `{n_sources}`.

| Field | Required | Default | Description |
|---|---|---|---|
| `inputs` | one of | — | `{port_name: {from: step_id} | {literal: value}}`. Typed named multi-input join. |
| `sources` | one of | — | `[<step_ids>]`. Positional list — legacy shape. |
| `model` | | — | LiteLLM model string. Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | Provider default | Env var holding API key. |
| `system_prompt` |  | — | System prompt. `{port_name}` placeholders substitute when `inputs:` is used. |
| `prompt_template` |  | `inputs`: labeled per-port sections; `sources`: `{combined}` fan-in | Prompt template. |
| `temperature` |  | `0.0` | Sampling temperature. |
| `max_tokens` |  | `4096` | Max completion tokens. |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

### `op: mcp_call`

Direct MCP tool call — no LLM, deterministic step. Use for the "fetch grounding data as a first-class asset" pattern (swap a `url:` source for a real MCP step with lineage + metadata).

| Field | Required | Default | Description |
|---|---|---|---|
| `server` | ✅ | — | MCP server spec: `{name, type: stdio|http|sse, command|url, env|headers|headers_env}`. `env` is a literal dict (no `${VAR}` interpolation — for secrets, leave unset and let the stdio subprocess inherit parent env). `headers_env: {header: env_var_name}` for deferred http/sse secrets. `type: fastmcp` takes `url` (+ `headers` / `headers_env` / `bearer_env: ENV_VAR` → `Authorization: Bearer …`) or an inline mcp.json-style `config:` (a stdio server there gets only the `env:` you list, not the parent env). Every server entry also takes `timeout_seconds` (default `300`; bounds connect + handshake + the call; a hung tool is torn down and its stdio subprocess terminated and reaped) and `startup_timeout_seconds` (default `60`; the MCP `initialize` handshake — for `type: fastmcp` only `timeout_seconds` applies). Failures raise `MCPServerError` naming the server, transport and tool. |
| `mcp_tool_name` | ✅ | — | Tool name as the MCP server exposes it (e.g. `get_issue`). |
| `tool_args` |  | `{}` | `{arg_name: value}`. String values support `{text}` (source) + `{port_name}` (typed inputs) substitution. |
| `parse_as` |  | `auto` | `auto` (try JSON, fall back to text) / `json` / `text`. |
| `per_item` |  | `false` | Call the tool once per item in a list source instead of once for the whole batch — the "file one thing per finding" pattern. Source is parsed the same way `map`/`route`/`invoke_component` parse a list (JSON array, a dict with a `data`/`items`/`results`/`values` list, else non-empty lines); `{item}` substitutes into string `tool_args` for each call. One item's call raising doesn't abort the rest — that item's entry carries `is_error: true` + `error` instead; an empty list makes zero calls (`n_items: 0`), not an error. |
| `max_concurrent` |  | `1` | `per_item` only: thread-pool workers for the per-item tool calls. `1` = sequential. |
| `output_join` |  | `newlines` | `per_item` only: how to join per-item results into `text` — same meaning as `map`'s/`route`'s `output_join` (`newlines` \| `jsonl` \| `none` \| `records`). |

Result text: text parts are joined in order; an embedded *text* resource is returned as text; images, audio, binary resources and resource links become one-line placeholders (`[image omitted: image/png, ~3009 bytes]`) and are listed in the `content_parts` output field; a structured-only result becomes its JSON. A tool-level failure (`isError`) is a normal result with `is_error: true` on every transport. `mcp_call` returns the full text (no truncation).
| `source` |  | Pipeline's original input | Legacy — feeds `{text}` in string `tool_args`. **Not** "whatever step ran last" — omit `source:` and this reads the pipeline's root input, same as every other op. |
| `inputs` |  | — | Typed named inputs — feeds `{port_name}` in string `tool_args`. |

### `op: tool_use_loop`

Open-ended agent tool-use loop. LLM picks a tool → tool runs → LLM sees result → picks next tool → ... bounded by `max_iterations` OR the LLM calling the synthetic `finalize` tool. One Dagster asset materializes with the full tool-call trajectory in metadata. Cost / latency / tokens rolled up across every LLM + MCP call in the loop.

The shape LangGraph is known for, done as ONE first-class Dagster asset. Reach for this when the pipeline needs exploratory reasoning ("figure out what data to fetch, then answer") rather than a fixed step DAG.

**Ready-made tool servers for `mcp_servers`:**

- `sequential_thinking_server`: a step-by-step planning tool. Its history survives the per-call stdio restarts, keyed on the run id.
- `context7_mcp_server`: current library docs.
- `playwright_mcp_server`: a real browser.
- `mcp_toolbox_server`: Postgres, MySQL, BigQuery and other databases.
- `supabase_mcp_server` and `mongodb_mcp_server`.
- `sentry_mcp_server`, `kubernetes_mcp_server` and `aws_api_mcp_server`: incident triage.
- `docker_mcp_gateway`: many containerized catalog servers.
- `figma_mcp_server`.
- `notion_mcp_server`, `atlassian_mcp_server`, `cloudflare_mcp_server` and `stripe_mcp_server`.
- `hosted_mcp_server` for OAuth-only hosted servers, and `mcp_server_resource` for any other URL or command.

Each registers a resource you reference with `- server_resource_key: <key>`.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LLM the agent runs on. Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | Env var holding the model provider's key. |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `mcp_servers` | ✅ | — | List of MCP server configs (same shape as `mcp_call.server`). Tools from every server are auto-discovered (every `tools/list` page is followed) and namespaced `<server name>__<tool name>`; duplicate server names or colliding namespaced names are rejected up front. A stdio server is started fresh for each call (state in the server does not survive between calls). |
| `skill_keys` |  | — | List of `resource_key`s, each a shared skill registered via `resources/skill_resource`'s `SkillResourceComponent` (see that component's README). Each key must resolve to a registered `SkillResource` — an unresolved key, or a resource that doesn't look like one (no `describe()`/`load()`), raises immediately, naming the offending key. |
| `max_iterations` |  | `10` | Hard cap. Loop stops here regardless of finalize state. |
| `system_prompt` |  | Sensible default | Agent instructions. Should include "call `finalize` when done." |
| `prompt_template` |  | `{text}` | Initial user turn. Supports `{text}` + `{port_name}` + `{partition.<name>}` substitution. |
| `allowed_tools` |  | All discovered | Optional allowlist. Each entry may be the bare tool name (`read_file`) or the server-namespaced name the model actually sees and `required_tool_calls` already matches against (`repo_tools_gh__read_file`); fnmatch `*` globs work on either form. |
| `on_allowed_tools_unmatched` |  | `fail` | What happens when an `allowed_tools` entry matches zero discovered tools (by bare or namespaced name) — a typo'd or wrong-form entry would otherwise silently shrink the effective tool list instead of erroring. `fail` raises, naming the unmatched entry/entries and every discovered tool name; `warn` logs and continues with whatever did match. |
| `finalize_tool_name` |  | `finalize` | Name of the synthetic finalize tool the LLM calls to end the loop. |
| `tool_result_max_chars` |  | `20000` | Characters of one tool result shown to the model; longer results are cut with a visible `...[truncated: N more chars not shown]` marker (`0` = no cap). The trajectory records `tool_result_chars` / `tool_result_truncated` / `tool_result_is_error`; a tool-reported failure reaches the model as `ERROR: tool reported failure: …`. |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `2048` | Per-call max completion tokens. |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system message (the one confirmed real effect of this field today). |
| `required_tool_calls` |  | — | Tool name(s)/fnmatch patterns the model MUST call at least once before the loop is allowed to finish (by `finalize` or by stopping without a tool call). Each entry is a single pattern (required) or a list of patterns (an "any of" group). When the model tries to stop without having called every required entry, it gets ONE reminder (consuming one of `max_iterations`' own rounds) and a chance to call them before finishing; whether a call itself succeeded or errored doesn't matter, only whether it was attempted. |
| `on_required_tool_calls_missing` |  | `fail` | What happens when `required_tool_calls` is set and still unsatisfied after the one reminder. `fail` raises (the run fails, naming what's missing); `warn` never raises — the result carries `required_tools_missing` instead (empty list when everything required was called). |
| `required_tool_calls_unless_empty` |  | `false` | With `required_tool_calls` set: skip enforcement entirely (no reminder, no fail/warn) when this step's own `source`/`inputs` resolves to an empty list (same empty-list rule `mcp_call`/`map`/`route`'s `per_item` use). For the common "driven by an upstream per-item step's 0-item findings list" shape — when there's nothing to call a tool about, there's nothing to require a call over either. The result carries `required_tool_calls_skipped_empty_source` (`true`/`false`) so this is never silent. |

#### Keeping it in a bucket

Finished calls (`finished_calls_dir`), approvals (`approval_dir`), parked runs (`checkpoint_dir`) and the spending ledger (`budget.ledger.dir`)
can each be a bucket URL. `bucket_resource_key` names the connection they sign in with:

```yaml
type: dagster_community_components.S3ResourceComponent
attributes:
  resource_key: agent_bucket
  region_name: us-east-1
  aws_access_key_id_env_var: AGENT_BUCKET_KEY_ID
  aws_secret_access_key_env_var: AGENT_BUCKET_SECRET
---
type: dagster_community_components.AgenticPipelineComponent
attributes:
  bucket_resource_key: agent_bucket
  finished_calls_dir: s3://my-bucket/agents
  # ...
```

It works with the S3 (also Cloudflare R2, Neon and others, through `endpoint_url`), MinIO, Google Cloud Storage and Azure connections, and with a
resource of your own that has a `storage_options()`. It is used for buckets of its own kind; without it, the machine's own sign-in is used. Install the
driver: `s3fs`, `gcsfs` or `adlfs`.

#### Cut off midway

A tool-using step keeps each finished model call and tool call in a small file until the run is done. When the step is
cut off (Dagster or the machine restarts, the model provider is down), the next attempt reads them back and goes on with
the first call that isn't there: nothing is paid for or done twice. That holds for a Dagster retry, a re-execution **from
failure** (or from asset failure), and the next attempt of an approved (`mode: park`) run. A new run, also "re-execute all", starts
fresh. A failed run re-executed from Python (`ReexecutionOptions`) always goes on: Dagster doesn't record which kind it was.

- **A tool that was in the middle of its work** may have done it. A tool whose server marks it read-only or idempotent is
  called again. For any other, the model is told the call was cut off and has to check before doing it again.
- **Changed instructions, model or tools** start the step over.
- **A step that ended without its `required_tool_calls`** starts over too: the same calls would end the same way.
- `remembered_llm_calls`, `remembered_tool_calls` and `remembered_cost_usd` say what an earlier *run* did; the step's own
  cost and call counts are this run's.
- The files hold what the model was shown, so also what tools returned. They are removed when the run succeeds, and after 7 days otherwise
  (in a bucket, set an expiry rule). Turn it off with `remember_finished_calls: false`.
- **Where the machine changes between attempts** (Kubernetes, a re-execution on Dagster+ Serverless), set `finished_calls_dir` to a bucket.
- **Let Dagster try again by itself** with `retry_policy_max_retries` (and `retry_policy_delay_seconds`, `retry_policy_backoff`). A rejected
  approval and a run stopped by its `policy` are final: they fail at once. Steps without tools are done again, so think twice when one of them
  sends or changes something. `policy.budget` counts per try. With `per_step_ops: true` only the step that failed is tried again; a planned
  step's tasks have a retry setting of their own (`task_retry_policy_max_retries`).
- It covers `tool_use_loop`, `plan` tasks that use tools, and `route` specialists that use tools. `claude_code` steps go on
  too, in their own way: see below. `codex`, `opencode`, `vibe` and `hermes` steps start over.

**`claude_code` steps** go on with their conversation. Claude Code saves it as it works; the next attempt continues it, knows what was done
and what came of it, and is told which call was cut off so that it checks before doing that again.

- If Dagster dies and Claude Code works on without it, the next attempt on that machine stops it first. What it did in the meantime counts.
- A copy of the conversation is kept with the finished calls, so with `finished_calls_dir` set to a bucket another machine can go on. Files it made are
  only there if its `working_directory` is.
- Raising `max_turns`, `max_budget_usd` or `timeout_seconds` and re-executing from failure goes on too. The caps count per attempt.
- With `repository` it starts over: its copy of the repository, with the work in it, went with the attempt. Nothing of it was saved to GitHub, except what
  a pull request it opened already holds.
- Claude Code's own copy, in its `projects` folder, is removed when the step is done; after a failure that nobody continues, Claude Code removes it after 30 days (its default).

Emitted metadata includes `tool_call_trace`, `n_llm_calls`, `n_tool_calls`, `stop_reason` (`finalize_called` | `final_answer_no_tool` | `max_iterations`), plus per-turn latency + cost. When `required_tool_calls` is set, also `required_tools_missing`.

#### `skill_keys` — Agent Skills (progressive disclosure)

A step with `skill_keys` set gets two extra synthetic tools, `load_skill` and
`read_skill_file`, alongside its MCP tools — same progressive-disclosure shape as Claude
Code's own Skill tool: the model is told each skill's `name`/`description` up front (cheap,
appended to the step's `system_prompt`), and only fetches a skill's full `SKILL.md` body
when it actually decides to use it.

- **`load_skill(name)`** — returns the full `SKILL.md` text for the named skill. Only
  called once the model has chosen the skill, never inlined for every configured skill
  up front.
- **`read_skill_file(name, relative_path)`** — reads one file bundled alongside a skill
  (references, templates, scripts), by path relative to the skill's own folder. A path
  that escapes the folder, or a missing file, comes back as an `ERROR: …` tool result —
  it never crashes the loop.
- An unresolved `skill_keys` entry (no resource registered under that key, or a resource
  that isn't a `SkillResource`) raises immediately at the start of the step, naming the
  key — the same fail-loudly behavior as `mcp_servers`' `server_resource_key`.

Emitted metadata additionally includes `skills_available` (each resolved skill's
`describe()`), `skills_loaded` (names actually fetched via `load_skill`) and
`skill_load_count` (every `load_skill` call counts, even a repeat of the same skill) —
all three are only emitted when `skill_keys` was actually configured for that step. The
pipeline's asset(s) are also tagged `dagster-community/skill` with the union of every
`skill_keys` entry across every `tool_use_loop` step (including inside `sub_pipeline`
steps), same as how `mcp_tool_call` stamps `dagster-community/mcp-server` rather than the
registering resource component.

See [`resources/skill_resource`](../../../resources/skill_resource/README.md) for how to
register a skill (from a git repo or a local directory) and share it across components.

#### A per-run tool server learning the run id: use MCP's own `_meta`, not an env var

A tool server behind `mcp_call`/`tool_use_loop`/`delegate` (or `plan.executor.mcp_servers`) that needs
to key its own state on "which Dagster run called me" (a ledger entry, a practice-mode outcome record,
an idempotency key) should read it from MCP's own out-of-band request metadata, **not** ask for a
`{run_id}` templated into its `env:`. This component already sends it on every real MCP tool call —
`_call_mcp_tool_async` passes `meta={"dagster_run_id": run_id}` to `session.call_tool(...)`
(confirmed in place for `mcp_call`, `tool_use_loop`, and `delegate`'s MCP invocation path alike) —
so a server built against the real MCP SDK/FastMCP reads it straight back out on its own `Context`:

```python
def _run_id_from(ctx) -> Optional[str]:
    # ctx is MCP's Context, type-annotated so the framework injects it -- never a tool argument
    # a prompt supplies.
    meta = getattr(getattr(ctx, "request_context", None), "meta", None)
    return meta.get("dagster_run_id") if isinstance(meta, dict) else getattr(meta, "dagster_run_id", None)

@mcp.tool()
def my_tool(some_arg: str, ctx: Context) -> dict:
    run_id = _run_id_from(ctx)
    ...
```

This is the same pattern [`assets/ai/github_pr_tools`](../github_pr_tools/README.md) and
[`assets/ai/checkpoint`](../checkpoint/README.md) use for their own ledger-keyed tools, and it's the
recommended mechanism for this — not a `{run_id}` placeholder templated into `mcp_servers[].env`,
which this component deliberately does NOT offer. An env var baked at server-startup time is a
weaker, spoofable substitute for the same information MCP's protocol already carries out-of-band on
every call: it would have to be set once per stdio subprocess launch (wrong for any transport that
isn't a fresh-per-call stdio server, and stale the moment a server is shared via
`server_resource_key` across more than one call), and nothing stops a prompt-constructed tool
argument from claiming to be a DIFFERENT run's id if a server were to accept it as one instead. Use
`_meta` even though it means writing a few lines against the real MCP SDK rather than reading
`os.environ["DAGSTER_RUN_ID"]` — this is the one mechanism that can't be spoofed by anything the
model itself controls.

### `op: handoff`

Framework-composition op. Invoke a user-provided callable — bring your own LangGraph / AutoGen / CrewAI / DSPy code as ONE step of the Dagster pipeline. Adjacent Dagster steps stay first-class; the framework's per-node lineage lives inside this asset's metadata blob.

| Field | Required | Default | Description |
|---|---|---|---|
| `entry_module` | ✅ | — | Python module path (e.g. `my_project.reasoners`). |
| `entry_callable` | ✅ | — | Function name in that module. Signature: `def fn(**initial_state) -> dict`. |
| `initial_state` |  | `{}` | Dict of kwargs passed to the callable. String values get `{text}` + `{port_name}` + `{partition.<name>}` substitution. |
| `output_text_key` |  | `final_answer` | Key in the returned dict whose value is the downstream text. |
| `framework` |  | — | Metadata-only label (`langgraph` / `autogen` / `crewai` / `dspy` / etc.) surfaced in metadata + logs. |

Framework deps live in the customer's project (not `dagster-community-components`) — the component imports by string at runtime. Best-effort roll-up: if the callable's return dict has `cost_usd` / `n_nodes_executed` / `n_llm_calls` / `n_tool_calls` / `tokens_total`, those surface at the top level so they land in Insights alongside native Dagster + LiteLLM cost tracking.

### CrewAI end-to-end example

Compose a two-agent CrewAI research/writer crew as ONE step of a Dagster pipeline. Adjacent steps stay native `llm_call` / `route` / `synthesize` — you get CrewAI's multi-agent orchestration on the inside of one asset, and Dagster's asset graph, cost/latency metadata, backfills, and Insights outside.

**1. Install CrewAI in your project (not in `dagster-community-components`):**

```bash
uv add crewai crewai-tools langchain-openai
```

**2. Write the crew as a plain Python callable — `my_project/crews/research.py`:**

```python
from crewai import Agent, Crew, Process, Task
from langchain_openai import ChatOpenAI


def run_research_crew(topic: str, **_) -> dict:
    """Two-agent crew: researcher → writer. Returns the shape the
    `handoff` op expects (final_answer + best-effort cost roll-up)."""
    llm = ChatOpenAI(model="gpt-5.4-mini", temperature=0.2)

    researcher = Agent(
        role="Senior Research Analyst",
        goal=f"Uncover the most important recent developments in {topic}",
        backstory="You are a rigorous analyst who prefers primary sources.",
        llm=llm,
        verbose=False,
    )
    writer = Agent(
        role="Technical Writer",
        goal="Turn research bullets into a concise executive brief",
        backstory="You write clean, quotable prose. No fluff.",
        llm=llm,
        verbose=False,
    )

    research_task = Task(
        description=f"Research the latest on: {topic}",
        agent=researcher,
        expected_output="A bulleted list of the 5 most important findings, each with a citable source.",
    )
    write_task = Task(
        description="Turn the research bullets into a 200-word executive brief.",
        agent=writer,
        expected_output="A polished 200-word brief.",
        context=[research_task],
    )

    crew = Crew(
        agents=[researcher, writer],
        tasks=[research_task, write_task],
        process=Process.sequential,
        verbose=False,
    )
    result = crew.kickoff()

    # CrewAI 0.60+ tracks usage; roll it up into the shape `op: handoff`
    # picks up automatically (cost_usd / n_llm_calls / tokens_total /
    # n_nodes_executed become asset metadata + feed Dagster+ Insights).
    usage = getattr(crew, "usage_metrics", None)
    tokens = int(getattr(usage, "total_tokens", 0) or 0) if usage else 0
    n_calls = int(getattr(usage, "successful_requests", 0) or 0) if usage else 0

    return {
        "final_answer": str(result),
        "n_llm_calls": n_calls,
        "tokens_total": tokens,
        "n_nodes_executed": len(crew.tasks),
        # cost_usd optional — supply if you compute it yourself; LiteLLM's
        # native cost tracking on adjacent steps still works regardless.
    }
```

**3. Point the pipeline at it — `defs/research.yaml`:**

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: research_brief

  source:
    kind: literal
    text: "quantum computing chip breakthroughs 2026"

  steps:
    # The CrewAI multi-agent handoff. This entire two-agent crew is ONE
    # Dagster asset — its internal graph (researcher → writer) lives in
    # metadata, not in Dagster's asset graph.
    - id: crew_research
      op: handoff
      framework: crewai
      entry_module: my_project.crews.research
      entry_callable: run_research_crew
      initial_state:
        topic: "{text}"       # {text} = the upstream literal source

    # Adjacent native Dagster step — critique the crew's brief for
    # accuracy + hedge language. Runs on gpt-5.4-mini via LiteLLM.
    - id: critique
      op: critique_loop
      source: crew_research
      drafter: {model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
      critic:  {model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
      iterations: 1

  outputs:
    assets: [crew_research, critique]
    text_sinks:
      - {from: critique, path: "output/research_brief_{partition_key}.md"}
```

**4. What lands in Dagster:**

Two assets — `crew_research` and `critique` — each with the standard cost/latency/tokens metadata. `crew_research`'s metadata carries the CrewAI-specific roll-up you returned from `run_research_crew`:

```
crew_research
  polars/... (n/a for handoff)
  framework:             crewai
  n_llm_calls:           4        ← from crew.usage_metrics.successful_requests
  tokens_total:          2847     ← total across both agents
  n_nodes_executed:      2        ← len(crew.tasks)
  handoff_wall_seconds:  6.31
  handoff_entry:         my_project.crews.research.run_research_crew
```

**Why compose instead of wrap**

- **Backfills / retries / partitions** — `dg launch --assets research_brief --partition 2026-08-24` re-runs one day of the CrewAI crew as a first-class Dagster run. CrewAI itself has no concept of partitions.
- **Cost visibility** — CrewAI's usage bubbles up alongside adjacent LiteLLM cost from the `critique` step. One asset, one row in Insights.
- **Substitution without rewrite** — swap `handoff` for a native `debate` op later without touching the surrounding pipeline. Or add a `route` step upstream to send only certain topics to the CrewAI crew and route the rest to a cheaper single-model path.
- **Framework deps stay in YOUR project** — `dagster-community-components` doesn't import `crewai`. Users who don't use CrewAI don't pay for its install footprint or version pins.

The same shape works for LangGraph, AutoGen, LlamaIndex Agents, DSPy — swap the `framework:` label and the callable. See `op: agent_call` (below the op menu) for the pre-declared-agent pattern when you want to reuse the same crew across multiple pipelines.

### `op: conditional_route`

Deterministic picker — regex / contains / equals / JSON-path against upstream text — routes to the matching specialist. Sibling of `route`, but the pick is a code path, not an LLM call.

Batch-level by default — same `per_item` option as `route`: set it to match/route a list source one item at a time (by that item's own field value, for a `jsonpath` condition) instead of matching the whole batch as one unit. `max_concurrent`/`output_join` have the same meaning as `route`'s; metadata gains `routing_counts`, `n_items`, `n_defaulted`.

| Field | Required | Default | Description |
|---|---|---|---|
| `conditions` | ✅ | — | List of `{when: {regex\|contains\|equals\|jsonpath: ...}, then: <specialist_name>}`. First match wins. |
| `default` | ✅ | — | Specialist that runs when no condition matches. |
| `specialists` | ✅ | — | List of `{name, description, model, api_key_env_var, system_prompt, temperature, max_tokens, mcp_servers?}` — same shape as `route`'s specialists, including the same optional `mcp_servers` tool-using-specialist support (see `op: route` above). |
| `source` |  | Pipeline's original input | Upstream to inspect. **Not** "whatever step ran last" — same root-input default as every other op. |
| `per_item` |  | `false` | Match/route a list source one item at a time instead of once for the whole batch. |
| `max_concurrent` |  | `1` | `per_item` only: thread-pool workers for the per-item specialist calls. |
| `output_join` |  | `newlines` | `per_item` only: `newlines` \| `jsonl` \| `none` \| `records` — same meaning as `map`'s. |

`conditions[N].when` supports one of:
- `regex: "p[01]"` — Python `re.search` (case-insensitive) against upstream text
- `contains: "urgent"` — substring test
- `equals: "p0"` — exact match after strip
- `jsonpath: "$.labels[0]"` — parse upstream as JSON, walk path, truthy check on resolved node. Combine with `value_equals` / `value_contains` for exact/substring comparisons on the resolved node.

Half the cost of `route` (skips the router LLM). Rule of thumb: if you can write the picker as a unit test, use `conditional_route`.

### `op: map`

Apply an LLM call to each item in a list source. Aggregates per-item results into ONE Dagster asset — per-item outputs live in metadata (`items:`), joined text lives in `text`. Fan-out inside a single step.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LLM per item. Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | Env var for the model provider. |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `prompt_template` |  | `{item}` | Per-item prompt. Placeholders: `{item}` (current), `{index}`, `{n}` (total), `{text}` (raw source), plus typed inputs `{port_name}`. |
| `system_prompt` |  | — | Applied to every per-item call. |
| `max_concurrent` |  | `1` | Thread-pool workers. `1` = sequential; higher for I/O-bound throughput. |
| `output_join` |  | `newlines` | How to join per-item texts into the top-level `text`. `newlines` (double-newline separator) / `jsonl` / `none` (downstream reads `items[]`) / `records` (requires `output_schema` — merges `{**item, **extracted}` per item into a JSON array). |
| `output_schema` |  | — | JSON Schema object — forces per-item structured output via `tool_choice=required` (same mechanism as `extract`). Required for `output_join: records`. |
| `strict` |  | `true` | With `output_schema` set: missing required fields raise (`false` → return the extracted dict as-is). Superseded by `on_missing_field` when that's set. |
| `on_missing_field` |  | — | What to do about one item missing a required field, instead of failing the whole step over it: `fail` (default when unset — today's behavior, raises naming the item) \| `retry_once` (re-issues that item's call once more; raises, naming the item, if still missing) \| `default` (fills the field with its JSON Schema `default:` or a type-based fallback, keeps the item) \| `skip` (drops that one item entirely — absent from `items[]`/`text`/`records`; `n_skipped` counts it). |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `1024` | Per-call max completion tokens. |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

Source parsing: JSON array → items. Falls back to `dict → data|items|results|values` list (or, if none of those keys match, a dict with exactly one list-valued key under any name, e.g. `{"findings": [...]}`), then to non-empty newlines.

**`map` has no tool access** -- each per-item call is a plain completion, no `mcp_servers`. There is deliberately no
single op that runs a full tool-use loop once per item in a list (support-ticket-triage-shaped workloads often want
exactly this). Build it from the existing ops instead of waiting on a new one:

- **Items don't each need DIFFERENT tools, just the same fixed set, independently per item** — a `handoff` step
  whose Python callable loops the item list itself and drives `tool_use_loop`'s own helper functions
  (`_discover_mcp_tools_async`/`_call_mcp_tool_async`, or your own agent loop) once per item is the intended escape
  hatch: `handoff`'s contract (`def fn(**initial_state) -> dict`) exists precisely for "a shape `map`/`tool_use_loop`
  don't cover individually." One asset, full per-item trajectories in its own `initial_state`/return dict.
- **The whole batch can be handled by ONE agent that decides which items need which tools** — skip per-item looping
  entirely: a single `tool_use_loop` (or `delegate`) step over the whole batch, with the model calling tools against
  whichever items it judges need them, is usually both cheaper and a better fit than forcing one loop per row.
- **Items are independent and you want real Dagster-level parallelism** (not just a thread pool inside one step) —
  `sub_pipeline` with its own `tool_use_loop` doesn't fan out across items either; reach for `per_step_ops: true` plus
  a dynamic-partition-per-item design upstream of this component instead, if true per-item run isolation matters.

### `op: extract`

Structured JSON extraction — text → dict matching an `output_schema`. Uses `tool_choice="required"` with a function whose parameters are the schema, so the LLM is forced to emit valid JSON via a tool call. More reliable than prompt-engineering "return JSON".

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `output_schema` | ✅ | — | JSON Schema object (`{type: object, properties: {...}, required: [...]}`). |
| `strict` |  | `true` | Missing required fields raise. `false` → return the extracted dict as-is. |
| `system_prompt` |  | Sensible default | Override for domain-specific extraction instructions. |
| `prompt_template` |  | `{text}` | User prompt template. |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `1024` | |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

Extracted dict → `metadata.extracted` + JSON-serialized → `text` (so downstream steps can `source: <this step>` normally).

### `op: classify`

Text → label from a fixed set. Simplest, most common enterprise op. Uses `tool_choice="required"` with a single-field enum parameter.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | Small model is fine (`gpt-5.4-mini` etc.). Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `labels` | ✅ | — | Non-empty list of label strings — the enum. |
| `include_rationale` |  | `true` | Include a one-sentence explanation. `false` → cheaper. |
| `system_prompt` |  | Sensible default | |
| `prompt_template` |  | `{text}` | |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `256` | |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

`text` = the picked label. `metadata.label` + `metadata.rationale` + `metadata.labels` (the full set). Raises if the LLM returns a label outside `labels`.

### `op: reduce`

Fold an LLM over chunks of a list. Solves "list too big for one context window" — chunk by chunk, prior summary + next chunk → updated summary. Sequential (later chunks depend on earlier ones).

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `chunk_size` |  | `10` | Items per fold call. Bigger chunk → fewer calls + wider context requirement. |
| `initial_prompt_template` |  | Sensible default | First-chunk prompt. Placeholders: `{items}` (rendered), `{n}`. |
| `fold_prompt_template` |  | Sensible default | Subsequent-chunk prompt. Placeholders: `{prior}` (running summary), `{items}`, `{n}`, `{chunk_index}`, `{n_chunks}`. |
| `system_prompt` |  | — | Applied to every fold call. |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `2048` | Per-call max completion tokens (for the growing summary). |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

Metadata: `n_items`, `n_chunks`, `chunk_size`, model fingerprint like `gpt-5.4-mini@reduce×5`.

### `op: self_reflect`

ONE LLM call that produces draft + self-critique + revised. Cost-sensitive alternative to `critique_loop` (which is `2N+1` calls). Uses a structured prompt requiring `DRAFT / CRITIQUE / REVISED` sections.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | Optional if `persona:` on the step resolves it. |
| `api_key_env_var` |  | — | |
| `api_base_env_var` |  | — | Custom base URL env var. |
| `system_prompt` |  | Sensible default | Override to force domain-specific critique dimensions. |
| `prompt_template` |  | `{text}` | |
| `temperature` |  | `0.0` | |
| `max_tokens` |  | `4096` | Needs room for all three sections. |
| `reasoning_effort` |  | — | Reasoning-model effort level (`low`/`medium`/`high`). |
| `thinking_budget` |  | — | Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models). |
| `prompt_caching` |  | `false` | Anthropic models only: `cache_control: ephemeral` on the system prompt. |

Metadata: `draft`, `critique`, `revised`, `parsed` (bool — whether the structured parse succeeded; `false` → whole response returned as `text`). Cheaper than a 2-iteration critique_loop (~40% of the calls) at some quality cost.

### `op: sub_pipeline`

Invoke an inline sub-pipeline (a `steps:` list) as ONE step of the outer pipeline. Enables composition + reuse of common patterns without duplicating YAML.

| Field | Required | Default | Description |
|---|---|---|---|
| `steps` | ✅ | — | Inline sub-pipeline step list (same schema as top-level `steps:`). |
| `output_step_id` |  | Last sub-step | Which sub-step's `text` flows back to this asset's `text`. |
| `source` |  | Most recent outer step | Feeds the sub-pipeline's initial `source.text`. |
| `sub_source` |  | — | Override the sub-source completely (`{kind: literal|file|url, ...}`) — use when the sub-pipeline should start from something other than the upstream text. |
| `inputs` |  | — | Typed inputs — each `port_name` becomes a readable step id inside the sub-pipeline (sub-steps can `source: <port_name>`). |

Sub-pipeline state is completely isolated from outer state — sub-steps can't see outer step ids (except via `inputs:` port bridging). Cost / latency / tokens roll up from the sub-pipeline into this step's metadata.

### `op: agent_call`

Dispatch to a pre-built agent declared in the top-level `agents:` block. See the [Named agents](#named-agents--call-pre-built-agents-by-name-agent_call) section above for the agent-declaration shape + supported kinds (`openai_assistant`, `remote_agent`, `handoff`).

| Field | Required | Default | Description |
|---|---|---|---|
| `agent` | ✅ | — | Name of an agent from the top-level `agents:` block. |
| `prompt_template` |  | `"{text}"` | Prompt string. Supports `{text}`, `{port_name}` (from `inputs:`), and `{extra.<key>}` (from `extra_context:`). |
| `system_prompt` |  | — | System prompt; forwarded to `remote_agent` payloads / `handoff` callable kwargs where supported. |
| `extra_context` |  | — | `{key: value}` map — passed into the prompt (`{extra.key}`) and into the outbound payload / callable kwargs. |
| `source` / `inputs` |  | — | Standard input plumbing. |

Metadata: `agent`, `agent_kind`, `n_llm_calls`, `cost_usd` (when the agent reports it), `latency_ms`. The `remote_agent` kind additionally surfaces `url`, `method`, `status_code`, and `polled` (bool — whether the async-poll path was taken).

### `op: delegate`

Dynamic sibling of `route`/`agent_call`: instead of a fixed, inline-YAML agent list, the candidate pool is *discovered* — from `AgentCardComponent` instances declared in the same defs folder, and/or an external agent-card manifest — and a picker LLM matches your `task:` against each candidate's declared `skills`/`tags` before invoking the pick over MCP or plain HTTP. See the [`agent_card` component](../agent_card/README.md) for how to declare an agent.

```yaml
steps:
  - id: handled
    op: delegate
    source: customer_message          # optional -- extra context for the picker
    task: "Look up the refund status for this customer's order."
    required_tags: [refunds]          # optional -- pre-filter candidates by skill tag before the LLM sees them
    required_capabilities: [lookup]   # optional -- pre-filter by a verb taxonomy specific to this project (see agent_card/README.md)
    input_mode: text/plain            # default -- drops candidates whose declared default_input_modes excludes this
    registry:
      discover_siblings: true         # default -- scan AgentCardComponent instances in this defs folder
      manifest_path: /path/to/agents.json   # optional -- also merge in an external agent-card manifest
      max_candidates: 20
    picker:
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
    fallback: general_support_agent   # optional -- agent_id to use if the picker fails to pick validly
    validate_mcp_schema: true         # default -- validate tool_args against the picked MCP agent's real inputSchema
```

| Field | Required | Default | Description |
|---|---|---|---|
| `task` | ✅ | — | Free-text description of what this step needs done; also passed to the invoked agent as its instruction. |
| `picker.model` | ✅ | — | Model making the pick. Same sub-config shape as every other op's LLM config. |
| `required_tags` |  | — | Pre-filter candidates by skill tag (topic/domain) before the picker LLM ever sees them. |
| `required_capabilities` |  | — | Pre-filter candidates by `capabilities` (a verb taxonomy specific to this project — critique, supervise, triage, translate, ... — see [`agent_card` README](../agent_card/README.md)) before the picker LLM ever sees them. The lever that keeps `delegate` usable with hundreds of registered agents. |
| `input_mode` |  | `text/plain` | MIME type of what this step is sending. Candidates that DO declare `default_input_modes` (a real A2A AgentCard field) but don't list this mode are dropped; cards that don't declare modes at all are never excluded on this basis. |
| `registry.discover_siblings` |  | `true` | Scan sibling `AgentCardComponent` instances in the same defs folder. |
| `registry.manifest_url` / `manifest_path` |  | — | Also merge in an external flat JSON array of agent cards (same dual-source loader `catalog_agent` uses for its component manifest). `manifest_path` takes precedence when both are set. |
| `registry.max_candidates` |  | `20` | Cap on candidates sent to the picker LLM. |
| `fallback` |  | — | `agent_id` to use if the picker fails to pick validly; without it, an invalid pick fails the step (same as `route`). |
| `validate_mcp_schema` |  | `true` | For an MCP-backed pick: lists the server's tools and validates the rendered `tool_args` against that tool's real, server-declared `inputSchema` before calling — catches a `tool_args_template` that doesn't actually match the real tool, with a clear error, instead of a confusing live MCP failure. Set `false` only if a server's schema introspection is unreliable. |
| `source` |  | — | Optional upstream ref. Its text becomes `{extra.src_text}` for a card's `tool_args_template`/HTTP payload — NOT automatically part of `task`; see the gotcha note below. `task:` stands alone without it. |
| `inputs` |  | — | Typed named ports (`{port: {from: step_id}}`, same primitive every other op uses) — substituted as `{port_name}` directly into `task` BEFORE anything else happens, so a step like an arbitrator can reference two prior steps by name in one `task:` string. |

Metadata: `picked_agent_id`, `picker_reasoning`, `picking_source` (`picker_tool_call` or `fallback`), `invocation_mode` (`mcp` or `http`), `invocation_detail`, `candidates_considered`, `latency_ms`.

Invocation reuses this component's own `_call_mcp_tool_async` (the same helper `mcp_call`/`tool_use_loop` use) and `_call_remote_agent` (the same helper `agent_call`'s `remote_agent` kind uses) verbatim — no new network-call code. The `http` path is a pragmatic bridge, not full A2A-protocol compliance (no task polling/streaming, no OAuth negotiation) — just enough synchronous request/response to dynamically reach a hosted agent.

**A real trap, worth stating plainly:** an MCP agent card's `tool_args_template` substitutes `{prompt}` with this step's `task:` text — an *instruction*, not your upstream data. If this `delegate` step also has data flowing in via `source:`/a prior step, that data is a SEPARATE placeholder, `{extra.src_text}` — template something like `{ticket_context: "{extra.src_text}"}`, or combine both: `"Task: {prompt}\n\nData:\n{extra.src_text}"`. Forgetting `{extra.src_text}` doesn't fail loudly — the agent just never receives the real data, and an LLM-backed agent will still confidently answer, fabricated from nothing. See [`examples/support_ticket_triage/README.md`](examples/support_ticket_triage/README.md) for exactly this mistake caught via real end-to-end verification.

**Ceiling, stated plainly:** `required_tags`/`required_capabilities`/`input_mode` and `validate_mcp_schema` are the real enforcement surfaces available — A2A's MIME-type modes, MCP's `inputSchema`, and this project's own capability-tag convention. There's no standard for deeper semantic matching than "does the declared MIME type match" / "does the JSON Schema validate" — an agent can still be the wrong *semantic* fit for a task even after passing every check here. That's still the picker LLM's job.

**A real layout trap, confirmed via an actual `dg launch` run (not just inspection):** Dagster's component scanner only loads a component from a file literally named `defs.yaml`, one per directory. If you declare an `AgentCardComponent` as, say, `triage_agent.yaml` sitting next to your pipeline's own `defs.yaml` in the same folder, it is **never loaded at all** — `delegate`'s sibling-discovery finds zero candidates, silently (the bare `try/except: pass` in `_discover_sibling_agent_cards` swallows the mismatch rather than erroring). Each `AgentCardComponent` needs its own sibling directory, e.g.:

```
defs/
  my_pipeline/
    defs.yaml        # the AgenticPipelineComponent
  my_agent/
    defs.yaml         # one AgentCardComponent
```

`delegate`'s sibling scan reads the shared *parent* directory (`defs/` above) — so siblings need to be, structurally, siblings of the pipeline, not files alongside it in the same directory.

**One call, one decision, for the whole batch -- not one per item.** When `source:` points at several items (e.g. a filtered list of severe tickets), `delegate` sends them to the picked agent in a single call and gets back a single decision -- it does not fan out and triage each item separately. Confirmed via a real run in [`examples/support_ticket_triage/`](examples/support_ticket_triage/README.md): a batch of several severe tickets produced exactly one `{team, urgency, reasoning}` for the whole batch, not one per ticket. If you need a decision per item, use `op: map` over the list instead (plain, no-tools `map`, not `delegate`) -- each item gets its own call. `delegate` itself has no per-item mode today; neither does `tool_use_loop` (it currently reasons over the whole batch it's given, the same shape support workflows that need a tool-using step per ticket would actually want). Treat `delegate` as "pick which registered agent handles this batch-level task," not "triage each item."

### `op: invoke_component`

Reuse a deterministic transform already in this repo's component catalog — `FilterComponent`, `SortComponent`, `UniqueDedupComponent`, `RankComponent`, or any of the ~112 `assets/transforms/*` components — mid-pipeline, between two agent steps, without reimplementing its logic and without it appearing as a new node in your asset lineage.

**How it works:** resolves `component_type`, instantiates it with `attributes` (the exact same shape you'd write under that component's own YAML `attributes:` block), calls its *real* `build_defs()`, then calls the resulting `AssetsDefinition` **directly as a function** — Dagster assets are directly callable, the same mechanism Dagster's own testing docs use — passing `dagster.build_asset_context()` (a real, public Dagster testing utility built for invoking an asset's body outside of a real run) and this step's current data as a DataFrame. No materialization event, no run, no new asset/lineage node — the target component's real, already-tested logic runs in-process and hands back a result.

```yaml
steps:
  - id: filter_severe
    op: invoke_component
    source: categorized_tickets                     # a prior step whose text is a JSON list
    component_type: dagster_community_components.FilterComponent
    attributes:
      condition: 'category == "severe"'             # asset_name/upstream_asset_key filled in automatically below
  - id: triaged
    op: delegate
    source: filter_severe
    task: "Triage this batch of severe support tickets."
    required_capabilities: [triage]
    picker: {model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
```

| Field | Required | Default | Description |
|---|---|---|---|
| `component_type` | ✅ | — | Dotted path, e.g. `dagster_community_components.FilterComponent`. |
| `attributes` | ✅ | — | Dict passed to the target component's constructor — same shape as its own YAML `attributes:` block. `asset_name` and (exactly one of) `upstream_asset_key`/`source` are filled in automatically with a harmless placeholder whenever the target component declares them and `attributes` leaves them unset — their *value* never matters here (no real asset gets registered). Set them explicitly only to override the placeholder. A target with some OTHER required, asset-graph-unrelated field still needs that one passed by hand (the error names it). |
| `input_kwarg` |  | auto-detected | Which of the target asset's input names receives this step's data. Auto-detected when the target declares exactly one input (the common case for a single-upstream transform); required if it declares more than one. |
| `asset_name` |  | — | If the target's `build_defs()` returns more than one asset, which one (by Dagster asset name) to invoke. |
| `resources` |  | — | Forwarded to `build_asset_context(resources=...)`, for a target that needs a real Dagster resource (e.g. a warehouse client) to run. |
| `partition_key` |  | — | Forwarded to `build_asset_context(partition_key=...)`. |
| `source` / `inputs` |  | — | Its text is parsed as a JSON list (same parser `map`/`reduce` use) and converted to a DataFrame for the target's input. |

Metadata: `component_type`, `asset_name`, `input_kwarg`, `n_input_rows`, `latency_ms`. Output `items`/`text` are in the same shape `map`/`classify` produce, so `invoke_component` composes freely with any other op before or after it — including `delegate`, for exactly the "deterministic filter/rank/dedupe mid-stream between two agent steps" pattern. Its `items` are coerced JSON-safe (numpy/pandas scalar types like `int64`/`Timestamp` converted to plain Python values) regardless of what the invoked component's own compute function returns, so an `invoke_component` step may freely precede an `approve: {mode: park}` gate — this was unconditionally rejected at load time before; it no longer is.

### `op: claude_code`

The Claude Code installed on the machine that runs the pipeline does the step, with the Claude account signed in there: no API key, and the connectors that account already has (Gmail, Google Calendar, Google Drive, Notion, ...). Made for bringing over a scheduled Claude task: Dagster keeps the schedule, the history, the checks and the alerts, and Claude keeps doing the work.

```yaml
partition_type: daily
partition_start: "2026-12-28"
partition_end_offset: 1            # today is a partition too
source: {kind: literal, text: "Today is {partition_key}."}
steps:
  - id: brief
    op: claude_code
    system_prompt: |
      Look at my calendar for the next 14 days, pick one customer meeting and write a brief about them.
    allowed_tools: [WebSearch, WebFetch, mcp__claude_ai_Google_Calendar__list_events]
    required_tool_calls: [list_events]
outputs: {assets: [brief]}
```

**Where it runs.** Only on a machine where Claude Code is installed and signed in (`claude auth login`): your own computer, or a server or a Dagster+ Hybrid agent you set up that way. On a machine nobody signs in on, such as Dagster+ Serverless published with a Docker image that has Claude Code, make a one-year token with `claude setup-token`, save it as a secret and name it in `claude_token_env_var`. It runs on the same plan, but without the account's connectors. For services such as Google Calendar, list the project's own tool servers in `mcp_servers`: a `hosted_mcp_server` with `token_store: state` keeps its sign-in in Dagster's storage and `mcp_token_refresher` renews it.

**What it may do.** Only the tools in `allowed_tools` exist for it. It never asks, so a tool that isn't listed is refused and named in `tools_refused`. Your own Claude settings, hooks and plugins are not loaded. A connector that is listed but not connected fails the step before anything runs.

| Field | Required | Default | Description |
|---|---|---|---|
| `system_prompt` |  | — | What it should do, such as the prompt of a scheduled Claude task. Sent first, followed by `prompt_template`. |
| `prompt_template` |  | `"{text}"` | What it works on this run. `{text}` is the source. |
| `allowed_tools` |  | `[WebSearch, WebFetch]` | The only tools it has. Built-in: `WebSearch`, `WebFetch`, `Read`, `Write`, `Edit`, `Glob`, `Grep`, or `Bash(git *)` for some commands. A connector: `mcp__claude_ai_Google_Calendar` for all of it, `mcp__claude_ai_Gmail__create_draft` for one tool. |
| `mcp_servers` |  | — | Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one, such as a hosted_mcp_server whose sign-in is kept in Dagster's storage. They work without the account's connectors, so also with a token or an API key. All of a server's tools are allowed, unless allowed_tools names some of them (mcp__<server>__<tool>). |
| `disallowed_tools` |  | — | Taken away again, such as one tool of a connector that is otherwise allowed. |
| `required_tool_calls` |  | — | Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them. |
| `working_directory` |  | an empty temporary folder | Folder it works in, such as a cloned repository. |
| `repository` |  | — | GitHub repository it works in, `owner/name`, in place of `working_directory`. See [A GitHub repository to work in](#a-github-repository-to-work-in). |
| `repository_branch` |  | the main branch | Branch it works on, made when it doesn't exist. Only this branch is saved then. |
| `repository_pull_requests` |  | — | `open` lets it open a pull request for its branch, `merge` also lets it merge that one. Needs a GitHub connection or token. |
| `github_resource_key` |  | — | GitHub connection of this project (`github_resource`) that may read and change the repository. |
| `github_token_env_var` |  | — | Or the name of the variable that holds such a token. With neither, the git sign-in of the machine is used. |
| `use_project_settings` |  | `false` | Also load the folder's own `CLAUDE.md`, `.claude/settings.json` and `.mcp.json`. Those can give it more tools and run commands, so only for a folder you trust. |
| `model` |  | Claude Code's own | `opus`, `sonnet`, `haiku` or a full model name. |
| `effort` |  | — | `low`, `medium`, `high`, `xhigh` or `max`. |
| `max_turns` |  | — | Stop, and fail, after this many turns. |
| `max_budget_usd` |  | — | Stop, and fail, when the run would have cost this much at API prices. Also counts on a Claude plan. |
| `env_vars` |  | all | Names of the variables it may see, such as `DAGSTER_CLOUD_API_TOKEN`. It and the commands it runs can read their values. `[]` gives it none. |
| `setup_command` |  | — | Run with bash in the folder it works in, before it starts, such as `uv sync`. |
| `allowed_domains` |  | any | The only websites it can reach, such as `pypi.org` or `*.dagster.cloud`. See [its environment](#an-agents-environment). |
| `timeout_seconds` |  | `1800` | Stop, and fail, after this long. |
| `api_key_env_var` |  | — | Pay with this Anthropic API key and not the Claude sign-in. Connectors are not available then. |
| `claude_token_env_var` |  | — | Name of the variable that holds a token made with `claude setup-token`, for a machine nobody signs in on, such as Dagster+ with a Docker image that has Claude Code. Runs on that person's Claude plan. Connectors are not available then. |
| `claude_account_folder` |  | — | Another Claude account than the one this machine is signed in to, such as the one from work, with that account's connectors. The folder its sign-in is kept in: sign in once with `CLAUDE_CONFIG_DIR` set to it (`claude auth login`). |
| `claude_command` |  | found by itself | Full path of the `claude` program. |

Metadata: `model`, `on_claude_plan`, `cost_usd` (0 on a Claude plan), `price_without_plan_usd` (what the run would have cost with an API key), `tokens_*`, `n_tool_calls`, `tool_call_trace`, `tools_refused`, `latency_ms`.

### A GitHub repository to work in

`claude_code`, `opencode`, `codex`, `vibe` and `hermes` can work in a GitHub repository, so nothing has to be set up on the machine first. That also makes it work on Dagster+.

```yaml
steps:
  - id: brief
    op: claude_code
    system_prompt: Write today's brief in briefs/ and add a line to ledger.json.
    allowed_tools: [Read, Glob, Grep, Write, Edit]
    repository: my-company/briefs
    github_resource_key: github          # a github_resource whose token may write the repository's contents
```

- Every run gets a fresh copy. It needs `git` on the machine.
- What the step changed is committed and saved to GitHub when the step has worked. When it fails, nothing is saved.
- With `Bash(git *)` it can make commits of its own and push them. Those pushes go to a copy on the machine, and from there to GitHub at the end.
- With `repository_branch` set, only that branch goes to GitHub, whatever else the step pushed. Without it, every branch it pushed goes there, the main one included.
- The step never gets the token. It can't delete branches, and `gh` and GitHub's API aren't signed in for it.
- With `repository_pull_requests: open` it gets one tool, `open_pull_request`: that saves its branch right away, opens a pull request against the main branch and answers with the address. With `merge` it also gets `merge_pull_request`, for the pull request it opened and no other. The branch rules of the repository still count: when GitHub refuses the merge, the pull request stays open and the agent is told why. A pull request it opened stays when the step fails later on. The token needs to write the repository's contents and its pull requests. In that folder git doesn't use a sign-in of the machine; `gh` does when it is signed in, so allow the agent `gh` only where it isn't, or where that is fine.
- When somebody else saved in the meantime, its commits are put on top of theirs. When both changed the same lines, the step fails and says so.

```yaml
steps:
  - id: build
    op: claude_code
    system_prompt: Build the demo on a branch of its own, open a pull request, and merge it once every check has passed.
    allowed_tools: [Read, Glob, Grep, Write, Edit, "Bash(git *)", "Bash(uv *)"]
    repository: my-company/demos
    github_resource_key: github
    repository_pull_requests: merge
```

Metadata: `repository`, `result_branch`, `result_commit`, `result_url`, `result_branches`, `pull_request_url`, `pull_request_state`.

### An agent's environment

A task that builds something needs more than a prompt: keys, tools on the machine, websites and commands. `claude_code`, `opencode`, `codex` and `vibe` take the first two, `claude_code` takes all of them.

```yaml
steps:
  - id: build
    op: claude_code
    system_prompt: Build the demo for the newest brief and deploy it.
    repository: my-company/demos
    github_resource_key: github
    use_project_settings: true                       # its CLAUDE.md, settings and skills
    allowed_tools: [Read, Glob, Grep, Write, Edit, WebFetch, Bash]   # or Bash(uv *), Bash(./scripts/*)
    env_vars: [DAGSTER_CLOUD_API_TOKEN]              # and nothing else this run knows
    allowed_domains: [pypi.org, files.pythonhosted.org, "*.dagster.cloud"]
    setup_command: uv sync
    timeout_seconds: 7200
```

- **`env_vars`** Without it the agent gets every variable of the run. With it, only these and what a program needs to start, such as `PATH`. A name without a value stops the step. The agent can read what it is given, so give it keys that can do no more than it should.
- **`setup_command`** runs with bash (on Windows the one of Git for Windows) and gets the same variables. When it fails, the agent isn't started. In a repository, the new files it makes aren't saved.
- **`allowed_domains`** limits WebFetch, and the commands it runs through Claude Code's own sandbox. That works on macOS, and on Linux with `bubblewrap` and `socat` installed; most containers, and Ubuntu, don't allow it without [extra setup](https://code.claude.com/docs/en/sandbox-troubleshooting). Where it can't work, the step fails and says so. On Kubernetes, the network rules of the cluster are the better way to limit websites. `git add -A` can fail inside it; what the agent changed in a `repository` is saved after it all the same. Commands can then also write only in the folder they work in and `~/.cache`. WebSearch and tool servers aren't limited.
- The sandbox stops mistakes. It is not a wall against somebody who can decide what the agent does. For that, run the pipeline in a container whose network only reaches what it should.

### `op: claude_cloud_task`

Starts a scheduled task that lives in Claude's own cloud. Claude does the work there, on that person's plan and with that account's connectors; nothing has to be installed where the pipeline runs, so it also works on Dagster+ Serverless.

```yaml
source: {kind: literal, text: "Today is {partition_key}."}
steps:
  - id: brief
    op: claude_cloud_task
    task_id: trig_01ABCDEFGHJKLMNOP
    token_env_var: BRIEF_TASK_TOKEN
    result_repo: my-company/prospect-briefs
    result_path: briefs/*.md
    github_token_env_var: GITHUB_TOKEN
outputs: {assets: [brief]}
```

**Set it up once, on the task's page in Claude.** Edit the task, add an API trigger, and save the token it shows as a secret. Take the task's schedule away, or it runs twice, but leave the task switched on: a task that is off can't be started.

**How it knows the task finished.** Claude answers only that the task started, with a link to the run. There is no way to ask how it ended, what it said or what it cost. So let the task save its result in a GitHub repository: the step notes where the branches are, starts the task, and waits until a file that matches `result_path` is added or changed. That file is the answer. A change somebody else makes to a matching file in the meantime counts too. A task that reports success but saves nothing fails the step after `timeout_seconds`, with the link to look at.

**It isn't started twice by accident.** Every accepted start is a run of its own. Once a task may have started, a failure isn't retried by a Dagster retry policy.

| Field | Required | Default | Description |
|---|---|---|---|
| `task_id` | ✅ | — | The task to start: its id (`trig_...`), or the address its API trigger shows. |
| `token_env_var` | ✅ | — | Name of the variable that holds the token of that API trigger. Claude shows it once, and it starts this one task only. |
| `prompt_template` |  | `"{text}"` | Sent along with the start, at most 65,536 characters. `{text}` is the source. The task's own instructions stay as they are in Claude, and have to say what to do with what is sent. |
| `result_repo` |  | — | GitHub repository the task saves its result in, `owner/name`. Without it the step is done as soon as the task has started. |
| `result_path` |  | — | The file it saves, such as `briefs/*.md` or `briefs/{partition_key}.md`. Goes together with `result_repo`. |
| `result_branch` |  | the main branch | Branch it saves on. Claude's cloud pushes to branches that start with `claude/`, unless the task may push anywhere: `claude/*` watches all of those. |
| `github_token_env_var` |  | — | Name of the variable that holds a GitHub token that may read that repository. Needed for a private one. |
| `github_resource_key` |  | — | Use a GitHub connection of this project (`github_resource`) instead of a token. |
| `on_no_result` |  | `fail` | When there is no new file in time. `continue`: go on with an empty answer, for a task that now and then has nothing to do. |
| `poll_seconds` |  | `60` | How often to look for the file. At least 5, and at least 120 without a GitHub token. |
| `timeout_seconds` |  | `3600` | How long to wait for the file. |

Metadata: `claude_run_url`, `finished` (empty when it can't be known), `result_files`, `result_branch`, `result_commit`, `result_url`, `latency_ms`. No cost: Claude doesn't say.

### `op: opencode`

The [OpenCode](https://opencode.ai/docs/) installed on the machine that runs the pipeline does the step. OpenCode is an open source coding agent, like Claude Code, that works with the model you choose: Claude, GPT, Gemini, Mistral and many others, or one on your own machine (Ollama, LM Studio, vLLM). Made for work in a folder: look through a repository, write a summary of what changed, fix a file.

```yaml
source: {kind: literal, text: "Look through this repository."}
steps:
  - id: docs_check
    op: opencode
    model: ollama/qwen3               # or anthropic/claude-sonnet-5-5, openai/gpt-5.5, ...
    working_directory: /data/repos/my-project
    system_prompt: |
      Find places where the README no longer matches the code, and correct the README.
    allowed_tools: [read, glob, grep, edit(README.md), "shell(git diff *)"]
    required_tool_calls: [read]
outputs: {assets: [docs_check]}
```

**Where it runs.** Where OpenCode 2 or later is installed: `npm install -g @opencode/cli`. The npm package `opencode-ai` is version 1; the step refuses it, because it would ignore the limits below. For the model it uses the sign-in or the provider's usual variable it finds on the machine, the pipeline's `llm_resource_key`, or `api_key_env_var`.

**What it may do.** By default it can only read the folder. It never asks, so what isn't in `allowed_tools` is refused and named in `tools_refused`. `.env` files are refused too, unless you name them: `read(.env)`. These limits come after the settings of the folder and of the person, so those can't widen them. With `shell` it can run commands as the user the pipeline runs as, with that user's environment variables, so allow only the commands it needs, or run it in a container.

**Tool servers.** OpenCode goes on without a tool server that doesn't start. The step warns when it used none of a server's tools; name the tool in `required_tool_calls` to make that a failure.

**A model server of your own, or a LiteLLM gateway.** Put its address in a variable and name it in `api_base_env_var`. The part of `model` before the `/` can then be any name: `gateway/my-model`.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | ✅ | — | Provider and model, such as anthropic/claude-sonnet-5-5, openai/gpt-5.5 or ollama/qwen3. How long it thinks can follow after #, such as #high. `opencode models` lists what this machine has. |
| `system_prompt` |  | — | What it should do. Sent first, followed by prompt_template. |
| `prompt_template` |  | `"{text}"` | What it works on this run. {text} is the source. |
| `allowed_tools` |  | — | The only tools it has: read, glob, grep, edit (also new files), webfetch, websearch, subagent, skill, or shell. Part of a tool goes in brackets: shell(git *), edit(docs/*). A tool of a tool server: <server>_<tool>. Default: read, glob and grep, so it changes nothing. |
| `mcp_servers` |  | — | Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them. |
| `disallowed_tools` |  | — | Taken away again, such as shell(git push *) when shell(git *) is allowed. |
| `required_tool_calls` |  | — | Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them. |
| `working_directory` |  | — | Folder it works in, such as a cloned repository. Files outside it are off limits, unless it may run commands. Default: an empty temporary folder. |
| `repository` |  | — | GitHub repository it works in, `owner/name`, in place of `working_directory`. See [A GitHub repository to work in](#a-github-repository-to-work-in). |
| `repository_branch` |  | the main branch | Branch it works on, made when it doesn't exist. Only this branch is saved then. |
| `repository_pull_requests` |  | — | `open` lets it open a pull request for its branch, `merge` also lets it merge that one. Needs a GitHub connection or token. |
| `github_resource_key` |  | — | GitHub connection of this project (`github_resource`) that may read and change the repository. |
| `github_token_env_var` |  | — | Or the name of the variable that holds such a token. With neither, the git sign-in of the machine is used. |
| `use_project_settings` |  | `false` | Also load the folder's own settings: AGENTS.md or CLAUDE.md, opencode.json and .opencode. Those can add plugins, which run code, so only for a folder you trust. |
| `use_own_settings` |  | `false` | Also load the OpenCode settings of the person who is signed in on this machine, such as providers they added and plugins. |
| `max_turns` |  | — | After this many turns it has to answer with what it has. |
| `max_budget_usd` |  | — | Stop, and fail, when the run has cost more than this. Only for models OpenCode knows the price of. |
| `env_vars` |  | all | Names of the variables it may see, such as `DAGSTER_CLOUD_API_TOKEN`. It and the commands it runs can read their values. `[]` gives it none. |
| `setup_command` |  | — | Run with bash in the folder it works in, before it starts, such as `uv sync`. |
| `timeout_seconds` |  | `1800` | Stop, and fail, after this long. |
| `api_key_env_var` |  | — | Name of the variable that holds the provider's API key. Default: the pipeline's llm_resource_key, or else what OpenCode finds by itself: a sign-in on this machine or the provider's usual variable, such as ANTHROPIC_API_KEY. |
| `api_base_env_var` |  | — | Name of the variable that holds the address of a model server of your own, in the format of OpenAI, such as http://my-server:8000/v1. |
| `opencode_command` |  | — | Full path of the opencode program, when it isn't found by itself. Version 2 or later. |

Metadata: `model`, `cost_usd` (from OpenCode's price list; 0 for a local model or one it has no price for), `tokens_*`, `n_llm_calls`, `n_tool_calls`, `tool_call_trace`, `tools_refused`, `latency_ms`, and, when it may change files in `working_directory`, `n_files_changed` and `files_changed`.

### Decision models (TypeSafe)

A decision model answers fixed questions, with how sure it is, and can't write text. That makes it a cheap second opinion on what another model wrote. Set `model: typesafe/jev-latest` on `verify`, `decide` or `classify`, with the key in `TYPESAFE_API_KEY` or the variable named in `api_key_env_var`; other steps refuse it. Needs `litellm>=1.115.0`.

```yaml
  - id: checked
    op: verify
    source: summary                 # what Claude, GPT or another model wrote
    evidence_source: source         # what it should be based on
    model: typesafe/jev-latest
    on_fail: fail
```

- `verify` asks about each sentence by itself: `score` is the share that is supported, and `unsupported_claims` names the rest.
- `decide` and `classify` give `confidence` and no reason. Send the unsure ones to a person: `when: {source: triage, field: confidence, lt: 0.8}`.
- It is weak at counting, sums and dates.

### `op: codex`

OpenAI's [Codex](https://learn.chatgpt.com/docs/non-interactive-mode) on the machine that runs the pipeline does the step. ChatGPT has no way for other programs to list or start its scheduled tasks, so this is how such a task moves here: paste what it says into `system_prompt` and give the pipeline a schedule.

```yaml
source: {kind: literal, text: "Today is {partition_key}."}
steps:
  - id: morning_news
    op: codex
    system_prompt: Find what is new about Dagster today and write five lines about it, each with its link.
    web_search: true
    required_tool_calls: [web_search]
outputs: {assets: [morning_news]}
```

**Where it runs.** Where Codex is installed: `pip install openai-codex-cli-bin` or `npm install -g @openai/codex`. It uses the ChatGPT account signed in there (`codex login`), or an OpenAI API key through `api_key_env_var`. On a server, use a key. Apps connected in ChatGPT, such as Gmail, are not available here: give it a tool server in `mcp_servers`.

**What it may do.** By default it runs commands that can read files on the machine, and changes nothing. `file_access: change` lets it change files in `working_directory`; on Windows that needs the protection set up in Codex itself, with `use_own_settings: true`. It never asks: what isn't allowed is refused. Codex can't be limited to a list of tools, so the step refuses to run under a policy that has one. Commands run as the user the pipeline runs as.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` |  | — | Model, by OpenAI's name. Default: the one Codex picks. |
| `effort` |  | — | How long it thinks, such as low, medium or high. Default: the model's own. |
| `system_prompt` |  | — | What it should do. Sent first, followed by prompt_template. |
| `prompt_template` |  | `"{text}"` | What it works on this run. {text} is the source. |
| `web_search` |  | `false` | It may search the web. |
| `mcp_servers` |  | — | Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of their tools are allowed, unless allowed_tools names some of them. |
| `allowed_tools` |  | — | The only tools it may use of its tool servers, as <server>__<tool>. A server that isn't named here gives all of its tools. Default: all of them. |
| `required_tool_calls` |  | — | Tools it must have used successfully, or the step fails: shell, edit, web_search or <server>_<tool>. Names or patterns; a list inside the list means any one of them. |
| `working_directory` |  | — | Folder it works in, such as a cloned repository. Default: an empty temporary folder. |
| `repository` |  | — | GitHub repository it works in, `owner/name`, in place of `working_directory`. See [A GitHub repository to work in](#a-github-repository-to-work-in). |
| `repository_branch` |  | the main branch | Branch it works on, made when it doesn't exist. Only this branch is saved then. |
| `repository_pull_requests` |  | — | `open` lets it open a pull request for its branch, `merge` also lets it merge that one. Needs a GitHub connection or token. |
| `github_resource_key` |  | — | GitHub connection of this project (`github_resource`) that may read and change the repository. |
| `github_token_env_var` |  | — | Or the name of the variable that holds such a token. With neither, the git sign-in of the machine is used. |
| `file_access` |  | `"read"` | read: it can run commands that read files, and change nothing. change: it can also change files in working_directory (on Windows only with use_own_settings). |
| `network_access` |  | `false` | With file_access change: its commands may use the network, such as git push. |
| `use_own_settings` |  | `false` | Also load the Codex settings of the person who is signed in on this machine, such as their tool servers. |
| `env_vars` |  | all | Names of the variables it may see, such as `DAGSTER_CLOUD_API_TOKEN`. It and the commands it runs can read their values. `[]` gives it none. |
| `setup_command` |  | — | Run with bash in the folder it works in, before it starts, such as `uv sync`. |
| `timeout_seconds` |  | `1800` | Stop, and fail, after this long. |
| `api_key_env_var` |  | — | Name of the variable that holds an OpenAI API key. Default: the ChatGPT account Codex is signed in to on this machine (`codex login`). |
| `codex_command` |  | — | Full path of the codex program, when it isn't found by itself. |

Metadata: `model`, `tokens_*`, `n_tool_calls`, `tool_call_trace`, `latency_ms`, and, when it may change files in `working_directory`, `n_files_changed` and `files_changed`. Codex doesn't report what a run cost.

### `op: vibe`

[Mistral Vibe](https://docs.mistral.ai/vibe/code/cli/work-with-cli) on the machine that runs the pipeline does the step. Vibe has no way for other programs to list or start its scheduled tasks, so this is how such a task moves here: paste what it says into `system_prompt` and give the pipeline a schedule.

```yaml
source: {kind: literal, text: "Today is {partition_key}."}
steps:
  - id: morning_news
    op: vibe
    system_prompt: Find what is new about Dagster today and write five lines about it, each with its link.
    allowed_tools: [web_search, web_fetch]
    required_tool_calls: [web_search]
outputs: {assets: [morning_news]}
```

**Where it runs.** Where Vibe is installed: `uv tool install mistral-vibe` (in an environment of its own: it pins many packages). It uses `MISTRAL_API_KEY`, the variable named in `api_key_env_var`, or the account signed in there.

**What it may do.** Only what is in `allowed_tools`; by default it can read files and change nothing. It never asks: what isn't allowed is refused and named in `tools_refused`. With `bash` it runs commands as the user the pipeline runs as.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` |  | — | Model, by the name Vibe's settings have for it. Default: the one Vibe picks. |
| `effort` |  | — | How long it thinks: off, low, medium, high, xhigh or max. Default: the model's own. |
| `system_prompt` |  | — | What it should do. Sent first, followed by prompt_template. |
| `prompt_template` |  | `"{text}"` | What it works on this run. {text} is the source. |
| `allowed_tools` |  | — | The only tools it may use: read_file, write_file, edit, bash, web_search, web_fetch, or <server>_<tool> for one of a tool server. A * stands for anything. Default: read_file, so it changes nothing. |
| `mcp_servers` |  | — | Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them. |
| `disallowed_tools` |  | — | Taken away again, such as shop_delete_order when shop_* is allowed. |
| `required_tool_calls` |  | — | Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them. |
| `working_directory` |  | — | Folder it works in, such as a cloned repository. Default: an empty temporary folder. |
| `repository` |  | — | GitHub repository it works in, `owner/name`, in place of `working_directory`. See [A GitHub repository to work in](#a-github-repository-to-work-in). |
| `repository_branch` |  | the main branch | Branch it works on, made when it doesn't exist. Only this branch is saved then. |
| `repository_pull_requests` |  | — | `open` lets it open a pull request for its branch, `merge` also lets it merge that one. Needs a GitHub connection or token. |
| `github_resource_key` |  | — | GitHub connection of this project (`github_resource`) that may read and change the repository. |
| `github_token_env_var` |  | — | Or the name of the variable that holds such a token. With neither, the git sign-in of the machine is used. |
| `use_project_settings` |  | `false` | Trust the folder: also load its own Vibe settings and AGENTS.md. Those can start programs, so only for a folder you trust. |
| `max_turns` |  | — | Stop, and fail, after this many turns. |
| `max_budget_usd` |  | — | Stop, and fail, when the run has cost more than this. Only for models Vibe knows the price of. |
| `env_vars` |  | all | Names of the variables it may see, such as `DAGSTER_CLOUD_API_TOKEN`. It and the commands it runs can read their values. `[]` gives it none. |
| `setup_command` |  | — | Run with bash in the folder it works in, before it starts, such as `uv sync`. |
| `timeout_seconds` |  | `1800` | Stop, and fail, after this long. |
| `api_key_env_var` |  | — | Name of the variable that holds a Mistral API key. Default: MISTRAL_API_KEY, or else the account Vibe is signed in to on this machine. |
| `vibe_command` |  | — | Full path of the vibe program, when it isn't found by itself. |

Metadata: `model`, `cost_usd` (as Vibe reports it), `tokens_*`, `n_tool_calls`, `tool_call_trace`, `tools_refused`, `latency_ms`, and, when it may change files in `working_directory`, `n_files_changed` and `files_changed`.

### `op: hermes`

[Hermes Agent](https://github.com/NousResearch/hermes-agent) by Nous Research does the step, and the pipeline keeps its answer, its schedule, its retries and its history.

```yaml
source: {kind: literal, text: "Today is {partition_key}."}
steps:
  - id: morning_news
    op: hermes
    system_prompt: Find what is new about Dagster today and write five lines about it, each with its link.
    allowed_tools: [web]
    required_tool_calls: [web_search]
outputs: {assets: [morning_news]}
```

**Which Hermes.** One of three:

- **The one signed in on this machine** (`hermes model`), when nothing else is set. It uses the tool servers added to it: name them in `allowed_tools`. When the run is stopped, or `timeout_seconds` is over, this Hermes goes on with what it was doing: it can't be told to stop from outside. The two below do stop.
- **One of its own**, with `api_key_env_var`, `provider` and `model`, or `api_base_env_var` and `model`. It knows nothing of the one on this machine, may use `mcp_servers` of this project, writes only in its folder, and is gone afterwards. Hermes has to be installed there.
- **One on a server**, with `server_url_env_var` and `server_key_env_var`. Nothing has to be installed where the pipeline runs, so this also works on Dagster+, as long as that server can be reached from there. Its tools, folder and settings are the ones it has there. Start one with `API_SERVER_ENABLED=true` and an `API_SERVER_KEY` of your own (`hermes gateway`).

**What it may do.** Only the groups of tools in `allowed_tools`; by default it searches and reads the web. What would need somebody's yes is refused and named in `tools_refused`, unless the Hermes signed in on this machine is set to approve by itself. With `terminal` it runs commands, and with `file` it reads what the user the pipeline runs as can read, also outside its folder. For work with text from strangers, give it a container or a machine of its own.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` |  | — | Model, by its provider's name. Default: the one Hermes is set to. |
| `provider` |  | — | Who runs the model, by Hermes' name: anthropic, openai-api, openrouter, gemini, xai, deepseek. Default: the one Hermes is set to. Needed with api_key_env_var, where it is one of these. |
| `effort` |  | — | How long it thinks: none, minimal, low, medium, high, xhigh, max or ultra. Default: the one Hermes is set to. |
| `system_prompt` |  | — | What it should do. Sent first, followed by prompt_template. |
| `prompt_template` |  | `"{text}"` | What it works on this run. {text} is the source. |
| `allowed_tools` |  | — | The only tools it may use, by Hermes' groups: web, file, terminal, browser, code_execution, vision, skills, memory and more (`hermes tools list`), the name of a tool server added to that Hermes, or <server>__<tool> for one of mcp_servers. file can also write; terminal runs commands as the user this pipeline runs as. Default: web. |
| `mcp_servers` |  | — | Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them. Needs api_key_env_var or api_base_env_var. |
| `required_tool_calls` |  | — | Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them. |
| `working_directory` |  | — | Folder it works in, such as a cloned repository. Default: an empty temporary folder. |
| `repository` |  | — | GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual. |
| `repository_branch` |  | — | Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to. |
| `repository_pull_requests` |  | — | Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither. |
| `github_resource_key` |  | — | GitHub connection of this project (its resource_key) that may read and change the repository. |
| `github_token_env_var` |  | — | Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used. |
| `use_own_settings` |  | `false` | Also use what the Hermes signed in on this machine remembers: its memory, its character, its skills and the folder's AGENTS.md. |
| `max_turns` |  | — | Stop, and fail, after this many turns. |
| `env_vars` |  | — | Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run; [] gives it none. Needs api_key_env_var or api_base_env_var. |
| `setup_command` |  | — | Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository. |
| `timeout_seconds` |  | `1800` | Stop, and fail, after this long. |
| `api_key_env_var` |  | — | Name of the variable that holds an API key of `provider`. The step then gets a Hermes of its own that knows nothing of the one on this machine, may only write in its folder, and is gone afterwards. Default: the Hermes signed in on this machine (`hermes model`). |
| `api_base_env_var` |  | — | Name of the variable that holds the address of a model server, in the format of OpenAI, such as http://my-server:8000/v1. In place of provider; also a Hermes of its own. |
| `server_url_env_var` |  | — | Name of the variable that holds the address of a Hermes server, such as http://my-server:8642. The work is done there, with the tools and settings it has there, so nothing has to be installed where this runs. |
| `server_key_env_var` |  | — | Name of the variable that holds that server's key: what API_SERVER_KEY is set to there. Default: HERMES_SERVER_KEY. |
| `hermes_command` |  | — | Full path of the hermes program, when it isn't found by itself. |

Metadata: `model`, `tokens_*`, `n_tool_calls`, `tool_call_trace`, `tools_refused`, `latency_ms`, and, when it may change files in `working_directory`, `n_files_changed` and `files_changed`. Hermes doesn't report what a run cost.

### `op: filter`

A deterministic row filter — no LLM, no asset/lineage node, and no `invoke_component` overhead (no instantiating/invoking another component's full build_defs() just to drop rows). Same `condition` syntax as the standalone `FilterComponent` (a pandas `.query()` expression). This is the "label the urgent ones, keep only those, ask a person" step without reaching for `invoke_component`.

```yaml
steps:
  - id: urgent_only
    op: filter
    source: categorized_tickets          # a prior step whose text is a JSON list
    condition: 'severity == "urgent"'
  - id: gate
    op: approve
    source: urgent_only
    approval_dir: /shared/approvals
    mode: park
```

| Field | Required | Default | Description |
|---|---|---|---|
| `condition` | ✅ | — | Pandas query expression, e.g. `'amount > 10 and status == "urgent"'`. Evaluated over the upstream records (parsed the same way `map`/`invoke_component` parse a list: JSON array, `dict` → `data`\|`items`\|`results`\|`values`, else non-empty newlines). |
| `negate` |  | `false` | Invert the match — keep rows that do **not** satisfy `condition`. |

Metadata: `condition`, `negate`, `n_input_rows`, `n_items`, `latency_ms`. Output is always real, plain JSON (built via pandas' own `to_json`, which correctly converts numpy/pandas scalar types) — composes freely with a later `approve: {mode: park}` gate.

### `op: group`

Deterministic grouping — no LLM, no `invoke_component` overhead. Groups the source's list items by one field's value into `{key, records: [...]}` shapes, one per distinct value, so a downstream step sees a group's full records together as a list of whole items — unlike `invoke_component` + `SummarizeComponent`'s groupby + list-aggregation, which produces parallel same-length lists (`times`, `amounts`, `countries`, ...) a model then has to zip back together itself. A group's `records` is itself a list of items, so it composes directly with `map`'s own `{item}` handling (map a prompt over each group) or a `synthesize`/`llm_call` reading the whole group as one unit.

```yaml
steps:
  - id: by_account
    op: group
    source: transactions          # a prior step whose text is a JSON list
    key: account_number
  - id: flag_patterns
    op: map
    source: by_account
    model: gpt-5.4-mini
    api_key_env_var: OPENAI_API_KEY
    prompt_template: "Does this account show card-testing or duplicate-charge patterns? {item}"
```

| Field | Required | Default | Description |
|---|---|---|---|
| `key` | ✅ | — | Field name to group records by. Records missing this field are dropped (counted in `n_missing_key`), not put in their own null group. |
| `sort` |  | `"none"` | `'none'`: groups appear in first-seen order. `'key'`: sorted ascending by key value. |

Metadata: `key_field`, `n_input_rows`, `n_items` (groups), `n_missing_key`, `latency_ms`. Downstream `classify`/`extract` reading a `group` step's output directly (without `map`/`per_item: true`) is caught by `validate_pipeline`'s static checks — same as a `map` step's `output_join: jsonl`/`records` list.

## Reasoning & governance ops

Seven more ops, real and dispatched since before 0.10.141 but never previously documented here — found and added while making `steps` a typed discriminated union (every field below is also in `steps`' own JSON schema now).

### `op: verify`

Checks an answer against evidence — a grounding/hallucination check.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LLM making the verdict. Optional if `persona:` on the step resolves it. |
| `evidence_source` | | — | Step id(s) (str or list) holding the evidence. Required unless `inputs: {evidence: ...}` is given. |
| `api_key_env_var` | | — | Env var holding API key. |
| `system_prompt` | | — | Override. |
| `min_score` | | `0.7` | Pass threshold (0-1). |
| `on_fail` | | `continue` | `continue` \| `fail` — what happens when the verdict doesn't clear `min_score`. |

Result: `verdict` (supported/partially_supported/unsupported), `score` (0-1), `passed`, `unsupported_claims`, `issues`.

### `op: eval`

LLM-as-judge rubric scoring.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LLM judge. Optional if `persona:` on the step resolves it. |
| `criteria` | | `["overall quality"]` | List of criterion names, or `{name, description, weight}` dicts. |
| `scale` | | `5` | Score scale (e.g. 1-5). |
| `reference_source` | | — | Optional step id holding the expected/reference answer. |
| `fail_below` | | — | Hard gate on the weighted mean score. Omit for no gate. |
| `system_prompt` | | — | Override. |

Result: `overall` (float), `scale`, `scores` (per-criterion), `rationales`, `passed`.

### `op: best_of_n`

N candidates, pick the best one.

| Field | Required | Default | Description |
|---|---|---|---|
| `n` | | `3` | Number of candidates to generate (≥1). |
| `models` | | — | Cycles across candidates for an ensemble. Falls back to `[model]` if unset. |
| `model` | | — | Single-model fallback when `models:` is unset. |
| `prompt_template` | | `{text}` | Per-candidate prompt. |
| `system_prompt` | | — | Applied to every candidate. |
| `temperature` | | `0.8` | Sampling temperature. |
| `select` | | `verifier` if `verifier:` set, else `vote` | `verifier` \| `vote` \| `first_valid`. |
| `verifier` | required if `select: verifier` | — | Shared verifier config (below). |
| `parallel` | | `true` | Generate candidates concurrently. |
| `max_workers` | | `4` | Thread-pool size when `parallel: true`. |
| `on_none_pass` | | `best` | `best` \| `fail` — what happens when no candidate passes the verifier. |

Result: `selected_index`, `selected_model`, `select`, `n`, `any_passed`, `agreement` (vote mode only), `candidates` (each truncated to 400 chars).

### `op: cascade`

Cheapest-first model escalation: try the cheapest model, escalate to a stronger one only if the answer doesn't pass acceptance.

| Field | Required | Default | Description |
|---|---|---|---|
| `models` | ✅ | — | Ordered cheapest → strongest (1+). |
| `prompt_template` | | `{text}` | Prompt sent to each model in turn. |
| `system_prompt` | | — | Applied to every attempt. |
| `accept` | | — | Shared verifier/acceptance config (below). Omit to accept any non-empty answer. |
| `on_exhausted` | | `last` | `last` \| `fail` — what happens if even the strongest model doesn't pass. |

Result: `model_used`, `accepted`, `n_escalations`, `escalations` (per-attempt: model, accepted, score, reason, cost_usd).

### `op: plan`

Plan → execute → verify → replan → synthesize. The open-ended multi-step reasoning op.

| Field | Required | Default | Description |
|---|---|---|---|
| `goal_template` | | `{text}` | The goal given to the planner. |
| `model` | | — | Default model for planner/executor/verifier roles unless each overrides it. |
| `planner` | | — | Override for the planning LLM (shared LLM sub-config shape). |
| `executor` | | — | Override for the executing LLM. Set `mcp_servers` here to run each executed task as an inline `tool_use_loop` instead of a plain completion. |
| `verifier` | | — | Shared verifier config (below). Gates each executed task. |
| `max_steps` | | `8` | Hard cap on planned tasks. |
| `max_replans` | | `2` | Hard cap on replanning cycles. |
| `synthesize` | | `true` | Whether to synthesize a final answer from the executed steps. |
| `on_fail` | | `continue` | `continue` \| `fail` — what happens when the plan can't complete. |
| `task_retry_policy_max_retries` | | — | `per_step_ops=True` only. Max retries on a single planned task's own execution (see "Real per-task execution" below). Unset: no RetryPolicy, same as every other step kind. |
| `task_retry_policy_delay_seconds` | | `1` | Seconds between a task's own retries. |
| `task_retry_policy_backoff` | | `fixed` | `fixed` \| `linear` \| `exponential`. |

Result: `status` (completed/max_steps/failed), `n_replans`, `n_steps_executed`, `plan` (initial task list), `steps` (executed task records, output clipped to 800 chars).

#### Real, concurrent per-task execution (`per_step_ops=True`)

By default (and always in bundled/`per_step_ops=False` mode), every planned task's execution, verification and
replanning happen inside ONE opaque Python function — one Dagster step total, no per-task retries, logs, or
lineage, and no concurrency. `per_step_ops=True` changes this automatically for a `plan` step specifically (no
separate toggle — there's no meaningful choice to expose once real op composition is available): the step is
expanded into a *fixed* chain of up to `max_steps` **rounds**, named `{prefix}_{step_id}__round_1` …
`__round_N` in the Dagster UI's run graph. Each round is itself three real ops — a planner op, a mapped
per-task op (one real step *per task*, named `__round_N_task[<task_id>]`), and a collector op — composed via
Dagster's own `DynamicOutput`/`.map()`/`.collect()`. A round either does real work (plans on round 1, fans out
that round's batch of ready tasks as genuinely concurrent steps, replans the remaining queue if any of them
failed) or is a cheap no-op pass-through once the plan finished early. The last round always synthesizes and
writes the step's result in the exact same shape shown above, so nothing downstream needs to know which mode
built it.

This is a planner-task design: a fixed, declared shape (the round
chain's length), with the *content* of each round decided at run time by the planner. `inputs: {port: {from:
task_id}}` on a planned task (the planner's own JSON can include this, reusing this component's existing
named-port convention — the same `{from: step_id}` shape documented under "Typed named inputs" below, one level
down: task ids within a plan, not pipeline step ids) does double duty:

- **Narrows a task's prompt** to only the specific earlier tasks it actually needs, instead of every completed
  task's output — validated so a task can only reference an already-completed task (from a prior round, never
  one in its own round); an invalid reference triggers one automatic re-prompt, then has its `inputs` stripped
  (not discarded) if still invalid.
- **Opts a task into round-batching.** A task with `inputs` declared (even just a `{literal: ...}`, no `from` at
  all) is eligible to run in the SAME round as other such tasks, as real parallel steps, as long as none of them
  references another task in that same batch. A task with **no** `inputs` at all always runs alone, in a round
  by itself, after everything currently done — preserving the original "full context dump" behavior byte for
  byte. A plan that never uses `inputs` is therefore fully sequential, one task per round, identical in behavior
  to an earlier version of this design that had no round-batching at all.

**`task_retry_policy_max_retries` retries only the one failing task, not the round's planning.** An executor
exception is normally caught and treated as a *soft* task failure — the planner replans a different approach
around it, same as always. With a retry policy set, that exception is instead *re-raised* from the task's own
mapped op, so Dagster's own RetryPolicy retries **just that task's execution** (not the round's planner, which
only runs once) up to `max_retries` times, failing the run for real if still failing after that — a precision
improvement over an earlier version of this design, where a task-level retry re-ran the whole round's planning
logic too. Use it for genuinely transient, retry-worthy failures (a rate limit, a network blip) — not for
failures where a different approach is the right response, which is what the default (no retry policy) already
handles via replanning.

**Honest, narrower limit this does not close:** `.collect()` is a round-level barrier — a task in round 2 still
waits for *every* task in round 1 to finish, even ones it doesn't actually depend on, because that's where
Dagster's own dynamic fan-in happens. Fully fine-grained "start the instant your own specific dependencies are
done, regardless of what else in an earlier round is still running" scheduling remains out of reach without
sacrificing either lineage accuracy or race-condition safety. This replaces an earlier, broader claim in this
README that no parallelism recovery was possible at all — nesting `DynamicOutput`/`.map()`/`.collect()` inside
one link of the round chain closes that gap for genuinely independent tasks; only this narrower, round-level
boundary remains.

**A blocking task failure (`verifier` + `on_fail: fail`) halts the round chain immediately, not at the last
round.** `verifier:` is this op's real per-task output check (an LLM-judge/regex/json/contains verdict on
each task's own result — the closest thing a `plan` step has to "a blocking check tied to one round's task
output"). When a task fails it and `max_replans` is exhausted, `on_fail: fail` raises right there, from that
round's own collector op — every LATER round (which would otherwise have run as a real, but pointless, Dagster
op doing nothing) never runs at all, because the raising op never returns a value and nothing chained after it
gets an input. This is a real fix, not just a framing difference: before it, `on_fail: fail` only ever raised
at the LAST round (`round_N`), so a failure at round 2 of an 8-round plan still burned 6 more real op
executions before the run was ever marked failed. `on_fail: continue` (the default) is unaffected — it's not a
blocking gate, so every remaining round still runs through to a best-effort synthesis over whatever tasks did
succeed, same as before this fix.

This is implemented as op-failure propagation, not a mid-run Dagster `AssetCheckResult` query, because there is
no asset to query one against: a `per_step_ops: true` pipeline's declared assets are ALL emitted together by
ONE terminal extract op, after every round (including every `plan` step's own round chain) has finished —
nothing in this chain materializes mid-run, so Dagster's own check evaluation (blocking or not) has no asset
yet to run against at the point a task fails. If you need a genuinely external, re-usable blocking check against
one of this pipeline's declared OUTPUT assets, write an ordinary `@dg.asset_check` targeting it (see
`asset_checks/` for examples in this repo) — it still only evaluates after the whole run's assets exist, same
as any Dagster asset check; it cannot gate a round that hasn't happened yet, for the same reason.

### `op: decide`

Named-outcome decision record — the model picks one of a fixed, named set of outcomes.

| Field | Required | Default | Description |
|---|---|---|---|
| `model` | | — | LLM making the decision. Optional if `persona:` on the step resolves it. |
| `outcomes` | ✅ | — | `{outcome_name: 'when to choose it'}` — 2+ entries. |
| `evidence_source` | | — | Step id(s) (str or list) holding supporting evidence. |
| `default_outcome` | | — | Used when the model's pick isn't a valid `outcomes` key. Omit to make an invalid pick a hard error. |
| `system_prompt` | | — | Override. |

Result: `outcome`, `reason`, `confidence` (0-1 or null), `evidence` (`[{source, quote}]`), `used_default_outcome`.

### `op: approve`

Human-in-the-loop gate. An approval token (written by anything — a Slack bot, Retool, a CLI) is checked against a fingerprint bound to what was approved, so re-running a partition whose input changed asks again instead of reusing an old yes.

| Field | Required | Default | Description |
|---|---|---|---|
| `approval_dir` | ✅ | — | Local path or fsspec URI where approval tokens + the pending review queue live. |
| `key` | | partition key, else step id | Approval record key. Can hold `{partition_key}` and `{tag.<run tag>}`. A run that answers a Slack or Teams message adds that message to the default, so each conversation has its own request. |
| `summary` | | 600-char clip of source text | Shown to the reviewer. |
| `reuse` | | `until_changed` | `until_changed` (honoured while the fingerprint matches) \| `once` (consumed after one pass) \| `always` (any token approves every later run, fingerprint ignored). |
| `bind_to` | | `[text, summary]` | What the approval fingerprint is bound to — use `[summary]` when the source text is regenerated on every run. |
| `max_age_hours` | | no expiry | Older token = expired. |
| `mode` | | `wait` | `wait` (hold a worker, polling) \| `park` (end the run at the gate; a generated sensor resumes it later). |
| `on_timeout` | | `reject` | `reject` \| `approve` \| `pending` \| `fail` — what happens if nobody answers in time. |
| `on_reject` | | `stop` | `stop` (raise, nothing downstream runs) \| `continue`. |
| `wait_seconds` | `mode: wait` only | `0` (don't block) | |
| `poll_seconds` | `mode: wait` only | `5` (min `0.05`) | |
| `checkpoint_dir` | `mode: park` only | `<approval_dir>/checkpoints` | |
| `park_expires_hours` | `mode: park` only | no expiry | Optional expiry for the parked checkpoint. |
| `max_resumes` | `mode: park` only | — | Optional cap on resume attempts. |
| `on_config_change` | `mode: park` only | `fail` | What happens if the pipeline's config changed since it was parked. |

A `mode: park` step is incompatible with being nested inside `sub_pipeline`/`map` — rejected at load, since a parked run's checkpoint/resume mechanism needs the full top-level step graph. An `invoke_component` step may freely precede it (its `items` are coerced JSON-safe regardless of what the invoked component returns).

### Shared verifier/acceptance config (`best_of_n.verifier`, `cascade.accept`, `plan.verifier`)

| Field | Required | Default | Description |
|---|---|---|---|
| `kind` | | `llm` if a model is resolvable, else `regex` | `llm` \| `regex` \| `json` \| `contains`. |
| `pattern` | `kind: regex` only | — | Python regex, `re.search` case-insensitive+dotall. |
| `contains` | `kind: contains` only | — | Substring(s) to check for (str or list). |
| `all` | `kind: contains` only | `true` | Require ALL substrings (vs. ANY). |
| `required_keys` | `kind: json` only | — | Keys that must be present in the parsed JSON. |
| `rubric` | `kind: llm` only | sensible default | Scoring rubric text. |
| `min_score` | `kind: llm` only | `0.7` | Pass threshold (0-1). |
| ...plus any shared LLM sub-config field (`model`, `api_key_env_var`, ...) | | | Merged with the step's own model settings unless overridden. |

## State model

Every step's output is a dict `{text: str, ...op-specific fields}`. Steps read text from a prior step by `source:` id; omit `source:` and it defaults to the pipeline's original input — **not** "whatever step ran last." Dependency structure is always declared, never implied by position in the `steps:` list: two steps that don't reference each other are independent branches off the same input, regardless of the order they're written in or executed in. Use typed `inputs: {name: {from: <id>}}` ("ports") for multi-parent fan-in — see "Typed named inputs" below. The asset-graph lineage shown for `outputs.assets` is derived from these same declared refs, so it always reflects the real logical dependency structure, not execution order.

The `assets:` list picks which step outputs become first-class Dagster assets — each emitted as the full step dict (with router reasoning, all proposals, critique history, usage counts, etc.).

## Model support

Any provider LiteLLM supports (100+ providers via one API):

```yaml
model: gpt-4o                                      # OpenAI
model: claude-haiku-4-5-20251001                   # Anthropic
model: gemini/gemini-3.8-flash                     # Google
model: groq/llama-3.3-70b-versatile                # Groq
model: bedrock/anthropic.claude-3-5-sonnet-...     # AWS Bedrock
model: ollama/llama3.2                             # local Ollama
```

Each step (router, specialist, drafter, critic, proposer, arbitrator) picks its own model — mix cheap-fast routers with premium-slow drafters.

## Sources — where the input comes from

| kind | When to use |
|---|---|
| `literal` | Fixed instructions, quick demos |
| `file` | A brief / prompt / doc from disk, optionally one per partition |
| `url` | A brief someone edits elsewhere (raw GitHub file, published doc), or a public document / API response |
| `database` | A brief row from a table, or a SQL query result (rendered as a markdown table) as context |
| `upstream_asset` | Chain the pipeline downstream of any other Dagster asset |
| `jsonl_lookup` | One record of a shared JSONL file, found by id -- e.g. the webhook a `webhook_inbox_sensor` run was started for |

All string fields on sources support `{partition_key}` substitution — a partitioned pipeline reads a different file / URL / literal per partition.

### Keep briefs and goals out of the YAML

If the input is a brief, a goal or instructions that someone other than the pipeline author owns (a campaign brief, a trading goal, a job description, a spec), put it in a `file`, `url` or `database` source rather than in `kind: literal`. The owner then edits a document instead of YAML, needs no deploy to change it, and one pipeline serves many briefs, one per partition (`path: briefs/{partition_key}.md`). Each run's metadata records which brief it read (`source_path` / `source_url`). A later step can get the original brief back as a named input with `inputs: {brief: {from: source}}`. Keep `literal` for demos and fixed instructions. See [`examples/external_brief`](examples/external_brief/README.md).

### `kind: literal`

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `literal` |
| `text` | ✅ | Static text used as the pipeline's initial input. `{partition_key}` / `{partition.<name>}` / `{partition_start}` / `{partition_end}` templated. **Partitioned with no placeholder here and none in any step: rejected at load** (every partition would process identical input). |

### `kind: file`

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `file` |
| `full_read_per_partition` |  | `true` = every partition deliberately reads the same file; silences the load warning. |
| `path` | ✅ | Filesystem path. `{partition_key}` / `{partition_start}` / `{partition_end}` templated (`questions/{partition_key}.txt`). Relative paths resolve against the code-location's working directory. Partitioned with no placeholder: **warning at load**. |

### `kind: url`

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `url` |
| `url` | ✅ | URL to fetch. `{partition_key}` / `{partition_start}` / `{partition_end}` templated. Response body becomes the source text. Partitioned with no placeholder: **warning at load**. |
| `headers` |  | Optional `{header: value}` map sent with the request. Values are templated with `{partition_key}` / `{partition.<name>}` / `{partition_start}` / `{partition_end}`. Not for secrets. |
| `headers_env` |  | Optional `{Header-Name: ENV_VAR}` map, resolved at run time with `dagster.EnvVar` so tokens never sit in YAML (`headers_env: {Authorization: SRC_AUTH}`; the env var holds the full header value, e.g. `Bearer ...`). An unset variable fails the run naming the variable and header; values are never logged. |
| `full_read_per_partition` |  | `true` silences the load-time "no partition placeholder" warning for a source that deliberately re-reads the same content in every partition (a "latest snapshot"). |

### `kind: database`

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `database` |
| `query` | ✅ | SQL query to run. Placeholders `{partition_key}`, `{partition.<name>}`, `{partition_start}`, `{partition_end}` (ISO timestamps of a time-window partition) are bound as **complete quoted SQL string literals** with embedded quotes doubled: write `WHERE day >= {partition_start}`, not `'{partition_start}'` (a placeholder already inside quotes is rejected). `{{` / `}}` are literal braces. Same semantics as `context_engineering_pipeline`'s warehouse query. Partitioned with no placeholder: **warning at load** (every partition reads the whole result). Placeholders without partitioning, or `{partition_start}` without a daily/weekly/monthly/hourly partition: rejected at load. Result is rendered as a markdown table and used as the pipeline's initial input. |
| `database_url` |  | SQLAlchemy connection URL. Set this OR `database_url_env_var`. |
| `database_url_env_var` |  | Env var holding the connection URL. |
| `full_read_per_partition` |  | `true` = every partition deliberately reads the whole result; silences the load warning. |
| `row_limit` |  | Max rows to render into the table (default 500) — keeps large result sets from blowing out the LLM context window. |

### `kind: jsonl_lookup`

Reads ONE record out of a JSONL file that many events share -- built for `webhook_inbox_receiver`'s inbox, where a
`webhook_inbox_sensor` run in per-event mode knows its event's id (`webhook/event_id` tag, or the partition key with its
`dynamic_partition` target). The whole event is read from disk, so there is no run-tag size limit.

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `jsonl_lookup` |
| `path` | ✅ | The JSONL file. Templated like `file`'s path, plus `{tag.<run tag>}`. |
| `key` |  | Id to find (default `{partition_key}`). Takes `{partition_key}` / `{partition.<name>}` / `{input}` / `{tag.<run tag>}`, e.g. `"{tag.webhook/event_id}"`. A placeholder left unresolved fails the run. |
| `match_field` |  | Dotted path compared with `key` (default `id`; `body.<event_id_field>` for the webhook inbox). |
| `hash_field` |  | Also match `sha256:<16 hex>` keys against a hash of this dotted path -- `body` matches the webhook sensor's fallback id for payloads with no id field. |
| `select` |  | Dotted path to keep (e.g. `body`); default the whole record. Non-string values become indented JSON. |

When several lines match (a vendor retry), the last one wins. No match fails the run, naming the key. Metadata records
`source_path`, `source_line` and `source_key`.

```yaml
  source:
    kind: jsonl_lookup
    path: /var/lib/webhooks/inbox.jsonl
    key: "{tag.webhook/event_id}"
    match_field: body.id
    hash_field: body
    select: body
```

### `kind: upstream_asset`

| Field | Required | Description |
|---|---|---|
| `kind` | ✅ | `upstream_asset` |
| `upstream_asset_key` | ✅ | Asset key of the Dagster asset to load. Its output becomes the pipeline's initial source text — the pipeline's inputs then show as parents in the asset graph. A `str` or a `dict` with a `text` key is used as-is; a pandas `DataFrame` is serialized to a JSON list of records (`df.to_dict(orient="records")`) — the same shape a `{kind: file, path: *.json}` source gives — so every cell reaches the model instead of a truncated `str(df)` repr; anything else gets `str()`'d. |

**How partition matching works (confirmed from the implementation, not just the YAML surface):** the pipeline wires the upstream asset in as a real `dagster.AssetIn(key=upstream_asset_key)` input, with no custom `partition_mapping` set. When both the pipeline and the upstream asset share the same (or a Dagster-default-mappable) `partitions_def`, Dagster's own default partition mapping loads the upstream's materialization for the **same partition key** the pipeline run is executing — e.g. materializing the pipeline for `2026-03-05` reads the upstream asset's own `2026-03-05` partition, automatically, with no `{partition_key}` template needed on `upstream_asset_key` itself (unlike `file`/`url`, there's nothing to template — the match happens through the asset graph, not a string substitution). This is why `{partition_key}` templating doesn't apply to `upstream_asset` sources the way it does to `file`/`url`/`literal`. **Not separately verified:** behavior when the upstream asset's `partitions_def` does NOT match the pipeline's own (e.g. a different partition type or a `MultiPartitionsDefinition` on one side only) — that falls through to whatever Dagster's own default mapping rules do in that mismatched case, which this component doesn't override or special-case.

## Sinks — where the outputs go

The `outputs:` block has three keys — `assets:` (required), and optional `text_sinks:` / `json_sinks:` for side-effect writes to disk.

| Sink | Required | Description |
|---|---|---|
| `assets` | ✅ | List of step ids whose outputs become first-class Dagster assets. Each emits the full step dict as materialization metadata (text, cost, latency, tokens, model, reasoning, proposals, history, etc.). |
| `text_sinks` |  | Writes each listed step's `text` field to disk. Path is `{partition_key}`-aware. Parent dir auto-created. |
| `json_sinks` |  | Writes each listed step's full dict (all metadata + usage + history) to disk as JSON. Path is `{partition_key}`-aware. Parent dir auto-created. |

### `text_sinks[]` / `json_sinks[]` entry

| Field | Required | Description |
|---|---|---|
| `from` | ✅ | Step id whose output to write. |
| `path` | ✅ | Filesystem path. `{partition_key}` templated. Relative paths resolve against the code-location's working directory. |

## Per-run input, without a partition

A different question every run (one-off "ask the agent X") doesn't need a dynamic partition per question. `{input}` substitutes anywhere `{partition_key}` does (`prompt_template`, `system_prompt`, `tool_args`, `source.text`/`path`/`url`, sink paths) from a run tag — `run_input_tag`, default `agentic/input`:

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: ask
  source: {kind: literal, text: "n/a"}
  steps:
    - id: answer
      op: llm_call
      prompt_template: "{input}"
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
  outputs:
    assets: [answer]
```

Launch with the tag set (Launchpad's tags field, `dg launch --tags 'agentic/input=What shipped this week?'`, or a sensor/job that sets it) and `{input}` substitutes to that value. Unlike the partition-key workaround this replaces, there's no sanitization (commas/brackets), no ~200-char cap (the key names a partition's output file), and no id suffix needed to avoid two runs of the same question colliding — a run tag isn't a filename. `{partition_key}` keeps working unchanged and the two compose freely (a partitioned pipeline can still read `{input}` per run). Set `run_input_tag: null` to free `{input}` from any special meaning.

**Typed in the Launchpad.** The input can also be run config, which wins over the tag. It sits in the same place with and without `per_step_ops`:

```yaml
ops:
  ask_pipeline:          # <asset_name_prefix>_pipeline
    config:
      input: What shipped this week?
```

**From a queue or a mailbox.** `kafka_monitor`, `sqs_monitor`, `pubsub_monitor`, `rabbitmq_monitor`, `servicebus_monitor` and `email_inbox_sensor` start one run per message with `asset_keys: [ask_answer]`, and the message becomes `{input}`. `failed_run_agent_sensor` and `github_pull_request_agent_sensor` describe the failed run or the pull request there.

**One run per event.** `webhook_inbox_sensor`, `zendesk_ticket_sensor` and `jira_issue_sensor` set this tag themselves with `per_event_runs: true` + `event_payload_target: [tag]`: each webhook / ticket / issue starts its own run with the event as JSON in `agentic/input`, so `{input}` is the whole event (`prompt_template: "Triage this ticket:\n{input}"`). An event over the sensor's `max_payload_tag_chars` arrives as a JSON envelope (`truncated: true`, `full_event_at`); for webhooks, read the full event with the `jsonl_lookup` source instead.

## Changing an earlier answer

When a run got something wrong, a new run can change that answer instead of making it all again. Give the step, what to change, and what the steps said:

```yaml
# dg launch --assets brief_answer --config change.yaml
ops:
  brief_pipeline:
    config:
      change:
        step: answer
        words: The demo is on Friday, and leave out the pricing part.
        answers:
          research: "...what this step said"   # optional: a step before it that is listed isn't run again
          answer: "...the answer to change"
```

The step keeps its own instructions and tools, and is told to change what it made before (a file it saved is still there) and to give the whole answer again. Steps after it run as usual. It works for steps with a `system_prompt` of their own, not with `per_step_ops`. To have the change in every run, add it to the step's `system_prompt`.

## Partitioning

`AgenticPipelineComponent` is fully partition-aware. `{partition_key}` templates in source text / URL / path get substituted at compute time; sinks get the same treatment.

Declare partitions via `post_processing:`:

```yaml
type: dagster_community_components.AgenticPipelineComponent
attributes:
  asset_name_prefix: daily_brief
  source: {kind: literal, text: "Summarise {partition_key}"}
  steps:
    - id: brief
      op: llm_call
      prompt_template: "{text}"
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
  outputs:
    assets: [brief]

post_processing:
  assets:
    - target: "*"
      attributes:
        partitions_def: {type: daily, start_date: "2026-01-01"}
        automation_condition: "{{ dg.AutomationCondition.eager() }}"
        tags: {tier: gold, team: ai-platform}
        owners: ["ai-team@company.com"]
```


### Approvals: what a token is bound to

An approval is bound to **what was approved**, not just to a key. When `approve` requests a decision it writes `pending/<key>.json` with a `fingerprint` (sha256 of the step id plus what the reviewer is shown: the full input text and the summary; `bind_to: [text, summary]` is the default, `[summary]` or `[text]` narrows it) and an `approve_by_writing.json` to copy. Approving **the pending record as written** is the natural flow: the token copies that fingerprint (`jq '.approve_by_writing.json + {approver: "me", approved_at: (now|todate)}' pending/K.json > K.json`).

| Option | Default | Meaning |
|---|---|---|
| `reuse` | `until_changed` | `until_changed`: the token is honoured while its fingerprint matches the current request. `once`: honoured, then **consumed** (`consumed_at` written to the token, kept as the audit record) when a run passes the gate, so every run needs a fresh approval. `always`: any token approves every later run of the key, fingerprint ignored (explicit opt-in). |
| `max_age_hours` | none | A token older than this (its `approved_at`, else the file's modification time) is expired. Applies under every `reuse` mode. |
| `bind_to` | `[text, summary]` | What is fingerprinted. Use `[summary]` when the source text is regenerated by a model each run, or every re-run would differ and need a new approval. |

A token that exists but cannot be honoured is never a mysterious failure: the run log warns with the exact reason, the pending record gets `state` + `reason`, and approval is requested again. Reasons: `input changed since approval`, `approval expired: ...`, `consumed: ...`, or `token carries no fingerprint` (a hand-written `{"approved": true}` is not bound to anything, so `until_changed` / `once` do not honour it; use `reuse: always` if that is what you want). A rejection token is bound the same way. Consumption and expiry touch only that key's own files, so concurrent partitions never share state; it works the same on a local directory and on any fsspec URI. A request that nobody answered with `on_timeout: reject` stays in the queue marked `outcome: timeout_default_reject`, so it can still be approved as written. `once` consumes when the run passes the gate; if a later step then fails, the approval is already spent.

### Park an approval (`mode: park`): no worker waits

`mode: wait` (the default) polls the approval store for `wait_seconds`, so a worker or pod sits pinned for as long as the reviewer takes. `mode: park` ends the run at the gate instead:

```yaml
- {id: gate, op: approve, source: draft, approval_dir: s3://acme/approvals, mode: park,
   park_expires_hours: 48, on_timeout: reject, max_resumes: 3}      # checkpoint_dir defaults to <approval_dir>/checkpoints
```

1. The run writes the pending record (`parked: true`, shown by `agent_review_queue`) and a **JSON checkpoint** of the state so far (`<checkpoint_dir>/<prefix>.<step>.<key>.<fingerprint>.json`, written atomically; strict JSON, never pickle), then **succeeds and exits**.
2. The component generates `<prefix>_approval_resume_job` and `<prefix>_approval_resume_sensor` (every `park_sensor_interval_seconds`, default 30; started by default). When the approval store holds a decision the *same rules as `wait`* honour (fingerprint, `reuse`, `max_age_hours`), the sensor requests a **new run** (`run_key` = checkpoint + fingerprint + attempt number; tags `agentic/resume_checkpoint`, `agentic/resume_of_run`; the checkpoint's partition). Dagster has no pause/resume of a run, so a resume is always a second run.
3. The resumed run claims the checkpoint (exactly one run can), loads it, **skips every step already done** (no second model call, no second generation receipt, same experiment variant), applies the decision (`on_reject: stop` fails the run like `wait`), runs the rest and archives the checkpoint to `checkpoints/archive/`. Without a decision once `park_expires_hours` has passed, the sensor resumes it to apply `on_timeout` (`approve` / `reject` / `fail`); `pending` or no `park_expires_hours` means it waits forever.

What the Dagster UI shows after the parked run: the steps before the gate **are materialized** (their values are final); the gate's asset and everything after it are **not materialized** by that run (no event, so a never-run asset stays "never materialized" and a previously materialized one keeps its old value and shows as stale), and the gate's asset carries an `AssetObservation` with `agentic_parked`. The first materialized asset has `agentic_parked: true`; the run is tagged `agentic/parked`. With `per_step_ops: true` the steps after the gate still appear as instant no-op steps in the parked run. Steps are parked by list position: independent branches listed after the gate also wait.

Rules worth knowing: a failed resume leaves the checkpoint resumable (new run per attempt) up to `max_resumes`, then it needs a person; a resume run that ends before it could continue (Dagster was restarted under it) is requested again, one that never gets going after 10 minutes or as soon as somebody approves again, and after `max_resumes` of those it waits for a new approval (which grants another round); a resume run that dies in the middle (its process is gone, though Dagster keeps showing it as started) is noticed about 10 minutes after its last sign of life, marked as failed, and continued by a new run after the last step it finished (the step it died in is done again); per-run caps in `policy.budget` (calls/tokens/cost) are cumulative across a parked pipeline's runs while the wall-clock cap restarts, and the budget ledger records the resumed run's spend under its own run id; if the YAML changed while parked, `on_config_change` on the approve step decides (see below); a new input for the same key supersedes the old checkpoint. Load-time errors: `park` with `wait_seconds`, or a `park` gate inside a `sub_pipeline`/`map`. `wait` and `park` gates can be mixed. Not exercised: a real object store; exclusive-create is atomic on a local filesystem and on fsspec backends that honour it.

**Nothing says work is pending? It does.** A run whose steps all park ends SUCCESS (so does a backfill of such runs) with assets only partly materialized. When any approve step is `mode: park` the component adds a WARN asset check **`pending_approvals`** on the pipeline's first asset: it counts this pipeline's unfinished checkpoints (in a partitioned run, that run's partition; `pending_count_all_partitions` has the rest) and reports `pending_count`, `oldest_age_hours`, `partitions`, `waiting_approve_steps` (which approve step each is waiting at) and `checkpoint_ids` as check metadata. `passed: true` when none; `passed: false` (WARN, never fails the run) when any is parked at least `park_warn_after_hours` (component field, default 0 = any parked run warns). A check only runs when its asset is materialized, and a resumed run does not re-materialize the first asset, so a second generated sensor, `<prefix>_pending_approvals_sensor`, runs a checks-only job (`<prefix>_pending_approvals_job`) whenever the set of parked runs changes (a run parks, a resume finishes, one passes the warn threshold): the WARN appears when a run parks and clears when the last one finishes. If the first asset is itself after the gate (so the parked run does not emit it), the check first appears on that sensor's run. The run that parks also puts the numeric metadata `agentic_parked_runs` (INTEGER; the pipeline's unfinished parked runs including this one; registered in `INSIGHTS_METRICS` and the `insights_custom_metrics_sync` preset) on its first emitted asset.

**Config changed while parked: `on_config_change: fail | continue`** (park-only option of the approve step, default `fail`). The checkpoint records the effective version of every step (the step as written with its persona merged, plus the non-budget policy). On resume only the steps that **still have to run** (the gate and everything after it) are compared: if any changed (prompt, model, persona, step policy, a step added or removed), `fail` raises a clear error naming the steps and old/new versions and leaves the checkpoint untouched and resumable (no attempt consumed; the resume sensor also declines to launch it and says why). Revert the change and it resumes (the sensor's next `run_key` carries a `:c<N>` suffix, since the refused run's key is spent); or set `on_config_change: continue` on the approve step to resume with the NEW configuration (logged as a warning); or ask for a fresh approval (a changed input supersedes the checkpoint). Changes to steps already done, the source, `outputs`, `policy.budget` or personas only used by finished steps never block. Checkpoints written before this field existed carry no step versions and keep the old behaviour (a logged warning, new configuration used). Not compared: pipeline-level `agents:` and `outputs:`.

### One partition per run, approvals per partition, `backfill_policy`

With the first-class `partition_type` / `partition_values` / `partition_dimensions` fields, each run resolves `{partition_key}`, sink paths and `approve` keys from **one** partition, and its output is one value per partition. So:

- `backfill_policy: multi_run` (one run per partition) is the supported shape; `backfill_policy_max_partitions_per_run` must be unset or `1`. `single_run` (or a cap above 1) is **rejected at load time**: a run covering several partitions has no single `partition_key`, so templates and approval keys could not be resolved. If such a run is forced anyway (for example by launching a range from the UI against a policy set elsewhere) it fails with a clear error instead of silently running as unpartitioned.
- **A source that never mentions the partition** reads identical input in every partition, so it is checked at load, per kind: `literal` is rejected (constant text can never differ) unless some step uses a partition placeholder (then a fixed source is a deliberate choice); `file` / `url` / `database` log a WARNING naming the field (the content behind a path/URL can legitimately change between runs, and a database query *can* be bound, but a deliberate full re-read is possible); `upstream_asset` is exempt. Set `source.full_read_per_partition: true` on a `file` / `url` / `database` source to say the re-read is deliberate and silence the warning (rejected on `literal` / `upstream_asset`, where it has no meaning).
- `approve` tokens are `<approval_dir>/<key>.json`, with the partition key as the default key, so partitions never share an approval. A key containing characters outside `A-Za-z0-9._-` gets a short hash suffix (`x/y` and `x_y` are different partitions and must not share a token); keys that are already safe are unchanged. Under partitioning, two `approve` steps without their own `key`, or a fixed `key` with no `{partition_key}` / `{partition.<name>}` in it, are rejected at load time (they would share one human decision across steps or partitions).
- The load-time guards (source warning/rejection, approve-key checks, `backfill_policy` validation) only see partitions declared with the component's own fields; partitions attached later through `post_processing` are not visible then. The **run-time** check does cover them: a run that targets a partition range (or an asset whose `partitions_def` was attached elsewhere) without a single partition key fails with the "covers several partitions" error, and `{partition_start}` / `{partition_end}` in a source resolve from the running asset's `partitions_def`. Not covered for `post_processing` partitions: the load-time warnings and the `backfill_policy` default (set `multi_run` on the asset yourself, or declare partitions with the component fields).

## When to reach for this vs. the narrow AI components

| You want... | Reach for |
|---|---|
| One LLM call per row of a DataFrame | `litellm_inference_asset` / `openai_llm` / `openrouter_llm` |
| An agent with MCP tools (single-shot ReAct loop) | `litellm_agent` / `openai_agent` |
| Planner picks N tools in parallel → synthesize | `supervisor_agent` |
| ReAct chain with per-step Dagster assets | `iterative_supervisor_agent` |
| Multi-output branching per case | `llm_multi_path_router` |
| **Compose several of the above shapes into one pipeline** | **`agentic_pipeline` (this)** |

This is the "compose it all yourself in one YAML" alternative — the AI-side match to `ml_pipeline` for the ML domain.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name_prefix` | `str` | Prefix for emitted asset names. Each step in outputs.assets becomes '{prefix}_{step_id}'. |
| `source` | `Dict[str, Any]` | Data source. Shapes: {kind: literal, text: '...'} \| {kind: file, path: '...'} \| {kind: url, url: '...'} \| {kind: database, query: 'SELECT ...', database_url: '...' or database_url_env_var: '...', row_limit: 500} (quer… _(full docs in schema.json + component README)_ |
| `steps` | `List[StepUnion]` | Ordered pipeline steps. Each step: {id, op, ...op-specific args} -- `op` picks which of the 28 typed step shapes below applies (each with its own required/optional fields, types, defaults, and descriptions -- see schema… _(full docs in schema.json + component README)_ |
| `outputs` | `Dict[str, Any]` | Output declaration. Shape: {assets: [<step_ids>], text_sinks: [{from, path}], json_sinks: [{from, path}]}. `assets:` step outputs become first-class Dagster assets; `text_sinks:` writes step text to disk; `json_sinks:` w… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"agents"` | Group name for emitted assets. |
| `kinds` | `List[str]` | — | Asset kinds. Default: ['llm', 'agent', 'pipeline']. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Additional tags on emitted assets. |
| `owners` | `List[str]` | — | Asset owners. |
| `description` | `str` | — | Description on emitted assets. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned pipeline. 'multi_run' launches one run per partition (the only shape this pipeline supports: each run resolves {partition_key}, sink paths and approval keys for exactly one p… _(full docs in schema.json + component README)_ |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily' \| 'weekly' \| 'monthly' \| 'hourly' \| 'cron' \| 'static' \| 'dynamic' \| 'multi' \| None (unpartitioned). 'multi' here means setting partition_dimensions (two or more axes) rather than a single… _(full docs in schema.json + component README)_ |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Start of the time-based partition set. daily/weekly/monthly/multi: a plain ISO date, 'YYYY-MM-DD' (e.g. '2026-01-01'). hourly is different -- passed straight through to Dagster's own HourlyPartitionsDefinition(start_date… _(full docs in schema.json + component README)_ |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated string OR list — the fixed partition keys for static/multi partitioning. e.g. ['NVDA', 'TSLA', 'META'] or 'NVDA,TSLA,META'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name}. Set instead of partition_type for multi-dimensional partitioning. |
| `partition_key_parser` | `str` | — | Format template for parsing composite partition keys into named fields — e.g. '{owner}/{repo}#{issue_number}' means partition key 'dagster-io/dagster#30000' → {owner: 'dagster-io', repo: 'dagster', issue_number: '30000'}… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | How many times Dagster tries again when the agent fails, for example because a model provider is busy. A rejected approval and a run stopped by its `policy` are final and never tried again. Tool-using steps go on where t… _(full docs in schema.json + component README)_ |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `Literal['fixed', 'linear', 'exponential']` | `"fixed"` | How the wait grows: 'fixed' (the same every time), 'linear' or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `bucket_resource_key` | `str` | — | Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Everything this pipeline keeps in a bucket of that kind uses it: finished c… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `policy` | `Dict[str, Any]` | — | Guardrails on what this pipeline will do on the agent's behalf; omitted = no restrictions. Sections (all optional): `on_violation: fail\|warn` (default fail); `env.allow: [NAME, 'PREFIX_*']` (env vars the pipeline may re… _(full docs in schema.json + component README)_ |
| `receipts` | `Dict[str, Any]` | — | Optional closed-loop generation receipts. `{resource_key (required: a registered ContextReceiptStoreComponent resource), caller_id, policy_version, fail_on_error (default false), outcome_signals}`. Records ONE receipt pe… _(full docs in schema.json + component README)_ |
| `experiments` | `List[Dict[str, Any]]` | — | Optional A/B experiment (one at a time): `[{name, steps: [step ids], variants: {<label>: {<step id>: {model \| prompt_template \| system_prompt (or system) \| temperature \| persona \| version \| max_tokens \| api_key_en… _(full docs in schema.json + component README)_ |
| `personas` | `Dict[str, Dict[str, Any]]` | — | Named reusable LLM sub-configs. Each persona bundles `{model, api_key_env_var, api_base_env_var, system_prompt, temperature, max_tokens, reasoning_effort, thinking_budget}`. Reference from any step / sub-config via `pers… _(full docs in schema.json + component README)_ |
| `agents` | `Dict[str, Dict[str, Any]]` | — | Named pre-built agents. Each entry declares `kind:` plus kind-specific connection config. Reference from a step via `op: agent_call, agent: <name>`. Supported kinds: `openai_assistant` (assistant_id + api_key_env_var — c… _(full docs in schema.json + component README)_ |
| `per_step_ops` | `bool` | `false` | When True, emit as a `@dg.graph_multi_asset` with one @op per step (visible in the Runs page + finer-grained retry). State dict flows through the IO manager between ops. Lineage is flat in this mode -- every declared ass… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition when partition_type='dynamic'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. Must be unset or 1: a run with several partitions has no single partition_key. |
| `park_warn_after_hours` | `float` | `0.0` | The `pending_approvals` WARN asset check (generated when an approve step has `mode: park`) fails once a parked run has waited this many hours. 0 (default) = any parked run warns. |
| `park_sensor_interval_seconds` | `int` | `30` | How often the generated `<asset>_approval_resume_sensor` looks for approvals of parked pipelines (only generated when an approve step has `mode: park`). |
| `remember_finished_calls` | `bool` | `true` | Tool-using steps keep every finished model call and tool call until the run is done, so a retry or a re-execution from failure goes on where the step was cut off instead of paying for and doing them again. A new run always starts fresh. |
| `finished_calls_dir` | `str` | — | Where they are kept: a folder or a bucket (`s3://`, `gs://`, `abfs://`). Default: Dagster's own storage folder. Set a bucket when a retry can land on another machine (Dagster+ Serverless re-executions, Kubernetes). |
| `run_input_tag` | `str` | `"agentic/input"` | Run tag name carrying a per-run input value for this pipeline's prompts -- a `{input}` placeholder (usable anywhere {partition_key} is: prompt_template, system_prompt, tool_args, source.text/path/url, sink paths, ...) su… _(full docs in schema.json + component README)_ |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used by every step, and part of a step, that has no api_key_env_var or api_base_env_var of its own. |
| `fallback_models` | `List[str]` | — | Backup models, in this order, for every step whose model can't answer: no credits left, a refused key, its limit reached, or the provider can't be reached. Each signs in with its provider's usual environment variable, su… _(full docs in schema.json + component README)_ |
| `context_notes` | `str` | — | Free text appended to the system prompt of every LLM-calling step in this pipeline (llm_call, route, conditional_route, debate, critique_loop, synthesize, map, classify, extract, reduce, self_reflect, best_of_n, cascade… _(full docs in schema.json + component README)_ |
| `outcome_ledger_path` | `str` | — | Directory a ledger-aware tool server (github_pr_tools/linear_ticket_tools, its own ledger_path field pointed at this SAME directory) writes this run's consequential actions into, keyed by run_id -- read by the companion… _(full docs in schema.json + component README)_ |
| `decisions_marker` | `str` | `"decisions for you"` | Heading (case-insensitive) that starts the pipeline's final step's 'decisions for a person' section at the end of its text. The lines under it fill the outcome asset's decisions_for_you ("none" gives nothing), and the te… _(full docs in schema.json + component README)_ |
| `emit_outcome_asset` | `bool` | `false` | Build a companion '{asset_name_prefix}_outcome' asset (same partitions_def as this pipeline) that collapses this run's outcome-ledger entries (see outcome_ledger_path) plus the pipeline's own LAST declared output (output… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)
