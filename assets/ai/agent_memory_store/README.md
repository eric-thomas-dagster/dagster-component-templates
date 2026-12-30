# `AgentMemoryStoreComponent`

Form long-term agent memory from a DataFrame of conversation turns using **Mem0** (`pip install mem0ai`), grouped per user (and optionally per agent/session).

No component in this registry did this before — [`conversation_memory`](../conversation_memory) is a sliding-window chat-turn JSON file: it appends/trims raw messages, with no extraction, consolidation, semantic search, or per-user scoping. "Agent memory" as an architectural pattern — distinct from RAG, which retrieves from a fixed corpus — is a genuinely different thing: an LLM extracts durable facts from a conversation and consolidates them into a vector store for later semantic recall, updating what's already known about a user rather than keeping a raw transcript.

## How it works

Each materialization groups the upstream DataFrame by `user_id_column` (and `agent_id_column`/`run_id_column`, if set), builds a `[{"role":..., "content":...}]` message list per group from `role_column`/`content_column`, and calls Mem0's real `add()` once per group. The asset itself materializes no value (its effect is the memory write) — metadata reports `groups_written`/`memories_written`.

## Scope (deliberately limited)

This component wraps `add()` (write) and an optional `search()` smoke check — **`get_all()`/`update()`/`delete()` are not implemented**, because their exact signatures for Mem0's self-hosted `Memory` class weren't confirmed against primary docs at the time this was written (only the cloud REST API's shapes for those are documented). This repo's convention is to not guess API shapes; if you need those operations, verify them against your installed `mem0ai` version first.

`agent_id`/`run_id`/`metadata`/`infer` on `add()` are confirmed on Mem0's cloud API reference and referenced in the OSS README, but aren't spelled out on the self-hosted `Memory` class's own docs page. They're only sent when the corresponding column is actually configured (`agent_id_column`/`run_id_column`/`metadata_column`) — if your installed `mem0ai` version doesn't accept one, you'll get a clear `TypeError` rather than a silently-wrong default.

## Demo mode

`demo_mode: true` (the default) never calls Mem0, an LLM, or an embedder. The component's internal `_DemoMemoryClient` persists to a local JSON file (`demo_store_path`, default `./{asset_name}_agent_memory_demo.json`) and returns real-shaped `add()`/`search()` responses — `infer=true` extracts the last user message as the "memory" (a simple stand-in for real fact extraction), `infer=false` stores the raw message list verbatim, matching Mem0's own documented `infer` semantics.

Set `demo_mode: false` for a real Mem0 stack. If `vector_store`/`llm`/`embedder` are all left unset, Mem0's own self-hosted default applies: on-disk Qdrant + OpenAI (`gpt-5-mini` for extraction, `text-embedding-3-small` for embeddings) — requires `OPENAI_API_KEY`.

**Known issue with Mem0's own zero-config default (confirmed live, 2026-10-31):** Mem0's default config hardcodes `temperature: 0.1` for the extraction LLM call, but `gpt-5-mini` (Mem0's own default model) only accepts its default temperature (`1`) — OpenAI rejects anything else with `400 Unsupported value: 'temperature' does not support 0.1 with this model`, which surfaces as `mem0.exceptions.LLMError: LLM extraction failed`. This is a bug in Mem0's own current defaults, not this component. **Workaround:** set `llm` explicitly to a model that accepts a custom temperature, e.g.:

```yaml
llm:
  provider: openai
  config: {model: gpt-5.4-mini, temperature: 0.1}
```

To use a fully custom stack instead of Mem0's defaults:

```yaml
vector_store:
  provider: qdrant
  config: {host: localhost, port: 6333}
llm:
  provider: openai
  config: {model: gpt-5.4-mini, temperature: 0.1}
```

## Validation notes

Verified directly against Mem0's own docs (`docs.mem0.ai`), not inferred from a blog: the self-hosted quickstart confirms `Memory()`'s zero-config defaults and the `add(messages, user_id=...)` / `search(query, filters={"user_id": ...})` shapes (note: `search` takes a `filters` dict, not a `user_id` keyword argument — an easy mistake, since the cloud API's examples read differently). The configuration docs confirm `Memory.from_config({"vector_store": {...}, "llm": {...}, "embedder": {...}})`. `add()`'s full parameter list beyond `messages`/`user_id` (i.e. `agent_id`/`run_id`/`metadata`/`infer`) is confirmed on Mem0's cloud API reference but not pinned down for the self-hosted class specifically — see "Scope" above for how this component handles that gap.

**Real-mode round-trip verified live (2026-10-31, not just `demo_mode`):** `demo_mode: false` against real `mem0ai` + real OpenAI (`gpt-4o-mini` extraction + `text-embedding-3-small` embeddings) + real on-disk Qdrant. A two-turn conversation ("I'm allergic to shellfish and prefer window seats" / "Got it...") correctly extracted into **two distinct consolidated facts** ("User is allergic to shellfish.", "User prefers window seats when flying.") — real semantic fact extraction, not just storage. `validate_search` passed for real (2 results). Independently re-verified by opening a **second, separate** `Memory()` instance after the run and searching it directly — the facts were durably persisted to real on-disk storage, not just an in-process artifact. This run is also what surfaced the `temperature`/`gpt-5-mini` incompatibility documented above.

## Relationship to a receipt-store / agent-memory platform play

This repo separately has `resources/context_receipt_store` — a SQLite-backed, schema-versioned (`receipt-spec.v1.json`) audit trail of retrieval/output/evidence/outcome events. It's retrieval-provenance-shaped (what was fetched, from where, scored how, did it get cited or work out) — deliberately never storing raw query/output text, only ids/hashes/scores. Agent memory (this component) is semantic-fact-shaped (what should be remembered about this user) — complementary, not overlapping.

A plausible future direction: log each memory write as its own receipt event (e.g. a `memory_write` type referencing the triggering `receipt_id`), giving memory formation the same lineage/outcome-feedback loop retrieval already has via `context_receipt_store`. **This is not implemented here** — extending that store's schema is a deliberate version decision for whoever owns it, not something this component does unilaterally.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset key emitted by this component. |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset key providing a DataFrame of conversation turns -- one row per message. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Asset tags. |
| `kinds` | `List[str]` | — | Asset kinds. Default: ['mem0', 'memory', 'llm']. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | — |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | — |
| `partition_cron_schedule` | `str` | — | — |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | — |
| `partition_end_offset` | `int` | `0` | — |
| `partition_timezone` | `str` | — | — |
| `partition_start` | `str` | — | — |
| `partition_values` | `Any` | — | — |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | — |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `user_id_column` | `str` | `"user_id"` | Column identifying who the conversation is with. Rows are grouped by this (and agent_id_column/run_id_column, if set) before calling Mem0's add() once per group. |
| `agent_id_column` | `str` | — | Column identifying which agent participated, if memories should be scoped per-agent as well as per-user. |
| `run_id_column` | `str` | — | Column identifying the conversation/session, if memories should be scoped per-run rather than accumulated across a user's entire history. |
| `role_column` | `str` | `"role"` | Column holding each turn's role ('user'/'assistant'/etc). |
| `content_column` | `str` | `"content"` | Column holding each turn's message text. |
| `metadata_column` | `str` | — | Optional column holding a JSON object (or JSON string) of extra metadata to attach -- the first non-null value in each group is used. |
| `infer` | `bool` | `true` | Passed to Mem0's add(infer=...). true (default) runs fact extraction over the messages; false stores the raw messages verbatim with no extraction LLM call. |
| `vector_store_resource_key` | `str` | — | Name (resource_key) of the vector store connection to use, set up once in this project. Memories are kept there. Other settings, such as the collection name, still come from vector_store. |
| `vector_store` | `Dict[str, Any]` | — | Mem0 vector_store config, e.g. {provider: qdrant, config: {host: localhost, port: 6333}}. Unset = Mem0's own on-disk default. |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its login is used instead of the key in llm, which still names the provider (OpenAI if empty) and the model. |
| `llm` | `Dict[str, Any]` | — | Mem0 llm config (used for fact extraction when infer=true), e.g. {provider: openai, config: {model: gpt-5-mini}}. Unset = Mem0's own default -- requires OPENAI_API_KEY. |
| `embedding_resource_key` | `str` | — | Name (resource_key) of the embedding model connection to use, set up once in this project. Its login is used instead of the key in embedder, which still names the model. |
| `embedder` | `Dict[str, Any]` | — | Mem0 embedder config, e.g. {provider: openai, config: {model: text-embedding-3-small}}. Unset = Mem0's own default. |
| `validate_search` | `bool` | `false` | After writing, run one Mem0 search() as a smoke check -- catches a silently-broken vector-store/embedder config. Emits a non-blocking (WARN) asset check. |
| `validate_search_query` | `str` | — | Query text for the validate_search smoke check. Required when validate_search=true. |
| `demo_mode` | `bool` | `true` | Form memories against a local JSON-file-backed fake instead of a real Mem0/LLM/embedder stack. Set false for a real configuration. Choosing a connection also turns it off, unless this is set to true. |
| `demo_store_path` | `str` | — | Path to the local JSON file demo_mode reads/writes. Unset = './{asset_name}_agent_memory_demo.json'. |
| `dynamic_partition_name` | `str` | — | — |
| `backfill_policy_max_partitions_per_run` | `int` | — | — |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.AgentMemoryStoreComponent
attributes:
  asset_name: customer_agent_memory
  upstream_asset_key: support_chat_turns
  user_id_column: customer_id
  role_column: role
  content_column: content
  validate_search: true
  validate_search_query: "What does this customer care about?"
  group_name: agent_memory
  kinds: [mem0, memory, llm]
  demo_mode: true
```

## Composes with

- [`conversation_memory`](../conversation_memory) — the simpler sliding-window chat-history sibling, for when you just need recent-turn recall, not consolidated long-term facts.
- Any chat/agent pipeline producing a per-turn DataFrame (`role`/`content`/`user_id` columns) — e.g. a `litellm_agent` or `langgraph_agent` run logged to a table.

## What doesn't work in v1

- **`get_all()`/`update()`/`delete()`** — deliberately not implemented; see "Scope" above.
- **Reading memories back into a pipeline as an asset** — this component only writes. Querying Mem0 at serve time (an agent recalling memories mid-conversation) is an online operation best done by the agent runtime itself, not a batch Dagster asset; `validate_search` is a QA smoke check only, not a retrieval API.
- **Receipt-store integration** — a documented future idea, not built. See "Relationship to a receipt-store" above.
