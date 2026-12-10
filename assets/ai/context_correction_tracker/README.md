# Context Correction Tracker

Tracks chat corrections ("Trent isn't an AE, take him out") and surfaces one as a **promotion
candidate** — a reviewed GitHub PR against your context repo — only once it's corroborated across
multiple distinct threads or people. It never writes anything as permanent truth from one
person's unverified say-so.

## Why this exists

Studying a comparable product's ("Compass") Slack-based context-correction feature surfaced a real
design question: when a user corrects an agent in chat, should that correction instantly become
permanent, organization-wide truth? Compass's answer is yes — one Slack message, no review. This
repo's own production deployment (`hooli_agents`) already chose differently: a context correction
goes through a reviewed GitHub PR before it's trusted.

Both answers have a problem on their own. "Trust it forever from one person" has no safety net. "A
PR for every single correction" throws away the fact that a correction stated once in a thread
should obviously still be trusted *within that thread* — that's just normal conversation memory,
and doesn't need a PR, a review, or anything from this component.

This component is the middle ground: thread-scoped trust needs nothing new (the calling agent
already carries it), and a correction that's independently repeated — seen in more than one
thread, or said by more than one person — becomes a reviewed PR candidate. Not auto-applied, not
thrown away after the thread ends: surfaced for a human to actually look at.

## What you get

| Output | |
|---|---|
| `record_correction(topic, incorrect_understanding, correct_understanding, thread_id, user_id, search_keywords=None, group="uncategorized")` | Logs one correction observation. Returns `{recorded: true, correction_id}`. Does NOT gate or delay anything — the calling agent should already be applying the correction within its own thread's context the moment the user says it. |
| A promotion sensor (`default_status=STOPPED`) | On each tick, clusters pending corrections by embedding similarity and opens one PR per newly-qualifying cluster via a configured `github_pr_tools_resource_key` resource. Never merges anything. |
| An inspection asset | Reports the ledger location and current pending-correction count. |

## Corroboration, not instant trust

A cluster of corrections (grouped by cosine similarity of `topic + correct_understanding`, above
`corroboration_similarity_threshold`, default 0.85) qualifies for promotion once it has:

- at least `min_distinct_threads` (default 2) distinct `thread_id`s, **or**
- at least `min_distinct_users` (default 2) distinct `user_id`s

OR-combined by default: either signal alone is real, independent corroboration. Requiring both
would make promotion rare enough to defeat the point of automating the surfacing at all.

## What gets written

One YAML file per promoted cluster, at `{context_path}/{group}/{YYYYMMDD}_{slug-of-topic}.yaml`,
in the same schema Compass itself uses for context files:

```yaml
topic: Monthly recurring revenue
incorrect_understanding: MRR includes one-time services and implementation fees.
correct_understanding: MRR only includes recurring subscription revenue and excludes one-time services, implementation fees, and pass-through charges.
search_keywords: mrr, monthly recurring revenue, recurring revenue, subscription revenue
```

The cluster's most recent entry's values are used (the simplest deterministic choice — merging or
voting across the cluster is a real future enhancement, not built here). The PR body names how
many distinct threads/users corroborated the claim and lists the corroborating thread IDs — never
full message content, since this component never fetches or stores a transcript, only what
`record_correction` was called with.

This is opened via `GithubPrTools.call("propose_fix", {...})` — the documented "one safe entry
point" on an already-configured `github_pr_tools_resource_key` resource (allow-list, audit, risk
rules, size cap, error shaping all enforced there, not duplicated here), **never** auto-merged. A
human reviews and merges it exactly like every other PR that resource produces.

## Honest, explicit non-goals

- **No retraction or decay.** A cluster that qualified once stays qualified forever. If a
  corroborated correction turns out to be wrong, a human catches that at PR review time — the same
  place every other context change is caught — not here.
- **No identity verification.** `thread_id`/`user_id` are trusted exactly as the calling chat
  integration passes them in. This component cannot tell a real distinct person from two accounts
  controlled by the same person, or a replayed thread_id from a genuinely new one.
- **Clustering is similarity-based, not exact.** Two genuinely different claims that happen to
  embed close together could incorrectly corroborate each other and open a PR together — a human
  reviewing that PR is the actual safety net, not the clustering threshold.

## Standalone MCP server

Exposes `record_correction` only — promotion requires a live `github_pr_tools` resource, which a
standalone subprocess has no Dagster resource system to resolve (same documented constraint
`context_sql_tool_server`'s own `sql_resource_key` already has, for the identical reason). Run via
`python -m dagster_community_components.assets.ai.context_correction_tracker.component`, with
`CONTEXT_CORRECTION_TRACKER_LEDGER` (required) and `CONTEXT_CORRECTION_TRACKER_LEDGER_OPTIONS`
(optional JSON) set.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `ledger` | `str` | fsspec URL for the correction ledger root (e.g. 's3://bucket/prefix', or a local path). One JSON file per correction. |
| `github_pr_tools_resource_key` | `str` | Resource key of an already-configured GithubPrToolsComponent resource. The sensor calls its propose_fix(branch, title, body, files) to open (never merge) a context-correction PR. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"context_correction_tracker"` | Dagster resource key the ContextCorrectionTracker is registered under. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Dict[str, Any]` | — | Extra asset tags, applied to the inspection asset. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `sensor_name` | `str` | `"context_correction_promotion_sensor"` | Name of the promotion sensor. |
| `minimum_interval_seconds` | `int` | `900` | Sensor tick interval. |
| `default_status` | `Literal['RUNNING', 'STOPPED']` | `"STOPPED"` | Promotion opens real PRs -- stopped by default, same convention as every sensor in this repo that touches an external system. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource exposing record_correction only (promotion needs a live github_pr_tools resource a standalone subprocess can't resolve -- see module docstring). |
| `ledger_options` | `Dict[str, Any]` | — | Extra fsspec storage_options. |
| `context_path` | `str` | `"context"` | Base path in the context repo new correction files are written under (same convention as context_sql_tool_server's own context_path). |
| `base_branch` | `str` | `"main"` | Documentation only -- the actual base branch is whatever the github_pr_tools_resource_key resource is itself configured with. |
| `branch_prefix` | `str` | `"correction/"` | Prefix for the PR branch name this component creates. |
| `corroboration_similarity_threshold` | `float` | `0.85` | Cosine-similarity floor (over topic + correct_understanding embeddings) for two corrections to count as the same claim. Tighter than resolve's own entity-merge threshold -- a false-positive cluster here directly opens an… _(full docs in schema.json + component README)_ |
| `min_distinct_threads` | `int` | `2` | A cluster qualifies for promotion once it has at least this many DISTINCT thread_ids, OR at least min_distinct_users distinct user_ids (OR-combined -- either signal alone is real corroboration). |
| `min_distinct_users` | `int` | `2` | See min_distinct_threads. |
| `embed_provider` | `Literal['sentence_transformers', 'openai', 'cohere', 'litel…` | `"sentence_transformers"` | Embedding provider for corroboration clustering. |
| `embed_model` | `str` | — | Embedding model name. |
| `embed_api_key_env_var` | `str` | — | Env var holding the embedding provider's API key. |
| `inspection_asset_name` | `str` | `"context_correction_tracker_tools"` | Asset key for the inspection asset reporting this server's configured settings. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.ContextCorrectionTrackerComponent
attributes:
  ledger: s3://acme-demo/corrections
  github_pr_tools_resource_key: github_pr_tools
  context_path: context
  min_distinct_threads: 2
  min_distinct_users: 2
```
