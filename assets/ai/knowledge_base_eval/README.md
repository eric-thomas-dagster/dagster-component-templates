# Knowledge Base Eval

Golden-set retrieval quality as a first-class, checked asset -- against whatever a knowledge
base's search resource returns RIGHT NOW, not a point-in-time snapshot.

Deliberately **not** built on `rag_eval`: that component is tied to `vector_index_snapshot`'s
own on-disk ChromaDB snapshot directories, keyed by a `DynamicPartitionsDefinition` partition
(a real, different design for a real, different use case -- rollback-by-partition). This
component evaluates a LIVE `KnowledgeSearchResource` (from `knowledge_search_server`) or
`HybridKnowledgeSearchResource` (from `hybrid_knowledge_search_server`) resource instead, so it
works with any vector store those components support, and with graph-assisted (hybrid) search,
with no snapshot directory involved at all.

## `search_resource_key`

A plain Dagster resource key, resolved the normal way (`context.resources.<key>`). **There is
no special `<kb>_hybrid_knowledge_search` naming convention anywhere in this repo** (checked
directly) -- whatever key you registered `knowledge_search_server`'s or
`hybrid_knowledge_search_server`'s own `resource_key` under is what you point this at. Both
resources' `.search(query, top_k=k)` return shapes are dispatched automatically:
`{"chunks": [...]}` (KnowledgeSearchResource) or `{"passages": [...], "triples": [...]}`
(HybridKnowledgeSearchResource) -- both list items share `chunk_id`/`text`/`score`/`source`/
`doc_id`.

## Scoring

Each `golden_set` item is `{question, expected_terms?, expected_sources?}` -- both optional
fields may be omitted per question:

- **`score`**: fraction of `expected_terms` found (case-insensitive substring match) anywhere
  in the top-k results' text. A question with no `expected_terms` scores `1.0` (nothing to
  miss, not a failure).
- **`hit` / `rank`**: whether any of `expected_sources` matches a result's `source`, `doc_id`,
  OR `chunk_id` (any one matching counts), and the 1-indexed rank of the first such match.
  Both are `None` (not `False`/`0`) when a question has no `expected_sources` -- "not
  applicable" is tracked separately from "missed".

## Knowledge graphs

Point `search_resource_key` at a `knowledge_graph_search_server` resource to
check a graph instead of a vector index. A graph looks entities up by name, so
each golden item names an `entity` (default: the question text). The eval loads
that entity's relations and matches `expected_terms` against them and their
evidence, so it checks that the graph connects the things it should:

```yaml
golden_set:
  - question: What does a schedule connect to?
    entity: schedule
    expected_terms: [job, cron]
```

An exact name match is used when there is one; otherwise the top `k` matching
entities by mention count. `expected_sources` doesn't apply to graphs.

## Metadata

- `eval_summary` (JSON): `{score, hit_rate, questions, passed, k}` -- `score` is the mean
  per-question score; `hit_rate` is the fraction of hit-applicable questions (those with
  `expected_sources`) that hit; `passed` is the same `score >= min_score` verdict the asset
  check also evaluates.
- `eval_results` (JSON list): `{question, score, hit, rank, matched_terms, missing_terms,
  sources}` per question. `sources` is each top-k result's `source`/`doc_id`/`chunk_id`
  **only** -- passage text never lands in metadata, anywhere, ever.

## The `<asset_name>_quality_check` asset check

Fails when `eval_summary.score` is below `min_score` (enforced even on the very first real
eval -- same precedent `rag_eval`'s own check sets), OR regresses by more than `regression_pct`
(percentage **points** of the 0-1 score -- `regression_pct: 10` means "may not fall more than
0.10 below the prior real eval") against the most recent PRIOR materialization that itself has
`eval_summary` metadata. An ad hoc `{question}` run's materialization has no `eval_summary` at
all, so it's transparently skipped when walking back for "the previous real eval" -- it can
never become a false regression baseline, and the check always passes trivially for the ad hoc
run itself (nothing to evaluate). Only the regression half has nothing to compare against on
the very first real eval, so only that half passes trivially then.

## Run-config override: ad hoc questions

```yaml
# Launchpad / API run config:
ops:
  <asset_name>:
    config:
      question: "What's our refund policy for duplicate charges?"
```

Runs that ONE question through the exact same scoring function (no `expected_terms`/
`expected_sources` -- those only come from `golden_set`) and reports it under
`ad_hoc_question`/`ad_hoc_result` metadata instead of `eval_summary`/`eval_results`. Never
touches `golden_set`, never writes eval history, and (per the asset check's own skip-ad-hoc-runs
behavior above) can never corrupt the regression baseline.

## Dependency

`upstream_asset_key` is declared as a lineage-only `deps` edge (no data passed at runtime) to
the knowledge base's own base asset, so this eval shows up downstream of it in the catalog and
re-evaluates whenever you rebuild the base asset.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name |
| `search_resource_key` | `str` | Dagster resource key of an already-registered KnowledgeSearchResource (knowledge_search_server) or HybridKnowledgeSearchResource (hybrid_knowledge_search_server) to query. A plain resource key, resolved the normal way --… _(full docs in schema.json + component README)_ |
| `upstream_asset_key` | `Union[str, List[str]]` | The knowledge base's own base asset key, declared as a lineage dep (no data passed at runtime) so this eval re-evaluates whenever the base asset is rebuilt/updated. |
| `golden_set` | `List[Dict[str, Any]]` | List of {question: str, expected_terms?: [str], expected_sources?: [str]} dicts. expected_terms are matched case-insensitively as substrings of the top-k results' text; expected_sources are matched against each result's… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags. |
| `kinds` | `List[str]` | — | Asset kinds (defaults to ['rag', 'eval']). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure (opt-in). |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"exponential"` | Backoff strategy: 'linear' or 'exponential'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `knowledge_base` | `str` | — | Optional UI-linking label only -- the knowledge base this evaluates. Not read or validated. |
| `k` | `int` | `5` | Top-k results requested per question. |
| `expected_sources_match_mode` | `str` | `"exact"` | How expected_sources are matched against each result's source/doc_id/chunk_id: 'exact' (default -- equals one of expected_sources exactly) \| 'suffix' (a result's value ENDS WITH an expected value -- e.g. expected_source… _(full docs in schema.json + component README)_ |
| `min_score` | `float` | `0.6` | Absolute minimum mean score across golden_set. Asset check fails below this. |
| `regression_pct` | `float` | `10.0` | Max allowed drop, in percentage POINTS of the 0-1 score (e.g. 10 = may not fall more than 0.10 below the prior real eval), vs the most recent PRIOR materialization that itself has eval_summary metadata -- an ad hoc {ques… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.KnowledgeBaseEvalComponent
attributes:
  asset_name: support_kb_eval
  knowledge_base: support_kb
  search_resource_key: hybrid_knowledge_search
  upstream_asset_key: support_kb
  k: 5
  min_score: 0.6
  regression_pct: 10.0
  golden_set:
    - question: "How do I configure a retry policy?"
      expected_terms: ["retry_policy", "max_retries", "backoff"]
      expected_sources: ["docs/retry-policies"]
    - question: "What is a dynamic partition?"
      expected_terms: ["DynamicPartitionsDefinition", "partition_key"]
```

## Validation notes

Tested with a fake search-resource object exercising both return shapes (`chunks`/`passages`),
including the regression-skips-ad-hoc-runs behavior against a real `DagsterInstance` (not
mocked) via `dg.instance_for_test()`. Not yet validated end-to-end against a real
`KnowledgeSearchResource`/`HybridKnowledgeSearchResource` instance (that integration surface is
already covered by those two components' own test suites).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)
