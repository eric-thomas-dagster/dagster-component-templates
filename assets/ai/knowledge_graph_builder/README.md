# KnowledgeGraphBuilderComponent

Chunk raw text, extract `(subject, relation, object)` triples, resolve entity
aliases, and write the result into a real graph store (a local networkx
file, Neo4j, or FalkorDB). Same "pipeline component" shape as
`context_engineering_pipeline`: one YAML, a `steps:` list, each step's
output is a DataFrame the next step reads.

## Use Cases

- Build a queryable entity/relationship graph out of support tickets,
  contracts, meeting notes, or any other unstructured text corpus.
- Pair with `knowledge_graph_search_server` to let an agent search the
  resulting graph (`search_entities`, `get_entity`, `get_neighbors`,
  `find_path`, `top_entities`).
- Incrementally rebuild as new documents arrive without re-paying an LLM
  call for chunks that haven't changed (`extract`'s `reuse_from`).
- Pair with `context_engineering_pipeline` and `hybrid_knowledge_search_server`
  for combined vector + graph retrieval over the same corpus, joined by
  `chunk_id` (see "Shared chunk-id contract" below).

## Shared chunk-id contract

`chunk`'s algorithm, default id scheme (`{chunk_id_prefix}{source_id}_{index}`),
and `content_hash` formula (sha256 of the chunk text) are copied verbatim
from `context_engineering_pipeline`'s own `chunk` op. Given the **same**
source text and the **same** `chunk_size`/`chunk_overlap`/
`preserve_sentences`/`chunk_id_prefix`, both pipelines produce
byte-identical `chunk_id` and `content_hash` values for the same chunk --
a vector knowledge base (`context_engineering_pipeline`) and this
knowledge graph can be joined by `chunk_id`, which is exactly what
`hybrid_knowledge_search_server` does.

To chunk the corpus only **once** and feed both pipelines from it:

1. Run `context_engineering_pipeline` with `per_step_ops: true` so its
   chunk step is its own queryable asset (`<asset_name>_<chunk step id>`).
2. Point this component's `upstream_asset_key` at that per-step chunk
   asset, and start `steps:` with `op: extract` instead of `op: chunk` --
   the first step may be either. When it's `extract`, upstream must
   already have a `chunk_id` column (a clear error names what's missing
   otherwise); `id_column` must still be present for source provenance.

```yaml
# context_engineering_pipeline: chunk once, also embed + index
type: dagster_community_components.ContextEngineeringPipelineComponent
attributes:
  asset_name: support_kb
  upstream_asset_key: raw_support_tickets
  id_column: ticket_id
  text_column: body
  per_step_ops: true
  steps:
    - {id: chunks, op: chunk, chunk_size: 500, chunk_overlap: 50}
    - {id: embedded, op: embed, provider: sentence_transformers}
    - {id: indexed, op: write_vector_store, provider: chromadb, collection_name: support_kb}
---
# knowledge_graph_builder: reuses the SAME chunks (support_kb_chunks), no re-chunking
type: dagster_community_components.KnowledgeGraphBuilderComponent
attributes:
  asset_name: support_kg
  upstream_asset_key: support_kb_chunks
  id_column: ticket_id
  text_column: body   # unused when the first step is extract; id_column is still required
  steps:
    - {id: triples, op: extract, method: llm, model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
    - {id: resolved, op: resolve, min_mentions: 2}
    - {id: graph, op: write_graph, provider: networkx, path: /tmp/support_kg.json}
```

## Receipts / quarantine (`quarantine_source`)

Two direct questions, answered rather than left open:

- **Does a chunk excluded or flagged by receipts also get dropped from the graph build?**
  Yes, when `quarantine_source` is set -- not automatically, since this component has no other
  connection to the receipts system (no `receipts_db_path`, no threshold of its own). Point it
  at the SAME chromadb collection or pgvector table a `context_engineering_pipeline` `receipts:` quarantine
  policy writes `feedback_quarantined=true` into (chunk ids must match -- see "Shared chunk-id
  contract" above), and any chunk already flagged there is dropped before extraction spends
  any work on it -- at whichever point a `chunk_id` column first exists (a pre-chunked
  upstream, or right after this component's own `chunk` step). `provider: chromadb` (default,
  with `connection_string`) and `provider: pgvector` (with `api_key_env_var` naming the env var
  that holds the Postgres URL, default `DATABASE_URL`) are supported, the same scope as
  `hybrid_knowledge_search_server`'s point lookup; any other provider logs a warning and filters nothing.
- **Does `hybrid_knowledge_search_server` honor `feedback_quarantined` for graph-expanded
  results too, not just vector hits?** Yes, as of this same change -- see that component's own
  README ("Closed-loop receipts").

Added to the `attributes:` of the knowledge_graph_builder YAML above:

```yaml
  quarantine_source:
    connection_string: ./chroma_db
    collection_name: support_kb
```

## Op coverage

- **`chunk`**: fixed-size chunking with sentence-boundary snapping and
  configurable overlap -- same output contract as
  `context_engineering_pipeline`'s own `chunk` op (`chunk_id`,
  `chunk_index`, `total_chunks`, `chunk_text`, `content_hash`, plus
  `id_column`/`metadata_columns` carried through).
- **`extract`**: `method: llm` (any litellm model; `entity_types`/
  `relation_types` act as a closed-vocabulary hint; `min_confidence` filters
  on the model's own reported confidence) or `method: spacy` (free, local,
  dependency-parse-based subject-verb-object extraction over named
  entities -- no API key, modest precision, reports no calibrated
  confidence so `min_confidence` is ignored). Each output row is ONE triple.
  `entity_filter: basic` (default) drops noise before it ever reaches
  `resolve`/`write_graph`: entities that are pronouns/determiners/stop
  words (e.g. "you", "that", "it"), shorter than `min_entity_chars`
  (default 3), or with no alphabetic character at all (catches a
  zero-width space and other invisible/punctuation-only text); for
  `method: spacy` specifically, an entity is additionally kept only if its
  head token's part of speech is in `entity_pos` (default `[PROPN, NOUN]`
  -- this is what excludes pronoun/determiner subjects and objects).
  `entity_filter: none` restores the old unfiltered behavior. `resolve`'s
  `min_mentions` is always applied to the already-filtered triples, since
  `resolve` reads `extract`'s output as its input step. The run's
  `extraction_settings` metadata reports `entity_filter`,
  `lemmatize_entities`, `entities_filtered`, `triples_filtered`, and
  `relations_filtered`.

  `method: spacy`-specific refinements on top of `entity_filter`:
  - `lemmatize_entities` (default true): a plain, non-NER-recognized NOUN
    entity is normalized to its lemma + casefolded ("assets" -> "asset",
    "libraries" -> "library") before `resolve` ever sees it, so morphological
    variants merge as the SAME node instead of three similar-looking ones. A
    named-entity span and any PROPN head are never lemmatized (a proper
    noun's lemma is usually identical or a wrong guess). The original
    surface form is kept and surfaces later as a node alias -- see
    `resolve`/`write_graph` below.
  - Relation words: the verb's lemma is used only when it's a real word
    (checked against the model's own vocabulary); a lemmatizer artifact
    ("dependencie", "instal", "partition" clipped from a bare verb form)
    falls back to the verb's own surface form instead of dropping the
    triple. A verb's phrasal particle or preposition child is appended to
    the relation ("depend" + "on" -> "depend on", "install" + "with" ->
    "install with"). A relation is only dropped (and counted in
    `relations_filtered`) when it has no alphabetic character at all.
  - Entity typing: when spaCy's NER recognized a span, its own label is
    used (e.g. `ORG`, `PERSON`) -- unchanged. Otherwise the head token's
    POS is looked up in `entity_type_map` (default `{PROPN: product, NOUN:
    concept}`, configurable) so every node gets a real `type` instead of
    being left untyped -- a graph UI otherwise has no colors to group by,
    and `extract.entity_types` (an LLM-prompt hint) does nothing on this
    path since there's no LLM involved.

  **`entity_schema`** (`method: llm` only -- spaCy can't produce typed field
  values, only entity/relation labels; raises if combined with
  `method: spacy`): a declared `{TypeName: {fields: {field_name: {type,
  required?, values?}}}}` schema, e.g.:

  ```yaml
  entity_schema:
    Hypothesis:
      fields:
        confidence_level: {type: enum, values: [low, medium, high]}
        domain: {type: string, required: true}
    Evidence:
      fields:
        source_url: {type: string}
        strength: {type: number}
  ```

  When set, the LLM is additionally asked to return `subject_fields`/
  `object_fields` for any entity whose type matches a declared key (`{}` or
  omitted for every other type). Each returned field is validated against
  its declared `type` (`string`/`number`/`boolean`/`enum` -- a numeric or
  boolean string is coerced, e.g. `"7.5"` -> `7.5`, `"true"` -> `True`) and
  a field present but NOT declared for that type is silently dropped -- the
  schema is authoritative for what's persisted, not a permissive
  passthrough. `on_invalid_field` governs a validation failure:
  `drop_field` (default, keeps the triple, drops just the bad field),
  `drop_entity` (drops the whole triple), or `fail` (raises immediately,
  naming the violation). `closed_vocabulary` (requires `entity_schema`):
  drops any triple whose `subject_type` or `object_type` isn't a declared
  key at all, counted in `extraction_settings.schema_violations` alongside
  every other schema violation.

  **Two real, acknowledged limitations:** unlike `detect_conflicts` for
  triple objects, there is no conflict detection for field VALUES -- when
  `resolve` merges two mentions of the same entity with different values
  for the same field, the first one seen silently wins. And
  `knowledge_graph_capture_server` (the conversational-capture sibling)
  configures its own, independent `entity_schema` -- the two components
  don't share a source of truth, so keep them in sync by hand if you want
  consistent enforcement across both the batch pipeline and live captures.
- **`resolve`**: always merges exact case/punctuation-normalized aliases
  within the same entity type (plus, when `extract.lemmatize_entities`
  normalized an entity, its morphological variants -- see above); optionally
  also merges near-duplicate names above `embedding_similarity_threshold`
  (cosine similarity of name embeddings), optionally confirmed per candidate
  pair by an LLM (`llm_adjudication: true`). `min_mentions` drops entities
  (and every triple referencing them) seen fewer times than that across the
  run. Every surface form a merged entity ever appeared as (case variants,
  pre-lemmatization forms) is carried forward and written onto the final
  graph node's `aliases` attribute by `write_graph` -- so a merge can always
  be inspected after the fact, not just inferred from the fact that fewer
  nodes exist than expected. `review_margin` + `review_output_path` log
  uncertain-band candidate pairs for human calibration review -- see
  "Calibrating the embedding-similarity threshold" below. Also merges any
  `subject_fields`/`object_fields` from `extract`'s `entity_schema` across
  aliased mentions (first-non-null value per field key wins -- NOT a
  conflict-detection system for field values the way `detect_conflicts`
  handles disagreeing triple objects).
- **`detect_conflicts`** (optional, between `resolve` and `write_graph`):
  groups triples by `(subject, relation)` and flags any group asserting
  more than one distinct `object` -- two sources disagreeing about the
  same fact -- instead of silently writing whichever triple happened to be
  extracted. `write_graph` already keys edges on the full `(subject,
  relation, object)`, so disagreeing triples already coexist as separate
  edges today; this op is what tells a consumer they disagree.
  `timestamp_column` (optional): the object with the latest value wins
  (`conflict_status: current`), the rest are `superseded`. Without it, the
  most-mentioned object wins (`majority`/`minority`). A group with one
  object is `sole`. `min_support` (default 1) ignores a competing object
  with too few mentions to count as a real conflict. `on_conflict:
  annotate` (default, keeps every row, adds `conflict_group_id`/
  `conflict_status`/`competing_objects` columns) or `drop_minority` (keeps
  only the winning row per group). `write_graph` persists these three
  columns onto the edge itself when the step ran, and reports
  `conflict_groups_count`/`conflicting_edges_count` in its materialization
  metadata; `knowledge_graph_search_server`'s `get_entity` surfaces them on
  every relation it returns.
- **`write_graph`**: `provider: networkx` (a JSON file), `postgres` (two
  plain Postgres tables -- see "Graph store notes" below), `neo4j`,
  `falkordb`, `memgraph`, `arcadedb`, or `rdflib` (RDF/Turtle,
  write-only). `memgraph` and `arcadedb` are NOT separate
  drivers -- both speak the Bolt protocol and plain openCypher through the
  exact same `neo4j` Python package `provider: neo4j` already uses, and
  reuse that code path unchanged. Confirmed LIVE this session against real
  `memgraph/memgraph` and `arcadedata/arcadedb` Docker images -- every
  Cypher shape this component emits (MERGE/MATCH/OPTIONAL MATCH, inline
  relationship property filters, ON CREATE/ON MATCH SET, list- and
  JSON-string-valued properties, conflict_status/competing_objects/fields/
  timestamps all included) round-tripped correctly against both, with zero
  code changes needed beyond the provider dispatch itself. One real
  difference confirmed live: Memgraph is single-database and REJECTS a
  named `database` argument entirely (`leave `database` unset); ArcadeDB
  does NOT auto-provision a default database the way Neo4j does -- create
  one first (e.g. `POST /api/v1/server` with `{"command": "create database
  <name>"}` against its HTTP API) and name it in `database`. `sync_mode`:
  `upsert` (default), `replace_sources` (also removes triples whose source
  rows are in this run but that this run no longer produces), or
  `replace_all` (the graph becomes exactly this run's triples; refused
  when partitioned). `preview_max_nodes` (default 60) bounds the
  `graph_preview` run-metadata field below. Also persists any
  `entity_schema` fields onto each node as a `fields` dict --
  `provider: networkx`/`postgres` merge per field key (never overwrite an
  already-persisted field with a missing one); `neo4j`/`falkordb`/
  `memgraph`/`arcadedb` use a simpler whole-blob "first write wins" rule.
  `entities_with_fields_count` is reported in materialization
  metadata, and `knowledge_graph_search_server`'s `get_entity`/
  `search_entities` surface `fields` on every entity. `timestamp_column`
  (optional, same column a prior `detect_conflicts` step may already use):
  read per mention and persisted onto every edge's new `timestamps` array
  (its "valid_at"); when unset, every mention still gets a timestamp --
  this write's own wall-clock time (its "created_at"). This is what lets a
  later `detect_conflicts` run, or a live `knowledge_graph_capture_server`
  call given an explicit `valid_at`, tell `'current'` from `'superseded'`
  instead of only `'majority'`/`'minority'`.
- **`provider: rdflib`** (quick, write-only addition -- `pip install rdflib`):
  real RDF (Turtle) at `path` instead of a property graph. `extract`'s native
  triples are already RDF-shaped (subject, relation, object); this provider
  mints a URI per entity/relation under `rdf_namespace` (default
  `http://dagster-community-components/kg/`), percent-encoded so two
  different names can't collide into the same slug, with the original name
  kept as an `rdfs:label`. Provenance (mention_count, confidence, evidence,
  and -- when present -- conflict_status/competing_objects/fields) is
  attached to a **reified `rdf:Statement`** per edge, not to the subject or
  object directly, using the real RDF reification vocabulary
  (`rdf:subject`/`rdf:predicate`/`rdf:object`) rather than a bespoke one --
  the same "a claim about a thing is not the thing" distinction
  `conflict_status` already embodies. Only `sync_mode: upsert` (default) and
  `replace_all` are supported -- `replace_sources`/`prune_missing_sources`
  raise clearly, since they'd need per-edge source-set lookups at read time.
  **No read/query support ships with this**: no SPARQL provider on
  `knowledge_graph_search_server`, no `reuse_from` support for incremental
  extraction -- read the output with `rdflib` or a SPARQL tool directly
  against the file.

Every edge carries real provenance: `source_ids`, `chunk_ids` +
`content_hashes` (parallel arrays, one entry per supporting chunk), and a
verbatim `evidences` snippet per chunk.

## Incremental extraction

`extract`'s `reuse_from: {provider: networkx, path: ...}` (same connection
shape as `write_graph`) looks up chunks whose `chunk_id` + `content_hash`
already have provenance recorded in that graph store and reuses their
previously-extracted triples instead of calling the LLM/spaCy again -- only
new or changed chunks are (re-)extracted.

`reuse_from` only knows about chunks that produced at least one triple, since
it reads the written graph. Add `extract`'s `checkpoint` to also remember
chunks that came back empty, and to make a long extraction resumable:

```yaml
- id: extract
  op: extract
  method: llm
  model: gpt-5.4-mini
  checkpoint:
    provider: postgres            # or sqlite, with path: /tmp/kg_ckpt.db
    url_env_var: GRAPH_DB_URL
    table: public.my_kg_extract_checkpoint
    flush_every: 100              # rows per write (default 100)
```

Each chunk's raw model output (an empty list included) is written in batches
while the run goes, keyed by `chunk_id`, `content_hash` and a fingerprint of
the extraction settings (model, entity/relation types, `entity_schema`). A
retried or failed run picks up where it stopped. Changing a chunk or the prompt
settings re-extracts it. Filters such as `min_confidence` are applied again on
reuse, so changing one doesn't cost a re-extraction.

## Coverage check

Every run records `chunk_yield` (the share of chunks that produced at least one
relation), `chunks_with_relations` and `chunks_total` as metadata. A graph can
"succeed" while the model returned nothing for most chunks; `coverage_check`
turns that into a failing asset check:

```yaml
coverage_check:
  min_chunk_yield: 0.4   # fail if fewer than 40% of chunks produced a relation
  min_edges: 1000
  severity: warn         # error (default) | warn
  blocking: false        # true stops downstream assets on failure
```

## Progress

LLM extraction logs a line about every 30 seconds or every 250 chunks
(`progress_log_seconds` / `progress_log_every` on the `extract` step):

```
extract (llm): 1,250/4,845 chunks (26%), 0 failed, 9.6/s, about 6m 14s left
```

## Output

`output_mode: dataframe` (default) saves the final step's triples DataFrame as
the asset's value. When the graph lives in a store and nothing downstream loads
the value, `output_mode: metadata_only` records node/edge counts and samples as
metadata and saves no value, which skips a large IO-manager write at the end of
a long run.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name |
| `id_column` | `Union[str, int]` | Column uniquely identifying each source row -- threaded through to every triple as provenance. |
| `text_column` | `Union[str, int]` | Column containing the raw text to chunk. |
| `steps` | `List[Dict[str, Any]]` | Ordered list of {id, op, ...op-specific fields} dicts. Each step's `source:` names a prior step's id to read from; defaults to the immediately preceding step. The first step must be op='chunk'. Valid ops: 'chunk', 'extra… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name |
| `description` | `str` | — | Asset description shown in the Dagster catalog. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['ai', 'knowledge-graph'] if unset. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily'/'weekly'/'monthly'/'hourly'/'cron'/'static'/'multi'/'dynamic'/None. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition_type='cron' keys. |
| `partition_end_offset` | `int` | `0` | 0 (default) excludes the current, in-progress time window; 1 includes it. |
| `partition_timezone` | `str` | — | IANA timezone for time-based partitions (defaults to UTC). |
| `partition_start` | `str` | — | Partition start date (ISO). Required for time-based types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static/multi partitioning. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. Overrides the flat partition fields. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `output_mode` | `Literal['dataframe', 'metadata_only']` | `"dataframe"` | 'dataframe' (default): the asset's value is the final step's triples DataFrame, saved by the IO manager. 'metadata_only': record node/edge counts and samples as metadata and save no value -- use it when the graph lives i… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame of raw text rows. Mutually exclusive with `source` -- set exactly one. |
| `source` | `Dict[str, Any]` | — | Pull raw text rows directly via SQL instead of from an upstream asset: {kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. Mutually exclusive with `upstream_asse… _(full docs in schema.json + component README)_ |
| `metadata_columns` | `List[str]` | — | Additional source columns carried forward onto every chunk row. |
| `max_source_rows` | `int` | — | Safety cap on source rows processed per materialize. Pair with partitioning to bound each run to a slice of a large corpus. |
| `quarantine_source` | `Dict[str, Any]` | — | Point this at the SAME chromadb collection or pgvector table a context_engineering_pipeline receipts: quarantine policy writes feedback_quarantined=true into (chunk ids must match -- see this file's module docstring on b… _(full docs in schema.json + component README)_ |
| `graph_resource_key` | `str` | — | Name (resource_key) of the graph database connection to write to, set up once in this project: Neo4j (also for Memgraph and ArcadeDB), FalkorDB or Postgres. It is used instead of the address and login in the write_graph… _(full docs in schema.json + component README)_ |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used to extract relations and to judge which names mean the same. Its key and address are used instead of api_key_env_var. |
| `embedding_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used to compare names, when the resolve step has an embed_provider that needs a login. Its key and address are used instead of embed_api_key_env_var. |
| `execution_mode` | `str` | `"python"` | 'python' (default): extract/resolve run in-process (litellm or spaCy), write_graph stores into networkx/postgres/neo4j/falkordb/memgraph/arcadedb/rdflib. 'sql': extract runs as a warehouse-native LLM completion (SNOWFLAK… _(full docs in schema.json + component README)_ |
| `sql_dialect` | `str` | — | Required when execution_mode='sql'. Same 3 dialects as context_engineering_pipeline's own execution_mode='sql': 'snowflake_cortex', 'bigquery', 'databricks'. |
| `coverage_check` | `Dict[str, Any]` | — | Adds a `graph_coverage` asset check that fails when the graph comes out thin -- e.g. the model returned no relations for most chunks. Keys (all optional): min_chunk_yield (share of chunks that produced at least one relat… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. |

[//]: # (FIELDS:END)

## Example YAML

```yaml
type: dagster_community_components.KnowledgeGraphBuilderComponent
attributes:
  asset_name: support_kg
  upstream_asset_key: raw_support_documents
  id_column: doc_id
  text_column: body
  steps:
    - id: chunks
      op: chunk
      chunk_size: 1500
      chunk_overlap: 150
    - id: triples
      op: extract
      method: llm
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
      entity_types: [person, organization, product, issue]
    - id: resolved
      op: resolve
      min_mentions: 2
    - id: graph
      op: write_graph
      provider: networkx
      path: /tmp/support_kg.json
      sync_mode: replace_sources
  group_name: knowledge_graph
```

### Free/local extraction (spaCy, no API key)

```yaml
steps:
  - {id: chunks, op: chunk}
  - {id: triples, op: extract, method: spacy, spacy_model: en_core_web_sm}
  - {id: resolved, op: resolve}
  - {id: graph, op: write_graph, provider: networkx, path: /tmp/kg.json}
```

### Incremental rebuild

```yaml
steps:
  - {id: chunks, op: chunk}
  - id: triples
    op: extract
    method: llm
    model: gpt-5.4-mini
    api_key_env_var: OPENAI_API_KEY
    reuse_from: {provider: networkx, path: /tmp/support_kg.json}
  - {id: resolved, op: resolve, min_mentions: 2}
  - {id: graph, op: write_graph, provider: networkx, path: /tmp/support_kg.json, sync_mode: replace_sources}
```

## Entity resolution details

`resolve`'s alias merge always runs: names are lowercased, stripped of
punctuation, and whitespace-collapsed before grouping, within the same
entity type (untyped entities form their own bucket). The embedding-based
merge is bounded by `max_entities_for_embedding_resolve` (default 500,
since it compares every pair of unique names within a type bucket) and
skipped with a warning above that, rather than silently running an
unbounded O(n²) comparison.

## Calibrating the embedding-similarity threshold

A naive `embedding_similarity_threshold` cutoff has the same failure mode as
any embedding-similarity-based auto-link/dedup feature: false negatives
(truly-the-same entities whose names don't embed as similar -- "Int'l
Business Machines" vs "IBM") and false positives (superficially-similar but
genuinely different entities that do -- "Acme Corp" vs "Acme Capital").
There's no way to know how well-calibrated a given threshold actually is
without labeled human judgment, and reviewing every pair is wasteful -- only
the pairs near the cutoff are actually ambiguous.

Set `review_margin` (requires `embedding_similarity_threshold`) and
`review_output_path` on a `resolve` step to sample exactly that uncertain
band: every candidate pair whose cosine score falls within
`[embedding_similarity_threshold - review_margin, embedding_similarity_threshold
+ review_margin]` is appended to `review_output_path` as one JSON line --
**regardless of whether it ended up merged or not**, so the log captures
near-misses on both sides of the cutoff, not just the pairs that happened to
pass. Each record: `name_a`, `name_b`, `entity_type`, `cosine_score`,
`merged` (bool), `llm_adjudication_result` (bool or null), `run_id`,
`timestamp`. No `label` field is written -- that's for a human to fill in on
a copy of the file, one of `"belongs"` / `"doesnt"` / `"cant_tell"`.

```yaml
- id: resolved
  op: resolve
  embedding_similarity_threshold: 0.85
  review_margin: 0.05
  review_output_path: /tmp/support_kg_review.jsonl
```

Once a human has labeled a copy of that file, point the sibling
[`embedding_merge_calibration_check`](../embedding_merge_calibration_check)
component at it to get precision/recall/F1 at the threshold actually used,
plus a threshold-sweep recommendation for retuning
`embedding_similarity_threshold`.

## Graph store notes

- **networkx**: persisted as node-link JSON (`nx.node_link_data`/
  `node_link_graph`), not GraphML -- GraphML's string-only attributes can't
  round-trip the list-valued provenance fields without lossy flattening.
- **postgres**: two plain tables in any Postgres (Neon, Supabase, RDS, Cloud
  SQL, self-hosted), so the graph can live in the same database as a
  pgvector knowledge base, with no graph extension to install:
  - `<table_prefix>_nodes (graph, name, type, attrs JSONB, position)`, primary key
    `(graph, name)`
  - `<table_prefix>_edges (id, graph, source, target, relation, attrs JSONB)`

  `attrs` carries every other node/edge property exactly as the networkx
  store keeps it (aliases, mention_count, fields; confidence, chunk_ids,
  source_ids, content_hashes, evidences, timestamps, conflict columns), so
  the merge rules, `sync_mode`s, `prune_missing_sources` and `reuse_from`
  all behave exactly as for networkx. `graph` is the step's `graph_name`, so
  several graphs can share one pair of tables. Settings on the
  `write_graph` step (and on `reuse_from`):
  - `url_env_var`: the env var holding the Postgres URL (default
    `DATABASE_URL`). Put the URL itself in the environment, never in YAML.
  - `table_prefix`: default `knowledge_graph`; may be schema-qualified
    (`kg.support`). The tables are created on the first write.

  Each write reads the graph, merges, and writes it back in one
  transaction under an advisory lock keyed on the tables and graph name, so
  concurrent writers (partitioned runs, a live
  `knowledge_graph_capture_server`) wait for each other instead of losing
  updates. A write rewrites that graph's rows, so it suits graphs up to the
  low millions of edges; past that, use neo4j/memgraph.

  ```yaml
  - {id: graph, op: write_graph, provider: postgres, url_env_var: DATABASE_URL, table_prefix: support_kg}
  ```

  `knowledge_graph_search_server`, `knowledge_graph_capture_server` and
  `hybrid_knowledge_search_server` read and write the same tables with
  `provider: postgres` and the same two settings.
- **neo4j** / **falkordb**: every node/edge is tagged with a `graph`
  property (the step's `graph_name`) so multiple knowledge graphs can share
  one database/instance without colliding. `sync_mode` is implemented as
  Cypher `MERGE`/`DELETE` statements scoped to that tag -- not exercised
  against a live server in this repo's own test suite (no account/service
  available here); reviewed directly against the `neo4j` Python driver and
  `falkordb-py`'s documented `select_graph`/`query` API.

## In-warehouse execution (`execution_mode: sql`)

Same 3 dialects as `context_engineering_pipeline`'s own `execution_mode='sql'`:
`snowflake_cortex`, `bigquery`, `databricks`. Extraction runs as a warehouse-native
LLM completion (`SNOWFLAKE.CORTEX.COMPLETE` / `ai_query` / `ML.GENERATE_TEXT`) over
a `source:` SQL query that must already be chunk-shaped (`id_column`, `chunk_id`,
`content_hash`, `text_column`) -- e.g. `context_engineering_pipeline`'s own
`per_step_ops` chunk table (see the shared chunk-id contract above). `steps:` has
either two entries, `extract` + `write_graph`, or three, `extract` + `detect_conflicts`
+ `write_graph` -- `method` is always `llm` for extract (`spacy` is a local Python
library, not available server-side). `write_graph` (`provider: sql_tables`) writes
two real warehouse tables, `<output_table>_nodes` (id, name, type, mentions,
`fields`) and `<output_table>_edges` (source, target, relation, chunk_ids,
evidence, confidence, mention_count, `conflict_group_id`, `conflict_status`,
`competing_objects`) -- `chunk_ids` keeps the join to the vector table alive. An
existing table from before these last two columns existed is migrated in place
(`ALTER TABLE ... ADD COLUMN`, checked via real `INFORMATION_SCHEMA` introspection
first, not a dialect's own `ADD COLUMN IF NOT EXISTS` -- support for that varies
enough across these 3 dialects, especially Databricks' older `ADD COLUMNS`, that
checking first is the only confirmed-safe approach). There is no `chunk` or
`resolve` op in SQL mode: chunking is assumed already done upstream, and
alias-merging (python mode's optional embedding-similarity/LLM-adjudication
`resolve` step) isn't available -- node identity is the exact subject/object
string, same as running `write_graph` directly without a prior `resolve` step.
`sync_mode`: `upsert` (default, MERGE semantics -- a matched triple's provenance
is REPLACED with this run's aggregate, not accumulated with history, same as
python mode's own upsert) or `replace_all` (refused when partitioned).
`replace_sources` isn't supported in SQL mode (the schema keeps only an aggregate
`chunk_ids` array per edge, not a per-source_id breakdown) -- use
`execution_mode='python'` for that.

**`detect_conflicts` in SQL mode** -- same decision rule as python mode (see "Op
coverage" above): `timestamp_column` (optional, a column from `source.sql`
carried through extraction) marks the newest object per `(subject, relation)`
group `current` and the rest `superseded`; without it the most-mentioned object
is `majority`, the rest `minority`. Computed with real window functions
(`ROW_NUMBER() OVER (PARTITION BY ...)`), not application code, so it scales with
the warehouse rather than pulling rows back to Python. `min_support` works the
same as python mode. `on_conflict`/`drop_minority` isn't a SQL-mode concept --
every distinct `(subject, relation, object)` is always its own row in the edges
table regardless (nothing to "drop").

**`entity_schema` in SQL mode** -- same declared, typed, per-entity-type fields
as python mode, validated with per-dialect `CASE`/`JSON` expressions generated
from your `entity_schema` config (known at component-config time, not SQL
runtime) rather than a Python validator function. `closed_vocabulary` is a plain
`WHERE subject_type IN (...) AND object_type IN (...)` filter. `on_invalid_field`:
`drop_field` (default) and `drop_entity` are both fully supported in SQL;
`fail` cannot raise mid-query the way python mode's per-row `try`/`except` can --
there is no SQL runtime exception for "this one value failed validation" --
so it silently degrades to `drop_field` behavior, with a one-time warning logged
when the run starts. One honest cross-dialect difference in the persisted
`fields`/`competing_objects` JSON: Snowflake's `OBJECT_CONSTRUCT` and Databricks'
`map_filter`+`to_json` both omit an invalid/missing field's key outright;
BigQuery's `STRUCT`-based `TO_JSON_STRING` has no built-in "drop this key"
primitive, so an invalid/missing field surfaces there as an explicit `null`
value instead of a missing key -- a parsing client should treat the two the
same way.

```yaml
type: dagster_community_components.KnowledgeGraphBuilderComponent
attributes:
  asset_name: support_kg
  id_column: doc_id
  text_column: chunk_text
  execution_mode: sql
  sql_dialect: snowflake_cortex
  source:
    kind: warehouse_query
    resource_key: snowflake
    sql: "SELECT doc_id, chunk_id, content_hash, chunk_text FROM support_kb_chunks"
  steps:
    - id: triples
      op: extract
      model: llama3.1-70b
      entity_types: [PERSON, ORG]
    - id: graph
      op: write_graph
      provider: sql_tables
      output_table: support_kg
      sync_mode: upsert
```

Partitioning works the same way as `context_engineering_pipeline`'s own SQL
mode: `source.sql` can use `{partition_key}`/`{partition_start}`/
`{partition_end}` placeholders so each run only reads (and re-extracts) its own
slice of chunks; the `_nodes`/`_edges` tables themselves are NOT partition-
scoped -- they're a single, ever-growing graph merged across every run/
partition (an entity can be mentioned by chunks from many different partitions).

Every generated SQL statement -- including `detect_conflicts`'s window-function
query and `entity_schema`'s field-validation expressions -- is checked for real
syntactic validity with `sqlglot.parse(sql, read=<dialect>)` in this component's
own tests; BigQuery's `ML.GENERATE_TEXT` table-function call has no sqlglot
support as of sqlglot 28.0.0 (confirmed directly, same gap
`context_engineering_pipeline`'s own tests document) so that one fragment is
checked structurally against BigQuery's documented syntax instead. The
`write_graph` MERGE/aggregation logic, `detect_conflicts`'s ranking (including
the `timestamp_column` path), `entity_schema`'s `closed_vocabulary`/
`drop_entity` filtering, and the `ALTER TABLE` migration path are all executed
for real against DuckDB as a stand-in (not one of the 3 supported warehouses,
but close enough to exercise the real control flow).

## Run metadata

The final asset's materialization metadata reports: `node_count`,
`edge_count`, `chunk_count` (distinct chunk_ids written this run),
`entities_linked_to_chunks`, `top_entities` (top 20 by degree/mention_count),
`sample_triples` (first 10), `extraction_settings` (method/model/
entity_types/relation_types), and `graph_location` (the file path or
`provider:graph_name`).

Since Dagster+ can't read the graph store directly, the asset also reports a
bounded `graph_preview` (JSON `{nodes: [{id, name, type, mentions}], edges:
[{source, target, relation, weight}]}`) so the graph's shape is viewable from
the run itself: the top `preview_max_nodes` nodes by degree (default 60, set
via `preview_max_nodes` on the `write_graph` step) and only the edges among
those nodes. `preview_truncated` is `true` whenever the real graph has more
nodes than fit in the preview.

## Inputs and Outputs

| | Type | Description |
|-|------|-------------|
| Input | `pd.DataFrame` (or SQL `source`) | Raw text rows: `id_column`, `text_column`, optional `metadata_columns` -- or a pre-chunked DataFrame (`chunk_id` + `id_column`) when the first step is `extract` |
| Output | `pd.DataFrame` | The final step's triples, for lineage/debugging -- the real graph lives in the configured store |
