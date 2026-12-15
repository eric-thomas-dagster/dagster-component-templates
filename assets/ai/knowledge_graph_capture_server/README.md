# KnowledgeGraphCaptureServerComponent

A live, conversational **write** path into the same knowledge graph store `knowledge_graph_builder`
builds in batch. `knowledge_graph_search_server` is the read-side sibling (`search_entities`/
`get_entity`/`get_neighbors`/`find_path`/`top_entities`); this is the write side -- an agent can
append a fact mid-conversation (e.g. "the customer said their region is Austin now") instead of
only through a scheduled/triggered batch run over documents. Same dual-mode shape:

1. An importable `KnowledgeGraphCaptureResource`, registered under `resource_key`.
2. A self-contained stdio MCP server: `python -m
   dagster_community_components.assets.ai.knowledge_graph_capture_server.component`.

`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource so any
`mcp_servers`-aware component can reference this server via `server_resource_key`.

## One tool: `capture_triple`

```yaml
type: dagster_community_components.KnowledgeGraphCaptureServerComponent
attributes:
  resource_key: support_kg_capture
  mcp_server_resource_key: support_kg_capture_mcp
  provider: networkx
  path: /tmp/support_kg.json
  graph_name: support_kg
```

`capture_triple(subject, relation, object, subject_type?, object_type?, confidence?, evidence?,
source?, valid_at?)` writes one triple into the live graph (`valid_at`: optional ISO-8601 string,
when this fact was actually true/relevant -- no AI inference of temporal references from text,
only an explicit caller-supplied value; omits to use this call's own wall-clock time instead):

1. Loads the graph **fresh on every call** -- unlike `knowledge_graph_search_server`'s `networkx`
   mode, which loads once at server start for read performance, a write path can never read a
   stale snapshot. A capture always re-reads the current file/live query before mutating, so
   concurrent captures and an interleaved batch `write_graph` run are never silently clobbered by
   an old in-memory copy.
2. Looks up every existing edge for the same `(subject, relation)` pair.
3. Recomputes `conflict_status` across the WHOLE group -- every existing object plus this
   capture -- using the exact same majority/minority rule as `knowledge_graph_builder`'s
   `detect_conflicts` op: the object with the highest total `mention_count` wins (`'majority'`);
   every other distinct object is `'minority'`; a group with one distinct object is `'sole'`.
   **Rewrites `conflict_status`/`competing_objects` on every edge in the group**, not just the new
   one -- a capture can flip who's majority (2-1 becomes 2-2 becomes 3-2 the other way), and a
   stale `'majority'` left on the wrong edge would be worse than leaving it unlabeled.
4. Persists: increments `mention_count` if the exact `(subject, relation, object)` edge already
   exists, otherwise creates it with `mention_count=1`. Node `mention_count` is likewise
   incremented per capture, not overwritten -- different from `write_graph`'s own batch semantics,
   where a run's node/edge count reflects that run's own row count (a batch run sees its full
   snapshot of triples each time; a capture sees exactly one new mention at a time, so accumulating
   is the only sensible semantics).
5. Returns `{written, conflict_status, timestamp_basis, competing_objects, node_count, edge_count}`
   for the just-captured triple, or `{"error": ...}` on failure (never raises -- the MCP tool
   wrapper converts that into a real `ToolError` so an agent loop's failed-call accounting sees it).

## Two real limitations (updated from an earlier version of this component)

- **Exact string match only, by default.** `subject`/`object` still match an existing node by
  plain string equality unless `embedding_similarity_threshold` is explicitly set (off by
  default, to keep the common case fast and free). When set, a non-exact-matching name is
  compared by embedding similarity (same `embed_provider`/`embed_model`/`embed_api_key_env_var`
  shape, and the same cosine-similarity mechanism, as `knowledge_graph_builder`'s own `resolve`
  op) against existing same-type nodes, bounded by `max_entities_for_embedding_resolve` (falls
  back to exact-match, with a logged warning, past that cap). This re-embeds the candidate pool
  on every qualifying call with no cross-call cache -- a real latency/cost tradeoff for opting
  in, not something to flip on by default against a large graph.
- **`'current'`/`'superseded'` works when a timestamp is actually supplied; mention-count is the
  fallback, not the only path.** `write_graph` and a live capture both persist a per-mention
  `timestamps` array onto every edge. A live capture only ranks by recency when THIS call passes
  an explicit `valid_at` (a bare wall-clock "now" isn't a meaningful recency signal on its own --
  two captures a millisecond apart aren't "one is more current"); when it does, and every
  competing object in the `(subject, relation)` group has a timestamp, the newest wins
  (`'current'`), the rest are `'superseded'`. Otherwise it falls back to
  `'majority'`/`'minority'` by mention count. The response's `timestamp_basis` field
  (`'recency'`, `'mention_count'`, or `'n/a'` for a non-conflicting `'sole'` group) reports which
  rule actually decided it.

## Validating fields against `entity_schema`

```yaml
entity_schema:
  Hypothesis:
    fields:
      confidence_level: {type: enum, values: [low, medium, high]}
      domain: {type: string, required: true}
closed_vocabulary: false
on_invalid_field: drop_field
```

Same declared `{TypeName: {fields: {field: {type, required?, values?}}}}` shape as
`knowledge_graph_builder`'s own `extract.entity_schema`. `capture_triple`'s `subject_fields`/
`object_fields` are validated against it (`string`/`number`/`boolean`/`enum`, with numeric/boolean
strings coerced) when the entity's type matches a declared key; a field not declared for that type
is silently dropped. `on_invalid_field` governs a validation failure: `drop_field` (default, keeps
the capture, drops just the bad field), or `drop_entity`/`fail` (both reject the whole capture --
returns `{"error": ...}`, writes nothing; `drop_entity` has no batch-equivalent meaning here since
a capture is always exactly one triple). `closed_vocabulary` (requires `entity_schema`) rejects a
capture whose `subject_type`/`object_type` isn't a declared key at all.

Validated fields persist onto the node as a `fields` dict -- `provider: networkx` merges per field
key (never clobbers an already-persisted value with this capture's); `neo4j`/`falkordb` use the
same simpler whole-blob "first write wins" rule `write_graph` uses for that path.
`knowledge_graph_search_server`'s `get_entity`/`search_entities` surface `fields` on every entity.

**Two more real, documented limitations:** this component's `entity_schema` is configured
INDEPENDENTLY from `knowledge_graph_builder`'s own `extract.entity_schema` -- there is no shared
source of truth between the batch pipeline and live captures, so keep both in sync by hand if you
want consistent enforcement. And there is no conflict detection for field VALUES the way
`detect_conflicts` handles disagreeing triple objects -- a capture asserting a different value for
an already-persisted field key is silently ignored (first write wins), never flagged.

## Backends

- **`provider: networkx`** (default): read-modify-write the same JSON file
  `knowledge_graph_builder`'s `write_graph` step writes.
- **`provider: postgres`**: the same read-modify-write as networkx, against
  the two tables `knowledge_graph_builder`'s `write_graph` step writes with
  `provider: postgres` (`<table_prefix>_nodes`/`_edges`), using the same
  `url_env_var` (env var holding the Postgres URL, default `DATABASE_URL`),
  `table_prefix` and `graph_name`. Each capture reads, merges and writes in
  one transaction under an advisory lock, so a capture that races a builder
  run or another capture never drops either one's writes.
- **`provider: neo4j`** / **`provider: falkordb`**: a live `MERGE`/`SET` Cypher write per call
  (not read-only, unlike `knowledge_graph_search_server`'s own copy of this same connection
  logic). Neither backend is exercised against a live server in this repo's own test suite (no
  account/service available here) -- reviewed directly against the `neo4j` driver and
  `falkordb-py`'s documented API, same caveat as the builder and search-server components.
- **`provider: sql_tables`** is refused at component-build time -- a live conversational write
  doesn't fit `knowledge_graph_builder`'s warehouse-native SQL execution mode the way batch reads
  do.

## Reading back what you just captured

`knowledge_graph_search_server`'s `get_entity` surfaces `conflict_status`/`competing_objects` on
every relation it returns -- including ones a capture just wrote or rewrote. Point both components
at the same `provider`/`path`/`uri`/`graph_name` so an agent can `capture_triple` in one turn and
`get_entity` in the next to see exactly what it just asserted and whether anything disagrees.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"knowledge_graph_capture"` | Dagster resource key the in-process KnowledgeGraphCaptureResource is registered under. |
| `username_env_var` | `str` | — | neo4j/falkordb: env var holding the username. |
| `password_env_var` | `str` | — | neo4j/falkordb: env var holding the password. |
| `database` | `str` | `"neo4j"` | neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database). |
| `host` | `str` | `"localhost"` | falkordb only: Redis host. |
| `port` | `int` | `6379` | falkordb only: Redis port. |
| `url_env_var` | `str` | — | postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step. |
| `api_key_env_var` | `str` | — | capture_text only: env var holding the model's API key. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Dict[str, Any]` | — | Extra asset tags, applied to the inspection asset. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `table_prefix` | `str` | — | postgres only: the builder's write_graph table_prefix (<table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified). |
| `model` | `str` | — | capture_text only: litellm model string for live extraction. Required to use capture_text. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_CAPTURE_* env vars). Any mcp_servers-aware component can the… _(full docs in schema.json + component README)_ |
| `provider` | `Literal['networkx', 'postgres', 'neo4j', 'falkordb', 'memgr…` | `"networkx"` | Graph store to write into. 'postgres' writes the two tables knowledge_graph_builder's write_graph provider='postgres' uses (<table_prefix>_nodes/_edges), each capture read-modify-written in one locked transaction. 'memgr… _(full docs in schema.json + component README)_ |
| `path` | `str` | — | networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote). |
| `uri` | `str` | — | neo4j only: bolt/neo4j connection URI. |
| `graph_name` | `str` | `"knowledge_graph"` | neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset. |
| `entity_schema` | `Dict[str, Dict[str, Any]]` | — | Declared {TypeName: {fields: {field: {type, required?, values?}}}} schema, same shape as knowledge_graph_builder's extract.entity_schema -- configured INDEPENDENTLY, not shared with the batch pipeline. Validates capture_… _(full docs in schema.json + component README)_ |
| `closed_vocabulary` | `bool` | `false` | Requires entity_schema. Rejects a capture whose subject_type/object_type isn't a declared entity_schema key. |
| `on_invalid_field` | `Literal['drop_field', 'drop_entity', 'fail']` | `"drop_field"` | Governs a subject_fields/object_fields validation failure -- see KnowledgeGraphCaptureResource's own field description. |
| `lenses` | `Dict[str, List[str]]` | — | {lens_name: [entity_schema type keys it includes]}. See KnowledgeGraphCaptureResource's own field description. |
| `entity_types` | `List[str]` | — | capture_text only: closed-vocabulary hint for the extractor. |
| `relation_types` | `List[str]` | — | capture_text only: closed-vocabulary hint for the extractor. |
| `entity_filter` | `Literal['basic', 'none']` | `"basic"` | capture_text only: 'basic' drops noisy entities before writing. |
| `min_entity_chars` | `int` | `3` | capture_text only, entity_filter='basic': minimum entity text length. |
| `min_confidence` | `float` | `0.0` | capture_text only: drops an extracted triple below this confidence by default. |
| `auto_discover` | `bool` | `false` | Runs auto-discovery after every successful capture -- see KnowledgeGraphCaptureResource's own field description. |
| `embedding_similarity_threshold` | `float` | — | Off by default (exact-match-only entity resolution). See KnowledgeGraphCaptureResource's own field description. |
| `max_entities_for_embedding_resolve` | `int` | `500` | embedding_similarity_threshold only: size cap before falling back to exact-match. See KnowledgeGraphCaptureResource's own field description. |
| `embed_provider` | `Literal['sentence_transformers', 'openai', 'cohere', 'litel…` | `"sentence_transformers"` | auto_discover and/or embedding_similarity_threshold: embedding provider, shared by both features. |
| `embed_model` | `str` | — | auto_discover and/or embedding_similarity_threshold: embedding model name. |
| `embed_api_key_env_var` | `str` | — | auto_discover and/or embedding_similarity_threshold: env var holding the embedding provider's API key. |
| `auto_link_min_similarity` | `float` | `0.65` | auto_discover only: minimum cosine similarity to become an embedding-channel candidate. |
| `auto_link_candidate_pool` | `int` | `60` | auto_discover only: max candidates considered from the embedding channel. |
| `auto_link_z_min` | `float` | `1.75` | auto_discover only: per-call z-score admission floor -- see KnowledgeGraphCaptureResource's own field description for why this is a relative z-score, not a calibrated probability. |
| `auto_link_max_links` | `int` | `10` | auto_discover only: hard cap on admitted links per call, best z-score first. |
| `auto_link_suggest_threshold` | `float` | `0.65` | auto_discover only: raw-score floor for a candidate to appear as a suggestion when it didn't clear the z-floor. |
| `inspection_asset_name` | `str` | `"knowledge_graph_capture_tools"` | Asset key for the inspection asset reporting this server's configured settings. |

[//]: # (FIELDS:END)
