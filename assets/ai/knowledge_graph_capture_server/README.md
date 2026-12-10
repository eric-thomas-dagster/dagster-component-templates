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
source?)` writes one triple into the live graph:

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
5. Returns `{written, conflict_status, competing_objects, node_count, edge_count}` for the
   just-captured triple, or `{"error": ...}` on failure (never raises -- the MCP tool wrapper
   converts that into a real `ToolError` so an agent loop's failed-call accounting sees it).

## Two real limitations

- **Exact string match only.** There is no `resolve` step at capture time, so entity matching is
  plain string equality on `subject`/`object` -- no alias/case/punctuation merging, no embedding
  similarity. Find the canonical name first via `knowledge_graph_search_server`'s
  `search_entities`, or a capture creates a brand-new node instead of merging into an existing one.
- **No timestamp-based `'current'`/`'superseded'` status.** `detect_conflicts`'s `timestamp_column`
  path needs a per-object historical timestamp, which batch `write_graph` does not persist onto
  edges today (only `mention_count`). A capture therefore only ever produces
  `'sole'`/`'majority'`/`'minority'`, never `'current'`/`'superseded'` -- that distinction is only
  reachable by re-running the batch pipeline with `detect_conflicts(timestamp_column=...)` over a
  dataset that carries per-row timestamps.

## Backends

- **`provider: networkx`** (default): read-modify-write the same JSON file
  `knowledge_graph_builder`'s `write_graph` step writes.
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
| `database` | `str` | `"neo4j"` | neo4j only: database name. |
| `host` | `str` | `"localhost"` | falkordb only: Redis host. |
| `port` | `int` | `6379` | falkordb only: Redis port. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Dict[str, Any]` | — | Extra asset tags, applied to the inspection asset. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_CAPTURE_* env vars). Any mcp_servers-aware component can the… _(full docs in schema.json + component README)_ |
| `provider` | `Literal['networkx', 'neo4j', 'falkordb']` | `"networkx"` | Graph store to write into. 'sql_tables' is not supported -- see module docstring. |
| `path` | `str` | — | networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote). |
| `uri` | `str` | — | neo4j only: bolt/neo4j connection URI. |
| `graph_name` | `str` | `"knowledge_graph"` | neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset. |
| `inspection_asset_name` | `str` | `"knowledge_graph_capture_tools"` | Asset key for the inspection asset reporting this server's configured settings. |

[//]: # (FIELDS:END)
