# KnowledgeGraphSearchServerComponent

Lets an agent search a knowledge graph built by `KnowledgeGraphBuilderComponent`,
via `search_entities`/`get_entity`/`get_neighbors`/`find_path`/`top_entities`
tools returning plain JSON. Same dual-mode shape as `knowledge_search_server`:

1. An importable `KnowledgeGraphSearchResource`, registered under `resource_key`.
2. A self-contained stdio MCP server: `python -m
   dagster_community_components.assets.ai.knowledge_graph_search_server.component`.

`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped
resource so any `mcp_servers`-aware component (`mcp_tool_call`,
`mcp_tool_picker`, the agent components, `agentic_pipeline`) can reference
this server via `server_resource_key` instead of hand-writing an inline
command+env entry.

## Backends

- **`provider: networkx`** (default): loads the graph file **once, at
  server start**, into memory. There is no live-reload -- restart the
  server after the builder rewrites the graph file to pick up the change.
- **`provider: postgres`**: reads the two tables `knowledge_graph_builder`'s
  `write_graph` step writes with `provider: postgres`
  (`<table_prefix>_nodes`/`_edges`), using the same `url_env_var` (env var
  holding the Postgres URL, default `DATABASE_URL`), `table_prefix` and
  `graph_name`. The graph is loaded into memory like networkx, so every
  tool behaves the same, and is re-read once it's older than
  `postgres_refresh_seconds` (default 60; 0 re-reads on every call), so a
  rebuilt graph shows up without a restart.
- **`provider: neo4j`** / **`provider: falkordb`**: issues a live,
  read-only query per tool call instead (no preload). neo4j queries run
  under `session(default_access_mode="READ")`; FalkorDB's Python client has
  no separate read-only session mode, so this is enforced only by never
  issuing a write clause in the Cypher below. Neither backend is exercised
  against a live server in this repo's own test suite (no account/service
  available here) -- reviewed directly against the `neo4j` driver and
  `falkordb-py`'s documented `select_graph`/`query` API.
- **`provider: sql_tables`**: reads `knowledge_graph_builder`'s own
  `execution_mode='sql'` output tables (`<output_table>_nodes`/`_edges`)
  directly -- same 3 dialects (`sql_dialect`: `snowflake_cortex`,
  `bigquery`, `databricks`). Issues a live, direct vendor-client connection
  per tool call (`snowflake.connector`, `google.cloud.bigquery`,
  `databricks.sql`) using `snowflake_*`/`databricks_*`/`bigquery_project_id`
  fields -- not a registered Dagster resource reference, since this
  resource's methods must also work from the standalone stdio MCP server,
  which has no Dagster execution context. `get_neighbors`/`find_path` use a
  `WITH RECURSIVE` CTE (BigQuery requires the `RECURSIVE` keyword;
  Databricks' recursive CTEs need Runtime 17.1+, GA August 2025 -- an older
  runtime rejects the keyword outright). No alias matching and no
  per-chunk evidence for `get_neighbors`'s distance join (the `sql_tables`
  node/edge schema has neither an `aliases` column nor per-chunk evidence
  arrays -- those are python-mode-only). Every generated statement is
  checked for real syntactic validity with `sqlglot.parse(sql,
  read=<dialect>)`; the recursive-traversal logic itself (direction-
  agnostic join, cycle prevention, depth-bounded BFS, shortest-path
  tie-breaking) is executed for real against DuckDB as a stand-in.

## Tools

| Tool | Returns |
|---|---|
| `search_entities(query, type?)` | Fuzzy name/alias substring search, optionally filtered by type |
| `get_entity(name)` | Exact-name lookup: type, aliases, mention_count, and every in/out relation with its evidence |
| `get_neighbors(name, hops=1, relation?)` | Entities within `hops` (capped at 3) of `name`, optionally filtered by relation |
| `find_path(source, target, max_hops=4)` | Shortest path (capped at 6 hops) between two entities |
| `top_entities(type?)` | Entities ranked by `mention_count`, optionally filtered by type |

Every list-returning tool is capped by `max_results` (default 50).

`get_entity`'s relations also carry `conflict_status` and `competing_objects` when the source
`knowledge_graph_builder` pipeline ran a `detect_conflicts` step: `'sole'` means no other source
disagrees; `'current'`/`'majority'` is the accepted answer for that `(subject, relation)` pair;
`'superseded'`/`'minority'` means a DIFFERENT object won for the same relation -- check
`competing_objects` before treating a `superseded`/`minority` relation as fact. Both fields are
`null`/`[]` (not evaluated) when the pipeline never ran `detect_conflicts`.

`get_entity` and `search_entities` also carry `fields` -- the validated, declared field values
(e.g. a `Hypothesis`'s `domain`/`confidence_level`) when the source `knowledge_graph_builder`
pipeline configured `entity_schema` for that entity's type. `null`, not `{}`, when it wasn't
configured or the entity's type isn't a declared key.

`provider: sql_tables` surfaces both the same way, reading `knowledge_graph_builder`'s own
SQL-mode `detect_conflicts`/`entity_schema` output (the `conflict_status`/`competing_objects`/
`fields` columns on `<output_table>_nodes`/`_edges`). Column presence is checked via real
`INFORMATION_SCHEMA` introspection first, so reading against an older table written before
those columns existed degrades to `null`/`[]` instead of an error.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"knowledge_graph_search"` | Dagster resource key the in-process KnowledgeGraphSearchResource is registered under. |
| `username` | `str` | — | neo4j: the username, when it isn't kept in an env var. |
| `username_env_var` | `str` | — | neo4j/falkordb: env var holding the username. |
| `password_env_var` | `str` | — | neo4j/falkordb: env var holding the password. |
| `database` | `str` | `"neo4j"` | neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database). |
| `host` | `str` | `"localhost"` | falkordb only: Redis host. |
| `port` | `int` | `6379` | falkordb only: Redis port. |
| `url_env_var` | `str` | — | postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step. |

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
| `table_prefix` | `str` | — | postgres only: the builder's write_graph table_prefix (reads <table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified). |
| `output_table` | `str` | — | sql_tables only: the base table name knowledge_graph_builder's write_graph step wrote under (reads <output_table>_nodes/<output_table>_edges). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_SEARCH_* env vars). Any mcp_servers-aware component can then… _(full docs in schema.json + component README)_ |
| `provider` | `Literal['networkx', 'postgres', 'neo4j', 'falkordb', 'sql_t…` | `"networkx"` | Graph store the knowledge graph lives in. 'postgres' reads the two tables knowledge_graph_builder's write_graph provider='postgres' writes (<table_prefix>_nodes/_edges). 'memgraph'/'arcadedb' both speak Bolt+Cypher throu… _(full docs in schema.json + component README)_ |
| `path` | `str` | — | networkx only: local JSON file path (written by KnowledgeGraphBuilderComponent's write_graph step). |
| `uri` | `str` | — | neo4j only: bolt/neo4j connection URI. |
| `graph_resource_key` | `str` | — | Name (resource_key) of the graph database connection to use, set up once in this project: Neo4j (also for Memgraph and ArcadeDB), FalkorDB or Postgres. It is used instead of the address and login here, and says which pro… _(full docs in schema.json + component README)_ |
| `graph_name` | `str` | `"knowledge_graph"` | neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset. |
| `max_results` | `int` | `50` | Cap on rows returned by search_entities/get_neighbors/top_entities. |
| `postgres_url` | `str` | — | postgres only: the Postgres URL without its password, which is then read from password_env_var. Used instead of url_env_var. |
| `postgres_refresh_seconds` | `int` | `60` | postgres only: re-read the graph from Postgres when the in-memory copy is older than this many seconds, so a rebuilt graph shows up without restarting the server. 0 re-reads on every tool call. |
| `sql_dialect` | `str` | — | sql_tables only: 'snowflake_cortex', 'bigquery', or 'databricks' -- same 3 dialects as knowledge_graph_builder's own execution_mode='sql'. |
| `snowflake_account_env_var` | `str` | `"SNOWFLAKE_ACCOUNT"` | sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake account identifier. |
| `snowflake_user_env_var` | `str` | `"SNOWFLAKE_USER"` | sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake username. |
| `snowflake_password_env_var` | `str` | `"SNOWFLAKE_PASSWORD"` | sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake password. |
| `snowflake_database` | `str` | — | sql_tables + sql_dialect='snowflake_cortex': database name. |
| `snowflake_schema` | `str` | `"PUBLIC"` | sql_tables + sql_dialect='snowflake_cortex': schema name. |
| `snowflake_warehouse` | `str` | — | sql_tables + sql_dialect='snowflake_cortex': virtual warehouse. Uses the user default if unset. |
| `databricks_host_env_var` | `str` | `"DATABRICKS_HOST"` | sql_tables + sql_dialect='databricks': env var holding the workspace URL. |
| `databricks_token_env_var` | `str` | `"DATABRICKS_TOKEN"` | sql_tables + sql_dialect='databricks': env var holding a personal access token. |
| `databricks_http_path` | `str` | — | sql_tables + sql_dialect='databricks': SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>. |
| `bigquery_project_id` | `str` | — | sql_tables + sql_dialect='bigquery': GCP project for the BQ job. Defaults to the ambient credentials' project. |
| `lenses` | `Dict[str, List[str]]` | — | {lens_name: [entity_schema type keys it includes]}. See KnowledgeGraphSearchResource's own field description. |
| `inspection_asset_name` | `str` | `"knowledge_graph_search_tools"` | Asset key for the inspection asset reporting this server's configured settings. null for none, when only agents use this server. |

[//]: # (FIELDS:END)

## Example YAML

Pair with a `knowledge_graph_builder` that wrote to the same `path`/`graph_name`:

```yaml
type: dagster_community_components.KnowledgeGraphSearchServerComponent
attributes:
  resource_key: support_kg_search
  mcp_server_resource_key: support_kg_search_mcp
  provider: networkx
  path: /tmp/support_kg.json
  graph_name: support_kg
  max_results: 50
```

Then an agent component can reference it:

```yaml
type: dagster_community_components.AnthropicAgentComponent
attributes:
  asset_name: support_agent
  mcp_servers:
    - server_resource_key: support_kg_search_mcp
```

### neo4j

```yaml
type: dagster_community_components.KnowledgeGraphSearchServerComponent
attributes:
  provider: neo4j
  uri: bolt://localhost:7687
  username_env_var: NEO4J_USERNAME
  password_env_var: NEO4J_PASSWORD
  graph_name: support_kg
```

### sql_tables

Pair with a `knowledge_graph_builder` whose `execution_mode='sql'` wrote to the
same `output_table`:

```yaml
type: dagster_community_components.KnowledgeGraphSearchServerComponent
attributes:
  provider: sql_tables
  sql_dialect: snowflake_cortex
  output_table: support_kg
  snowflake_account_env_var: SNOWFLAKE_ACCOUNT
  snowflake_user_env_var: SNOWFLAKE_USER
  snowflake_password_env_var: SNOWFLAKE_PASSWORD
  snowflake_database: ANALYTICS
  snowflake_warehouse: COMPUTE_WH
```

## Running the server directly

```
python -m dagster_community_components.assets.ai.knowledge_graph_search_server.component
```

Env: `KNOWLEDGE_GRAPH_SEARCH_PROVIDER` (default `networkx`),
`KNOWLEDGE_GRAPH_SEARCH_PATH` (networkx), `KNOWLEDGE_GRAPH_SEARCH_URI` /
`_USERNAME_ENV_VAR` / `_PASSWORD_ENV_VAR` / `_DATABASE` (neo4j),
`KNOWLEDGE_GRAPH_SEARCH_HOST` / `_PORT` (falkordb),
`KNOWLEDGE_GRAPH_SEARCH_GRAPH_NAME`, `KNOWLEDGE_GRAPH_SEARCH_MAX_RESULTS`
(default 50).

## Inputs and Outputs

| | Type | Description |
|-|------|-------------|
| Input | none | Reads the graph store directly (file/database), not a Dagster asset input |
| Output | none | Registers a resource (and optional MCP server resource) plus a small inspection asset |
