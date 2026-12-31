# context_sql_tool_server

Governed, read-only SQL access to a warehouse for an AI agent, gated by a "context repo" of table/metric YAML definitions -- ported from a customer's ~800-line hand-rolled prototype (read-only SQL tools, a context repo fetched from GitHub, guardrails enforced via `sqlglot` AST rewriting) into a real, reusable component.

| Tool | Answers / does |
|---|---|
| `context_status()` | the context repo's current commit, the tables/metrics it defines, and any files that failed to parse (`problems`) |
| `list_metrics()` | every defined metric: name, description, kind, dimensions, owner |
| `list_tables()` | every defined table: name, description, grain |
| `describe_table(table)` | columns (hidden ones never appear at all; masked ones are flagged `"masked": true`), known issues, a 5-row sample (masked columns redacted, hidden columns excluded from the SELECT), `defined_in`, `context_commit` |
| `run_metric(metric, group_by=None, filters=None, limit=50)` | runs a defined metric -- a `kind: query` metric's own `sql` wrapped as a CTE, or a `table`+`expression` pair aggregated directly -- through the same guardrails as `run_query` |
| `run_query(sql)` | runs one read-only SQL statement (SELECT/CTE/UNION only) against the context's own table allowlist |

Every tool is marked read-only (`readOnlyHint`), so apps that ask before a change don't ask, and a test of an agent keeps them.

Every result is `{"columns": [...], "rows": [...], "truncated": bool, "sql": <the actual, rewritten SQL that ran>, "context_applied": [...], "context_sha": <7-char short SHA>}`; `run_metric` additionally includes `"definition_from"` (the metric's own context-repo source path) -- `run_query` never does, since it isn't backed by any one definition.

## Context source

Set exactly one of:
- `tables` (and `metrics`) -- the definitions written in this component's own settings, each with the same keys as a file below. No repository or folder needed: they are part of the project.
- `context_repo` (+ `context_ref`, default `main`; `context_path`, default `context`; `context_github_token_env_var` for a private repo) -- definitions are read from GitHub.
- `context_local_dir` -- a dev-mode escape hatch: a local directory, already at the context root (containing `tables/` and `metrics/` subdirectories directly, not `context_repo`'s own `context_path` prefix), read instead of GitHub. Bypasses GitHub entirely -- useful for local dev/testing without a real repo.

A file under `tables/*.yaml` with a top-level `table:` key defines a table:

```yaml
table: orders
description: One row per customer order.
grain: order_id
hidden_columns: [internal_notes]
masked_columns: [customer_email]
required_filter: "status != 'test'"
columns:
  order_id: {type: bigint, description: Primary key.}
  customer_email: {type: varchar, description: Customer's email.}
  status: {type: varchar}
known_issues:
  - "Orders before 2023 are missing tax_amount."
```

A file under `metrics/*.yaml` with a top-level `name:` key defines a metric -- either a full query:

```yaml
name: daily_revenue
kind: query
sql: "SELECT order_date, SUM(amount) AS revenue FROM orders GROUP BY order_date"
dimensions: [order_date]
description: Daily revenue, all orders.
owner: finance-team
```

or a `table` + `expression` pair aggregated directly:

```yaml
name: order_count
kind: expression
table: orders
expression: "COUNT(*)"
filter: "status = 'completed'"
dimensions: [status]
```

(`kind` defaults to `query` -- any other value, e.g. `expression`, selects the `table`+`expression` form; both `table` and `expression` are then required.)

Every parsed doc gets `_source` set to its own path -- this becomes `run_metric`'s `definition_from` and `describe_table`'s `defined_in`. A malformed file (bad YAML, or missing the required `table:`/`name:` key) is skipped and recorded in `context_status()`'s `problems` list -- it never takes down every other definition in the repo.

**Refresh:** re-fetched from GitHub only when the branch's head SHA changes, checked at most once per `context_ttl_seconds` (default 15) -- not on every single tool call. `context_local_dir` mode re-reads the directory on the same cadence (cheap; no network call either way).

## Warehouse backend

Set exactly one of:
- `duckdb_path` -- a DuckDB file, opened `duckdb.connect(path, read_only=True, config={"enable_external_access": False})`: no writes, no external file/HTTP access from SQL even if a query could otherwise reach it.
- `sql_resource_key` -- the key of an **existing registered resource** exposing `.get_connection()` (a DBAPI connection, same contract `sql_asset`'s own `resource_key` uses -- matches `postgres_resource`, `mysql_resource`, `databricks_sql_resource`, `mssql_resource`, `duckdb_resource`, and friends) or `.get_engine()` (a SQLAlchemy engine, e.g. `sql_url_resource`). Using `sql_resource_key` means this component's `required_resource_keys` names it -- Dagster's own hard requirement for reading a resource dynamically by name -- so a project that hasn't registered that resource yet can't load until it is. From the MCP server (see below) it works when it names a DuckDB, Postgres, Redshift, Snowflake or Databricks SQL connection.
- `warehouse` -- connects directly to `snowflake` / `bigquery` / `athena` / `redshift` / `databricks` / `postgresql` / `trino` / `motherduck`, with that warehouse's own `{warehouse}_*` fields (credentials always env-var-indirected, never a plain-text field -- see each field's own description). Needs **no Dagster resource system at all**, so it works from the standalone MCP server subprocess too. Redshift reuses the same `psycopg2` driver as `postgresql` (Redshift is Postgres-wire-compatible, and the same driver this repo's own `dataframe_to_redshift` already uses) rather than a second Postgres-family driver. Athena has no dedicated sqlglot dialect; its guardrail parsing uses `trino` (Presto/Trino-compatible SQL), the closest real match. MotherDuck connects through the same `duckdb` package `duckdb_path` already uses, via a `md:<database>?motherduck_token=<token>` connection string.

**SQL dialect note:** `warehouse` parses the guardrail with the matching sqlglot dialect (`snowflake`/`bigquery`/`databricks`/`redshift`/`postgres`/`trino` natively, `duckdb` for `motherduck`, `trino` for `athena`). A `sql_resource_key` naming a DuckDB, Postgres, Redshift, Snowflake or Databricks SQL connection in this project gets that database's dialect too; any other resource is parsed as `duckdb`. On Postgres and Redshift, `orders` and `public.orders` are the same table.

## Guardrails (`sqlglot`, pinned `>=28.0.0,<31`)

Confirmed passing against both ends of that range: 28.0.0 (this repo's own CI-pinned version for other components' fake-warehouse tests, per `.github/workflows/full-test-suite.yml` -- this component's own `tests/` directory is auto-discovered by that workflow too, so it genuinely needs to work under whatever sqlglot CI happens to have installed) and 30.38.0 (the latest release, and the version the original hand-rolled prototype pinned).

1. **Exactly one statement.** `sqlglot.parse(sql, dialect="duckdb")`; more or fewer than one is refused ("Send exactly one statement.").
2. **Statement type.** `Insert`/`Update`/`Delete`/`Create`/`Drop`/`Alter`/`Command` (DDL, `EXPLAIN`, `VACUUM`, ...) are all refused outright. `Select`/`Union`/`With` (a CTE) -- or a statement with a nested `Select` anywhere (e.g. a bare parenthesized subquery) -- is required. CTEs and set operations (`UNION`) are explicitly **allowed**, not just bare `SELECT`.
3. **Table allowlist.** The context's own table definitions ARE the allowlist -- no separate static list. Every real (non-CTE) table referenced anywhere in the statement is qualified `{schema or 'main'}.{name}`.lower() and must be a key in the parsed tables, or the query is refused by name. A `FROM` reference to a CTE's own alias is correctly excluded from this check (it isn't a real table).
4. **`select *`.** Banned only when any involved real table has hidden or masked columns -- `count(*)` is explicitly exempt (checked via `isinstance(star.parent, exp.Count)`). A table with neither hidden nor masked columns can still be `select *`'d freely.
5. **Hidden columns.** Any column reference by that name anywhere in the statement -- the `SELECT` list, a `WHERE`, a `JOIN ON`, anywhere -- is a hard rejection. A hidden column can never even be selected, let alone filtered on.
6. **Masked columns.** NOT blocked at parse time -- flagged in the result's `context_applied` list and redacted (`"***"`) in every returned row at materialization time, by matching the query's actual output column names (`cursor.description`) against the masked set, regardless of which table(s) they came from.
7. **`required_filter`.** A real AST rewrite, not a runtime check: the table reference is replaced with `(select * from {table} where {required_filter}) as {alias}` (the original alias is preserved if the query had one, otherwise the bare table name is used as the new alias, so unqualified and qualified column references both keep resolving). This happens for every occurrence of that table anywhere in the statement, including inside a CTE's own body.

Failures come back as `{"error": "..."}` from `call()`, never an exception.

## Backend-agnostic parameters

`run_metric`'s `filters` (`[{"column","op","value"}]`, `op` one of `= != < <= > >= in`) are composed into a parameterized `WHERE` fragment -- `column`/`op` are validated against a strict allowlist and interpolated directly as SQL text (never as a bind value; only `value` ever travels as a `?` placeholder), and the **composed SQL then goes through the exact same guardrail pipeline as `run_query`** -- so a filter naming a hidden column is still rejected, and one naming a masked column still gets redacted. `?` (qmark-style) placeholders are DuckDB-native; a `sql_resource_key` backend whose DBAPI driver doesn't accept qmark-style positional params (e.g. some psycopg2 configurations default to `%s`) can't use `filters` — a known limitation of this parameter mechanism, not solved generically here.

## Per-user rows (`{caller}` in `required_filter`)

A table's `required_filter` can name the person asking with `{caller}`:

```yaml
# context/tables/notes.yaml
table: notes
required_filter: "owner_email = {caller} OR owner_email IS NULL"   # my rows plus shared ones
```

- **Who is asking** is fixed by the server, never by the agent: `caller_template` (e.g. `{tag.requester_email}`) becomes `CONTEXT_SQL_TOOL_SERVER_CALLER` when the MCP server is spawned, or app code passes `call(..., caller=...)`. No tool takes a caller argument.
- `{caller}` becomes the caller, trimmed and lowercased, as a quoted SQL literal (quotes inside it are escaped). Compare against a lowercase column, or write `lower(owner_email) = {caller}`.
- **No identity** (none set, empty, or a tag the run didn't have) makes `{caller}` `NULL`, which matches nothing: personal rows disappear, while the filter's other branches (like `OR owner_email IS NULL`) still return shared rows.
- **Tables whose filter doesn't use `{caller}` are unaffected**, so everyone keeps the same access to company tables.
- It's the same AST rewrite as any `required_filter`, so it applies to every reference to the table: aliases, joins, CTEs and metrics. `context_applied` says whether it ran for a caller or with no identity.

## MCP server mode

Same dual-mode shape as `github_pr_tools`/`agentic_pipeline_authoring_tools`: `component.py` is itself a stdio MCP server (`pip install mcp`; verified with mcp 1.30.0 and 2.3.0) -- with any backend. A standalone subprocess has no Dagster resources, so for a `sql_resource_key` `build_defs` reads that connection's settings from this project's own files and passes them on; the password stays in the environment variable the connection names. That works for DuckDB files, Postgres, Redshift, Snowflake and Databricks SQL; any other connection is refused with a message that says so. `build_defs` passes `warehouse`'s own config through to the spawned subprocess as `CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON` (one JSON object holding the warehouse type and its connection fields -- the credential fields inside it are env var NAMES, resolved from the environment at connect time, same as everywhere else in this component, never literal secrets), with every one of its `*_env_var` fields' real env vars passed through to the subprocess's environment automatically.

```bash
export CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO=your-org/your-context-repo
export CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH=/data/warehouse.duckdb
claude mcp add context-sql -- python -m dagster_community_components.assets.ai.context_sql_tool_server.component
```

See `main()`'s docstring in `component.py` for the full list of `CONTEXT_SQL_TOOL_SERVER_*` env vars the standalone server reads.

## As a Dagster resource

```yaml
type: dagster_community_components.ContextSqlToolServerComponent
attributes:
  context_repo: your-org/your-context-repo
  duckdb_path: /data/warehouse.duckdb
```

With a connection the project already has, and the tables written here:

```yaml
type: dagster_community_components.ContextSqlToolServerComponent
attributes:
  sql_resource_key: shop_db
  mcp_server_resource_key: shop_data
  tables:
    - table: sales.orders
      description: One row per order.
      hidden_columns: [card_number]
      columns:
        order_id: {type: bigint}
        amount: {type: numeric, description: In euros.}
```
`context.resources.context_sql_tool_server.call("run_query", {"sql": "select * from orders limit 10"})`.

## Referencing it by key (`mcp_server_resource_key`)

Same convention as the other dual-mode tool components -- set `mcp_server_resource_key` to register a second, [`MCPServerResource`](../../../resources/mcp_server_resource)-shaped resource under that key, built from this component's own settings.

```yaml
type: dagster_community_components.ContextSqlToolServerComponent
attributes:
  context_repo: your-org/your-context-repo
  duckdb_path: /data/warehouse.duckdb
  mcp_server_resource_key: context_sql_tool_server_mcp
```
Then, in any MCP-aware component: `server_resource_key: context_sql_tool_server_mcp`.

## `context_sha`

Every query result includes `context_sha`: a 7-char short SHA of the context repo commit the guardrails were evaluated against (`"local"` in `context_local_dir` mode) -- so a caller (or a person reviewing a transcript) can tell exactly which version of the table/metric definitions a given query ran under, even after the context repo has since changed.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"context_sql_tool_server"` | Resource key the toolset is registered under. |
| `warehouse` | `Literal['snowflake', 'bigquery', 'athena', 'redshift', 'dat…` | — | Connect directly to a warehouse, needing no Dagster resource system -- unlike sql_resource_key, this works from the standalone MCP server subprocess with nothing else set up. Set exactly one of duckdb_path / sql_resource… _(full docs in schema.json + component README)_ |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `tables` | `List[Dict[str, Any]]` | — | The tables an agent may read, written here instead of in files: each is what a tables/*.yaml file holds (table, description, grain, columns, hidden_columns, masked_columns, required_filter). Needs no GitHub repository or… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `context_repo` | `str` | — | GitHub repository the context definitions live in, 'owner/repo'. Set exactly one of tables / context_repo / context_local_dir. |
| `context_ref` | `str` | `"main"` | Branch (or tag/SHA) context_repo's definitions are read from. |
| `context_path` | `str` | `"context"` | Path, within context_repo, to the directory containing tables/*.yaml and metrics/*.yaml. |
| `context_github_token_env_var` | `str` | — | Env var holding a GitHub token for reading context_repo. Unset: unauthenticated (fine for a public repo, rate-limited). |
| `context_local_dir` | `str` | — | Dev-mode escape hatch: a local directory (already at the context root -- containing tables/ and metrics/ subdirectories directly, not context_repo's own context_path prefix) read instead of GitHub, bypassing it entirely… _(full docs in schema.json + component README)_ |
| `metrics` | `List[Dict[str, Any]]` | — | Goes with `tables`: numbers with a fixed definition, each what a metrics/*.yaml file holds (name, sql, or table and expression). |
| `context_ttl_seconds` | `float` | `15.0` | Seconds between re-checking the context repo's branch head SHA. The full tree + file contents are only re-fetched if that SHA actually changed since the last check. |
| `warehouse_max_rows` | `int` | `200` | Row cap per query. Detected via fetchmany(max_rows + 1); the result's `truncated` flag is set when more rows existed. |
| `duckdb_path` | `str` | — | Path to a DuckDB database file, opened read-only (duckdb.connect(path, read_only=True, config={'enable_external_access': False})) -- no writes, no external file/HTTP access from SQL even if a query could otherwise reach… _(full docs in schema.json + component README)_ |
| `seed_on_missing` | `Dict[str, List[Dict[str, Any]]]` | — | duckdb_path only. {table_name: [row dicts]} to build the file with if it doesn't exist yet when this starts, instead of failing -- e.g. on Dagster+ Hybrid, a run pod that hasn't run a real seed/build asset first (such as… _(full docs in schema.json + component README)_ |
| `sql_resource_key` | `str` | — | Key of an existing registered resource exposing .get_connection() (a DBAPI connection, directly or via its own @contextmanager -- same contract as sql_asset's resource_key) or .get_engine() (a SQLAlchemy engine, e.g. sql… _(full docs in schema.json + component README)_ |
| `snowflake_account_env_var` | `str` | `"SNOWFLAKE_ACCOUNT"` | warehouse='snowflake': env var holding the account identifier. |
| `snowflake_user_env_var` | `str` | `"SNOWFLAKE_USER"` | warehouse='snowflake': env var holding the username. |
| `snowflake_password_env_var` | `str` | `"SNOWFLAKE_PASSWORD"` | warehouse='snowflake': env var holding the password. |
| `snowflake_database` | `str` | — | warehouse='snowflake': database name. |
| `snowflake_schema` | `str` | — | warehouse='snowflake': schema name. |
| `snowflake_warehouse` | `str` | — | warehouse='snowflake': virtual warehouse. Uses the user default if unset. |
| `bigquery_project_id` | `str` | — | warehouse='bigquery': GCP project for the job. Defaults to the ambient credentials' project. |
| `databricks_host_env_var` | `str` | `"DATABRICKS_HOST"` | warehouse='databricks': env var holding the workspace URL. |
| `databricks_token_env_var` | `str` | `"DATABRICKS_TOKEN"` | warehouse='databricks': env var holding a personal access token. |
| `databricks_http_path` | `str` | — | warehouse='databricks': SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>. |
| `postgresql_host_env_var` | `str` | `"POSTGRESQL_HOST"` | warehouse='postgresql': env var holding the host. |
| `postgresql_port` | `int` | — | warehouse='postgresql': port. Default 5432. |
| `postgresql_database` | `str` | — | warehouse='postgresql': database name. |
| `postgresql_user_env_var` | `str` | `"POSTGRESQL_USER"` | warehouse='postgresql': env var holding the username. |
| `postgresql_password_env_var` | `str` | `"POSTGRESQL_PASSWORD"` | warehouse='postgresql': env var holding the password. |
| `redshift_host_env_var` | `str` | `"REDSHIFT_HOST"` | warehouse='redshift': env var holding the cluster endpoint. Redshift is Postgres-wire-compatible -- connects via the same psycopg2 driver this repo's dataframe_to_redshift already uses. |
| `redshift_port` | `int` | — | warehouse='redshift': port. Default 5439. |
| `redshift_database` | `str` | — | warehouse='redshift': database name. |
| `redshift_user_env_var` | `str` | `"REDSHIFT_USER"` | warehouse='redshift': env var holding the username. |
| `redshift_password_env_var` | `str` | `"REDSHIFT_PASSWORD"` | warehouse='redshift': env var holding the password. |
| `trino_host_env_var` | `str` | `"TRINO_HOST"` | warehouse='trino': env var holding the coordinator host. |
| `trino_port` | `int` | — | warehouse='trino': port. Default 8080. |
| `trino_user_env_var` | `str` | `"TRINO_USER"` | warehouse='trino': env var holding the username. |
| `trino_catalog` | `str` | — | warehouse='trino': catalog name. |
| `trino_schema` | `str` | — | warehouse='trino': schema name. |
| `trino_http_scheme` | `str` | `"https"` | warehouse='trino': 'http' or 'https'. |
| `athena_s3_staging_dir` | `str` | — | warehouse='athena': s3:// path Athena writes query results to. |
| `athena_region_env_var` | `str` | `"AWS_REGION"` | warehouse='athena': env var holding the AWS region. |
| `athena_work_group` | `str` | — | warehouse='athena': Athena workgroup. |
| `motherduck_database` | `str` | — | warehouse='motherduck': database name within your MotherDuck account. |
| `motherduck_token_env_var` | `str` | `"MOTHERDUCK_TOKEN"` | warehouse='motherduck': env var holding the MotherDuck service token. |
| `allow` | `List[str]` | — | `f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}."` |
| `max_result_chars` | `int` | `20000` | Upper bound on the serialized size of any tool result. |
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource under this key (python -m this module). Works with duckdb_path, warehouse, or a sql_resource_key naming a DuckDB, Postgres, Redshift, Snowflake or Databricks SQL… _(full docs in schema.json + component README)_ |
| `caller_template` | `str` | — | Per-user rows on the stdio MCP server: template for CONTEXT_SQL_TOOL_SERVER_CALLER (who is asking), resolved by the calling agent's {tag.*} substitution when the server is spawned, e.g. '{tag.requester_email}'. A table's… _(full docs in schema.json + component README)_ |
| `mcp_extra_env_vars` | `List[str]` | — | mcp_server_resource_key only. Extra env var NAMES to copy into the spawned MCP server's env (context_github_token_env_var, if set, is always passed through). |

[//]: # (FIELDS:END)
