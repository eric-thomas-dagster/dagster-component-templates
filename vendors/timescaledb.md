# TimescaleDB

[TimescaleDB](https://www.timescale.com/) is a time-series database built as a **PostgreSQL extension** — same wire protocol, same SQLAlchemy dialect (`psycopg2`), with **hypertables** + **compression** + **continuous aggregates** layered on top of regular Postgres tables. Customers running Postgres-native shops who want time-series at scale without leaving the ecosystem.

The community registry covers TimescaleDB with **2 dedicated components** + integration with the generic SQL components:

## Components

| Component | Category | What it does | Validation |
|---|---|---|---|
| [`timescaledb_resource`](https://dagster-component-ui.vercel.app/c/timescaledb_resource) | resource | Postgres connection (`postgresql+psycopg2://`) + helpers for TimescaleDB-specific operations: `create_hypertable`, `add_compression_policy`, `add_retention_policy`, `add_continuous_aggregate`. | `code` |
| [`dataframe_to_timescaledb`](https://dagster-component-ui.vercel.app/c/dataframe_to_timescaledb) | sink | Pandas → hypertable in one step — writes via `to_sql()` then auto-calls `create_hypertable` (idempotent, every run). No manual pre-conversion needed. | `code` |

### Pairs with generic SQL components

Because TimescaleDB is Postgres-on-the-wire, **all generic SQL components in this registry work against it**:

| Generic component | Use against TimescaleDB |
|---|---|
| `dataframe_to_table` | Pandas → hypertable (table must be pre-converted via `create_hypertable`; prefer `dataframe_to_timescaledb` instead, which does this automatically) |
| `sql_transform` | Custom DDL, one-off queries |
| `database_schema_inventory` (`database_type: timescaledb`) | Inventory the database — hypertables still appear as regular tables (same as `database_type: postgres`), PLUS a sibling `hypertable` row per hypertable with chunk count / compressed-chunk count / total size |
| `database_replication` / `database_tables_migration` | Migrate from another source TO TimescaleDB or the reverse |
| `dataframe_to_csv` / `dataframe_to_parquet` | Export hypertable data |

## TimescaleDB-specific helpers

The `timescaledb_resource` exposes Python methods callable from any asset:

```python
@asset(required_resource_keys={"timescaledb_resource"})
def setup_metrics_hypertable(context):
    ts = context.resources.timescaledb_resource
    ts.create_hypertable("events", "timestamp")              # convert events → hypertable
    ts.add_compression_policy("events", "7 days")             # compress chunks older than 7 days
    ts.add_retention_policy("events", "90 days")              # drop chunks older than 90 days
    ts.add_continuous_aggregate(                              # materialized-view-like incremental rollup + refresh policy
        "events_hourly",
        "SELECT time_bucket('1 hour', timestamp) AS bucket, avg(value) FROM events GROUP BY bucket",
    )
```

These run idempotent SQL — calling them on an already-set-up table/view/policy is a no-op.

## Connection / auth — quick reference

Same as Postgres:

| Surface | Detail |
|---|---|
| Port | 5432 |
| Auth | username + password (literal or env var) |
| TLS | `ssl: true` adds `?sslmode=require` |
| SQLAlchemy dialect | `postgresql+psycopg2://` |

## Gotchas

- **The extension lives server-side** — Postgres must have `CREATE EXTENSION timescaledb` run on the database. Docker image `timescale/timescaledb` does this automatically. Existing Postgres clusters need the timescaledb package installed at the OS level + `CREATE EXTENSION` per database.
- **Hypertables don't have a partition column** in `INFORMATION_SCHEMA`; use `database_schema_inventory(database_type=timescaledb)` to see chunk count / compressed-chunk count / total size alongside the regular table listing (`database_type=postgres` still returns hypertables as plain tables, with no Timescale-specific metadata). Queries the public, documented `timescaledb_information.hypertables`/`.chunks` views — never the internal, unsupported `_timescaledb_catalog.*` tables.
- **Compression caveat**: once a chunk is compressed, you can't UPDATE / DELETE rows in it (only INSERT new ones). Plan accordingly when setting compression policies.
- **Continuous aggregates**: `add_continuous_aggregate(view, query, refresh_interval)` creates the materialized view (`CREATE MATERIALIZED VIEW ... WITH (timescaledb.continuous)`) and its refresh policy in one idempotent call — `query` must `GROUP BY time_bucket(...)` on the hypertable's time column, TimescaleDB's own requirement for a continuous aggregate's defining query.

## See also

- [TimescaleDB docs](https://docs.timescale.com/)
- [`vendors/victoriametrics.md`](victoriametrics.md) / [`vendors/influxdb.md`](influxdb.md) — Postgres-extension-free alternatives
- [Postgres warehouse migration playbook](https://dagster-component-ui.vercel.app/examples/warehouse_migration) — covers Postgres → DuckDB end-to-end; same flow + hypertable awareness applies for Postgres ↔ TimescaleDB
