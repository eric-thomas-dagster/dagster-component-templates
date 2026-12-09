# Hazelcast

[Hazelcast](https://hazelcast.com/) is a distributed in-memory data grid (IMDG): a cluster of member nodes holding partitioned, replicated data structures (distributed maps, queues, topics) that clients read/write over a binary protocol. Customers who need a shared, low-latency key-value layer across many application instances — session storage, feature flags, real-time counters, caching a slower system of record.

The community registry covers Hazelcast with **3 dedicated components**: a connection resource, a map reader, and a map writer.

## Components

| Component | Category | What it does | Validation |
|---|---|---|---|
| [`hazelcast_resource`](https://dagster-component-ui.vercel.app/c/hazelcast_resource) | resource | Cluster connection (seed members + cluster name) + auth/TLS, shareable across other components via `resource_key`. | `code` |
| [`hazelcast_reader`](https://dagster-component-ui.vercel.app/c/hazelcast_reader) | source | Reads entries from a distributed map, filtered server-side by a `like` predicate on the key (glob `*`/`?` translated to SQL `%`/`_`) — never a full-map client-side scan. | `code` |
| [`hazelcast_writer`](https://dagster-component-ui.vercel.app/c/hazelcast_writer) | sink | Writes a DataFrame into a distributed map, one entry per row (whole row or a single column as the value), with optional per-entry TTL. | `code` |

Each needs `pip install hazelcast-python-client`.

## Connection / auth — quick reference

| Surface | Detail |
|---|---|
| Port | 5701 (a member's default client port) |
| Discovery | One or more `host:port` seed members (`cluster_members`) — the client discovers the rest of the cluster from these |
| Cluster identity | `cluster_name` (default `"dev"`); the cluster rejects a client whose name doesn't match |
| Auth | Username + password (Hazelcast Enterprise clusters), or none (open community clusters) |
| TLS | `ssl_enabled: true`; mutual TLS via `ssl_cafile`/`ssl_certfile`/`ssl_keyfile` |

## Reader/writer design notes

- **Filtering is pushed down, not scanned client-side.** `hazelcast_reader`'s `key_pattern` becomes a Hazelcast `like` predicate on the special `__key` attribute, evaluated on the cluster — a narrow pattern against a huge map stays cheap. `limit` is applied client-side after that filter.
- **Writes batch when they can.** With no `expire_seconds`, `hazelcast_writer` uses one `put_all()` call for the whole DataFrame. Hazelcast's `put_all` has no per-entry TTL parameter, so a configured TTL falls back to one `put(key, value, ttl=...)` call per row.
- **Values round-trip as Python natives or JSON.** A scalar value (str/int/float/bool/None) is stored/read as-is; anything else (nested dict, list) is JSON-encoded on read so it fits a DataFrame cell. `hazelcast_writer`'s `write_mode: 'row'` stores a whole row (minus the key column) as a Python dict value directly — Hazelcast's own serialization handles that without JSON-encoding on the write side.

## Gotchas

- **`cluster_name` mismatches fail at connect time**, not with a clear "wrong cluster" message from this client — if a client hangs or fails to connect, double-check `cluster_name` against the cluster's own configured name before assuming a network issue.
- **The client is async under the hood.** Every map operation (`get`/`put`/`entry_set`/...) returns a `Future`; both reader and writer call `.result()` to block synchronously, matching how a Dagster asset function needs to run. A custom extension calling the client directly needs to do the same.
- **No built-in connection pooling story here** — each asset execution builds its own client (unless a shared `hazelcast_resource` is used via `resource_key`), connects, does its work, and shuts down. Fine for batch/scheduled Dagster runs; a very high-frequency sensor hitting the same map repeatedly should share one `hazelcast_resource` instance rather than reconnecting every tick.

## Roadmap

- A `hazelcast_sql_query` component using Hazelcast's own SQL engine (Mapping objects over a map, `SELECT` against it) instead of the predicate-pushdown approach `hazelcast_reader` uses today — more expressive for joins/aggregations across a map's entries.
- Hazelcast Jet (stream processing) integration — out of scope for the simple map reader/writer pair here.
- Reliable Topic (pub/sub) support, mirroring this registry's `redis_streams_monitor`/`external_redis_stream_asset` pair for Redis Streams.
- `hazelcast_writer`'s `write_mode: 'column'` doesn't yet support per-row TTL variation (one `expire_seconds` applies to the whole batch) — fine for a uniform cache expiry, not yet for per-row-computed TTLs.

## See also

- [Hazelcast docs](https://docs.hazelcast.com/)
- [`hazelcast-python-client` on PyPI](https://pypi.org/project/hazelcast-python-client/)
- `redis_resource`/`redis_reader`/`redis_writer` — the closest existing analog in this registry (distributed key-value store, same reader/writer/resource trio shape)
