# `HexWorkspaceComponent`

Trigger-and-poll **Hex** project runs as Dagster assets, with an opt-in sensor observing runs Dagster didn't start (Hex's own schedule, a manual run in the Hex UI).

## Why not the upstream `dagster_hex.assets.build_hex_asset`?

Reading the installed `dagster-hex` (0.1.10) source directly: `build_hex_asset(project_id, resource, ...)` calls `resource.get_project(project_id)` and `resource.get_project_details(project_id)` — both real HTTP calls — **inside itself, at definitions-build time**, not at materialization time. Every code-location load/reload would hit the real Hex API, and it's one call per `HexResource`/`project_id` pair, so N Hex projects need N component instances. It also wires `HexResource` (a plain class, not a `ConfigurableResource`) in as a resource with no demo-mode or no-credentials path.

This component instead uses `StateBackedComponent` — project-id-by-title discovery happens once (`write_state_to_path`, cached to disk) — and builds its own executable assets, calling `dagster_hex.resources.HexResource.run_and_poll` directly at materialization time (the same real, already-upstream client `dagster-hex` itself uses, just not through `build_hex_asset`'s eager-load path).

## Auth

`api_key_env_var` names the env var holding your Hex API token (from Hex's workspace settings). Like every other credential field in this registry, an unset env var does not crash the whole code location — it raises a clear `ValueError` only when the component actually needs a token (at `write_state_to_path`, a project run, or the polling sensor), never at YAML resolution or class construction.

## `projects_by_name` — one entry per Hex project

```yaml
projects_by_name:
  "Revenue Dashboard":           # must match the project's EXACT title in Hex
    key: bi/revenue_dashboard
    deps: [marts/revenue]
    inputs:
      business_date: "{partition_key}"
    use_cached_sql: true          # default; false forces fresh SQL execution

  "Leadership KPIs":
    observe_only: true            # stays on Hex's own schedule; Dagster never triggers it
```

`inputs` maps to Hex's own run-time input parameters (`{partition_key}`/`{run_id}` substituted at execute time, same convention as every other partitioned component here). `observe_only: true` is for a project whose schedule lives in Hex itself (the common case for a dashboard a business team already has running on its own cadence) — Dagster declares it for lineage/`deps:` purposes and tracks it via `polling_sensor`, but never calls `run_and_poll` on it.

## Partitioning

Same `partition_type`/`partition_start`/`partition_cron_schedule`/`partition_values`/`dynamic_partition_name`/`partition_end_offset`/`partition_timezone` fields as every other partitioned workspace component in this registry. Applies the same `partitions_def` to every project.

## Observing runs Dagster didn't trigger

```yaml
polling_sensor: true
observation_interval_seconds: 300
```

One shared sensor polls `GET /v1/projects/{id}/runs` for each project. A terminal-status run (`COMPLETED`/`ERRORED`/`KILLED`/`UNABLE_TO_ALLOCATE_KERNEL`) is reported **unless** its run id already appears in this asset's own materialization metadata (`hex/run_id`) — the same run-id-metadata dedup idiom this registry's other polling sensors use (`aws_glue`, `domo_workspace`) — so a Dagster-triggered run is never double-reported. `observe_only` projects always get an `AssetMaterialization` (there's no Dagster-triggered run to distinguish from); other projects get an `AssetObservation`.

**A note on Hex's own API inconsistency** (confirmed directly against Hex's published OpenAPI spec, `https://static.hex.site/openapi.json`, not assumed): run-trigger/run-status endpoints use the *singular* path form (`/v1/project/{id}/run`, `/v1/project/{id}/run/{runId}`), while the project-list and run-history endpoints use the *plural* form (`/v1/projects`, `/v1/projects/{id}/runs`). Both forms are real and intentional in Hex's own API — not a typo in this component.

## Demo mode

`demo_mode: true` replaces every real Hex API call (project lookup, run-and-poll, the sensor's run listing) with a synthetic/simulated equivalent, deterministic per project title. Use it to exercise the whole shape — multi-project execution, `observe_only`, partitions, the sensor's dedup — with no real Hex workspace.

## Companion components

- **`qlik_cloud_workspace` / `enriched_powerbi_workspace`** — other BI-layer workspace components in this registry, for platforms where Dagster observes/reloads rather than triggers-and-polls.
- **`domo_workspace`** — shares this component's StateBackedComponent + run-id-metadata-dedup-sensor shape, for a push-based (not trigger-based) BI platform.
