# Enriched dbt Project Component

Drop-in replacement for `dagster_dbt.DbtProjectComponent` that reads the
dbt manifest and layers a set of opt-in enrichments on top: real
`FreshnessPolicy` derivation, exposures / semantic layer / mesh stubs as
observable `AssetSpec`s, contract asset checks, per-model config via
`meta.dagster.*`, and rich metadata surfacing.

Every field is opt-in. Set none of them and the component behaves
identically to the base `DbtProjectComponent`.

## Install

`dagster-dbt` alone isn't enough: dbt itself comes with your warehouse's adapter, so install both, e.g. `uv add dagster-dbt dbt-snowflake` (or `dbt-bigquery`, `dbt-postgres`, `dbt-duckdb`). `project` must point at an existing dbt project (a folder with `dbt_project.yml`); `dbt init` creates one.

## Configuration surface

### dbt project

| Field | Default | What |
|---|---|---|
| `project` | *required* | Path to dbt project (containing `dbt_project.yml`) |
| `cli_args` | `["build"]` | dbt CLI args |
| `select` | | dbt selection string |
| `exclude` | | dbt exclusion string |
| `translation` | | Per-node translation config |
| `manifest_path` | `{project}/target/manifest.json` | Override manifest path |

### Metadata surfacing (attach as JSON metadata on each asset)

| Field | What |
|---|---|
| `dbt_docs_url` | Base URL of your hosted dbt docs. Each asset gets a clickable `{url}/#!/{resource_type}/{unique_id}` link |
| `include_exposures` | Attach exposures list |
| `include_metrics` | Attach metric definitions |
| `include_semantic_models` | Attach semantic model definitions |
| `include_contracts` | Attach contract config (enforced flag + column constraints) |
| `include_meta` | Attach full `node.meta` dict (minus the `dagster` subkey) |
| `include_source_freshness` | Attach source freshness thresholds + loader |
| `include_doc_blocks` | Resolve `{{ doc() }}` refs and embed contents |

### Real behavior (change what Dagster emits or how it evaluates assets)

| Field | What |
|---|---|
| `emit_exposures_as_assets` | Emit dbt exposures as observable `AssetSpec`s with real deps on upstream models. Kind is `dashboard` / `notebook` / `analysis` / `ml` / `application` per `exposure.type` for distinct UI icons. |
| `emit_source_assets` | Emit each dbt source as an observable external `AssetSpec` (kinds `dbt`, `source`). Sources become first-class Dagster nodes (freshness policies apply, downstream selectors work, `+<key>` returns the source). Merges with any upstream Fivetran / Sling / manual observable-source declaration at the same key. |
| `emit_semantic_layer_as_assets` | Emit dbt `semantic_models` + `metrics` as observable `AssetSpec`s (kinds `semantic_model` / `metric`). semantic_models dep on their upstream model; metrics dep on the semantic models they aggregate. |
| `emit_contract_checks` | For every model with `config.contract.enforced: true`, emit one `AssetCheckSpec` per column constraint (`not_null`, `unique`, `primary_key`, `foreign_key`, `check`). |
| `upstream_projects` | Other dbt projects this one refers to with `ref('project', 'model')`: a list of `{name, project_dir}` or `{name, manifest_path}`. See [Refs to other dbt projects](#refs-to-other-dbt-projects). |
| `external_packages` | dbt mesh: emit observable stub `AssetSpec`s for models whose `package_name` matches. Pair with `exclude: 'package:X'` so this project's dbt run doesn't try to rebuild them — downstream lineage still renders because the upstream Dagster code location merges in. The stub's key is computed via this project's own configured translator (`translation` / `translation_settings`), not a bare model-name guess, so it matches the upstream project's real published key by default whenever both sides use an equivalent translation scheme — falls back to `meta.dagster.asset_key` / a bare name only if the translator call fails. |
| `external_package_manifest_paths` | When the two projects' manifests resolve the same mesh model's key differently (see below): the fully correct fix, if the upstream package's own `manifest.json` is reachable from this build. Keyed by package name. |
| `external_package_schemas` | Same problem, package-level fallback: a default `config.schema` to assume for every model in a package whose own manifest.json isn't reachable. Keyed by package name. |
| `enable_materialization_kinds` | Add each model's `config.materialized` value (`table` / `view` / `incremental` / `materialized_view` / `ephemeral` / `seed` / `snapshot`) as a Dagster kind for distinct UI icons. |
| `derive_freshness_policies` | Attach a real `FreshnessPolicy` to sources (from `sources.freshness.warn_after/error_after`) and to models (from dbt 1.9+ `config.freshness.build_after` and/or dbt State `config.state.lag_tolerance`; `fail_window = max(build_after, lag_tolerance)`). Honors explicit `meta.dagster.freshness_policy` overrides. |
| `auto_trigger_on_freshness_failure` | With `derive_freshness_policies`: also attach `AutomationCondition.freshness_failed()` so Dagster triggers the rebuild when the derived policy fails. |
| `derive_lag_tolerance_automation` | For models with `config.state.lag_tolerance` (and no user-supplied `automation_condition`): attach `.newly_updated().since(cron_tick_passed(cron))` where the cron is snapped from lag_tolerance (`30m → */30 * * * *`, `4h → 0 */4 * * *`, `1d → 0 0 * * *`). Dagster drives the trigger; dbt still enforces the exact gate on its own build step. |
| `default_automation_condition` | Fallback `AutomationCondition` applied when NOTHING else set one — lowest precedence, after per-model `meta.dagster.automation_condition`, `auto_trigger_on_freshness_failure`, and `derive_lag_tolerance_automation`. Same shape as `meta.dagster.automation_condition` (below). Lets a team declare its own default automation policy once, via YAML, instead of annotating every model or patching this component. |
| `code_version_strategy` | `disabled` (default) / `hash` / `sqlglot`. `hash` uses dbt's manifest `checksum.checksum` (bumps on any file edit including whitespace). `sqlglot` parses `compiled_code`, strips comments + normalizes whitespace, then hashes — semantic-only versioning that pairs with `AutomationCondition.code_version_changed()`. Falls back to `hash` if `sqlglot` isn't installed. |
| `state_manifest_path` | Path to a dbt state `manifest.json` (or a directory containing one). Enables the checksum-comparison enrichments below. |
| `include_state_explain` | Requires `state_manifest_path`. Attaches `dbt_state/state` (`new` / `unchanged` / `modified`) and `dbt_state/explanation` (human-readable reason) metadata per model. Build-time equivalent of the state-reuse case of `dbt state explain`. |
| `derive_state_tags` | Requires `state_manifest_path`. Adds a `dbt/state` tag with the same value so `tag:dbt/state=modified` selections work. |
| `asset_overrides` | Per-asset overrides keyed by either the serialized AssetKey string (e.g. `fct_daily_pnl`) or the dbt `unique_id` (e.g. `model.my_project.fct_daily_pnl`) — the latter is easier to get right since it doesn't depend on the translation scheme. Supports `{depends_on: [...]}` to inject Dagster asset dependencies (e.g. external assets not managed by dbt), and `{asset_key: '...'}` to force an `external_packages` mesh stub's own key to a specific value — see the mesh-key-mismatch note below. |
| `defer_config` | dbt slim CI config: `{state_path, defer, favor_state}`. Appends `--state <path> [--defer] [--favor-state]` to the dbt invocation so the run only builds changed models, deferring `ref()` resolution to the state's tables for unchanged upstream models. Pairs naturally with `state_manifest_path` (typically both point at the same state artifact). |

### Per-model config (read from dbt YAML `meta.dagster.*`)

Keep partition + automation + freshness config alongside the dbt project
instead of in Dagster YAML:

```yaml
# In your dbt schema.yml
- name: fct_fuel_margin_daily
  config:
    meta:
      dagster:
        partitions_def:
          type: daily
          start_date: "2025-08-01"
        automation_condition:
          preset: eager
        freshness_policy:
          type: time_window
          fail_window_seconds: 3600
          warn_window_seconds: 1800
```

- **Partitions:** `daily`, `hourly`, `weekly`, `monthly`, `static`, `dynamic`
- **Automation presets:** `eager`, `on_missing`, `any_downstream_conditions`, `on_deploy_if_code_changed`, or raw `cron: "0 9 * * *"`
- **Freshness shapes:** `time_window` (`fail_window_seconds`, `warn_window_seconds?`) or `cron` (`deadline_cron`, `lower_bound_delta_seconds`, `timezone?`)

Automation condition precedence, highest to lowest:

1. per-model `meta.dagster.automation_condition` (above) — always wins
2. `auto_trigger_on_freshness_failure` → `freshness_failed()`
3. `derive_lag_tolerance_automation` → lag-tolerance-derived condition
4. `default_automation_condition` (component-level, same shape as #1) —
   applied only when nothing above set one

## `post_processing:` vs this component's fields

Dagster's own `post_processing:` block is available on **every** component's
`defs.yaml` — including the plain `dagster_dbt.DbtProjectComponent` directly,
no enrichment needed:

```yaml
type: dagster_dbt.DbtProjectComponent     # works without this enriched wrapper
attributes:
  project: "{{ project_root }}/dbt_project"
post_processing:
  assets:
    - target: "tag:team=finance"          # full asset-selection DSL: key, tag, kind, wildcard
      attributes:
        automation_condition: "{{ finance_default_automation() }}"   # a template_vars_module function
        owners: ["team:finance"]
```

**Use `post_processing:`** when you want to set a policy across a selection
of assets, from the Dagster-repo side, by tag/kind/key. It's the more
general, idiomatic mechanism and doesn't require this enriched component at
all. One thing to know: for anything other than `metadata`/`tags`, it
**replaces** the attribute unconditionally for every asset the selector
matches — there's no "only if unset", and `attributes.deps` replaces the
whole dependency list rather than appending to it.

**Use this component's fields instead** when:
- You want a default that backs off for any asset that already has its own
  `automation_condition` — `default_automation_condition` only fills the
  gap, it never clobbers a per-model override. `post_processing` can't
  express that without a hand-maintained excluding selector.
- The person declaring per-model policy owns the **dbt model**, not the
  Dagster repo — `meta.dagster.automation_condition` lives in dbt YAML,
  authored without touching Dagster code or needing to already know the
  computed Dagster asset key.
- You want to **add** one dependency without re-declaring a model's entire
  existing dep list — `asset_overrides.depends_on` appends; `post_processing`'s
  `attributes.deps` would require listing every real dbt-derived dep too.

`post_processing` can't fix a **wrong** AssetKey at all — that's why
`external_packages` above computes the mesh stub's key via the real
configured translator rather than relying on an attribute override to paper
over a mismatch. The three mechanisms below *can*, for the one class of
mismatch the translator fix can't close on its own.

### Refs to other dbt projects

A model can read a model of another dbt project with a two-argument ref, `{{ ref('core', 'customers') }}`. dbt Core
resolves these with the [dbt-loom](https://github.com/nicholasyager/dbt-loom) plugin (`pip install dbt-loom`), which needs
the other project's manifest. List the projects and this component does the rest:

```yaml
upstream_projects:
  - name: core                                  # the name in its dbt_project.yml
    project_dir: "{{ project_root }}/dbt/core"
    profiles_dir: "{{ project_root }}/dbt/core"
  - name: finance
    manifest_path: /shared/artifacts/finance/manifest.json   # or a manifest that project publishes
```

- Each `project_dir` is parsed before this project, in the order listed. If one of them refers to another, list that one first.
- `profile`, `target` and `install_deps` can be set per project. `target` decides which schema the refs read from, so it
  must be the output the other project is built with.
- The other projects' models are never built here. This project's models depend on the assets the other projects define,
  also when a job selects `fqn:*`.
- Both sides must name assets the same way: give the components the same `translation`. If two projects own a model with the
  same schema and name (`metricflow_time_spine` is a common one), put the project in the key of both:
  `translation: {key: "{{ node.package_name }}/{{ node.alias }}"}`.
- The manifests are kept inside the prepared copy of this project, so a run does not need the other projects' folders.
- With `selector`, leave the other projects out in the selector itself: dbt does not combine a selector with an exclusion.

Use `external_packages` instead when the other project's models are installed as a package and only the lineage is needed.

### When a mesh stub's key still doesn't line up

The translator-based fix makes `external_packages` compute a stub's key the
same way `dagster-dbt` computes any key: `[config.schema, name]` when the
model configures a schema, else just `[name]`. That's "same logic" — but
the two projects' manifests are two separate `dbt parse` runs, and nothing
guarantees they resolve `config.schema` for the *same* model identically.
Schema-name generation (`generate_schema_name`, custom macros, vars,
target/profile) can legitimately differ between "parsed as the real
project" and "parsed as an installed package dependency inside someone
else's project" — most commonly, the downstream project's manifest simply
never carries the upstream model's schema config override at all, so the
stub falls back to a bare name while the upstream project's own code
location publishes a schema-nested key. Dagster then sees two unrelated
assets instead of one, and lineage across the mesh boundary silently stops.

Check this by comparing the stub's key (grep the downstream project's
`manifest.json` for the model's `unique_id`, look at its `config.schema`)
against the real asset's key (same `unique_id`, upstream project's own
`manifest.json`). Four fixes, cheapest/most-automatic first:

**0. `translation` — dagster-dbt's own key-template field, if you're
comfortable changing key computation project-wide.** This isn't something
this component adds — it's the base `DbtProjectComponent`'s standard
`translation` field, and this component passes it through unmodified. It
takes a Jinja template per `AssetSpec` attribute, with the raw dbt manifest
node available as `node`. The mismatch above exists because
`config.schema` is only set when a model explicitly configures a custom
schema, while dbt's fully-resolved physical schema (the one SQL actually
compiles against) is always on the node as a top-level field. Falling back
to it closes the gap at the source, for every model, with no per-package
config:

```yaml
translation:
  key: >-
    {% if node.resource_type == 'source' %}{{ node.source_name }}/{{ node.name }}
    {%- else %}{{ node.config.schema or node.schema }}/{{ node.name }}{% endif %}
```

Two things to weigh before reaching for this first: it changes the key of
**every** asset in the project, not just mesh stubs — review the diff
against your existing selectors/`asset_overrides`/downstream references
before shipping it. And it only closes the mismatch automatically if the
*upstream* project's own code location applies an equivalent template to
its real assets (or already nests by schema today) — a stub computed this
way still needs a real asset published at the same key to line up with.
When both sides can agree on one `translation` template, this is the
cleanest fix of the four: no package list to maintain, no new field to
learn, nothing specific to mesh at all.

**1. `external_package_manifest_paths` — the fully correct fix, when
available.** If the upstream project's own `manifest.json` is reachable
from this project's build/deploy environment (shared artifact store,
shared filesystem, a path your CI publishes to), point at it directly.
This component runs the real translator against that REAL manifest instead
of guessing from this project's incomplete copy of the node — exact parity
by construction, for every model in the package, no per-model or
per-package config:

```yaml
external_package_manifest_paths:
  shared_core: /shared/artifacts/silver/manifest.json
```

**2. `external_package_schemas` — a package-level default, when the real
manifest isn't reachable.** If the whole package shares one schema (the
common case), set it once instead of one `asset_overrides` entry per model:

```yaml
external_package_schemas:
  shared_core: silver_cursorapi
```

This only fills in a schema that's genuinely *missing* from the compiled
node — it never clobbers a schema the manifest already has, and it doesn't
help a model whose real key doesn't fit the package's default.

**3. `asset_overrides.asset_key` — a manual, per-model override for the
rare exception**, keyed by the model's dbt `unique_id` (stable across both
manifests, unlike the computed key). Always wins over both mechanisms
above:

```yaml
asset_overrides:
  model.shared_core.filtered_usage_events:
    asset_key: "silver_cursorapi/filtered_usage_events"   # the upstream project's real published key
```

Renaming assets in Dagster-side post-processing can't help with any of
this, since `post_processing` operates on already-built specs by selector,
after the mismatch has already prevented the two assets from being
recognized as one.

## Full example

```yaml
type: dagster_community_components.EnrichedDbtProjectComponent
attributes:
  project: "{{ project_root }}/dbt_project"
  # or the mapping form, same as DbtProjectComponent:
  # project:
  #   project_dir: "{{ project_root }}/dbt_project"
  #   profiles_dir: "{{ project_root }}/dbt_project"
  #   target: prod
  cli_args: [build]

  dbt_docs_url: "https://dbt-docs.internal.mycompany.com"

  # Metadata surfacing
  include_exposures: true
  include_contracts: true
  include_source_freshness: true

  # Real emission + policy attachment
  emit_exposures_as_assets: true
  emit_semantic_layer_as_assets: true
  emit_contract_checks: true
  enable_materialization_kinds: true

  # Freshness + automation
  derive_freshness_policies: true
  auto_trigger_on_freshness_failure: true      # freshness fails → Dagster rebuilds
  derive_lag_tolerance_automation: false        # (mutually exclusive with above)
  default_automation_condition:                 # fallback for everything else
    preset: eager

  # Code version — sqlglot canonicalizes SQL so whitespace/comment edits
  # don't bump the version. Pairs with AutomationCondition.code_version_changed().
  code_version_strategy: sqlglot

  # dbt mesh: models imported from another dbt project
  external_packages: [shared_core]
  exclude: "package:shared_core"

  # Mesh stub key mismatch: cheapest/most-automatic fix first (see "When a
  # mesh stub's key still doesn't line up" above) -- only set ONE of these
  # for a given package, whichever fits your setup.
  external_package_manifest_paths:               # the fully correct fix, if reachable
    shared_core: /shared/artifacts/silver/manifest.json
  external_package_schemas:                       # package-level fallback otherwise
    shared_core: silver_cursorapi

  # External asset dep injection -- keyed by AssetKey string or unique_id
  asset_overrides:
    fct_daily_pnl:
      depends_on: [fx_rates]
    model.shared_core.customer_summary:          # equivalent, by unique_id
      depends_on: [fx_rates]
    model.shared_core.filtered_usage_events:     # manual override for the rare exception
      asset_key: "silver_cursorapi/filtered_usage_events"
```

## dbt v2 / Fusion compatibility

dbt v2 (formerly "Fusion", GA September 2026; the Apache-2.0 subset is now
called dbt OSS) produces a manifest that's wire-compatible with dbt v1 —
same schema version, only additive new fields — with one exception: it
doesn't emit a top-level `child_map` key at all. This component builds that
mapping itself from each resource's `depends_on.nodes` whenever the
manifest doesn't supply one (same workaround `dagster-dbt` itself ships),
so `include_exposures` / `include_metrics` / `include_semantic_models` keep
working under either engine. Everything else here — `meta.dagster.*`,
`external_packages`, freshness/automation derivation — reads plain
manifest fields that exist under both engines unchanged.

## dbt State vs `state_manifest_path` — these are two different things

Two unrelated mechanisms share the word "state" here:

- **`state_manifest_path` / `include_state_explain` / `derive_state_tags` /
  `defer_config`** are built on the mechanism dbt has always shipped for
  free: two `manifest.json` files diffed by checksum, plus the
  `--state`/`--defer` CLI flags. No paid dependency — works identically on
  dbt OSS.
- **`config.state.lag_tolerance`** (read by `derive_freshness_policies` /
  `derive_lag_tolerance_automation`) is a config key belonging to **dbt
  State**, dbt Labs' separate, paid, usage-based product (billed per Daily
  Active Target Table), where a backend service decides whether to skip a
  rebuild. This component only *reads* that config value as a plain number
  from the manifest — it never calls dbt State's service, so setting
  `lag_tolerance` works as a Dagster-side hint whether or not you're
  actually paying for the add-on.

**If Dagster is already orchestrating the upstream load, you likely don't
need `lag_tolerance` or dbt State at all.** `lag_tolerance` exists to solve
a problem specific to dbt not knowing when upstream data actually finished
loading — it has to wait/poll and guess. Dagster doesn't have that
problem: if the upstream load is itself a Dagster asset, wire a real
`deps:` edge to it and let a plain `AutomationCondition.eager()` (or your
own condition) fire the moment that asset actually materializes — exact
timing, no heuristic, no paid add-on required. Reach for
`derive_lag_tolerance_automation` only when the upstream load is genuinely
outside Dagster's visibility (an external system with no corresponding
Dagster asset) and dbt's own `lag_tolerance` config is the only signal
available at all.

## sqlglot column-lineage compat shim (temporary)

dagster-dbt pins `sqlglot[rs]<28.1.0` because that release's optimizer
change crashes column-lineage generation for CTE/join queries
(`AttributeError: 'str' object has no attribute 'copy'`). This component
patches the fix in automatically at import time (serializing the
optimized AST to SQL before the `lineage()` call — verified to produce
identical lineage output to the unpatched behavior, not just a guess at
compatibility) so column lineage keeps working even if your project
overrides dagster-dbt's pin.

**This alone doesn't give you a newer sqlglot** — dagster-dbt's own
dependency metadata still caps it at `<28.1.0`, and that's enforced at
install time, before this component ever runs. To actually get onto
sqlglot 30.x (which adds lineage CTE memoization — a real speedup for
wide dbt models with many columns, since lineage is computed once per
column against the same compiled SQL), your project needs to override
the pin itself, e.g. with `uv`:

```toml
[tool.uv]
override-dependencies = ["sqlglot>=30.0.0"]
```

This is tracked upstream as [dagster-io/dagster#34098](https://github.com/dagster-io/dagster/pull/34098)
(community PR, unmerged) and as an internal PR landing the same fix
through our own process. Once either ships in a `dagster-dbt` release,
this shim detects the real fix is present and no-ops — delete it at that
point rather than leaving dead code around.

## Related

- **[`EnrichedDbtCloudWorkspaceComponent`](../enriched_dbt_cloud_workspace/README.md)** — same enrichment vocabulary for dbt Cloud
- **`DbtStateReusePatch`** — bridge component that monkey-patches dagster-dbt to treat `no-op` (state-reuse) and `partial success` (microbatch) as materialization events
- **`DbtCloudJobSensor`**, **`DbtRunJobComponent`**, **`DbtCloudTriggerJobComponent`** — job-shaped triggers for dbt runs

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `select` | `str` | — | — |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `project` | `Union[str, Dict[str, Any]]` | — | — |
| `cli_args` | `Any` | — | — |
| `translation` | `Any` | — | — |
| `exclude` | `str` | — | — |
| `dbt_docs_url` | `str` | — | — |
| `include_exposures` | `bool` | `false` | — |
| `include_metrics` | `bool` | `false` | — |
| `include_semantic_models` | `bool` | `false` | — |
| `include_contracts` | `bool` | `false` | — |
| `include_meta` | `bool` | `false` | — |
| `include_source_freshness` | `bool` | `false` | — |
| `include_doc_blocks` | `bool` | `false` | — |
| `asset_overrides` | `Dict[str, AssetOverride]` | — | — |
| `defer_config` | `DbtDeferConfig` | — | — |
| `emit_exposures_as_assets` | `bool` | `false` | — |
| `derive_freshness_policies` | `bool` | `false` | — |
| `emit_contract_checks` | `bool` | `false` | — |
| `upstream_projects` | `List[UpstreamDbtProject]` | — | — |
| `external_packages` | `List[str]` | — | — |
| `external_package_schemas` | `Dict[str, str]` | — | — |
| `external_package_manifest_paths` | `Dict[str, str]` | — | — |
| `dbt_cloud_workspace` | `Any` | — | — |
| `job_filter` | `str` | — | — |
| `monitor_runs` | `bool` | `false` | — |
| `fail_fast` | `bool` | `false` | — |
| `poll_interval` | `float` | `5.0` | — |

[//]: # (FIELDS:END)
