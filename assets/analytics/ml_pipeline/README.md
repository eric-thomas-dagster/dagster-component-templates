# MLPipelineComponent

**One YAML file. Whole ML pipeline.** Sibling of `polars_pipeline`, `warehouse_pipeline`, `pyspark_pipeline`, `snowpark_pipeline` — the "pipeline component" family, for ML.

Standardize what an ML pipeline looks like across your org. `source` + `steps` + `outputs`. Reviewers scan a fixed schema, CI validates against one shape, new hires learn one file and can build any ML pipeline.

## Quick example

```yaml
type: dagster_community_components.MLPipelineComponent
attributes:
  asset_name_prefix: churn
  source:
    kind: warehouse_query
    resource_key: snowflake
    sql: "SELECT * FROM analytics.customer_features WHERE snapshot_date = '{partition_key}'"
  target_column: churned
  feature_columns: [tenure_months, monthly_charges, total_charges, support_tickets]
  steps:
    - {id: imputed, op: impute, strategy: median}
    - {id: scaled,  op: scale,  method: standard}
    - {id: split,   op: split,  test_size: 0.2, stratify_column: churned, random_state: 42}
    - {id: trained, op: grid_search,
                    sklearn_class: "xgboost.XGBClassifier", task_type: classification,
                    param_grid: {n_estimators: [100, 300], max_depth: [4, 6, 8]}, cv: 5}
    # input: split (not scaled) -- 'split' is the step whose OWN output
    # carries the split column, needed by the very next step to filter to
    # held-out rows before evaluating. See "Avoiding train/test leakage" below.
    - {id: preds,      op: predict, model: trained, input: split}
    - {id: test_preds, op: filter, source: preds, predicate: "split == 'test'"}
    - {id: metrics,    op: evaluate, model: trained, input: test_preds, task_type: classification}
    - {id: imp,     op: importance, model: trained}
    - {id: saved,   op: save_model, model: trained, path: "/models/churn_{partition_key}.joblib"}
  outputs:
    assets: [preds, metrics, imp, saved]
    table_sinks:
      - {from: preds, resource_key: snowflake, table: churn_predictions,
         schema: ml_output, partition_column: prediction_date, if_exists: append}
```

## Avoiding train/test leakage

**`predict`/`predict_proba`/`evaluate`/`confusion_matrix`/`shap_values` do NOT auto-filter by the `split` column** that `split` creates -- only the train-family ops (`train`/`grid_search`/`random_search`/`bayesian_search`) filter to `split == 'train'` internally. If you `predict` on the full frame and hand that straight to `evaluate`, the resulting accuracy/f1/rmse/etc. is computed partly or fully on rows the model was already fit on -- no error, no warning, just an inflated, meaningless number.

The fix, shown in the quick example above: insert a `filter` step (`predicate: "split == 'test'"`) between `predict` and `evaluate`/`confusion_matrix`. Also make sure `predict`'s own `input:` actually has the `split` column available -- that's the `split` step's own output, not whatever ran before it (e.g. `scaled`), since the `split` column only gets added there.

## Op menu (40 total)

**Preprocessing** (9): `impute`, `scale`, `one_hot_encode`, `label_encode`, `tile_binning`, `outlier_clip`, `missing_indicator`, `quantile_transformer`, `power_transformer`

**Feature generation** (5): `date_features`, `polynomial_features`, `pca`, `tfidf`, `hashing_vectorizer`

**General ETL** (6): `filter`, `select`, `rename`, `cast`, `with_columns`, `join` — the same shape every bank/vendor-file transform needs (rename their columns, coerce types, derive a column, join a reference table) without writing custom Python. `join`'s `right:` accepts any `source:` kind (including `encrypted_file`, below), loaded the same way the pipeline's own input is.

**Feature selection** (3): `variance_threshold`, `correlation_filter`, `mutual_info_selection`

**Time-series** (2): `lag_features`, `rolling_window`

**Split + train** (5): `split`, `train`, `grid_search`, `random_search`, `bayesian_search`

**Evaluate + interpret** (7): `predict`, `predict_proba`, `evaluate`, `confusion_matrix`, `importance`, `cross_validate`, `shap_values`

**Persist + Registry** (3): `save_model` (joblib to disk), `register_model` (push a fitted model to MLflow / Snowflake Model Registry), `load_model` (load a versioned model from the Registry into a subsequent pipeline for scoring).

## MLOps: train once, predict often (via a Model Registry)

MLOps = keep training and inference on **separate schedules with a persisted model in between**, plus enough version discipline to roll back a bad model. `register_model` / `load_model` wire two Model Registry backends into the pipeline — no notebooks, no MLflow server code to maintain in your Dagster repo, no model artifacts to shuttle around.

```
  ┌──────────────────────┐        ┌─────────────────────┐        ┌───────────────────────┐
  │ Training pipeline    │        │ Model Registry      │        │ Inference pipeline    │
  │ (weekly cron)        │        │ (MLflow / Snowflake)│        │ (hourly cron)         │
  │                      │  fit + │                     │ load + │                       │
  │ features → train →   │──save─▶│ customer_churn      │◀─score─│ load_model → predict  │
  │   register_model     │        │   v_20260901_...    │        │   model_name: X       │
  │   model_name: X      │        │   v_20260908_... ◀──default  │   model_version: latest│
  │                      │        │   v_20260915_...    │        │                       │
  └──────────────────────┘        └─────────────────────┘        └───────────────────────┘
     writes new version              versioned + governed             reads default (or pin)
```

### `backend: mlflow` (default)

Requires a running MLflow tracking server. **`tracking_uri` (or `tracking_uri_env_var`) is required** — there is no silent fallback to `file:./mlruns/` because that directory vanishes on any ephemeral-disk runtime (Dagster+ Serverless, k8s pods, ECS tasks).

**Training pipeline (weekly):**

```yaml
steps:
  - id: split,   op: split, test_size: 0.2, stratify_column: churned, random_state: 42
  - id: trained, op: train, model_type: gradient_boosting, task_type: classification,
                  params: {n_estimators: 200, max_depth: 6}
  - id: eval,    op: evaluate, model: trained, input: split
  # ↓ persist to Registry
  - id: registered
    op: register_model
    model: trained
    backend: mlflow
    tracking_uri_env_var: MLFLOW_TRACKING_URI    # http://mlflow.internal:5000, databricks, sqlite:///...
    model_name: customer_churn
    # model_version: auto     # default; timestamp-based (v_20260909_123456)
    stage: Staging            # optional; MLflow stage
    description: "Weekly retrain — GBM(n=200,d=6)"
    tags: {trainer: ml_pipeline, dataset_version: v3}
outputs:
  assets: [trained, eval, registered]
```

**Inference pipeline (hourly, separate YAML):**

```yaml
steps:
  - id: model
    op: load_model
    backend: mlflow
    tracking_uri_env_var: MLFLOW_TRACKING_URI
    model_name: customer_churn
    # model_version: latest   # default; also accepts 'staging' | 'production' | literal 'v_20260909_123456'
  - id: preds
    op: predict
    model: model
    # `source: <upstream>` — this pipeline's own feature-prep steps land here
outputs:
  assets: [preds]
  csv_sinks: [{from: preds, path: /warehouse/predictions/{partition_key}.csv}]
```

### `backend: snowflake` — keep everything in the warehouse

Same op shape, different backend. Models live in the Snowflake Model Registry alongside your training data — same RBAC, audit log, replication. Requires a `connection:` dict (same shape as `snowpark_pipeline` — any field may end with `_env_var`).

```yaml
# Training pipeline (same as above, but registration hop swaps backends)
- id: registered
  op: register_model
  model: trained
  backend: snowflake
  connection:
    account_env_var:  SNOWFLAKE_ACCOUNT
    user_env_var:     SNOWFLAKE_USER
    password_env_var: SNOWFLAKE_PASSWORD
    role: TRANSFORMER
    warehouse: COMPUTE_WH
    database: ML
    schema:   MODELS
  # registry_database: ML         # optional — override session's current
  # registry_schema:   MODELS
  model_name: customer_churn
  stage: default                  # optional — promote to default version
  description: "Weekly retrain"
  tags: {trainer: ml_pipeline}
```

**Inference:**

```yaml
- id: model
  op: load_model
  backend: snowflake
  connection: {...same as above...}
  model_name: customer_churn
  # model_version: latest         # default; or literal 'v_20260909_123456'
- id: preds
  op: predict
  model: model
```

The loaded model is wrapped in a shim so downstream `predict` / `predict_proba` ops call it exactly like a freshly-trained sklearn estimator. No pipeline-side changes needed to switch backends.

### Backend picker

| Use MLflow when | Use Snowflake when |
|---|---|
| You already run an MLflow tracking server (or Databricks-managed MLflow) | You're a Snowflake shop and want the model registry inside Snowflake (RBAC, audit, replication all inherited) |
| You want the MLflow UI for browsing runs / models | You want zero extra infra to stand up |
| You need MLflow-flavored artifacts (pyfunc, ONNX, tensorflow, pytorch flavors) | Your inference runs inside Snowflake compute anyway |
| Cross-runtime portability (models scored from anywhere) | Compliance requires "models never leave Snowflake" |

Both backends use the same op names, same `model_name` / `model_version` fields, same `stage` / `description` / `tags`. Swap `backend:` to move between them.

### `bayesian_search` — Optuna TPE sampler

Reach for this instead of `random_search` when hyperparameter tuning has a real cost budget. Optuna's TPE (Tree-structured Parzen Estimator) uses each trial's result to guide the next — typically finds a near-best config in 20–40 trials vs 100+ for random search on the same distribution.

```yaml
- id: tuned
  op: bayesian_search
  task_type: classification
  model_type: gradient_boosting          # or `sklearn_class: xgboost.XGBClassifier`
  base_params: {random_state: 42}         # forwarded unchanged to every trial
  n_trials: 30
  cv: 5
  scoring: f1_weighted                    # optional; defaults to estimator's default scorer
  direction: maximize                     # or 'minimize' for regression MAE / MSE
  timeout: 3600                           # optional wall-clock cap in seconds
  random_state: 42
  param_space:
    n_estimators: {type: int,   low: 50, high: 300}
    max_depth:    {type: int,   low: 3,  high: 15}
    learning_rate: {type: float, low: 0.01, high: 0.3, log: true}
    subsample:    {type: float, low: 0.6, high: 1.0}
    booster:      {type: categorical, choices: [gbtree, dart]}
```

Returns the refit best estimator. `experiment_tracking:` (see below) logs the best params + best CV score automatically.

## Experiment tracking — MLflow / W&B declared once

Opt-in top-level `experiment_tracking:` block. Any `train`, `evaluate`, `cross_validate`, `grid_search`, `random_search`, or `bayesian_search` step in the pipeline auto-logs params + metrics through both backends.

```yaml
experiment_tracking:
  mlflow:
    tracking_uri_env_var: MLFLOW_TRACKING_URI      # http://mlflow.internal / sqlite:///... / etc.
    experiment_name: churn_v3
    run_name_template: "{prefix}_{partition_key}"  # placeholders: prefix / partition_key / run_id
    log_model: true                                 # persist the fitted best estimator as an artifact
    tags:
      env: prod
      owner: analytics-team

  wandb:
    project_env_var: WANDB_PROJECT
    api_key_env_var: WANDB_API_KEY
    run_name_template: "{prefix}_{run_id}"
    tags: [ml_pipeline]
```

**Silently no-ops when the library isn't installed** — declare both backends in the YAML, install `mlflow` in dev, add `wandb` later in prod. No code change.

**Metric prefixing** — every step's metrics are logged as `{step_id}.{metric_name}` so multiple `evaluate` steps (train + validation + test) can share a run without collisions. Example logged names: `tuned.n_estimators`, `tuned.max_depth`, `metrics.accuracy`, `metrics.f1`, `cv.cv_mean_test_score`.

**Fine-grained mlflow toggles** — `mlflow.log_params: false` / `log_metrics: false` opt OUT of those specific calls (both default `true`); `mlflow.log_artifacts: true` opts IN to logging every step's output DataFrame as an `mlflow.log_table` artifact (default `false` -- this can get large fast on a long pipeline, so it's opt-in, not opt-out like params/metrics). None of these three have a wandb equivalent — wandb logging is unconditional for params/metrics, and `log_model`/`log_artifacts`-style automatic uploads are deliberately left to your own code there (wandb storage quotas are easy to blow through with auto-uploads).

**`grid_search`/`random_search`/`bayesian_search` also log `best_cv_score`** (both to step metadata and, when a tracker is active, as a metric) — the winning cross-validation score the search actually optimized for, not just the refit estimator's params.

## Rich metadata (emitted on every step listed in `outputs.assets`)

Every step emits a bundle of typed `MetadataValue`s so Dagster+ Insights can turn them into dashboards + alerts.

| Field | Type | Emitted from |
|---|---|---|
| `elapsed_seconds` | Float | every step |
| `rows`, `cols` | Int | any step returning a DataFrame |
| `model_class` | Text | train / *_search |
| `n_estimators`, `max_depth`, `learning_rate`, ... | Int / Float | train / *_search (hyperparameter names come from the discovered params) |
| `accuracy`, `f1`, `precision`, `recall`, `roc_auc` (classification) | Float | `evaluate` |
| `mae`, `rmse`, `r2`, `explained_variance` (regression) | Float | `evaluate` |
| `cv_mean_test_score`, `cv_std_test_score`, `cv_folds` | Float / Int | `cross_validate` |
| `top_feature`, `top_importance` | Text / Float | `importance` |

Promote any of these to a Dagster+ Insights custom metric via the UI — one click, no code.

**Persistence** (1): `save_model`

## Model support

**First-class enum** (`model_type: ...`):
- `decision_tree` / `random_forest` / `gradient_boosting` — sklearn tree ensembles (classification + regression)
- `logistic_regression` — sklearn LogisticRegression
- `kmeans` — sklearn KMeans (clustering)

**Escape hatch** (`sklearn_class: "..."`): any estimator with `.fit()` / `.predict()` — XGBoost, LightGBM, HistGradientBoosting, catboost, any custom class.

## Known limitations

**`feature_columns:` is a single static list, frozen at component-definition time.** Every `train`/`grid_search`/`random_search`/`bayesian_search`/`predict`/`predict_proba`/`evaluate`/`confusion_matrix`/`shap_values`/`cross_validate` step uses the same, unchanging `feature_columns:` you declared at the top level. Ops that CHANGE the column set mid-pipeline (`one_hot_encode`, `pca`, `tfidf`, `hashing_vectorizer`, `correlation_filter`, `variance_threshold`, `mutual_info_selection`) don't reconcile with it automatically -- if you use any of these, you're responsible for keeping `feature_columns:` in sync yourself (e.g. listing the post-encoding column names). **Drift between what a feature-generating/selecting op actually produced and what `feature_columns:` still says is now caught with a clear error** naming the exact missing column(s) and the step that hit them, instead of a raw pandas `KeyError` deep inside sklearn -- you still have to fix `feature_columns:` yourself, but you'll know immediately which columns are wrong and where.

## Sources — where the data comes from

| kind | Config | Use case |
|---|---|---|
| `url` | `{kind: url, url: ..., delimiter: ','}` | Remote CSVs, public datasets |
| `file` | `{kind: file, path: ..., delimiter: ','}` | Local CSV files |
| `url`/`file` | `header`, `quotechar`, `dtype_overrides` | CSV declared-type read options -- see below |
| `warehouse_query` | `{kind: warehouse_query, resource_key: snowflake, sql: "..."}` | **Production ML** — any Dagster resource with `.get_engine()` or `.get_connection()` |
| `upstream_asset` | `{kind: upstream_asset, upstream_asset_key: raw/events}` | Chain the pipeline downstream of any other Dagster asset |
| `encrypted_file` | `{kind: encrypted_file, path: ..., format: csv, key_source: raw_key\|kms, raw_key_env_var: ..., kms_key_ids: ..., key_id: ..., encryption_context: {...}}` | Envelope-decrypt a whole file (real AWS Encryption SDK — raw key or KMS) before parsing it. File-level, not cell-level — see [`FieldEncryptionComponent`](../../../transforms/field_encryption/README.md) for per-column encryption on already-tabular data. |

### CSV declared-type reads (`kind: file`/`url`)

```yaml
source:
  kind: file
  path: "incoming/orders.csv"
  header: 0                  # default (first row is the header); set null for a headerless file
  quotechar: "'"              # default pandas' own '"'
  dtype_overrides:
    account_code: object     # pin a column's type -- without this, a zero-padded code
    customer_id: string      # column like "001" silently becomes the integer 1 under
                              # pandas' own schema inference
```

`header` and `quotechar` are pandas' own `read_csv` kwarg names, passed straight through (`quotechar` only
when set). `dtype_overrides` values are pandas dtype NAMES as plain strings (`object`/`string`, `Int64`,
`float64`, `category`, ...) passed as pandas' own `dtype=` kwarg. Only the columns you list are pinned;
every other column is still inferred normally. Same idea as `polars_pipeline`'s `has_header`/`quote_char`/
`schema_overrides` CSV source options, adapted to pandas dtype names for this pandas-based pipeline.

## Sinks — where the outputs go

| kind | Config | Notes |
|---|---|---|
| `assets` (required) | `[step_id, step_id, ...]` | Step outputs become first-class Dagster assets |
| `csv_sinks` | `[{from: step_id, path: /path/to.csv}]` | Path is `{partition_key}`-aware |
| `parquet_sinks` | `[{from: step_id, path: s3://.../file.parquet}]` | Same shape as csv_sinks |
| `table_sinks` | `[{from: step_id, resource_key: snowflake, table: t, schema: s, if_exists: append, partition_column: date}]` | Write back to warehouse via same resource interface. `partition_column` enables the "single table + partition col" pattern. |
| `encrypted_file_sinks` | `[{from: step_id, path: ..., format: csv, key_source: raw_key\|kms, raw_key_env_var: ..., kms_key_ids: ..., key_id: ..., encryption_context: {...}}]` | Serializes the step's DataFrame, then envelope-encrypts the WHOLE file before writing. Same mechanism as the `encrypted_file` source, in reverse. |

## Partitioning

`MLPipelineComponent` is fully partition-aware. `{partition_key}` templates in source SQL / URL / path get substituted at compute time; sinks get the same treatment. For warehouse table sinks, `partition_column:` writes the partition key as a column on every row (Pattern B — the analytics-friendly default).

Declare partitions via `post_processing:`:

```yaml
type: dagster_community_components.MLPipelineComponent
attributes:
  asset_name_prefix: churn
  source: {kind: warehouse_query, resource_key: snowflake, sql: "SELECT * FROM analytics.customer_features"}
  target_column: churned
  feature_columns: [tenure_months, monthly_charges, support_tickets]
  steps:
    - {id: split,   op: split, test_size: 0.2, stratify_column: churned, random_state: 42}
    - {id: trained, op: train, sklearn_class: "sklearn.ensemble.RandomForestClassifier", task_type: classification}
  outputs:
    assets: [trained]

post_processing:
  assets:
    - target: "*"
      attributes:
        partitions_def: {type: daily, start_date: "2025-01-01"}
        automation_condition: "{{ dg.AutomationCondition.eager() }}"
        tags: {tier: gold, team: ml-platform}
        owners: ["ml-team@company.com"]
```

**Or declare partitioning natively** on the component itself, via `partition_type` (single-axis: `daily`/`weekly`/`monthly`/`hourly`/`cron`/`static`/`dynamic` — same field names/shapes as `polars_pipeline`'s) or `partition_dimensions` (2+ axes build a `MultiPartitionsDefinition`). This is the shape a multi-tenant file-batch pattern needs — e.g. one asset shared across ~100 banks, partitioned on `(bank, batch_day)` instead of one dynamic partition per file (which blows past Dagster's partition-count guidance at any real file-arrival volume — see [`examples/bank_file_batch_ingestion.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/bank_file_batch_ingestion.md) for the full math):

```yaml
type: dagster_community_components.MLPipelineComponent
attributes:
  asset_name_prefix: bank_batch
  source:
    kind: encrypted_file
    path: "./incoming/{bank}/batch.enc"   # {partition_key} substitution applies the same way here
    format: csv
    key_source: raw_key
    raw_key_env_var: BANK_FILE_KEY
  target_column: amount
  feature_columns: [amount]
  partition_dimensions:
    - {name: bank, type: static, values: [acme-bank, globex-bank]}
    - {name: batch_day, type: daily, start: "2025-01-01"}
  steps:
    - {id: renamed, op: rename, columns: {acct_no: account_id}}
    - {id: typed, op: cast, source: renamed, columns: {amount: float, posted_at: datetime}}
  outputs:
    assets: [typed]
    encrypted_file_sinks:
      - {from: typed, path: "./staging/{bank}_{batch_day}.enc", key_source: raw_key, raw_key_env_var: BANK_FILE_KEY}
```

One asset, one `multi_asset` materialization per `(bank, batch_day)` — decrypt → transform → re-encrypt → stage, with no hand-rolled Python asset.

## Per-step resume (`can_subset=True`)

When a downstream step fails or you only need to re-run one output, materialize a strict subset of the pipeline's asset outputs and only the steps transitively needed for those outputs execute. No re-training when you just want new predictions; no re-loading source data when only feature engineering changed.

```bash
# Only re-run `mldemo_predictions` (skips split + train if they've already run
# and only pulls their upstream from state; when they haven't run for this
# partition, they're pulled in transitively via the step-dep closure).
dg launch --assets mldemo_predictions
```

Under the hood: `MLPipelineComponent` builds a step-dep DAG at load time from each step's `source` / `input` / `model` references (plus the implicit `_last_frame_id` fallback for FRAME/APPLY ops without an explicit source). At runtime, `context.selected_output_names` triggers closure computation — only the needed subset runs; sinks whose upstream step was skipped are silently dropped from that run. You can resume any step without splitting the pipeline into N `@asset` decorators.

## Watching the steps

**`step_previews: true`** shows what every step did to the data, in each asset's `ml/step_previews` metadata and in the run's log.

```yaml
step_previews: true
step_preview_rows: 5      # 0 shows only counts and columns
```

There is a section per step: a dataset's row count, columns and first rows, or a model's class with the numbers its training step reported. Every asset in `outputs.assets` shows the steps it was made from; in pipeline mode the pipeline's asset shows them all. The sample rows are stored in Dagster's event log, so for sensitive data leave previews off or set `step_preview_rows: 0`.

## Pipeline mode: control flow and run-config parameters (optional)

The same ML ops can run through the pipeline interpreter shared with `pandas_pipeline`, `polars_pipeline`, `warehouse_pipeline`, `pyspark_pipeline`, `snowpark_pipeline`, `snowflake_pipeline` and `databricks_pipeline`. That adds control flow around them:

- parameters from run config
- variables
- `foreach` / `if` / `switch` / `until` / `execute_pipeline`
- `depends_on` with `Succeeded` / `Failed` / `Completed` / `Skipped`
- per-step `retry` and `timeout_seconds`
- `lookup`, `write`, `call_python`, `invoke_component`

The component switches to pipeline mode when you set `parameters`, `variables`, `pipelines`, `global_parameters` or `pipeline_outputs`, or use any of those steps or `depends_on` / `retry` / `timeout_seconds`. Without them, the classic step list above runs exactly as before.

**Quality gate.** Publish predictions only if the held-out accuracy clears a bar chosen at launch:

```yaml
attributes:
  asset_name_prefix: churn
  source: {kind: file, path: data/customers.csv}
  target_column: churned
  feature_columns: [tenure, monthly_spend, support_tickets]
  parameters:
    min_accuracy: {type: float, default: 0.8}
  variables:
    verdict: ""
  steps:
    - {id: split, op: split, test_size: 0.2, random_state: 42}
    - {id: model, op: train, model_type: random_forest, task_type: classification}
    - {id: preds, op: predict, model: model, input: split}
    - {id: test_rows, op: filter, source: preds, predicate: "split == 'test'"}
    - {id: eval, op: evaluate, model: model, input: test_rows}
    - name: gate
      op: if
      depends_on: eval
      condition: "@greaterOrEquals(activity('eval').output.accuracy, pipeline().parameters.min_accuracy)"
      if_true:
        - {name: publish, op: write, from: preds, path: out/churn_scores.parquet, asset_key: churn_scores}
      if_false:
        - {name: hold, op: set_variable, variable: verdict, value: "held back"}
  pipeline_outputs:
    accuracy: "@activity('eval').output.accuracy"
  outputs:
    assets: [eval, model]
```

**One model per segment.** Inside a `foreach`, each iteration keeps its own DataFrames and its own trained model:

```yaml
  parameters:
    regions: {type: array, default: [EU, US, APAC]}
  steps:
    - name: per_region
      op: foreach
      items: "@pipeline().parameters.regions"
      batch_count: 3
      steps:
        - {id: rows, op: filter, source: source, predicate: "region == @{item()}"}
        - {id: model, op: train, model_type: gradient_boosting, task_type: classification}
        - {id: eval, op: evaluate, model: model, input: rows}
        - {name: save, op: write, from: eval, path: "out/eval_@{item()}.csv", depends_on: eval}
```

How it works:

- An ML step reads the DataFrame named by `source:` / `input:` (any earlier step id, or `source` for the component's own source). Without one, it reads the most recent DataFrame in its scope, as in the classic list. A model is named by `model:`.
- A step's metrics are its output: `@activity('eval').output.accuracy` / `.f1` / `.r2`, `.metrics`, `@activity('cv').output.cv_mean_test_score`, `.best_cv_score` after a search, `.modelClass` after `train`. Every step's metrics are also in the `ml/step_metrics` metadata.
- `@{...}` inside a pandas expression (`filter`'s `predicate`, `with_columns`' `columns`) becomes a Python literal, so a run-config value is always data, never code.
- A step can set its own `target_column` / `feature_columns`.
- Data steps (`{id, source: {...}}`) load more data with the same source kinds, plus `kind: ref`.
- `filter` with `items:` filters a list; with `predicate:` it is the DataFrame filter.

What it adds:

- one asset, `<prefix>_pipeline`, carrying the step log, metrics, variables and outputs
- `outputs.assets` (top-level step ids) as their own assets, holding DataFrames or models
- `write` steps with `asset_key` as their own assets
- `outputs.csv_sinks` / `parquet_sinks` still write

The differences from the classic mode:

- Table and encrypted-file sinks are `write` steps (`path`, or `table` with `resource_key`).
- The asset is not subsettable, because control flow decides at run time which steps run.

## Walkthrough

Full end-to-end demo + comparison against 7 alternative shapes (raw `@dg.asset`, `@op`+`@graph_multi_asset`, component-per-stage, etc.):

- [`wine_ml.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/wine_ml.md) — shape-selector index
- [`wine_ml_pipeline_component.md`](https://github.com/eric-thomas-dagster/dagster-community-components-cli/blob/main/examples/wine_ml_pipeline_component.md) — this component's walkthrough

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name_prefix` | `str` | Prefix for emitted asset names. Each step listed in outputs.assets becomes '{prefix}_{step_id}'. |
| `steps` | `List[Dict[str, Any]]` | Ordered pipeline steps. Each step: {id, op, ...op-specific args}. Steps chain by id — a step with `source: <id>` uses that step's output; omit `source:` and it defaults to the most recent DataFrame in state. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `parameters` | `Dict[str, Any]` | — | Pipeline mode: pipeline parameters, {name: {type, default, description}} or {name: default}. They become the asset's run config; read them as @pipeline().parameters.<name> in any step field. Setting parameters, variables… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"ml"` | Group name for emitted assets. |
| `kinds` | `List[str]` | — | Kinds for the emitted assets (default: ['python', 'ml']). |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Tags on the emitted assets. |
| `owners` | `List[str]` | — | Owners on the emitted assets. |
| `description` | `str` | — | Description on the emitted assets. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Single-axis partitioning: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'cron' / 'static' / 'dynamic' / None for unpartitioned. Set this OR partition_dimensions, not both. |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for daily/weekly/monthly/hourly/cron. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values (or a YAML list) for partition_type='static', e.g. 'us,eu,asia'. |
| `partition_cron_schedule` | `str` | — | Cron expression for partition_type='cron', e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | Partition-key format string for partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | end_offset passed to the time-window partitions definition (daily/weekly/monthly/hourly/cron). |
| `partition_timezone` | `str` | — | Timezone for time-window partitions (daily/weekly/monthly/hourly/cron). |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-dimensional partitioning — a list of {name, type, start?, values?, cron_schedule?, dynamic_partition_name?, end_offset?, timezone?} dimension specs (same per-axis shape as partition_type/partition_start/etc. above… _(full docs in schema.json + component README)_ |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `target_column` | `str` | — | Column to predict. In pipeline mode a step can set its own target_column. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `source` | `Dict[str, Any]` | — | Data source. Shapes: {kind: url, url: '...', delimiter: ',', header?, quotechar?, dtype_overrides?} \| {kind: file, path: '...', delimiter: ',', header?, quotechar?, dtype_overrides?} \| {kind: upstream_asset, upstream_a… _(full docs in schema.json + component README)_ |
| `feature_columns` | `List[str]` | — | Feature columns for training + prediction. In pipeline mode a step can set its own feature_columns. |
| `outputs` | `Dict[str, Any]` | — | Output declaration. Shape: {assets: [<step_ids>], csv_sinks: [{from: <step_id>, path: <path>}]}. `assets:` step outputs become first-class Dagster assets; `csv_sinks:` writes side-outputs to disk without creating assets. |
| `variables` | `Dict[str, Any]` | — | Pipeline mode: variables, {name: {type, default}} or {name: default}; set_variable / append_variable change them, @variables('<name>') reads them. |
| `pipelines` | `Dict[str, Dict[str, Any]]` | — | Pipeline mode: child pipelines for execute_pipeline steps, {name: {parameters, variables, steps, outputs}}. |
| `step_previews` | `bool` | `false` | Show what every step did to the data: rows and columns after its source and after each operation, and a few sample rows, as the `ml/step_previews` metadata and in the run's log. The sample rows are stored in Dagster's ev… _(full docs in schema.json + component README)_ |
| `step_preview_rows` | `int` | `5` | Sample rows per step with step_previews. 0 shows only counts and columns. |
| `pipeline_name` | `str` | — | The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column. |
| `global_parameters` | `Dict[str, Any]` | — | Pipeline mode: factory-wide values, read as @pipeline().globalParameters.<name>. |
| `pipeline_outputs` | `Dict[str, Any]` | — | Pipeline mode: values recorded when the pipeline finishes, {name: '@expression'}; shown in metadata. |
| `experiment_tracking` | `Dict[str, Any]` | — | Experiment-tracker config. Auto-logged from train / evaluate / cross_validate / grid_search / random_search / bayesian_search steps. Two backends (either OR both): `mlflow:` — `{tracking_uri_env_var, experiment_name, run… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition when partition_type='dynamic'. |

[//]: # (FIELDS:END)
