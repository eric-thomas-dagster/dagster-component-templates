"""MLPipelineComponent — single-asset multi-step ML pipeline.

Same "pipeline component" shape as `polars_pipeline`, `warehouse_pipeline`,
`pyspark_pipeline`, `snowpark_pipeline`: **one YAML file declares the whole
pipeline**, `steps:` list defines the DAG in reading order, `outputs:`
declares which step outputs become first-class Dagster assets and where side
CSVs get written.

Example (Wine ML pipeline in one component):

    type: dagster_community_components.MLPipelineComponent
    attributes:
      asset_name_prefix: wine_ml
      source:
        kind: url
        url: "https://archive.ics.uci.edu/ml/machine-learning-databases/wine-quality/winequality-red.csv"
        delimiter: ";"
      target_column: quality
      feature_columns:
        - fixed acidity
        - volatile acidity
        - citric acid
        # ... 8 more
      steps:
        - {id: scaled,  op: scale, method: standard}
        - {id: split,   op: split, test_size: 0.2, stratify_column: quality, random_state: 42}
        - {id: trained, op: train, model_type: decision_tree, task_type: classification, params: {max_depth: 6}}
        # input: split (not scaled) -- 'split' is the step whose OWN output
        # carries the split column; predicting off 'scaled' would lose it,
        # making a leakage-safe evaluate downstream (filter to split=='test'
        # first) impossible. See the `evaluate`/`confusion_matrix` gotcha
        # documented in README.md.
        - {id: preds,   op: predict, model: trained, input: split}
        - {id: imp,     op: importance, model: trained}
        - {id: cv,      op: cross_validate, source: scaled, model_type: decision_tree,
                        task_type: classification, params: {max_depth: 6}, cv: 5}
      outputs:
        assets: [preds, imp, cv]
        csv_sinks:
          - {from: preds, path: /tmp/wine_predictions.csv}
          - {from: imp,   path: /tmp/wine_importance.csv}
          - {from: cv,    path: /tmp/wine_cv.csv}

Standardization — that's the point. Every ML pipeline in the org uses
the same YAML shape, the same ops, the same output conventions.
Reviewers, tests, and CI can validate against ONE schema.

Op coverage (40 ops total -- see README.md's "Op menu" for the full
categorized list):

- Ingestion:          url | file | upstream_asset | warehouse_query | dataframe |
                      encrypted_file (envelope-decrypt a whole file via the real
                      AWS Encryption SDK before parsing it -- raw_key or KMS)
- Preprocessing (9):  impute, scale, one_hot_encode, label_encode, tile_binning,
                      outlier_clip, missing_indicator, quantile_transformer,
                      power_transformer
- Feature gen (5):    date_features, polynomial_features, pca, tfidf,
                      hashing_vectorizer
- General ETL (6):    filter, select, rename, cast, with_columns, join --
                      the same shape every bank/vendor-file transform needs
                      (rename their columns, coerce types, derive a column,
                      join a reference table) without writing custom Python
- Time-series (2):    lag_features, rolling_window
- Split + train (5):  split, train, grid_search, random_search, bayesian_search
- Evaluate (7):       predict, predict_proba, evaluate, confusion_matrix,
                      importance, cross_validate, shap_values
- Persist + Registry (3): save_model, register_model, load_model
- Sinks:              csv_sinks, parquet_sinks, table_sinks, encrypted_file_sinks
                      (envelope-encrypt a DataFrame's serialized bytes before
                      writing -- the `join`/`rename`/`cast`/encrypted-file trio
                      together cover "decrypt -> transform -> re-encrypt -> stage"
                      as ONE multi_asset materialization, no hand-rolled Python
                      asset needed -- see examples/bank_file_batch_ingestion.md
                      in the dagster-community-components-cli repo)

Partitioning: `partition_type` (single-axis: daily/weekly/monthly/hourly/cron/
static/dynamic) OR `partition_dimensions` (a list of the same axis shapes --
2+ entries build a MultiPartitionsDefinition, e.g. `[{name: bank, type: static,
values: [...]}, {name: batch_day, type: daily, start: ...}]`). Same field
names/shapes as `polars_pipeline`'s partitioning, for consistency across the
pipeline-component family.

**Gotcha**: `evaluate`/`confusion_matrix`/`shap_values` do NOT auto-filter
to a `split`-column test subset -- if you `predict` on the full
(train+test) frame and hand that straight to `evaluate`, you'll get
metrics computed partly or fully on rows the model was fit on. Insert a
`filter` step (`predicate: "split == 'test'"`) between `predict` and
`evaluate` when you want honest held-out metrics, exactly as this
docstring's own example does NOT currently need to (it has no
`evaluate`/`confusion_matrix` step), but README.md's fuller example does.

Model type coverage:

- First-class enum (task-aware): decision_tree, random_forest,
  gradient_boosting, logistic_regression, kmeans.
- Escape hatch: `sklearn_class: "sklearn.ensemble.HistGradientBoostingClassifier"`
  — any sklearn-compatible estimator (or any estimator with .fit / .predict).
- `params:` dict is forwarded to the model constructor unchanged.
"""
import contextlib
import importlib
import re
from io import StringIO
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field


# ── Model registry — first-class enum → sklearn class path ──────────────

_MODEL_REGISTRY: Dict[tuple[str, str], str] = {
    ("decision_tree",       "classification"): "sklearn.tree.DecisionTreeClassifier",
    ("decision_tree",       "regression"):     "sklearn.tree.DecisionTreeRegressor",
    ("random_forest",       "classification"): "sklearn.ensemble.RandomForestClassifier",
    ("random_forest",       "regression"):     "sklearn.ensemble.RandomForestRegressor",
    ("gradient_boosting",   "classification"): "sklearn.ensemble.GradientBoostingClassifier",
    ("gradient_boosting",   "regression"):     "sklearn.ensemble.GradientBoostingRegressor",
    ("logistic_regression", "classification"): "sklearn.linear_model.LogisticRegression",
    ("kmeans",              "clustering"):     "sklearn.cluster.KMeans",
}


def _resolve_model_class(model_type: Optional[str], sklearn_class: Optional[str], task_type: str):
    """Map a first-class enum OR sklearn_class dotted path to an estimator class."""
    if sklearn_class:
        module_path, class_name = sklearn_class.rsplit(".", 1)
        mod = importlib.import_module(module_path)
        return getattr(mod, class_name)
    if not model_type:
        raise ValueError("either model_type or sklearn_class must be set")
    key = (model_type, task_type)
    if key not in _MODEL_REGISTRY:
        raise ValueError(
            f"unsupported model_type={model_type!r} for task_type={task_type!r}; "
            f"valid combos: {sorted(_MODEL_REGISTRY.keys())}. "
            f"Use `sklearn_class:` for any other estimator."
        )
    return _resolve_model_class(None, _MODEL_REGISTRY[key], task_type)


# ── Ingestion executors ────────────────────────────────────────────────

def _apply_partition_template(s: str, partition_key: Optional[str]) -> str:
    """Substitute `{partition_key}` and `{partition_date}` in a string template.

    Safe for non-partitioned assets (returns the string unchanged if partition_key
    is None or the template has no placeholders). Wraps in a try/format_map so
    unknown placeholders are preserved as literals rather than raising.
    """
    if not partition_key or not s or "{" not in s:
        return s
    class _SafeDict(dict):
        def __missing__(self, key):  # pragma: no cover - defensive
            return "{" + key + "}"
    try:
        return s.format_map(_SafeDict({
            "partition_key": str(partition_key),
            "partition_date": str(partition_key),
        }))
    except Exception:
        return s


def _build_partitions_def(
    partition_type: Optional[str], partition_start: Optional[str],
    partition_values: Optional[Any], dynamic_partition_name: Optional[str],
    partition_dimensions: Optional[List[Dict[str, Any]]],
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Partition-def builder — same field names/shape as polars_pipeline's,
    for consistency across the pipeline-component family. `partition_dimensions`
    (a list of {name, type, ...}) builds a MultiPartitionsDefinition when more
    than one axis is given; `partition_type` is the single-axis shorthand.
    Set one or the other, not both."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError(
            "ml_pipeline: set either partition_type OR partition_dimensions, not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":   return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":  return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":  return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})
    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start")
    if partition_type == "daily":   return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":  return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":  return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# ── File-level envelope encryption (AWS Encryption SDK) — a fresh, independent
# copy of the same mechanism FieldEncryptionComponent uses at the DataFrame-CELL
# level (transforms/field_encryption/component.py), here operating on whole
# FILE bytes instead. Per this repo's house rule, this is NOT imported from
# that component — a deliberate duplicate. See that component's module
# docstring for the same StreamSets-ciphertext-compatibility caveat: this is a
# real, standards-compliant AWS ESDK implementation, but interop with
# ciphertext some OTHER tool already produced is unverified unless you've
# confirmed the exact plaintext layout independently.
def _build_file_key_provider(key_source: str, raw_key_env_var, kms_key_ids, key_id: str):
    import base64
    import os

    import aws_encryption_sdk
    from aws_encryption_sdk.identifiers import EncryptionKeyType, WrappingAlgorithm
    from aws_encryption_sdk.internal.crypto.wrapping_keys import WrappingKey
    from aws_encryption_sdk.key_providers.raw import RawMasterKeyProvider

    if key_source == "raw_key":
        raw_key_b64 = os.environ.get(raw_key_env_var or "", "")
        if not raw_key_b64:
            raise ValueError(f"raw_key_env_var {raw_key_env_var!r} is unset or empty.")
        raw_key_bytes = base64.b64decode(raw_key_b64)

        class _StaticRawMasterKeyProvider(RawMasterKeyProvider):
            provider_id = "ml-pipeline-file-encryption-raw"

            def __new__(cls, *args, **kwargs):
                return super(RawMasterKeyProvider, cls).__new__(cls)

            def __init__(self_mk, **kwargs):
                RawMasterKeyProvider.__init__(self_mk, **kwargs)

            def _get_raw_key(self_mk, kid):
                return WrappingKey(
                    wrapping_algorithm=WrappingAlgorithm.AES_256_GCM_IV12_TAG16_NO_PADDING,
                    wrapping_key=raw_key_bytes,
                    wrapping_key_type=EncryptionKeyType.SYMMETRIC,
                )

        key_provider = _StaticRawMasterKeyProvider()
        key_provider.add_master_key(key_id)
        return key_provider
    kms_ids = kms_key_ids if isinstance(kms_key_ids, list) else [kms_key_ids]
    return aws_encryption_sdk.StrictAwsKmsMasterKeyProvider(key_ids=kms_ids)


def _file_decrypt_bytes(ciphertext: bytes, key_provider, encryption_context: dict) -> bytes:
    import aws_encryption_sdk

    esdk_client = aws_encryption_sdk.EncryptionSDKClient(
        commitment_policy=aws_encryption_sdk.CommitmentPolicy.REQUIRE_ENCRYPT_REQUIRE_DECRYPT
    )
    plaintext, header = esdk_client.decrypt(source=ciphertext, key_provider=key_provider)
    for k, v in (encryption_context or {}).items():
        if header.encryption_context.get(k) != v:
            raise ValueError(f"encryption_context mismatch: expected {k}={v!r}, got {header.encryption_context.get(k)!r}")
    return plaintext


def _file_encrypt_bytes(plaintext: bytes, key_provider, encryption_context: dict) -> bytes:
    import aws_encryption_sdk

    esdk_client = aws_encryption_sdk.EncryptionSDKClient(
        commitment_policy=aws_encryption_sdk.CommitmentPolicy.REQUIRE_ENCRYPT_REQUIRE_DECRYPT
    )
    ciphertext, _header = esdk_client.encrypt(
        source=plaintext, key_provider=key_provider, encryption_context=encryption_context or {},
    )
    return ciphertext


def _ingest(source_config: dict, context, partition_key: Optional[str] = None) -> Any:
    """Return a pandas DataFrame from the source config.

    Partition-aware: `{partition_key}` placeholders in `url` / `path` / `sql`
    are substituted from `context.partition_key` at compute time.

    Cloud URLs supported via fsspec — `s3://bucket/key.csv`,
    `gs://bucket/key.csv`, `az://container/blob.csv`, `abfs://` etc. all
    just work IF the right fsspec backend is installed (`pip install s3fs`
    / `gcsfs` / `adlfs`). pandas' read_csv routes URL fetches through
    fsspec transparently.
    """
    import pandas as pd
    kind = source_config.get("kind", "url")
    if kind in ("url", "file"):
        # Unified: pd.read_csv handles local paths, http(s):// URLs, and
        # cloud URLs (s3://, gs://, az://, abfs://) via fsspec — no need
        # for a separate requests.get() codepath.
        #
        # Declared-type read options -- matching the same gap closed in
        # polars_pipeline (commit 119035e73) against Azure Data Factory's
        # Copy activity: pandas' own default schema INFERENCE on this
        # read_csv call can't pin a column's type, so a zero-padded code
        # column like "001" silently becomes the integer 1 with no
        # override. `header` and `quotechar` are pandas' own read_csv kwarg
        # names, passed straight through; `dtype_overrides` is a
        # {column: pandas dtype name string} mapping passed as pandas' own
        # `dtype=` kwarg -- only the listed columns are pinned, every other
        # column is still inferred normally.
        raw = source_config.get("url") or source_config.get("path")
        if not raw:
            raise ValueError(f"ml_pipeline source kind={kind!r} requires `url` or `path`")
        path = _apply_partition_template(raw, partition_key)
        storage_options = source_config.get("storage_options")
        read_kwargs: Dict[str, Any] = {
            "sep": source_config.get("delimiter", ","),
            "header": source_config.get("header", 0),
        }
        if storage_options:
            read_kwargs["storage_options"] = storage_options
        quotechar = source_config.get("quotechar")
        if quotechar is not None:
            read_kwargs["quotechar"] = quotechar
        dtype_overrides = source_config.get("dtype_overrides")
        if dtype_overrides:
            read_kwargs["dtype"] = dtype_overrides
        return pd.read_csv(path, **read_kwargs)
    if kind == "upstream_asset":
        # Loaded by Dagster via IO manager and passed as an arg to the pipeline;
        # this function is only called for kind=url|file. See build_defs wiring.
        raise RuntimeError("upstream_asset ingest is handled by Dagster IO manager")
    if kind == "dataframe":
        # In-process DataFrame supplied programmatically (used from Python instantiation).
        return source_config["dataframe"]
    if kind == "warehouse_query":
        # Execute SQL via a Dagster resource that exposes .get_engine() (SQLAlchemy)
        # OR .get_connection() (DB-API). Works out-of-the-box with the community
        # resources: postgres_resource, mysql_resource, mssql_resource,
        # snowflake_resource, bigquery_resource, and any custom resource that
        # implements the same interface.
        #
        # Partition-aware: `{partition_key}` in `sql:` gets substituted before
        # execution. Enables per-partition SQL like:
        #   sql: "SELECT * FROM events WHERE event_date = '{partition_key}'"
        resource_key = source_config["resource_key"]
        sql = _apply_partition_template(source_config["sql"], partition_key)
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            engine = resource.get_engine()
            return pd.read_sql(sql, engine)
        if hasattr(resource, "get_connection"):
            # get_connection() is a @contextmanager (confirmed live against
            # dagster_duckdb.DuckDBResource) -- calling it without `with`
            # hands back a _GeneratorContextManager, not a connection, and
            # pd.read_sql fails with AttributeError. Must be entered via `with`.
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy) "
            f"or .get_connection() (DB-API); got {type(resource).__name__}"
        )
    if kind == "encrypted_file":
        # Decrypt a whole FILE's bytes (envelope-encrypted via the real AWS
        # Encryption SDK — see _build_file_key_provider above) before parsing
        # it into a DataFrame. Distinct from FieldEncryptionComponent, which
        # encrypts/decrypts individual DataFrame CELLS after the data is
        # already tabular — this operates one level earlier, on the raw file.
        raw_path = source_config.get("path")
        if not raw_path:
            raise ValueError("ml_pipeline source kind='encrypted_file' requires `path`")
        path = _apply_partition_template(raw_path, partition_key)
        with open(path, "rb") as f:
            ciphertext = f.read()
        key_provider = _build_file_key_provider(
            source_config.get("key_source", "raw_key"),
            source_config.get("raw_key_env_var"),
            source_config.get("kms_key_ids"),
            source_config.get("key_id", "ml-pipeline-file-key"),
        )
        plaintext = _file_decrypt_bytes(ciphertext, key_provider, source_config.get("encryption_context") or {})
        fmt = source_config.get("format", "csv")
        if fmt == "csv":
            return pd.read_csv(StringIO(plaintext.decode("utf-8")), sep=source_config.get("delimiter", ","))
        if fmt == "json":
            return pd.read_json(StringIO(plaintext.decode("utf-8")))
        if fmt == "parquet":
            import io
            return pd.read_parquet(io.BytesIO(plaintext))
        raise ValueError(f"encrypted_file format {fmt!r} not supported (use csv|json|parquet)")
    raise ValueError(f"unsupported source kind: {kind!r}")


# ── Per-op executors ───────────────────────────────────────────────────
#
# Each executor takes (input_frame_or_model, step_config, target, features,
# context) and returns the produced object (DataFrame or fitted model).

def _do_impute(df, step: dict, target: str, features: list, context):
    import pandas as pd
    from sklearn.impute import SimpleImputer
    strategy = step.get("strategy", "median")
    cols = step.get("columns") or [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    fill_value = step.get("constant_value")
    kwargs = {"strategy": strategy}
    if strategy == "constant":
        kwargs["fill_value"] = fill_value
    imp = SimpleImputer(**kwargs)
    out = df.copy()
    out[cols] = imp.fit_transform(out[cols])
    return out


def _do_scale(df, step: dict, target: str, features: list, context):
    method = step.get("method", "standard")
    cols = step.get("columns") or features
    if method == "standard":
        from sklearn.preprocessing import StandardScaler as C
    elif method == "minmax":
        from sklearn.preprocessing import MinMaxScaler as C
    elif method == "robust":
        from sklearn.preprocessing import RobustScaler as C
    else:
        raise ValueError(f"unsupported scale method: {method!r}")
    out = df.copy()
    out[cols] = C().fit_transform(out[cols])
    return out


def _do_one_hot_encode(df, step: dict, target: str, features: list, context):
    import pandas as pd
    cols = step["columns"]
    drop_first = step.get("drop_first", False)
    return pd.get_dummies(df, columns=cols, drop_first=drop_first)


def _do_label_encode(df, step: dict, target: str, features: list, context):
    from sklearn.preprocessing import LabelEncoder
    cols = step["columns"]
    out = df.copy()
    for c in cols:
        out[c] = LabelEncoder().fit_transform(out[c].astype(str))
    return out


def _do_tile_binning(df, step: dict, target: str, features: list, context):
    import pandas as pd
    column = step["column"]
    n_bins = step.get("n_bins", 4)
    output_column = step.get("output_column", f"{column}_bin")
    out = df.copy()
    out[output_column] = pd.qcut(out[column], q=n_bins, labels=False, duplicates="drop")
    return out


def _do_outlier_clip(df, step: dict, target: str, features: list, context):
    cols = step.get("columns") or features
    multiplier = step.get("iqr_multiplier", 1.5)
    out = df.copy()
    for c in cols:
        q1 = out[c].quantile(0.25)
        q3 = out[c].quantile(0.75)
        iqr = q3 - q1
        low, high = q1 - multiplier * iqr, q3 + multiplier * iqr
        out[c] = out[c].clip(low, high)
    return out


def _do_filter(df, step: dict, target: str, features: list, context):
    predicate = step["predicate"]  # pandas.DataFrame.query syntax
    return df.query(predicate).reset_index(drop=True)


def _do_select(df, step: dict, target: str, features: list, context):
    cols = step["columns"]
    return df[cols].copy()


def _do_rename(df, step: dict, target: str, features: list, context):
    """{op: rename, columns: {old_name: new_name, ...}}"""
    return df.rename(columns=step["columns"])


def _do_cast(df, step: dict, target: str, features: list, context):
    """{op: cast, columns: {col: dtype, ...}, errors?: 'raise'|'coerce'|'ignore'}.
    `dtype` accepts pandas dtype strings (e.g. 'float64', 'category') plus the
    shorthands 'int'/'float'/'datetime'/'date', which route through
    pd.to_numeric/pd.to_datetime instead of a bare .astype() so malformed
    values can be coerced to NaT/NaN rather than raising, per `errors:`."""
    import pandas as pd
    out = df.copy()
    errors = step.get("errors", "raise")
    for col, dtype in step["columns"].items():
        dtype_l = str(dtype).lower()
        if dtype_l in ("datetime", "datetime64", "date"):
            out[col] = pd.to_datetime(out[col], errors=errors)
        elif dtype_l in ("int", "integer"):
            out[col] = pd.to_numeric(out[col], errors=errors).astype("Int64")
        elif dtype_l in ("float", "number", "numeric"):
            out[col] = pd.to_numeric(out[col], errors=errors)
        else:
            out[col] = out[col].astype(dtype)
    return out


def _do_with_columns(df, step: dict, target: str, features: list, context):
    """{op: with_columns, columns: {new_col: '<pandas .eval() expression over existing columns>', ...}}"""
    out = df.copy()
    for col, expr in step["columns"].items():
        out[col] = out.eval(expr)
    return out


def _do_join(df, step: dict, target: str, features: list, context):
    """{op: join, right: <source-shaped dict, same `kind:` menu as the pipeline's
    own `source:`>, on?: [...] | left_on?/right_on?: [...], how?: 'inner'|'left'|
    'right'|'outer', suffixes?: [l, r]}. `right` is loaded via the same `_ingest`
    used for the pipeline's main input — any source kind (file/url/warehouse_query/
    encrypted_file/...) works on the right-hand side too."""
    partition_key = context.partition_key if context.has_partition_key else None
    right_df = _ingest(step["right"], context, partition_key=partition_key)
    kwargs: Dict[str, Any] = {"how": step.get("how", "inner")}
    if "on" in step:
        kwargs["on"] = step["on"]
    else:
        kwargs["left_on"] = step["left_on"]
        kwargs["right_on"] = step["right_on"]
    if "suffixes" in step:
        kwargs["suffixes"] = tuple(step["suffixes"])
    return df.merge(right_df, **kwargs)


def _do_date_features(df, step: dict, target: str, features: list, context):
    """Extract year/month/day/weekday/hour from a datetime column."""
    import pandas as pd
    column = step["column"]
    parts = step.get("parts") or ["year", "month", "day", "weekday"]
    out = df.copy()
    dt = pd.to_datetime(out[column], errors="coerce")
    for part in parts:
        out[f"{column}_{part}"] = getattr(dt.dt, part) if part != "weekday" else dt.dt.weekday
    if step.get("drop_original", False):
        out = out.drop(columns=[column])
    return out


def _do_polynomial_features(df, step: dict, target: str, features: list, context):
    """sklearn PolynomialFeatures on named columns."""
    import pandas as pd
    from sklearn.preprocessing import PolynomialFeatures
    cols = step.get("columns") or features
    degree = step.get("degree", 2)
    interaction_only = step.get("interaction_only", False)
    include_bias = step.get("include_bias", False)
    poly = PolynomialFeatures(
        degree=degree, interaction_only=interaction_only, include_bias=include_bias,
    )
    out = df.copy()
    poly_arr = poly.fit_transform(out[cols])
    names = poly.get_feature_names_out(cols)
    poly_df = pd.DataFrame(poly_arr, columns=names, index=out.index)
    # Preserve original columns; the new poly cols get an underscored prefix.
    return out.join(poly_df.drop(columns=[c for c in cols if c in poly_df.columns], errors="ignore"))


def _do_pca(df, step: dict, target: str, features: list, context):
    """PCA dimensionality reduction — replaces features with PC1..PCn."""
    import pandas as pd
    from sklearn.decomposition import PCA
    cols = step.get("columns") or features
    n_components = step.get("n_components", 2)
    pca = PCA(n_components=n_components, random_state=step.get("random_state", 42))
    arr = pca.fit_transform(df[cols])
    pc_names = [f"pc{i+1}" for i in range(n_components)]
    out = df.copy()
    for name, values in zip(pc_names, arr.T):
        out[name] = values
    if step.get("drop_original", False):
        out = out.drop(columns=cols)
    context.log.info(f"PCA {len(cols)}→{n_components} — explained variance: {pca.explained_variance_ratio_}")
    return out


def _do_split(df, step: dict, target: str, features: list, context):
    """Adds a 'split' column with values 'train' / 'test' (and optionally 'val')."""
    import pandas as pd
    from sklearn.model_selection import train_test_split
    test_size = step.get("test_size", 0.2)
    val_size = step.get("validation_size", 0.0)
    stratify_col = step.get("stratify_column")
    random_state = step.get("random_state", 42)
    output_col = step.get("output_split_column", "split")

    strat = df[stratify_col] if stratify_col else None
    train, test = train_test_split(
        df, test_size=test_size, random_state=random_state, stratify=strat,
    )
    if val_size > 0.0:
        # Peel a val set from train.
        rel_val = val_size / (1.0 - test_size)
        strat2 = train[stratify_col] if stratify_col else None
        train, val = train_test_split(
            train, test_size=rel_val, random_state=random_state, stratify=strat2,
        )
        parts = [
            train.assign(**{output_col: "train"}),
            val.assign(**{output_col: "val"}),
            test.assign(**{output_col: "test"}),
        ]
    else:
        parts = [
            train.assign(**{output_col: "train"}),
            test.assign(**{output_col: "test"}),
        ]
    return pd.concat(parts, ignore_index=True)


# ── Experiment tracker (MLflow + Weights & Biases) ─────────────────────
#
# Wraps both backends behind a small interface. Init once in build_defs,
# stash in state["__tracker__"], and every train / evaluate / *_search /
# cross_validate op logs params/metrics/artifacts through it. Silently
# no-ops when the library isn't installed OR when experiment_tracking:
# is unset.


class _ExperimentTracker:
    """Thin wrapper over mlflow + wandb. Either OR both may be active."""

    def __init__(self, cfg: Optional[Dict[str, Any]], run_context: Dict[str, str], log):
        self.cfg = cfg or {}
        self.run_context = run_context
        self.log = log
        self.mlflow = None
        self.wandb = None
        self._active = False
        self._init_mlflow()
        self._init_wandb()

    def _init_mlflow(self):
        c = self.cfg.get("mlflow")
        if not c:
            return
        try:
            import mlflow
        except ImportError:
            self.log.warning("experiment_tracking.mlflow declared but `mlflow` not installed — skipping.")
            return
        import os as _os
        uri_env = c.get("tracking_uri_env_var")
        if uri_env and _os.environ.get(uri_env):
            mlflow.set_tracking_uri(_os.environ[uri_env])
        exp = c.get("experiment_name")
        if exp:
            mlflow.set_experiment(exp)
        run_name = _render_run_name(c.get("run_name_template"), self.run_context)
        active = mlflow.start_run(run_name=run_name)
        for k, v in (c.get("tags") or {}).items():
            mlflow.set_tag(k, v)
        self.mlflow = mlflow
        self._active = True
        self.log.info(f"mlflow run started: {active.info.run_id} (experiment={exp!r})")

    def _init_wandb(self):
        c = self.cfg.get("wandb")
        if not c:
            return
        try:
            import wandb
        except ImportError:
            self.log.warning("experiment_tracking.wandb declared but `wandb` not installed — skipping.")
            return
        import os as _os
        api_key_env = c.get("api_key_env_var") or "WANDB_API_KEY"
        api_key = _os.environ.get(api_key_env)
        if api_key:
            _os.environ["WANDB_API_KEY"] = api_key
        project_env = c.get("project_env_var")
        project = _os.environ.get(project_env) if project_env else c.get("project")
        entity_env = c.get("entity_env_var")
        entity = _os.environ.get(entity_env) if entity_env else c.get("entity")
        run_name = _render_run_name(c.get("run_name_template"), self.run_context)
        run = wandb.init(
            project=project, entity=entity, name=run_name,
            tags=c.get("tags") or None, reinit=True,
        )
        self.wandb = wandb
        self._active = True
        self.log.info(f"wandb run started: {run.name!r} (project={project!r})")

    def log_params(self, step_id: str, params: Dict[str, Any]):
        if not params or not self._active:
            return
        prefixed = {f"{step_id}.{k}": v for k, v in params.items()}
        # FIX (2026-09-28): `experiment_tracking.mlflow.log_params: false`
        # was documented as a way to opt OUT of param logging to mlflow
        # specifically, but this branch never checked it -- always fired
        # whenever mlflow was active. Defaults to True (unset) so existing
        # pipelines that never set this flag keep their current behavior.
        # wandb has no such documented flag, so its branch is unguarded.
        if self.mlflow and self.cfg.get("mlflow", {}).get("log_params", True) is not False:
            try:
                self.mlflow.log_params({k: str(v) for k, v in prefixed.items()})
            except Exception as e:  # noqa: BLE001
                self.log.warning(f"mlflow.log_params failed: {e}")
        if self.wandb:
            try:
                self.wandb.config.update(prefixed, allow_val_change=True)
            except Exception as e:  # noqa: BLE001
                self.log.warning(f"wandb.config.update failed: {e}")

    def log_metrics(self, step_id: str, metrics: Dict[str, float]):
        if not metrics or not self._active:
            return
        prefixed = {f"{step_id}.{k}": float(v) for k, v in metrics.items() if isinstance(v, (int, float))}
        # FIX (2026-09-28): same gap as log_params -- `log_metrics: false`
        # was documented but never actually checked.
        if self.mlflow and self.cfg.get("mlflow", {}).get("log_metrics", True) is not False:
            try:
                self.mlflow.log_metrics(prefixed)
            except Exception as e:  # noqa: BLE001
                self.log.warning(f"mlflow.log_metrics failed: {e}")
        if self.wandb:
            try:
                self.wandb.log(prefixed)
            except Exception as e:  # noqa: BLE001
                self.log.warning(f"wandb.log failed: {e}")

    def log_artifact_df(self, step_id: str, df) -> None:
        """Log a step's output DataFrame as an mlflow table artifact, when
        `experiment_tracking.mlflow.log_artifacts: true`. FIX (2026-09-28):
        `log_artifacts` was documented in this component's Field description
        as a real config option since before this fix, but had NO
        implementation anywhere in the file -- setting it had zero effect.
        wandb has no documented log_artifacts flag (its own artifact API --
        wandb.Artifact -- is a different shape and left to the user's own
        code, same as log_model already notes for wandb)."""
        if not self._active or not self.mlflow:
            return
        if not self.cfg.get("mlflow", {}).get("log_artifacts", False):
            return
        try:
            self.mlflow.log_table(data=df, artifact_file=f"{step_id}.json")
        except Exception as e:  # noqa: BLE001
            self.log.warning(f"mlflow.log_table failed for step {step_id!r}: {e}")

    def log_model(self, step_id: str, model, features: list):
        if not self._active:
            return
        c = (self.cfg.get("mlflow") or {})
        if self.mlflow and c.get("log_model"):
            try:
                self.mlflow.sklearn.log_model(model, artifact_path=step_id)
            except Exception as e:  # noqa: BLE001
                self.log.warning(f"mlflow.log_model failed: {e}")
        # W&B model logging is left to the user's own artifact code — auto-uploading
        # can hit W&B storage quotas surprisingly quickly.

    def end(self):
        if self.mlflow:
            try:
                self.mlflow.end_run()
            except Exception:
                pass
        if self.wandb:
            try:
                self.wandb.finish()
            except Exception:
                pass


def _render_run_name(template: Optional[str], ctx: Dict[str, str]) -> Optional[str]:
    if not template:
        return None
    out = template
    for k, v in ctx.items():
        out = out.replace("{" + k + "}", str(v))
    return out


def _tracker(state: Dict[str, Any]) -> Optional[_ExperimentTracker]:
    """Fetch the tracker stashed in state (may be None)."""
    return state.get("__tracker__") if isinstance(state, dict) else None


def _step_meta(state: Dict[str, Any], step_id: str, **fields):
    """Append MetadataValue-compatible fields for a step's output.
    Consumed after _run_step completes to call context.add_output_metadata."""
    if not isinstance(state.get("__step_metadata__"), dict):
        return
    state["__step_metadata__"].setdefault(step_id, {}).update(fields)


def _require_features(df, features: list, step: dict) -> None:
    """Raise a clear, actionable error -- instead of a raw pandas KeyError deep inside
    sklearn -- when feature_columns has drifted from the real columns reaching this step.
    `feature_columns:` is a single static list frozen at component-definition time (see the
    README's "Known limitations"); an upstream rename/select/drop step, or a feature-generating
    op (date_features/pca/tfidf/polynomial_features/lag_features/hashing_vectorizer/...) that
    produces differently-named columns, can silently leave feature_columns pointing at columns
    that no longer exist by the time a train/predict/evaluate-style step runs."""
    missing = [f for f in features if f not in df.columns]
    if missing:
        raise ValueError(
            f"ml_pipeline step {step.get('id')!r} (op: {step.get('op')!r}): feature_columns "
            f"{missing} are not present in the DataFrame reaching this step (available columns: "
            f"{sorted(df.columns)}). feature_columns has likely drifted from what an upstream "
            f"step actually produced -- update feature_columns to match, or add a `columns:` "
            f"override on whichever step needs a different column set."
        )


def _do_train(df, step: dict, target: str, features: list, context):
    """Fit an estimator on the 'train' subset (or the whole df if no split column)."""
    output_col = step.get("split_column", "split")
    train_df = df[df[output_col] == "train"] if output_col in df.columns else df
    _require_features(train_df, features, step)

    cls = _resolve_model_class(
        step.get("model_type"), step.get("sklearn_class"), step.get("task_type", "classification"),
    )
    params = step.get("params", {}) or {}
    model = cls(**params)
    model.fit(train_df[features], train_df[target])
    context.log.info(
        f"trained {cls.__name__} on {len(train_df)} rows, {len(features)} features, "
        f"params={params}"
    )
    return model


def _do_predict(model, df, step: dict, target: str, features: list, context):
    _require_features(df, features, step)
    out = df.copy()
    out["predicted"] = model.predict(df[features])
    return out


def _do_predict_proba(model, df, step: dict, target: str, features: list, context):
    import pandas as pd
    _require_features(df, features, step)
    proba = model.predict_proba(df[features])
    classes = list(getattr(model, "classes_", range(proba.shape[1])))
    proba_df = pd.DataFrame(proba, columns=[f"proba_{c}" for c in classes], index=df.index)
    return df.join(proba_df)


def _do_importance(model, step: dict, target: str, features: list, context):
    import pandas as pd
    if hasattr(model, "feature_importances_"):
        vals = model.feature_importances_
    elif hasattr(model, "coef_"):
        # Absolute coefficient magnitude as a proxy for importance
        coef = model.coef_
        vals = abs(coef).mean(axis=0) if coef.ndim > 1 else abs(coef)
    else:
        raise ValueError(
            f"model {type(model).__name__} has neither feature_importances_ nor coef_"
        )
    return pd.DataFrame({"feature": features, "importance": vals}).sort_values(
        "importance", ascending=False,
    )


# ── Feature engineering — 6 more ops ──────────────────────────────────

def _do_missing_indicator(df, step: dict, target: str, features: list, context):
    """Add boolean columns flagging null presence for each named column."""
    cols = step.get("columns") or features
    suffix = step.get("suffix", "_is_missing")
    out = df.copy()
    for c in cols:
        out[f"{c}{suffix}"] = out[c].isna()
    return out


def _do_quantile_transformer(df, step: dict, target: str, features: list, context):
    """sklearn QuantileTransformer — reshape features to a uniform/normal distribution."""
    from sklearn.preprocessing import QuantileTransformer
    cols = step.get("columns") or features
    output_distribution = step.get("output_distribution", "uniform")
    n_quantiles = step.get("n_quantiles", 1000)
    qt = QuantileTransformer(output_distribution=output_distribution,
                             n_quantiles=min(n_quantiles, len(df)))
    out = df.copy()
    out[cols] = qt.fit_transform(out[cols])
    return out


def _do_power_transformer(df, step: dict, target: str, features: list, context):
    """sklearn PowerTransformer — Yeo-Johnson (default) or Box-Cox to make more Gaussian."""
    from sklearn.preprocessing import PowerTransformer
    cols = step.get("columns") or features
    method = step.get("method", "yeo-johnson")
    standardize = step.get("standardize", True)
    pt = PowerTransformer(method=method, standardize=standardize)
    out = df.copy()
    out[cols] = pt.fit_transform(out[cols])
    return out


def _do_tfidf(df, step: dict, target: str, features: list, context):
    """sklearn TfidfVectorizer on a text column → adds tfidf_* columns."""
    import pandas as pd
    from sklearn.feature_extraction.text import TfidfVectorizer
    text_column = step["text_column"]
    max_features = step.get("max_features", 100)
    ngram_range = tuple(step.get("ngram_range", [1, 1]))
    stop_words = step.get("stop_words")
    vec = TfidfVectorizer(max_features=max_features, ngram_range=ngram_range, stop_words=stop_words)
    mat = vec.fit_transform(df[text_column].fillna("").astype(str))
    names = [f"tfidf_{term}" for term in vec.get_feature_names_out()]
    tfidf_df = pd.DataFrame(mat.toarray(), columns=names, index=df.index)
    context.log.info(f"TF-IDF on {text_column!r} → {len(names)} features")
    return df.join(tfidf_df)


def _do_hashing_vectorizer(df, step: dict, target: str, features: list, context):
    """sklearn HashingVectorizer on a text column → adds hash_0..hash_N columns.
    Stateless (no vocabulary fit) — good for streaming / very large corpora."""
    import pandas as pd
    from sklearn.feature_extraction.text import HashingVectorizer
    text_column = step["text_column"]
    n_features = step.get("n_features", 128)
    ngram_range = tuple(step.get("ngram_range", [1, 1]))
    vec = HashingVectorizer(n_features=n_features, ngram_range=ngram_range, alternate_sign=False)
    mat = vec.fit_transform(df[text_column].fillna("").astype(str))
    names = [f"hash_{i}" for i in range(n_features)]
    hash_df = pd.DataFrame(mat.toarray(), columns=names, index=df.index)
    return df.join(hash_df)


def _do_lag_features(df, step: dict, target: str, features: list, context):
    """Add lag columns from a value column — for time-series feature engineering."""
    value_column = step["value_column"]
    lags = step.get("lags", [1, 7, 30])
    group_by = step.get("group_by")   # optional: compute lags within groups
    out = df.copy()
    if group_by:
        for lag in lags:
            out[f"{value_column}_lag_{lag}"] = out.groupby(group_by)[value_column].shift(lag)
    else:
        for lag in lags:
            out[f"{value_column}_lag_{lag}"] = out[value_column].shift(lag)
    return out


def _do_rolling_window(df, step: dict, target: str, features: list, context):
    """Add rolling-window aggregates from a value column — mean / std / min / max / sum."""
    value_column = step["value_column"]
    windows = step.get("windows", [7, 30])
    aggs = step.get("aggregations", ["mean", "std"])
    group_by = step.get("group_by")
    out = df.copy()
    for w in windows:
        for agg in aggs:
            col = f"{value_column}_roll_{w}_{agg}"
            if group_by:
                out[col] = out.groupby(group_by)[value_column].transform(lambda x: getattr(x.rolling(w, min_periods=1), agg)())
            else:
                out[col] = getattr(out[value_column].rolling(w, min_periods=1), agg)()
    return out


# ── Feature selection — 3 ops ──────────────────────────────────────────

def _do_variance_threshold(df, step: dict, target: str, features: list, context):
    """Drop features with variance below a threshold."""
    from sklearn.feature_selection import VarianceThreshold
    cols = step.get("columns") or features
    threshold = step.get("threshold", 0.0)
    vt = VarianceThreshold(threshold=threshold)
    vt.fit(df[cols])
    kept = [c for c, keep in zip(cols, vt.get_support()) if keep]
    dropped = set(cols) - set(kept)
    if dropped:
        context.log.info(f"variance_threshold dropped {len(dropped)} low-variance features: {sorted(dropped)}")
    return df[[c for c in df.columns if c not in dropped]].copy()


def _do_correlation_filter(df, step: dict, target: str, features: list, context):
    """Drop features that are highly correlated with each other (upper-triangle drop)."""
    cols = step.get("columns") or features
    threshold = step.get("threshold", 0.95)
    method = step.get("method", "pearson")   # pearson | spearman | kendall
    corr = df[cols].corr(method=method).abs()
    upper = corr.where(_upper_triangle_mask(corr))
    to_drop = [c for c in upper.columns if (upper[c] > threshold).any()]
    if to_drop:
        context.log.info(f"correlation_filter dropped {len(to_drop)} correlated features (>{threshold}, {method}): {to_drop}")
    return df.drop(columns=to_drop)


def _upper_triangle_mask(corr):
    import numpy as np
    return np.triu(np.ones(corr.shape, dtype=bool), k=1)


def _do_mutual_info_selection(df, step: dict, target: str, features: list, context):
    """Keep top-K features by mutual information with the target."""
    cols = step.get("columns") or features
    k = step.get("k", 20)
    task = step.get("task_type", "classification")
    if task == "classification":
        from sklearn.feature_selection import mutual_info_classif as mi_func
    else:
        from sklearn.feature_selection import mutual_info_regression as mi_func
    scores = mi_func(df[cols], df[target], random_state=step.get("random_state", 42))
    ranked = sorted(zip(cols, scores), key=lambda p: p[1], reverse=True)
    keep = [c for c, _ in ranked[:k]]
    drop = [c for c in cols if c not in keep]
    if drop:
        context.log.info(f"mutual_info_selection kept top {k} features; dropped {len(drop)}")
    return df.drop(columns=drop)


# ── Hyperparameter tuning — 2 ops (produce a model) ────────────────────

def _do_grid_search(df, step: dict, target: str, features: list, context):
    """sklearn GridSearchCV — returns the best fitted estimator."""
    from sklearn.model_selection import GridSearchCV
    output_col = step.get("split_column", "split")
    train_df = df[df[output_col] == "train"] if output_col in df.columns else df
    _require_features(train_df, features, step)

    cls = _resolve_model_class(step.get("model_type"), step.get("sklearn_class"), step.get("task_type", "classification"))
    base_params = step.get("base_params", {}) or {}
    param_grid = step["param_grid"]
    cv = step.get("cv", 5)
    scoring = step.get("scoring")
    n_jobs = step.get("n_jobs", -1)
    gs = GridSearchCV(cls(**base_params), param_grid=param_grid, cv=cv, scoring=scoring, n_jobs=n_jobs, refit=True)
    gs.fit(train_df[features], train_df[target])
    context.log.info(f"grid_search: best_params={gs.best_params_}, best_score={gs.best_score_:.4f}")
    # FIX (2026-09-28): best_score_ used to be logged to console only, then
    # discarded -- never reached step metadata or the experiment tracker,
    # contradicting the README's claim that experiment_tracking "logs the
    # best params + best CV score automatically." Stashed on the returned
    # estimator (a plain object -- safe to set arbitrary attributes on) so
    # _run_step's metadata block can read it back.
    gs.best_estimator_._ml_pipeline_best_cv_score = float(gs.best_score_)
    return gs.best_estimator_


def _do_random_search(df, step: dict, target: str, features: list, context):
    """sklearn RandomizedSearchCV — returns the best fitted estimator."""
    from sklearn.model_selection import RandomizedSearchCV
    output_col = step.get("split_column", "split")
    train_df = df[df[output_col] == "train"] if output_col in df.columns else df
    _require_features(train_df, features, step)

    cls = _resolve_model_class(step.get("model_type"), step.get("sklearn_class"), step.get("task_type", "classification"))
    base_params = step.get("base_params", {}) or {}
    param_distributions = step["param_distributions"]
    n_iter = step.get("n_iter", 20)
    cv = step.get("cv", 5)
    scoring = step.get("scoring")
    n_jobs = step.get("n_jobs", -1)
    random_state = step.get("random_state", 42)
    rs = RandomizedSearchCV(
        cls(**base_params), param_distributions=param_distributions, n_iter=n_iter,
        cv=cv, scoring=scoring, n_jobs=n_jobs, random_state=random_state, refit=True,
    )
    rs.fit(train_df[features], train_df[target])
    context.log.info(f"random_search: best_params={rs.best_params_}, best_score={rs.best_score_:.4f}")
    rs.best_estimator_._ml_pipeline_best_cv_score = float(rs.best_score_)
    return rs.best_estimator_


def _do_bayesian_search(df, step: dict, target: str, features: list, context):
    """Optuna-driven Bayesian hyperparameter search.

    Config:
      model_type / sklearn_class + task_type — same as train.
      base_params: dict — fixed params passed to the model constructor.
      param_space: dict[name, {type, low, high, [log], [step], [choices]}]
                   type ∈ {int, float, categorical}
      n_trials: int (default 30)
      cv: int (default 5) — CV folds per trial.
      scoring: str — sklearn scorer name (default None → estimator's default).
      direction: 'maximize' | 'minimize' (default 'maximize').
      timeout: int — seconds to cap the full search (default None = no cap).
      random_state: int (default 42).

    Returns the best fitted estimator, refit on the full training data.
    """
    try:
        import optuna
    except ImportError:
        raise ImportError("bayesian_search requires optuna: pip install optuna")
    from sklearn.model_selection import cross_val_score

    output_col = step.get("split_column", "split")
    train_df = df[df[output_col] == "train"] if output_col in df.columns else df
    _require_features(train_df, features, step)

    cls = _resolve_model_class(step.get("model_type"), step.get("sklearn_class"), step.get("task_type", "classification"))
    base_params = step.get("base_params", {}) or {}
    param_space = step.get("param_space") or {}
    if not param_space:
        raise ValueError("bayesian_search: `param_space:` is required (see README).")
    n_trials = int(step.get("n_trials", 30))
    cv = int(step.get("cv", 5))
    scoring = step.get("scoring")
    direction = step.get("direction", "maximize")
    timeout = step.get("timeout")
    random_state = int(step.get("random_state", 42))

    def _suggest(trial, name: str, spec: dict):
        t = spec.get("type", "float")
        if t == "int":
            return trial.suggest_int(name, spec["low"], spec["high"], step=spec.get("step", 1))
        if t == "float":
            return trial.suggest_float(name, spec["low"], spec["high"], log=bool(spec.get("log")))
        if t == "categorical":
            return trial.suggest_categorical(name, spec["choices"])
        raise ValueError(f"bayesian_search param_space[{name}]: unknown type {t!r}")

    def _objective(trial):
        trial_params = {**base_params}
        for name, spec in param_space.items():
            trial_params[name] = _suggest(trial, name, spec)
        model = cls(**trial_params)
        scores = cross_val_score(model, train_df[features], train_df[target], cv=cv, scoring=scoring)
        return float(scores.mean())

    sampler = optuna.samplers.TPESampler(seed=random_state)
    study = optuna.create_study(direction=direction, sampler=sampler)
    study.optimize(_objective, n_trials=n_trials, timeout=timeout, show_progress_bar=False)

    context.log.info(
        f"bayesian_search: best_params={study.best_params} best_value={study.best_value:.4f} "
        f"(trials={len(study.trials)})"
    )
    # Refit on the full train set with the best params.
    best = cls(**{**base_params, **study.best_params})
    best.fit(train_df[features], train_df[target])
    best._ml_pipeline_best_cv_score = float(study.best_value)
    return best


# ── Model apply — 3 more (evaluate + confusion + shap) ─────────────────

def _do_evaluate(model, df, step: dict, target: str, features: list, context):
    """Emit a standard metrics DataFrame for the given task_type.

    Classification: accuracy, precision, recall, f1, roc_auc (if binary).
    Regression: mae, rmse, r2, explained_variance.
    """
    import pandas as pd
    task = step.get("task_type", "classification")
    y_true = df[target]
    if "predicted" not in df.columns:
        _require_features(df, features, step)
    y_pred = df["predicted"] if "predicted" in df.columns else model.predict(df[features])
    metrics = {}
    if task == "classification":
        from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
        metrics["accuracy"] = accuracy_score(y_true, y_pred)
        avg = step.get("average", "weighted")
        for name, fn in [("precision", precision_score), ("recall", recall_score), ("f1", f1_score)]:
            metrics[name] = fn(y_true, y_pred, average=avg, zero_division=0)
        # ROC-AUC only for binary problems where the model exposes predict_proba
        try:
            from sklearn.metrics import roc_auc_score
            if hasattr(model, "predict_proba"):
                proba = model.predict_proba(df[features])
                if proba.shape[1] == 2:
                    metrics["roc_auc"] = roc_auc_score(y_true, proba[:, 1])
                else:
                    metrics["roc_auc_ovr"] = roc_auc_score(y_true, proba, multi_class="ovr", average=avg)
        except Exception:
            pass
    else:
        from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score, explained_variance_score
        metrics["mae"] = mean_absolute_error(y_true, y_pred)
        mse = mean_squared_error(y_true, y_pred)
        metrics["mse"] = mse
        metrics["rmse"] = mse ** 0.5
        metrics["r2"] = r2_score(y_true, y_pred)
        metrics["explained_variance"] = explained_variance_score(y_true, y_pred)
    return pd.DataFrame({"metric": list(metrics.keys()), "value": list(metrics.values())})


def _do_confusion_matrix(model, df, step: dict, target: str, features: list, context):
    """Emit the confusion matrix as a DataFrame (rows=true, cols=predicted)."""
    import pandas as pd
    from sklearn.metrics import confusion_matrix
    y_true = df[target]
    if "predicted" not in df.columns:
        _require_features(df, features, step)
    y_pred = df["predicted"] if "predicted" in df.columns else model.predict(df[features])
    labels = sorted(set(y_true) | set(y_pred))
    matrix = confusion_matrix(y_true, y_pred, labels=labels)
    return pd.DataFrame(matrix, index=[f"true_{l}" for l in labels], columns=[f"pred_{l}" for l in labels]).reset_index().rename(columns={"index": "label"})


def _do_shap_values(model, df, step: dict, target: str, features: list, context):
    """Per-row SHAP values as a DataFrame with columns shap_<feature>."""
    import pandas as pd
    try:
        import shap
    except ImportError:
        raise ImportError("shap_values op requires `shap`: pip install shap")
    _require_features(df, features, step)
    n_sample = step.get("sample_size", min(len(df), 500))
    df_sample = df.sample(n=n_sample, random_state=step.get("random_state", 42)) if len(df) > n_sample else df
    explainer_type = step.get("explainer", "tree")   # tree | kernel | linear
    if explainer_type == "tree":
        explainer = shap.TreeExplainer(model)
    elif explainer_type == "linear":
        explainer = shap.LinearExplainer(model, df_sample[features])
    else:
        explainer = shap.KernelExplainer(model.predict, df_sample[features])
    shap_vals = explainer.shap_values(df_sample[features])
    if isinstance(shap_vals, list):
        # Multi-class case — average absolute SHAP across classes.
        import numpy as np
        shap_vals = np.mean([abs(sv) for sv in shap_vals], axis=0)
    return pd.DataFrame(shap_vals, columns=[f"shap_{f}" for f in features], index=df_sample.index).reset_index(drop=True)


# ── Model persistence — 1 op (side effect + returns metadata DF) ───────

def _do_save_model(model, step: dict, target: str, features: list, context):
    """Persist a fitted model to disk via joblib. Returns a DataFrame with
    save metadata so it can be used as an asset output if desired."""
    import pandas as pd
    import joblib
    import time
    from pathlib import Path
    path = step["path"]
    joblib.dump(model, path)
    size = Path(path).stat().st_size
    context.log.info(f"save_model: {type(model).__name__} → {path} ({size:,} bytes)")
    return pd.DataFrame([{
        "path": path,
        "size_bytes": size,
        "model_class": f"{type(model).__module__}.{type(model).__name__}",
        "saved_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }])


# ── Model Registry ops: train-once, predict-often ────────────────────
#
# Mirrors snowpark_pipeline's `model_name` / `model_version` shape so
# users move between pipelines without relearning fields. Registers an
# already-fit model in the training pipeline (`register_model` op);
# loads it back into `state` in the inference pipeline (`load_model`
# op) so downstream `predict` / `predict_proba` / `evaluate` ops use
# it as if it were freshly trained.
#
# Two backends:
#   backend: mlflow      → MLflow Model Registry (default)
#                          Requires `tracking_uri:` (or *_env_var).
#                          Points at a running MLflow tracking server
#                          — a self-hosted `http://mlflow.host:5000`,
#                          `databricks`, or a SQL-backed store with an
#                          explicit artifact root. There is NO
#                          silent fallback to `file:./mlruns/` (that
#                          would vanish on any ephemeral-disk runtime
#                          like Dagster+ Serverless).
#
#   backend: snowflake   → Snowflake Model Registry (via snowflake-ml-python).
#                          Requires a `connection:` dict — same shape
#                          as snowpark_pipeline's connection (fields
#                          may end with `_env_var`). Optional
#                          `registry_database` / `registry_schema`.
#                          Models are stored in Snowflake — same RBAC,
#                          audit log, replication as your data.

def _resolve_env_field(d: Dict[str, Any], key: str) -> Optional[str]:
    """Read a value from d[key] OR from os.environ[d[key + '_env_var']].
    Returns None if neither is set."""
    import os as _os
    if key in d and d[key]:
        return d[key]
    env_key = f"{key}_env_var"
    if env_key in d and d[env_key]:
        env_var = d[env_key]
        val = _os.environ.get(env_var)
        if not val:
            raise ValueError(
                f"ml_pipeline: {env_key}={env_var!r} is set but env var {env_var!r} is empty/unset"
            )
        return val
    return None


def _resolve_registry_version_hint(hint: Optional[str]) -> str:
    """`auto` / None → timestamp; anything else pass-through."""
    import time as _t
    if hint in (None, "", "auto"):
        return _t.strftime("v_%Y%m%d_%H%M%S", _t.gmtime())
    return hint


def _snowflake_session(connection: Dict[str, Any]):
    """Build a Snowpark Session from a connection dict (same shape as
    snowpark_pipeline). Any field may end with `_env_var` to read from
    an env var. Kept local so ml_pipeline stays self-contained."""
    import os as _os
    from snowflake.snowpark import Session
    cfg: Dict[str, Any] = {}
    for k, v in (connection or {}).items():
        if k.endswith("_env_var"):
            base = k[:-len("_env_var")]
            val = _os.environ.get(v)
            if not val:
                raise ValueError(
                    f"ml_pipeline snowflake connection: env var {v!r} "
                    f"referenced by {k}= is empty/unset"
                )
            cfg[base] = val
        else:
            cfg[k] = v
    return Session.builder.configs(cfg).create()


# ── MLflow backend ───────────────────────────────────────────────────

def _mlflow_import(op_name: str):
    try:
        import mlflow
        from mlflow.tracking import MlflowClient
        return mlflow, MlflowClient
    except ImportError as e:
        raise RuntimeError(
            f"ml_pipeline op={op_name!r} backend='mlflow' requires mlflow. "
            "Install with `pip install mlflow`."
        ) from e


def _mlflow_set_tracking_or_die(step: dict, op_name: str):
    """Resolve tracking_uri from step config; hard-fail if unset.

    We do NOT fall back to MLflow's default (`file:./mlruns/`) — that's
    ephemeral in every non-laptop runtime and leads to a silent data
    loss where the "registered" model isn't there for the next run.
    """
    mlflow, _ = _mlflow_import(op_name)
    uri = _resolve_env_field(step, "tracking_uri")
    if not uri:
        raise ValueError(
            f"ml_pipeline op={op_name!r} (backend='mlflow') requires `tracking_uri:` "
            "(or `tracking_uri_env_var:`). Point at a running MLflow tracking server "
            "such as `http://mlflow.internal:5000`, `databricks`, or a SQL-backed store. "
            "The default `file:./mlruns/` is disabled because it silently loses models "
            "on any ephemeral-disk runtime (Dagster+ Serverless, k8s pods, ECS tasks)."
        )
    mlflow.set_tracking_uri(uri)
    return mlflow


def _mlflow_register(model, step: dict, context):
    """Register `model` in MLflow Model Registry; return metadata row."""
    import pandas as pd
    import time as _time
    mlflow = _mlflow_set_tracking_or_die(step, "register_model")
    _, MlflowClient = _mlflow_import("register_model")

    model_name = step["model_name"]
    active_run = mlflow.active_run()
    opened_here = False
    if not active_run:
        mlflow.start_run(run_name=f"register_{model_name}")
        opened_here = True
    run = mlflow.active_run()

    artifact_path = step.get("artifact_path") or "model"
    # sklearn-flavor works for sklearn / xgboost / lightgbm (all
    # implement the sklearn Estimator interface). Custom flavors are
    # a follow-up.
    mlflow.sklearn.log_model(model, artifact_path=artifact_path)
    model_uri = f"runs:/{run.info.run_id}/{artifact_path}"

    reg = mlflow.register_model(model_uri=model_uri, name=model_name)
    version = reg.version

    client = MlflowClient()
    if step.get("description"):
        client.update_model_version(name=model_name, version=version, description=step["description"])
    for k, v in (step.get("tags") or {}).items():
        client.set_model_version_tag(name=model_name, version=version, key=str(k), value=str(v))
    stage = step.get("stage")
    if stage:
        client.transition_model_version_stage(name=model_name, version=version, stage=stage)

    if opened_here:
        mlflow.end_run()

    context.log.info(
        f"register_model (mlflow): {type(model).__name__} → {model_name} v{version} "
        f"(run={run.info.run_id}, stage={stage or 'None'})"
    )
    return pd.DataFrame([{
        "backend":       "mlflow",
        "model_name":    model_name,
        "version":       str(version),
        "stage":         stage or "",
        "run_id":        run.info.run_id,
        "uri":           f"models:/{model_name}/{version}",
        "registered_at": _time.strftime("%Y-%m-%dT%H:%M:%S"),
    }])


def _mlflow_load(step: dict, context):
    mlflow = _mlflow_set_tracking_or_die(step, "load_model")
    model_name = step["model_name"]
    version_hint = (step.get("model_version") or "latest").lower()
    if version_hint in ("latest", "default"):
        uri = f"models:/{model_name}/latest"
    elif version_hint in ("staging", "production", "archived", "none"):
        uri = f"models:/{model_name}/{version_hint.capitalize()}"
    else:
        uri = f"models:/{model_name}/{version_hint}"
    model = mlflow.sklearn.load_model(uri)
    context.log.info(f"load_model (mlflow): {model_name} @ {version_hint} → {type(model).__name__}")
    return model


# ── Snowflake backend ────────────────────────────────────────────────

def _snowflake_get_registry(step: dict, op_name: str):
    connection = step.get("connection")
    if not connection or not isinstance(connection, dict):
        raise ValueError(
            f"ml_pipeline op={op_name!r} (backend='snowflake') requires `connection:` "
            "— the Snowflake connection dict (same shape as snowpark_pipeline). "
            "Fields may end with `_env_var` to read from an env var."
        )
    try:
        from snowflake.ml.registry import Registry
    except ImportError as e:
        raise RuntimeError(
            f"ml_pipeline op={op_name!r} backend='snowflake' requires snowflake-ml-python. "
            "Install with `pip install snowflake-ml-python`."
        ) from e
    session = _snowflake_session(connection)
    return session, Registry(
        session=session,
        database_name=step.get("registry_database"),  # None → session's current
        schema_name=step.get("registry_schema"),
    )


def _snowflake_register(model, step: dict, context, features: list):
    import pandas as pd
    import time as _time
    session, registry = _snowflake_get_registry(step, "register_model")

    model_name = step["model_name"]
    version_name = _resolve_registry_version_hint(step.get("model_version"))

    # snowflake-ml-python needs a sample input to infer the schema.
    # For sklearn-shaped models, a small pandas frame with the feature
    # columns is enough — build it from state's most-recent frame if
    # available, else from a dummy row with feature names only.
    sample_source = step.get("_sample_frame")   # optional injection by dispatcher
    if sample_source is None:
        # Best-effort: emit a 1-row frame with float zeros as feature values.
        sample_source = pd.DataFrame([{f: 0.0 for f in features}])

    kwargs: Dict[str, Any] = {
        "model":         model,
        "model_name":    model_name,
        "version_name":  version_name,
        "sample_input_data": sample_source,
    }
    if step.get("description"):
        kwargs["comment"] = step["description"]
    reg_version = registry.log_model(**kwargs)

    tags = step.get("tags") or {}
    for k, v in tags.items():
        try:
            reg_version.set_tag(str(k), str(v))
        except Exception as e:  # noqa: BLE001
            context.log.warning(f"snowflake registry set_tag({k!r}) failed: {e}")

    stage = step.get("stage")   # snowflake registry: "default" version pointer
    if stage and stage.lower() in ("default", "production", "prod"):
        try:
            model_ref = registry.get_model(model_name)
            model_ref.default = reg_version
        except Exception as e:  # noqa: BLE001
            context.log.warning(f"snowflake registry set-default failed: {e}")

    context.log.info(
        f"register_model (snowflake): {type(model).__name__} → {model_name} {version_name} "
        f"({registry._database_name}.{registry._schema_name})"
    )
    return pd.DataFrame([{
        "backend":       "snowflake",
        "model_name":    model_name,
        "version":       version_name,
        "stage":         stage or "",
        "run_id":        "",   # snowflake registry has no run-id concept
        "uri":           f"snowflake://{registry._database_name}.{registry._schema_name}/{model_name}/{version_name}",
        "registered_at": _time.strftime("%Y-%m-%dT%H:%M:%S"),
    }])


def _snowflake_load(step: dict, context):
    session, registry = _snowflake_get_registry(step, "load_model")
    model_name = step["model_name"]
    model_ref = registry.get_model(model_name)
    version_hint = (step.get("model_version") or "latest").lower()
    if version_hint in ("latest", "default"):
        version = model_ref.default
    else:
        version = model_ref.version(step["model_version"])
    context.log.info(f"load_model (snowflake): {model_name} @ {version_hint}")
    # Return the version object — it has .run(df, function_name=...)
    # for scoring. Downstream `predict` would need to know this shape
    # differs from a plain sklearn model; for now we wrap it in a shim
    # so the existing `predict`/`evaluate` ops still work.
    return _SnowflakeModelShim(version)


class _SnowflakeModelShim:
    """Adapts a snowflake-ml Registry ModelVersion to the sklearn-like
    `.predict(X)` / `.predict_proba(X)` surface the ml_pipeline
    downstream ops expect."""
    def __init__(self, version):
        self._v = version
    def predict(self, X):
        return self._v.run(X, function_name="predict")
    def predict_proba(self, X):
        return self._v.run(X, function_name="predict_proba")
    @property
    def classes_(self):
        # Not universally available — callers that need this should
        # read it from the run output metadata instead.
        raise AttributeError("classes_ not exposed by snowflake ModelVersion shim")


# ── Op entry points ──────────────────────────────────────────────────

def _do_register_model(model, step: dict, target: str, features: list, context):
    """Register a fitted model in a Model Registry (MLflow or Snowflake).

    Config (all under the step):
      - model:           id of a prior train step (standard `model:` field)
      - model_name:      required — the Registry name
      - model_version:   optional — 'auto' → timestamp (default); or a literal
      - backend:         'mlflow' (default) | 'snowflake'
      - stage:           optional — MLflow: 'Staging'|'Production'|'Archived';
                                    Snowflake: 'default' promotes to default version
      - description:     optional
      - tags:            optional — dict of str→str

    Backend-specific:
      MLflow:      tracking_uri OR tracking_uri_env_var (required — no silent local fallback)
      Snowflake:   connection: {...}  (required — same shape as snowpark_pipeline)
                   registry_database:  optional
                   registry_schema:    optional

    Returns a one-row DataFrame with (backend, model_name, version, stage, run_id, uri, registered_at).
    """
    if not step.get("model_name"):
        raise ValueError("register_model op: `model_name` (Registry name) is required")
    backend = (step.get("backend") or "mlflow").lower()
    if backend == "mlflow":
        return _mlflow_register(model, step, context)
    if backend == "snowflake":
        return _snowflake_register(model, step, context, features)
    raise ValueError(
        f"register_model op: backend={backend!r} not supported. Valid: 'mlflow' | 'snowflake'."
    )


def _do_load_model(step: dict, target: str, features: list, context):
    """Load a versioned model from a Model Registry.

    Returns the model estimator directly (no DataFrame wrapper) so
    downstream `predict` / `evaluate` ops can use it via `model: <id>`.

    Config:
      - model_name:    required
      - model_version: 'latest' (default) | 'staging' | 'production' | literal
      - backend:       'mlflow' (default) | 'snowflake'

    Backend-specific:
      MLflow:      tracking_uri OR tracking_uri_env_var (required)
      Snowflake:   connection: {...}  (required)
                   registry_database / registry_schema  (optional)
    """
    if not step.get("model_name"):
        raise ValueError("load_model op: `model_name` is required")
    backend = (step.get("backend") or "mlflow").lower()
    if backend == "mlflow":
        return _mlflow_load(step, context)
    if backend == "snowflake":
        return _snowflake_load(step, context)
    raise ValueError(
        f"load_model op: backend={backend!r} not supported. Valid: 'mlflow' | 'snowflake'."
    )


def _do_cross_validate(df, step: dict, target: str, features: list, context):
    import pandas as pd
    from sklearn.model_selection import cross_validate
    _require_features(df, features, step)
    cls = _resolve_model_class(
        step.get("model_type"), step.get("sklearn_class"), step.get("task_type", "classification"),
    )
    params = step.get("params", {}) or {}
    model = cls(**params)
    cv = step.get("cv", 5)
    scoring = step.get("scoring")
    kwargs = {"cv": cv, "return_train_score": True}
    if scoring:
        kwargs["scoring"] = scoring
    scores = cross_validate(model, df[features], df[target], **kwargs)
    return pd.DataFrame({
        "fold":         range(1, cv + 1),
        "train_score":  scores["train_score"],
        "test_score":   scores["test_score"],
        "fit_time":     scores["fit_time"],
    })


# ── Step dispatcher ────────────────────────────────────────────────────

# Ops that produce a DataFrame given a DataFrame input.
_FRAME_OPS = {
    # Preprocessing
    "impute":                 _do_impute,
    "scale":                  _do_scale,
    "one_hot_encode":         _do_one_hot_encode,
    "label_encode":           _do_label_encode,
    "tile_binning":           _do_tile_binning,
    "outlier_clip":           _do_outlier_clip,
    "missing_indicator":      _do_missing_indicator,
    "quantile_transformer":   _do_quantile_transformer,
    "power_transformer":      _do_power_transformer,
    # Selection + generation
    "filter":                 _do_filter,
    "select":                 _do_select,
    "rename":                 _do_rename,
    "cast":                   _do_cast,
    "with_columns":           _do_with_columns,
    "join":                   _do_join,
    "date_features":          _do_date_features,
    "polynomial_features":    _do_polynomial_features,
    "pca":                    _do_pca,
    # Text features
    "tfidf":                  _do_tfidf,
    "hashing_vectorizer":     _do_hashing_vectorizer,
    # Feature selection
    "variance_threshold":     _do_variance_threshold,
    "correlation_filter":     _do_correlation_filter,
    "mutual_info_selection":  _do_mutual_info_selection,
    # Time-series
    "lag_features":           _do_lag_features,
    "rolling_window":         _do_rolling_window,
    # Split + evaluate
    "split":                  _do_split,
    "cross_validate":         _do_cross_validate,
}
# Ops that produce a model given a DataFrame input.
_MODEL_TRAIN_OPS = {
    "train":            _do_train,
    "grid_search":      _do_grid_search,
    "random_search":    _do_random_search,
    "bayesian_search":  _do_bayesian_search,
}
# Ops that take a model + DataFrame and produce a DataFrame.
_MODEL_APPLY_OPS = {
    "predict":          _do_predict,
    "predict_proba":    _do_predict_proba,
    "evaluate":         _do_evaluate,
    "confusion_matrix": _do_confusion_matrix,
    "shap_values":      _do_shap_values,
}
# Ops that take a model alone.
_MODEL_ONLY_OPS = {
    "importance":     _do_importance,
    "save_model":     _do_save_model,
    "register_model": _do_register_model,
}
# Ops that produce a model with no inputs (source-shaped for models).
_MODEL_LOAD_OPS = {
    "load_model": _do_load_model,
}


def _last_frame_id(state: Dict[str, Any]) -> str:
    """Return the id of the most recently added DataFrame in state.
    Used when a step omits `source:`."""
    import pandas as pd
    for key in reversed(list(state.keys())):
        if isinstance(state[key], pd.DataFrame):
            return key
    raise ValueError("no DataFrame in state — first frame step must have a source")


def _run_step(step: dict, state: Dict[str, Any], target: str, features: list, context) -> None:
    import time as _time
    op = step["op"]
    step_id = step["id"]
    tracker = _tracker(state)
    t0 = _time.time()

    if op in _FRAME_OPS:
        source_id = step.get("source") or _last_frame_id(state)
        df = _FRAME_OPS[op](state[source_id], step, target, features, context)
        state[step_id] = df
        context.log.info(
            f"step {step_id!r} ({op}) → DataFrame ({len(df) if hasattr(df, '__len__') else '?'} rows)"
        )
    elif op in _MODEL_TRAIN_OPS:
        source_id = step.get("source") or _last_frame_id(state)
        model = _MODEL_TRAIN_OPS[op](state[source_id], step, target, features, context)
        state[step_id] = model
        # Remember which frame trained this model, so register_model can
        # look up the RIGHT sample frame later (see the __model_source_frame__
        # read below) instead of grabbing whatever ran most recently.
        state.setdefault("__model_source_frame__", {})[step_id] = source_id
        context.log.info(f"step {step_id!r} ({op}) → model {type(model).__name__}")
    elif op in _MODEL_APPLY_OPS:
        model_id = step["model"]
        on_id = step.get("input") or _last_frame_id(state)
        df = _MODEL_APPLY_OPS[op](state[model_id], state[on_id], step, target, features, context)
        state[step_id] = df
        context.log.info(f"step {step_id!r} ({op}) → DataFrame ({len(df)} rows)")
    elif op in _MODEL_ONLY_OPS:
        model_id = step["model"]
        # Give register_model access to a sample frame for snowflake-ml
        # signature inference — the frame that actually trained `model_id`
        # (via __model_source_frame__, populated when the MODEL_TRAIN_OPS
        # step ran), NOT "whatever frame ran most recently in the pipeline".
        # FIX (2026-09-28): the old code did exactly that
        # (state[_last_frame_id(state)]) -- a realistic pipeline like
        # `train -> predict -> importance -> register_model` would grab
        # importance's output (columns `feature`/`importance`) as the
        # "sample", not the real feature frame -- wrong schema, likely a
        # crash or a mis-registered model signature. No-op for
        # backend='mlflow' since sklearn flavor doesn't need it.
        if op == "register_model":
            try:
                step = dict(step)  # shallow copy so we don't mutate caller's dict
                source_frame_id = state.get("__model_source_frame__", {}).get(model_id)
                if source_frame_id is not None and source_frame_id in state:
                    step["_sample_frame"] = state[source_frame_id]
                else:
                    step["_sample_frame"] = state[_last_frame_id(state)]
            except ValueError:
                pass  # no frame in state — snowflake path will build a dummy
        df = _MODEL_ONLY_OPS[op](state[model_id], step, target, features, context)
        state[step_id] = df
        context.log.info(f"step {step_id!r} ({op}) → DataFrame ({len(df)} rows)")
    elif op in _MODEL_LOAD_OPS:
        # Produces a model with no state input — a source-shaped op
        # for models. Downstream `predict`/`evaluate` reference it
        # via `model: <step_id>` exactly like a `train` step.
        model = _MODEL_LOAD_OPS[op](step, target, features, context)
        state[step_id] = model
        context.log.info(f"step {step_id!r} ({op}) → model {type(model).__name__}")
    else:
        raise ValueError(
            f"unknown op: {op!r}. valid: "
            f"{sorted(set(_FRAME_OPS) | set(_MODEL_TRAIN_OPS) | set(_MODEL_APPLY_OPS) | set(_MODEL_ONLY_OPS) | set(_MODEL_LOAD_OPS))}"
        )

    elapsed = _time.time() - t0

    # Rich per-step metadata — Dagster MetadataValues + tracker log_metrics.
    import pandas as pd
    step_meta: Dict[str, Any] = {"op": op, "elapsed_seconds": round(elapsed, 3)}
    result = state[step_id]

    if op in _MODEL_TRAIN_OPS:
        # Log model params + attach model size estimate.
        params = _extract_model_params(step, result)
        step_meta["model_class"] = type(result).__name__
        step_meta.update(params)
        # FIX (2026-09-28): grid_search/random_search/bayesian_search compute
        # a best CV score, but it used to be logged to console only and never
        # reach here -- contradicting the README's "logs the best params +
        # best CV score automatically" claim. See the
        # _ml_pipeline_best_cv_score attribute stashed on the fitted
        # estimator by each search op.
        best_cv_score = getattr(result, "_ml_pipeline_best_cv_score", None)
        if best_cv_score is not None:
            step_meta["best_cv_score"] = float(best_cv_score)
        if tracker:
            tracker.log_params(step_id, params)
            _fit_metrics = {"fit_seconds": elapsed}
            if best_cv_score is not None:
                _fit_metrics["best_cv_score"] = float(best_cv_score)
            tracker.log_metrics(step_id, _fit_metrics)
            tracker.log_model(step_id, result, features)
    elif op == "evaluate":
        # `evaluate` returns a DataFrame with (metric, value) columns.
        if isinstance(result, pd.DataFrame) and {"metric", "value"} <= set(result.columns):
            metrics = dict(zip(result["metric"], result["value"]))
            step_meta.update({k: float(v) for k, v in metrics.items() if isinstance(v, (int, float))})
            if tracker:
                tracker.log_metrics(step_id, metrics)
    elif op == "cross_validate":
        # Fold-by-fold DataFrame; log mean train/test score.
        if isinstance(result, pd.DataFrame) and "test_score" in result.columns:
            step_meta["cv_mean_test_score"] = float(result["test_score"].mean())
            step_meta["cv_std_test_score"] = float(result["test_score"].std())
            step_meta["cv_folds"] = int(len(result))
            if tracker:
                tracker.log_metrics(step_id, {
                    "cv_mean_test_score": step_meta["cv_mean_test_score"],
                    "cv_std_test_score": step_meta["cv_std_test_score"],
                })
    elif op == "importance":
        if isinstance(result, pd.DataFrame) and "importance" in result.columns:
            step_meta["top_feature"] = str(result.iloc[0]["feature"])
            step_meta["top_importance"] = float(result.iloc[0]["importance"])
    elif isinstance(result, pd.DataFrame):
        step_meta["rows"] = int(len(result))
        step_meta["cols"] = int(len(result.columns))

    if tracker and isinstance(result, pd.DataFrame):
        tracker.log_artifact_df(step_id, result)

    _step_meta(state, step_id, **step_meta)


def _extract_model_params(step: dict, model) -> Dict[str, Any]:
    """Extract loggable model hyperparameters from the step config + the
    fitted model. Prefers the step's declared `params`; falls back to
    the fitted model's `.get_params()` for searches that discovered them."""
    step_params = step.get("params") or step.get("base_params") or {}
    if step["op"] in ("grid_search", "random_search", "bayesian_search") and hasattr(model, "get_params"):
        # Search ops return the fitted best_estimator_ — merge its params.
        try:
            fitted = model.get_params()
            # Keep only the keys that were in the search space
            search_keys = set(
                (step.get("param_grid") or step.get("param_distributions") or step.get("param_space") or {}).keys()
            )
            step_params = {**step_params, **{k: fitted[k] for k in search_keys if k in fitted}}
        except Exception:  # noqa: BLE001
            pass
    return step_params


# ── The component ──────────────────────────────────────────────────────



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


class MLPipelineComponent(dg.Component, dg.Model, dg.Resolvable):
    """Standardized ML pipeline — one YAML, one asset (with named outputs).

    Same "single component, `steps:` list, multiple outputs" shape as the
    other pipeline components (polars_pipeline, warehouse_pipeline,
    pyspark_pipeline, snowpark_pipeline). Reimplements the ops internally —
    no delegation to other components.
    """

    asset_name_prefix: str = Field(
        description="Prefix for emitted asset names. Each step listed in outputs.assets becomes '{prefix}_{step_id}'."
    )
    source: Dict[str, Any] = Field(
        description=(
            "Data source. Shapes: "
            "{kind: url, url: '...', delimiter: ',', header?, quotechar?, dtype_overrides?} | "
            "{kind: file, path: '...', delimiter: ',', header?, quotechar?, dtype_overrides?} | "
            "{kind: upstream_asset, upstream_asset_key: '...'} "
            "(CSV-only read options on kind: url|file -- `header`: pandas' own read_csv "
            "`header=` row-index, default 0, set null for a headerless file; `quotechar`: "
            "pandas' own read_csv `quotechar=`, only passed when set; `dtype_overrides`: "
            "{column: pandas dtype name e.g. 'object'/'string'/'Int64'/'float64'} -- pins a "
            "column's type instead of letting pandas' own schema inference guess, e.g. a "
            "zero-padded code column like '001' silently becoming the integer 1; only the "
            "listed columns are pinned, every other column is still inferred normally)"
        ),
    )
    target_column: str = Field(description="Column to predict.")
    feature_columns: List[str] = Field(description="Feature columns for training + prediction.")
    steps: List[Dict[str, Any]] = Field(
        description=(
            "Ordered pipeline steps. Each step: {id, op, ...op-specific args}. "
            "Steps chain by id — a step with `source: <id>` uses that step's output; "
            "omit `source:` and it defaults to the most recent DataFrame in state."
        ),
    )
    outputs: Dict[str, Any] = Field(
        description=(
            "Output declaration. Shape: "
            "{assets: [<step_ids>], csv_sinks: [{from: <step_id>, path: <path>}]}. "
            "`assets:` step outputs become first-class Dagster assets; `csv_sinks:` "
            "writes side-outputs to disk without creating assets."
        ),
    )
    experiment_tracking: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Experiment-tracker config. Auto-logged from train / evaluate / "
            "cross_validate / grid_search / random_search / bayesian_search "
            "steps. Two backends (either OR both):\n"
            "  `mlflow:` — `{tracking_uri_env_var, experiment_name, "
            "run_name_template, log_params, log_metrics, log_model, "
            "log_artifacts, tags}`\n"
            "  `wandb:` — `{project_env_var, api_key_env_var, entity_env_var, "
            "run_name_template, tags}`\n"
            "`run_name_template` supports `{prefix}` / `{partition_key}` / "
            "`{run_id}` substitutions. Silently no-ops if the tracker library "
            "isn't installed."
        ),
    )
    group_name: Optional[str] = Field(default="ml", description="Group name for emitted assets.")
    kinds: Optional[List[str]] = Field(default=None, description="Kinds for the emitted assets (default: ['python', 'ml']).")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Tags on the emitted assets.")
    owners: Optional[List[str]] = Field(default=None, description="Owners on the emitted assets.")
    description: Optional[str] = Field(default=None, description="Description on the emitted assets.")

    partition_type: Optional[str] = Field(
        default=None,
        description="Single-axis partitioning: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'cron' / "
                    "'static' / 'dynamic' / None for unpartitioned. Set this OR partition_dimensions, not both.",
    )
    partition_start: Optional[str] = Field(
        default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required for daily/weekly/monthly/hourly/cron.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None, description="Comma-separated values (or a YAML list) for partition_type='static', e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None, description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )
    partition_cron_schedule: Optional[str] = Field(
        default=None, description="Cron expression for partition_type='cron', e.g. '0 0 * * 1-5' for weekdays only.",
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d", description="Partition-key format string for partition_type='cron'.",
    )
    partition_end_offset: int = Field(
        default=0, description="end_offset passed to the time-window partitions definition (daily/weekly/monthly/hourly/cron).",
    )
    partition_timezone: Optional[str] = Field(
        default=None, description="Timezone for time-window partitions (daily/weekly/monthly/hourly/cron).",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Multi-dimensional partitioning — a list of {name, type, start?, values?, "
            "cron_schedule?, dynamic_partition_name?, end_offset?, timezone?} dimension specs "
            "(same per-axis shape as partition_type/partition_start/etc. above, one dict per "
            "axis). 2+ entries build a MultiPartitionsDefinition, e.g. a `(bank, batch_day)` "
            "shape: [{name: bank, type: static, values: [...]}, {name: batch_day, type: daily, "
            "start: '2024-01-01'}]. Set this OR partition_type, not both."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='ML Pipeline', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        prefix = self.asset_name_prefix
        target = self.target_column
        features = list(self.feature_columns)
        steps = list(self.steps)
        source_config = dict(self.source)
        outputs = dict(self.outputs)
        asset_ids: List[str] = list(outputs.get("assets", []))
        csv_sinks: List[Dict[str, Any]] = list(outputs.get("csv_sinks", []) or [])
        parquet_sinks: List[Dict[str, Any]] = list(outputs.get("parquet_sinks", []) or [])
        table_sinks: List[Dict[str, Any]] = list(outputs.get("table_sinks", []) or [])
        encrypted_file_sinks: List[Dict[str, Any]] = list(outputs.get("encrypted_file_sinks", []) or [])

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        # Auto-detect required Dagster resource keys from source + table_sinks —
        # customer never has to list them explicitly.
        required_resource_keys = set()
        if source_config.get("kind") == "warehouse_query":
            required_resource_keys.add(source_config["resource_key"])
        for sink in table_sinks:
            required_resource_keys.add(sink["resource_key"])

        group_name = self.group_name or "ml"
        kinds = list(self.kinds or ["python", "ml"])
        tags = dict(self.tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        if not asset_ids:
            raise ValueError("outputs.assets must list at least one step id.")

        # Build the outs dict for @multi_asset — one entry per asset id.
        # tags/kinds go on each AssetOut (multi_asset doesn't accept them at the decorator level).
        # `is_required=False` lets can_subset=True omit outputs when the caller
        # selects a strict subset of the pipeline.
        outs = {
            f"{prefix}_{aid}": dg.AssetOut(
                group_name=group_name,
                description=self.description,
                owners=self.owners or None,
                tags=tags,
                is_required=False,
            )
            for aid in asset_ids
        }

        # If the source is an upstream asset, we accept it as a compute input.
        ins: Dict[str, dg.AssetIn] = {}
        if source_config.get("kind") == "upstream_asset":
            ins["source"] = dg.AssetIn(key=dg.AssetKey.from_user_string(source_config["upstream_asset_key"]))

        # ── Step-dep DAG for can_subset resume ──
        # For any step_id, resolve the transitive-upstream set of OTHER step
        # ids that must have run before it. Used at runtime when the caller
        # subset-materializes a subset of outputs — we run only the needed
        # steps, not the whole pipeline. Mirrors the AgenticPipelineComponent
        # pattern; dbt-style per-step resume without splitting into N @asset
        # decorators.
        step_by_id: Dict[str, dict] = {s["id"]: s for s in steps if s.get("id")}
        step_ids_ordered: List[str] = [s["id"] for s in steps if s.get("id")]

        def _prev_frame_id(step_index: int) -> Optional[str]:
            """Fallback for FRAME_OPS/MODEL_TRAIN_OPS/MODEL_APPLY_OPS with no
            explicit `source`/`input` — the last frame-producing step declared
            before it. Matches runtime `_last_frame_id` semantics but based on
            static declaration order rather than dict-insertion order."""
            for j in range(step_index - 1, -1, -1):
                prev = steps[j]
                prev_op = prev.get("op")
                if prev_op in _FRAME_OPS or prev_op in _MODEL_APPLY_OPS or prev_op in _MODEL_ONLY_OPS:
                    return prev.get("id")
            return None  # falls back to "source" at runtime

        def _direct_step_deps(step: dict, step_index: int) -> List[str]:
            """Step ids this step needs before it can run (excluding 'source')."""
            op = step.get("op")
            deps: List[str] = []
            # Explicit source (FRAME_OPS + MODEL_TRAIN_OPS)
            src = step.get("source")
            if isinstance(src, str) and src != "source" and src in step_by_id:
                deps.append(src)
            elif src is None and (op in _FRAME_OPS or op in _MODEL_TRAIN_OPS):
                # FIX (2026-09-28): this used to check only `op in _FRAME_OPS`,
                # despite the comment above already claiming "FRAME_OPS +
                # MODEL_TRAIN_OPS" coverage. A train/grid_search/random_search/
                # bayesian_search step that omits `source:` (the documented
                # "defaults to most recent frame" behavior) got ZERO recorded
                # dependency -- a can_subset materialization that didn't
                # happen to pull in the upstream prep steps via another path
                # would silently train on whatever frame was left in state
                # (often the raw, unsplit source), not the intended one.
                p = _prev_frame_id(step_index)
                if p and p != "source":
                    deps.append(p)
            # Model apply — needs both model + input
            if op in _MODEL_APPLY_OPS:
                m = step.get("model")
                if isinstance(m, str) and m in step_by_id:
                    deps.append(m)
                i = step.get("input")
                if isinstance(i, str) and i != "source" and i in step_by_id:
                    deps.append(i)
                elif i is None:
                    p = _prev_frame_id(step_index)
                    if p and p != "source":
                        deps.append(p)
            # Model-only op (e.g. eval on model itself)
            if op in _MODEL_ONLY_OPS:
                m = step.get("model")
                if isinstance(m, str) and m in step_by_id:
                    deps.append(m)
            return deps

        _step_direct_deps: Dict[str, List[str]] = {
            s["id"]: _direct_step_deps(s, i) for i, s in enumerate(steps) if s.get("id")
        }

        def _closure(target_ids: List[str]) -> List[str]:
            """Return step ids to run, in original `steps:` declaration order,
            so every target_id has its upstream deps materialized first."""
            need: set = set()
            stack: List[str] = list(target_ids)
            while stack:
                sid = stack.pop()
                if sid in need:
                    continue
                need.add(sid)
                for u in _step_direct_deps.get(sid, []):
                    if u not in need:
                        stack.append(u)
            # Preserve declaration order.
            return [sid for sid in step_ids_ordered if sid in need]

        @dg.multi_asset(
            outs=outs,
            name=f"{prefix}_pipeline",
            ins=ins or None,
            required_resource_keys=required_resource_keys or None,
            can_subset=True,
            partitions_def=partitions_def,
        )
        def _pipeline(context: dg.AssetExecutionContext, **kwargs):
            # Partition-aware compute: read context.partition_key once + thread
            # into ingest + sink templates. Safe on unpartitioned assets
            # (partition_key is None; substitutions become no-ops).
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                # single_run backfill: represent the whole range as one joined token.
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            if partition_key:
                context.log.info(f"partition-aware materialization: partition_key={partition_key!r}")

            # Ingest — either from an upstream asset input OR by fetching a URL / file / SQL.
            if source_config.get("kind") == "upstream_asset":
                initial_frame = kwargs["source"]
                context.log.info(f"ingested {len(initial_frame)} rows from upstream asset")
            else:
                initial_frame = _ingest(source_config, context, partition_key=partition_key)
                context.log.info(
                    f"ingested {len(initial_frame)} rows via {source_config.get('kind', 'url')}"
                )

            # Init experiment tracker (mlflow / wandb / both / neither).
            tracker = _ExperimentTracker(
                cfg=_self.experiment_tracking,
                run_context={
                    "prefix": prefix,
                    "partition_key": str(partition_key or ""),
                    "run_id": context.run_id,
                },
                log=context.log,
            )

            state: Dict[str, Any] = {
                "source": initial_frame,
                "__tracker__": tracker,
                "__step_metadata__": {},
            }

            # can_subset: figure out which asset outputs were requested. When
            # the caller selects a strict subset, we run only the steps
            # transitively needed for those outputs — dbt-style per-step resume
            # without splitting into N @asset decorators. Mirrors the
            # AgenticPipelineComponent pattern.
            selected_output_names = set(context.selected_output_names)
            all_output_names = set(outs.keys())
            is_subset = 0 < len(selected_output_names) < len(all_output_names)
            selected_step_ids = (
                [aid for aid in asset_ids if f"{prefix}_{aid}" in selected_output_names]
                if is_subset else list(asset_ids)
            )
            steps_to_run_ids = _closure(selected_step_ids) if is_subset else step_ids_ordered
            if is_subset:
                context.log.info(
                    f"can_subset ACTIVE: selected {len(selected_step_ids)}/{len(asset_ids)} asset(s) "
                    f"({sorted(selected_step_ids)}); running {len(steps_to_run_ids)}/{len(steps)} step(s) "
                    f"({steps_to_run_ids}) — skipping the rest"
                )

            steps_to_run_set = set(steps_to_run_ids)

            # Run selected steps in original declaration order.
            try:
                for step in steps:
                    if step.get("id") in steps_to_run_set:
                        _run_step(step, state, target, features, context)
            finally:
                tracker.end()

            # Write CSV sinks — side effects, not first-class assets.
            # Path is partition-aware via `{partition_key}` templating.
            # When can_subset is active, skip sinks whose upstream step wasn't run.
            for sink in csv_sinks:
                from_id = sink["from"]
                if from_id not in state:
                    continue  # subset skipped upstream; skip sink
                path = _apply_partition_template(sink["path"], partition_key)
                state[from_id].to_csv(path, index=False)
                context.log.info(f"csv_sink {from_id!r} → {path}")

            # Write Parquet sinks — same shape as csv_sinks.
            for sink in parquet_sinks:
                from_id = sink["from"]
                if from_id not in state:
                    continue  # subset skipped upstream; skip sink
                path = _apply_partition_template(sink["path"], partition_key)
                state[from_id].to_parquet(path, index=False)
                context.log.info(f"parquet_sink {from_id!r} → {path}")

            # Write encrypted-file sinks — serialize the DataFrame to bytes in
            # the given format, then envelope-encrypt the WHOLE file (same AWS
            # Encryption SDK mechanism as the encrypted_file source kind, not
            # FieldEncryptionComponent's per-cell encryption) before writing.
            for sink in encrypted_file_sinks:
                from_id = sink["from"]
                if from_id not in state:
                    continue  # subset skipped upstream; skip sink
                path = _apply_partition_template(sink["path"], partition_key)
                fmt = sink.get("format", "csv")
                df_out = state[from_id]
                if fmt == "csv":
                    plaintext = df_out.to_csv(index=False).encode("utf-8")
                elif fmt == "json":
                    plaintext = df_out.to_json(orient="records").encode("utf-8")
                elif fmt == "parquet":
                    import io
                    buf = io.BytesIO()
                    df_out.to_parquet(buf, index=False)
                    plaintext = buf.getvalue()
                else:
                    raise ValueError(f"encrypted_file_sinks format {fmt!r} not supported (use csv|json|parquet)")
                key_provider = _build_file_key_provider(
                    sink.get("key_source", "raw_key"), sink.get("raw_key_env_var"),
                    sink.get("kms_key_ids"), sink.get("key_id", "ml-pipeline-file-key"),
                )
                ciphertext = _file_encrypt_bytes(plaintext, key_provider, sink.get("encryption_context") or {})
                with open(path, "wb") as f:
                    f.write(ciphertext)
                context.log.info(f"encrypted_file_sink {from_id!r} → {path}")

            # Write Table sinks — via a Dagster resource. Two partition patterns:
            #   Pattern A (per-partition-table): put `{partition_key}` in `table:`
            #     table: "predictions_{partition_key}"  → predictions_2025_01_15
            #   Pattern B (single table + partition column): set `partition_column:`
            #     partition_column: partition_date  → appends this column to every
            #     row with the partition_key value. Analytics queries stay clean
            #     (WHERE partition_date = ...).
            # Both patterns can combine with `if_exists: append` for streaming or
            # `if_exists: replace` for idempotent per-partition writes.
            for sink in table_sinks:
                from_id = sink["from"]
                resource_key = sink["resource_key"]
                table = _apply_partition_template(sink["table"], partition_key)
                schema = sink.get("schema")
                if_exists = sink.get("if_exists", "append")
                partition_col = sink.get("partition_column")
                # `mode: upsert_on_match` + `match: [col, ...]` — partition-rewrite
                # idempotency (DELETE-then-INSERT keyed by match tuple, in a
                # transaction). Safe to re-run the same partition. Mirrors the
                # same primitive in polars_pipeline and rest_api_ingestion.
                # NOTE (confirmed live): this mode issues a SQLAlchemy text()
                # DELETE with named params, so it requires a resource exposing
                # .get_engine() (SQLAlchemy) -- a resource that only exposes a
                # raw DB-API .get_connection() (e.g. dagster_duckdb's
                # DuckDBResource) will fail with
                # `_duckdb.InvalidInputException: Please provide either a
                # DuckDBPyStatement or a string`. Plain (non-upsert) table_sinks
                # work fine against either resource kind.
                mode = (sink.get("mode") or "").lower() or None
                match_cols: List[str] = list(sink.get("match") or [])
                if mode == "upsert_on_match" and not match_cols:
                    raise ValueError(
                        f"table_sinks[{from_id!r}] mode=upsert_on_match requires 'match: [col, ...]'"
                    )
                if from_id not in state:
                    # can_subset: silently skip if upstream step was excluded.
                    # If NOT a subset run, treat missing step id as a config error.
                    if is_subset:
                        continue
                    raise ValueError(f"table_sinks: unknown step id {from_id!r}")

                df_to_write = state[from_id]
                if partition_key and partition_col:
                    if partition_col in df_to_write.columns:
                        context.log.warning(
                            f"partition_column={partition_col!r} already in {from_id!r} — overwriting"
                        )
                    df_to_write = df_to_write.assign(**{partition_col: str(partition_key)})
                    context.log.info(
                        f"table_sink Pattern B: added column {partition_col!r}={partition_key!r} to {len(df_to_write)} rows"
                    )

                resource = getattr(context.resources, resource_key)
                if hasattr(resource, "get_engine"):
                    conn_ctx = contextlib.nullcontext(resource.get_engine())
                elif hasattr(resource, "get_connection"):
                    # get_connection() is a @contextmanager (confirmed live
                    # against dagster_duckdb.DuckDBResource) -- calling it
                    # without `with` hands back a _GeneratorContextManager,
                    # not a connection/engine, and every use below
                    # (.begin()/.execute()/to_sql()) fails. Must be entered
                    # via `with`; nullcontext above makes both resource kinds
                    # share the same `with ... as engine:` code path.
                    conn_ctx = resource.get_connection()
                else:
                    raise ValueError(
                        f"resource {resource_key!r} must expose .get_engine() or .get_connection()"
                    )

                with conn_ctx as engine:
                    qualified = f"{schema}.{table}" if schema else table
                    if mode == "upsert_on_match":
                        # DELETE keyed by match tuple, then INSERT — in a single
                        # transaction. Uses SQLAlchemy's row-value-constructor
                        # `(col1, col2) IN ((v1, v2), ...)` DELETE syntax.
                        # CONFIRMED-COMPATIBLE (row-value IN supported as-is):
                        # postgres, mysql, snowflake, duckdb-via-sqlalchemy.
                        # NOT confirmed, and likely need dialect-specific handling
                        # before trusting this in production: MSSQL/T-SQL has no
                        # row-value-constructor IN syntax at all; BigQuery requires
                        # explicit STRUCT(...) wrapping rather than bare parenthesized
                        # tuples. Verify with a live test against those two backends
                        # specifically before relying on this mode there.
                        from sqlalchemy import text as _sa_text
                        distinct = df_to_write[match_cols].drop_duplicates()
                        match_tuple = ", ".join(match_cols)
                        if len(distinct) > 0:
                            placeholders = ", ".join(
                                "(" + ", ".join(f":v{i}_{j}" for j in range(len(match_cols))) + ")"
                                for i in range(len(distinct))
                            )
                            params = {}
                            for i, row in enumerate(distinct.itertuples(index=False)):
                                for j, v in enumerate(row):
                                    params[f"v{i}_{j}"] = v
                            # engine may be a Connection or Engine; both support .begin()
                            tx = engine.begin() if hasattr(engine, "begin") else None
                            if tx is not None:
                                with tx as _conn:
                                    _conn.execute(
                                        _sa_text(
                                            f"DELETE FROM {qualified} "
                                            f"WHERE ({match_tuple}) IN ({placeholders})"
                                        ),
                                        params,
                                    )
                                    df_to_write.to_sql(
                                        table, _conn, schema=schema,
                                        if_exists="append", index=False,
                                    )
                            else:
                                engine.execute(
                                    _sa_text(
                                        f"DELETE FROM {qualified} "
                                        f"WHERE ({match_tuple}) IN ({placeholders})"
                                    ),
                                    params,
                                )
                                df_to_write.to_sql(
                                    table, engine, schema=schema,
                                    if_exists="append", index=False,
                                )
                        else:
                            df_to_write.to_sql(
                                table, engine, schema=schema,
                                if_exists="append", index=False,
                            )
                        context.log.info(
                            f"table_sink {from_id!r} → {qualified} "
                            f"(via {resource_key}, upsert_on_match({','.join(match_cols)}), "
                            f"{len(df_to_write)} rows)"
                        )
                    else:
                        df_to_write.to_sql(
                            table, engine, schema=schema, if_exists=if_exists, index=False,
                        )
                        context.log.info(
                            f"table_sink {from_id!r} → {qualified} "
                            f"(via {resource_key}, {if_exists})"
                        )

            # Determine which asset outputs to emit. In subset mode only emit
            # the outputs the caller selected (plus any transitively-built ones
            # in selected_step_ids). In full mode, emit all.
            outputs_to_emit = (
                [aid for aid in asset_ids if aid in selected_step_ids]
                if is_subset else list(asset_ids)
            )

            # Validate every emitted asset id has a value in state.
            missing = [aid for aid in outputs_to_emit if aid not in state]
            if missing:
                raise ValueError(f"outputs.assets references unknown step ids: {missing}")

            # Emit per-step MetadataValue only for assets we're returning.
            step_meta = state.get("__step_metadata__") or {}
            for aid in outputs_to_emit:
                meta = step_meta.get(aid) or {}
                if not meta:
                    continue
                mv: Dict[str, Any] = {}
                for k, v in meta.items():
                    if isinstance(v, bool):
                        mv[k] = dg.MetadataValue.bool(v)
                    elif isinstance(v, int):
                        mv[k] = dg.MetadataValue.int(v)
                    elif isinstance(v, float):
                        mv[k] = dg.MetadataValue.float(v)
                    elif isinstance(v, (dict, list)):
                        mv[k] = dg.MetadataValue.json(v)
                    else:
                        mv[k] = dg.MetadataValue.text(str(v))
                context.add_output_metadata(output_name=f"{prefix}_{aid}", metadata=mv)

            # Yield Output per selected asset — required for can_subset (a bare
            # `return tuple(...)` only works when ALL outputs are always emitted).
            for aid in outputs_to_emit:
                yield dg.Output(state[aid], output_name=f"{prefix}_{aid}")

        return dg.Definitions(assets=[_pipeline])
