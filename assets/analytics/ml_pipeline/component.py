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
import base64
import base64 as _b64
import contextlib
import importlib
import json
import json as _json
import os
import re
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from io import StringIO
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from dagster import MetadataValue
from pydantic import Field, model_validator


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
            with _acquire_connection(resource, resource_key) as conn:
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



# BEGIN pipeline-engine interpreter (engine-neutral; keep identical across the *_pipeline components that carry it)

class PipelineExprError(Exception):
    """A pipeline expression could not be parsed or evaluated."""


class PipelineFail(Exception):
    """A fail step (or a loop that ran out of time/iterations)."""

    def __init__(self, message: str, error_code: str = ""):
        super().__init__(f"{error_code}: {message}" if error_code else message)
        self.error_code = error_code


# ---- pipeline (@) expressions -----------------------------------------------------------------------------------

_PX_TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)|(?P<id>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op>\?\.|\?\[|[(),.\[\]]))"
)


def _px_lex(src: str):
    toks, pos, src = [], 0, src.rstrip()
    while pos < len(src):
        m = _PX_TOKEN.match(src, pos)
        if not m or m.end() == pos:
            raise PipelineExprError(f"cannot read expression {src!r} at position {pos}")
        toks.append((m.lastgroup, m.group(m.lastgroup)))
        pos = m.end()
    return toks


class _PxParser:
    def __init__(self, src: str):
        self.src, self.toks, self.i = src, _px_lex(src), 0

    def _peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else (None, None)

    def _take(self, text=None):
        k, v = self._peek()
        if k is None or (text is not None and v != text):
            raise PipelineExprError(f"expected {text or 'more'} in expression {self.src!r}")
        self.i += 1
        return k, v

    def parse(self):
        node = self._expr()
        if self.i != len(self.toks):
            raise PipelineExprError(f"unexpected {self._peek()[1]!r} in expression {self.src!r}")
        return node

    def _expr(self):
        k, v = self._take()
        if k == "str":
            node = ("lit", v[1:-1].replace("''", "'"))
        elif k == "num":
            node = ("lit", float(v) if any(c in v for c in ".eE") else int(v))
        elif k == "id" and self._peek()[1] == "(":
            self._take("(")
            args = []
            if self._peek()[1] != ")":
                args.append(self._expr())
                while self._peek()[1] == ",":
                    self._take(",")
                    args.append(self._expr())
            self._take(")")
            node = ("call", v.lower(), args)
        elif k == "id" and v.lower() in ("true", "false", "null"):
            node = ("lit", {"true": True, "false": False, "null": None}[v.lower()])
        else:
            raise PipelineExprError(f"{v!r} is not a literal or function call in expression {self.src!r}")
        while True:
            k, v = self._peek()
            if v in (".", "?."):
                self._take()
                nk, name = self._take()
                if nk != "id":
                    raise PipelineExprError(f"expected a property name after {v!r} in expression {self.src!r}")
                node = ("get", node, ("lit", name), v == "?.")
            elif v in ("[", "?["):
                self._take()
                key = self._expr()
                self._take("]")
                node = ("get", node, key, v == "?[")
            else:
                return node


_PX_CACHE: Dict[str, Any] = {}


def _px_compile(src: str):
    node = _PX_CACHE.get(src)
    if node is None:
        node = _PX_CACHE[src] = _PxParser(src).parse()
    return node


def _split_interp(s: str):
    """'a @{x} b' -> [('text','a '), ('expr','x'), ('text',' b')]; quotes inside @{...} may hold '}'."""
    parts, buf, i = [], [], 0
    while i < len(s):
        if s.startswith("@{", i):
            j, quoted = i + 2, False
            while j < len(s) and (quoted or s[j] != "}"):
                if s[j] == "'":
                    quoted = not quoted
                j += 1
            if j >= len(s):
                raise PipelineExprError(f"unclosed '@{{' in {s!r}")
            parts.append(("text", "".join(buf)))
            parts.append(("expr", s[i + 2:j]))
            buf, i = [], j + 1
        else:
            buf.append(s[i])
            i += 1
    parts.append(("text", "".join(buf)))
    return parts


def _px_string(v) -> str:
    """Text of a value as Data Factory writes it: True / False, 1.0 as 1, arrays and objects as compact JSON, null as nothing."""
    if isinstance(v, bool):
        return "True" if v else "False"
    if v is None:
        return ""
    if isinstance(v, dict) and "$content" in v and "$content-type" in v:
        try:
            return _b64.b64decode(v["$content"]).decode("utf-8")
        except ValueError:
            pass
    if isinstance(v, (dict, list)):
        return _json.dumps(v, default=str, ensure_ascii=False, separators=(",", ":"))
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() and abs(v) < 1e15 else str(float(v)).upper().replace("NAN", "NaN")
    return str(v)


def _truthy(v) -> bool:
    if isinstance(v, str):
        return v.strip().lower() == "true"
    return bool(v)


def _ci_key(d: dict, name):
    if name in d:
        return name
    low = str(name).lower()
    return next((k for k in d if str(k).lower() == low), name)


def _px_get(obj, key, optional: bool):
    if isinstance(obj, dict):
        k = _ci_key(obj, key)
        if k in obj:
            return obj[k]
        if optional:
            return None
        raise PipelineExprError(f"no property {key!r} (has: {', '.join(map(str, list(obj)[:20]))})")
    if isinstance(obj, (list, tuple)) and isinstance(key, int):
        if -len(obj) <= key < len(obj):
            return obj[key]
        if optional:
            return None
        raise PipelineExprError(f"index {key} is out of range for an array of {len(obj)}")
    if obj is None and optional:
        return None
    raise PipelineExprError(f"cannot read {key!r} of {type(obj).__name__}")


_DT_INPUTS = ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%d %B %Y %H:%M", "%d %B %Y",
              "%d %b %Y", "%b %d, %Y")
_NET_TOKEN = re.compile(r"%.|y{1,5}|M{1,4}|d{1,4}|H{1,2}|h{1,2}|m{1,2}|s{1,2}|\.F{1,7}|F{1,7}|f{1,7}|t{1,2}|z{1,3}|g{1,2}|K|'[^']*'|\"[^\"]*\"|\\.|.", re.S)
# One letter on its own is a .NET standard format, not a part of the date: 'd' is 3/5/2026, 'dd' is 05.
_NET_STANDARD = {
    "d": "M/d/yyyy", "D": "dddd, MMMM d, yyyy", "f": "dddd, MMMM d, yyyy h:mm tt", "F": "dddd, MMMM d, yyyy h:mm:ss tt",
    "g": "M/d/yyyy h:mm tt", "G": "M/d/yyyy h:mm:ss tt", "M": "MMMM d", "m": "MMMM d", "o": "yyyy-MM-ddTHH:mm:ss.fffffffK",
    "O": "yyyy-MM-ddTHH:mm:ss.fffffffK", "R": "ddd, dd MMM yyyy HH:mm:ss 'GMT'", "r": "ddd, dd MMM yyyy HH:mm:ss 'GMT'",
    "s": "yyyy-MM-ddTHH:mm:ss", "t": "h:mm tt", "T": "h:mm:ss tt", "u": "yyyy-MM-dd HH:mm:ss'Z'",
    "U": "dddd, MMMM d, yyyy h:mm:ss tt", "Y": "MMMM yyyy", "y": "MMMM yyyy",
}
_MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
_WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
_WINDOWS_ZONES = (                                     # Windows time zone name -> IANA name; '*' is ' Standard Time'
    'AUS Central*=Australia/Darwin;AUS Eastern*=Australia/Sydney;Afghanistan*=Asia/Kabul;Alaskan*=America/Anchorage;'
    'Alberta*=America/Edmonton;Aleutian*=America/Adak;Altai*=Asia/Barnaul;Arab*=Asia/Riyadh;Arabian*=Asia/Dubai;'
    'Arabic*=Asia/Baghdad;Argentina*=America/Buenos_Aires;Astrakhan*=Europe/Astrakhan;Atlantic*=America/Halifax;'
    'Aus Central W.*=Australia/Eucla;Azerbaijan*=Asia/Baku;Azores*=Atlantic/Azores;Bahia*=America/Bahia;'
    'Bangladesh*=Asia/Dhaka;Belarus*=Europe/Minsk;Bougainville*=Pacific/Bougainville;'
    'British Columbia*=America/Vancouver;Canada Central*=America/Regina;Cape Verde*=Atlantic/Cape_Verde;'
    'Caucasus*=Asia/Yerevan;Cen. Australia*=Australia/Adelaide;Central America*=America/Guatemala;'
    'Central Asia*=Asia/Bishkek;Central Brazilian*=America/Cuiaba;Central Europe*=Europe/Budapest;'
    'Central European*=Europe/Warsaw;Central Pacific*=Pacific/Guadalcanal;Central*=America/Chicago;'
    'Central* (Mexico)=America/Mexico_City;Chatham Islands*=Pacific/Chatham;China*=Asia/Shanghai;Cuba*=America/Havana;'
    'Dateline*=Etc/GMT+12;E. Africa*=Africa/Nairobi;E. Australia*=Australia/Brisbane;E. Europe*=Europe/Chisinau;'
    'E. South America*=America/Sao_Paulo;Easter Island*=Pacific/Easter;Eastern*=America/New_York;'
    'Eastern* (Mexico)=America/Cancun;Egypt*=Africa/Cairo;Ekaterinburg*=Asia/Yekaterinburg;FLE*=Europe/Kiev;'
    'Fiji*=Pacific/Fiji;GMT*=Europe/London;GTB*=Europe/Bucharest;Georgian*=Asia/Tbilisi;Greenland*=America/Godthab;'
    'Greenwich*=Atlantic/Reykjavik;Haiti*=America/Port-au-Prince;Hawaiian*=Pacific/Honolulu;India*=Asia/Calcutta;'
    'Iran*=Asia/Tehran;Israel*=Asia/Jerusalem;Jordan*=Asia/Amman;Kaliningrad*=Europe/Kaliningrad;Korea*=Asia/Seoul;'
    'Libya*=Africa/Tripoli;Line Islands*=Pacific/Kiritimati;Lord Howe*=Australia/Lord_Howe;Magadan*=Asia/Magadan;'
    'Magallanes*=America/Punta_Arenas;Manitoba*=America/Winnipeg;Marquesas*=Pacific/Marquesas;'
    'Mauritius*=Indian/Mauritius;Middle East*=Asia/Beirut;Montevideo*=America/Montevideo;Morocco*=Africa/Casablanca;'
    'Mountain*=America/Denver;Mountain* (Mexico)=America/Mazatlan;Myanmar*=Asia/Rangoon;'
    'N. Central Asia*=Asia/Novosibirsk;Namibia*=Africa/Windhoek;Nepal*=Asia/Katmandu;New Zealand*=Pacific/Auckland;'
    'Newfoundland*=America/St_Johns;Norfolk*=Pacific/Norfolk;North Asia East*=Asia/Irkutsk;'
    'North Asia*=Asia/Krasnoyarsk;North Korea*=Asia/Pyongyang;Omsk*=Asia/Omsk;Pacific SA*=America/Santiago;'
    'Pacific*=America/Los_Angeles;Pacific* (Mexico)=America/Tijuana;Pakistan*=Asia/Karachi;Paraguay*=America/Asuncion;'
    'Qyzylorda*=Asia/Qyzylorda;Romance*=Europe/Paris;Russia Time Zone 10=Asia/Srednekolymsk;'
    'Russia Time Zone 11=Asia/Kamchatka;Russia Time Zone 3=Europe/Samara;Russian*=Europe/Moscow;'
    'SA Eastern*=America/Cayenne;SA Pacific*=America/Bogota;SA Western*=America/La_Paz;SE Asia*=Asia/Bangkok;'
    'Saint Pierre*=America/Miquelon;Sakhalin*=Asia/Sakhalin;Samoa*=Pacific/Apia;Sao Tome*=Africa/Sao_Tome;'
    'Saratov*=Europe/Saratov;Singapore*=Asia/Singapore;South Africa*=Africa/Johannesburg;South Sudan*=Africa/Juba;'
    'Sri Lanka*=Asia/Colombo;Sudan*=Africa/Khartoum;Syria*=Asia/Damascus;Taipei*=Asia/Taipei;'
    'Tasmania*=Australia/Hobart;Tocantins*=America/Araguaina;Tokyo*=Asia/Tokyo;Tomsk*=Asia/Tomsk;'
    'Tonga*=Pacific/Tongatapu;Transbaikal*=Asia/Chita;Turkey*=Europe/Istanbul;Turks And Caicos*=America/Grand_Turk;'
    'US Eastern*=America/Indianapolis;US Mountain*=America/Phoenix;UTC=Etc/UTC;UTC+12=Etc/GMT-12;UTC+13=Etc/GMT-13;'
    'UTC-02=Etc/GMT+2;UTC-08=Etc/GMT+8;UTC-09=Etc/GMT+9;UTC-11=Etc/GMT+11;Ulaanbaatar*=Asia/Ulaanbaatar;'
    'Venezuela*=America/Caracas;Vladivostok*=Asia/Vladivostok;Volgograd*=Europe/Volgograd;'
    'W. Australia*=Australia/Perth;W. Central Africa*=Africa/Lagos;W. Europe*=Europe/Berlin;W. Mongolia*=Asia/Hovd;'
    'West Asia*=Asia/Tashkent;West Bank*=Asia/Hebron;West Pacific*=Pacific/Port_Moresby;Yakutsk*=Asia/Yakutsk;'
    'Yukon*=America/Whitehorse'
)


class _Moment:
    """A timestamp as Data Factory holds it: `d` (a datetime without a zone), the seventh digit of its second, and the zone
    text it writes back: 'Z', '+00:00' (the input had an offset, and was moved to UTC) or '' (the input had none)."""

    def __init__(self, d: datetime, digit: int = 0, zone: str = "Z"):
        self.d, self.digit, self.zone = d, digit, zone

    def at(self, d: datetime) -> "_Moment":
        return _Moment(d, self.digit, self.zone)

    def start(self, **parts) -> "_Moment":
        return _Moment(self.d.replace(minute=0, second=0, microsecond=0, **parts), 0, self.zone)


def _parse_dt(s) -> _Moment:
    if isinstance(s, _Moment):
        return s
    digit, zone = 0, "Z"
    if isinstance(s, datetime):
        d = s
    else:
        t = str(s).strip()
        fraction = re.search(r":\d\d\.(\d+)", t)
        if fraction:
            digits = (fraction[1] + "0000000")[:7]
            digit = int(digits[6])
            t = t[:fraction.start(1)] + digits[:6] + t[fraction.end(1):]
        if t[-1:] in ("Z", "z"):
            t = t[:-1] + "+00:00"
        else:
            zone = "+00:00" if re.search(r":\d\d(\.\d+)?\s*[+-]\d\d:?\d\d$", t) else ""
        try:
            d = datetime.fromisoformat(t)
        except ValueError:
            for f in _DT_INPUTS:
                try:
                    d = datetime.strptime(str(s).strip(), f)
                    break
                except ValueError:
                    continue
            else:
                raise PipelineExprError(f"cannot read {s!r} as a timestamp")
    if d.tzinfo:
        d = d.astimezone(timezone.utc).replace(tzinfo=None)
    return _Moment(d, digit, zone)


def _net_format(v, fmt: Optional[str]) -> str:
    """.NET date formats, as formatDateTime uses them: the custom ones (yyyy, MM, dd, HH, mm, ss, fff, tt, K, %d ...) and the
    one-letter standard ones (d, D, g, s, u ...); the default is 'o', ISO 8601 with seven digits."""
    m = _parse_dt(v)
    d, fmt = m.d, fmt or "o"
    if len(fmt) == 1:
        if fmt not in _NET_STANDARD:
            raise PipelineExprError(f"{fmt!r} on its own is not a date format; write '%{fmt}' for that part of the date alone")
        fmt = _NET_STANDARD[fmt]
    fraction = f"{d.microsecond:06d}{m.digit}"
    out = []
    for found in _NET_TOKEN.finditer(fmt):
        t = found.group(0)
        if t[0] == "%" and len(t) == 2:
            t = t[1]
        c = t[0]
        if c in "'\"" and len(t) > 1:
            out.append(t[1:-1])
        elif c == "\\" and len(t) == 2:
            out.append(t[1])
        elif c == "y":
            out.append(str(d.year % 100) if len(t) == 1 else f"{d.year % 100:02d}" if len(t) == 2 else str(d.year).zfill(len(t)))
        elif c == "M":
            out.append({1: str(d.month), 2: f"{d.month:02d}", 3: _MONTHS[d.month - 1][:3], 4: _MONTHS[d.month - 1]}[len(t)])
        elif c == "d":
            out.append({1: str(d.day), 2: f"{d.day:02d}", 3: _WEEKDAYS[d.weekday()][:3], 4: _WEEKDAYS[d.weekday()]}[len(t)])
        elif c in "Hh":
            h = d.hour if c == "H" else (d.hour % 12 or 12)
            out.append(f"{h:02d}" if len(t) == 2 else str(h))
        elif c == "m":
            out.append(f"{d.minute:02d}" if len(t) == 2 else str(d.minute))
        elif c == "s":
            out.append(f"{d.second:02d}" if len(t) == 2 else str(d.second))
        elif c == "f":
            out.append(fraction[:len(t)])
        elif c == "F" or t.startswith(".F"):              # like f, without the zeros at the end; the point goes with them
            shown = fraction[:len(t.lstrip("."))].rstrip("0")
            out.append(("." if c == "." and shown else "") + shown)
        elif c == "t":
            out.append(("AM" if d.hour < 12 else "PM")[:len(t)])
        elif c == "z":
            out.append({1: "+0", 2: "+00", 3: "+00:00"}[len(t)])
        elif c == "g":
            out.append("AD")
        elif c == "K":
            out.append(m.zone)
        else:
            out.append(t)
    return "".join(out)


def _shift_dt(v, delta: timedelta, fmt=None) -> str:
    m = _parse_dt(v)
    return _net_format(m.at(m.d + delta), fmt)


def _add_months(d: datetime, n: int) -> datetime:
    import calendar
    m0 = d.month - 1 + n
    y, m = d.year + m0 // 12, m0 % 12 + 1
    return d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1]))


def _shift_unit(v, n, unit) -> _Moment:
    m, u = _parse_dt(v), str(unit).lower().rstrip("s")
    if u in ("second", "minute", "hour", "day", "week"):
        return m.at(m.d + timedelta(**{u + "s": n}))
    if u in ("month", "year"):
        return m.at(_add_months(m.d, int(n) * (12 if u == "year" else 1)))
    raise PipelineExprError(f"time unit {unit!r} is not supported")


def _ticks(v) -> int:
    m = _parse_dt(v)
    delta = m.d - datetime(1, 1, 1)
    return (delta.days * 86400 + delta.seconds) * 10_000_000 + delta.microseconds * 10 + m.digit


def _zone(name):
    """A Windows time zone name ('Eastern Standard Time') or an IANA one ('America/New_York')."""
    from zoneinfo import ZoneInfo
    known = dict(pair.split("=", 1) for pair in _WINDOWS_ZONES.replace("*", " Standard Time").split(";"))
    try:
        return ZoneInfo({k.lower(): z for k, z in known.items()}.get(str(name).lower(), str(name)))
    except Exception:                                     # noqa: BLE001 - zoneinfo raises several kinds for a bad name
        raise PipelineExprError(f"{name!r} is not a time zone") from None


def _from_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    there = m.d.replace(tzinfo=timezone.utc).astimezone(z).replace(tzinfo=None)
    return _net_format(_Moment(there, m.digit, "Z" if str(z) in ("UTC", "Etc/UTC") else ""), fmt)


def _to_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    if m.zone and str(z) not in ("UTC", "Etc/UTC"):
        raise PipelineExprError(f"{v!r} says its own time zone, so it can't be read as a time in {zone!r}")
    here = [m.d.replace(tzinfo=z, fold=fold).astimezone(timezone.utc).replace(tzinfo=None) for fold in (0, 1)]
    if here[0] != here[1]:
        raise PipelineExprError(f"{v!r} happens twice or not at all in {zone!r}, on the day its clocks change")
    return _net_format(_Moment(here[0], m.digit), fmt)


def _px_union(*a):
    if all(isinstance(x, dict) for x in a):
        out: dict = {}
        for x in a:
            out.update(x)
        return out
    out_l: list = []
    for x in a:
        for i in x:
            if i not in out_l:
                out_l.append(i)
    return out_l


def _px_numbers(name, *values):
    import numbers
    for v in values:
        if isinstance(v, bool) or not isinstance(v, numbers.Number):
            raise PipelineExprError(f"{name}() works on numbers, not on {v!r}; use int() or float() first")


def _px_math(name, a, b):
    import numbers
    _px_numbers(name, a, b)
    if name == "add":
        return a + b
    if name == "sub":
        return a - b
    if name == "mul":
        return a * b
    if isinstance(a, numbers.Integral) and isinstance(b, numbers.Integral):   # cut off towards zero: div(-7, 2) is -3
        whole = abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1)
        return whole if name == "div" else a - b * whole
    if name == "div":
        return a / b
    import math
    return math.fmod(a, b)


def _px_int(v):
    if isinstance(v, str):
        try:
            return int(v)
        except ValueError:
            v = float(v)
    if v != int(v):
        raise PipelineExprError(f"int() can't make a whole number of {v!r}")
    return int(v)


def _px_bool(v):
    if isinstance(v, str) and v.strip().lower() in ("true", "false"):
        return v.strip().lower() == "true"
    if v is None or isinstance(v, str):
        raise PipelineExprError(f"bool() can't read {v!r}; text must be 'true' or 'false'")
    return bool(v)


def _px_order(v):
    """What greater() and less() compare: text goes by letter first, then accent, then lower case before upper case."""
    if not isinstance(v, str):
        return v
    import unicodedata
    plain = unicodedata.normalize("NFKD", v).lower()
    return ("".join(c for c in plain if not unicodedata.combining(c)), plain, v.swapcase())


def _px_case(s, upper: bool) -> str:
    """Letter by letter, as .NET does: a letter with no one-letter counterpart stays ('\u00df')."""
    made = ((c, c.upper() if upper else c.lower()) for c in str(s))
    return "".join(new if len(new) == 1 and c not in "\u0131\u0130" else c for c, new in made)


def _px_substring(s, start, n=None) -> str:
    s = str(s)
    end = len(s) if n is None else start + n
    if start < 0 or start >= len(s) or end < start or end > len(s):
        raise PipelineExprError(f"substring() from {start} to {end} is outside a text of {len(s)} characters")
    return s[start:end]


def _px_binary(data, kind: str = "application/octet-stream") -> dict:
    return {"$content-type": kind, "$content": _b64.b64encode(data if isinstance(data, bytes) else str(data).encode()).decode()}


_XML_TYPE = "application/xml;charset=utf-8"


def _px_xml(v) -> dict:
    import xml.etree.ElementTree as ET
    if isinstance(v, dict) and "$content" not in v:       # json -> xml: {"r": {"@id": 1, "n": [1, 2]}}
        if len(v) != 1:
            raise PipelineExprError("xml() needs an object with exactly one property, the root element")

        def build(name, value):
            el = ET.Element(name)
            for k, x in (value.items() if isinstance(value, dict) else [("#text", value)]):
                if k.startswith("@"):
                    el.set(k[1:], _px_string(x))
                elif k == "#text":
                    el.text = _px_string(x) or None
                else:
                    el.extend(build(k, one) for one in (x if isinstance(x, list) else [x]))
            return el
        (root, value), = v.items()
        return _px_binary(ET.tostring(build(root, value), encoding="unicode"), _XML_TYPE)
    text = _px_string(v)
    ET.fromstring(text)                                   # raises when it isn't XML
    return _px_binary(text, _XML_TYPE)


def _px_json(v):
    if isinstance(v, dict) and str(v.get("$content-type", "")).startswith("application/xml"):
        import xml.etree.ElementTree as ET

        def read(el):
            out: dict = {"@" + k: x for k, x in el.attrib.items()}
            for child in el:
                value = read(child)
                if child.tag in out:
                    out[child.tag] = (out[child.tag] if isinstance(out[child.tag], list) else [out[child.tag]]) + [value]
                else:
                    out[child.tag] = value
            text = (el.text or "").strip()
            if not out:
                return text or None
            return {**out, "#text": text} if text else out
        root = ET.fromstring(_px_string(v))
        return {root.tag: read(root)}
    return _json.loads(v) if isinstance(v, str) else v


def _px_xpath(v, path):
    try:
        from lxml import etree
    except ImportError:
        raise PipelineExprError("xpath() needs the lxml package (pip install lxml)") from None
    if not isinstance(v, dict):
        raise PipelineExprError("xpath() reads the result of xml(), e.g. xpath(xml(...), '/a/b')")
    found = etree.fromstring(_px_string(v).encode(), etree.XMLParser(resolve_entities=False, no_network=True)).getroottree().xpath(path)
    if not isinstance(found, list):
        return str(found) if isinstance(found, str) else found
    return [str(x) if isinstance(x, str) else _px_binary(etree.tostring(x, with_tail=False, encoding="unicode"), _XML_TYPE) for x in found]


# ADF function names (lower-cased) -> implementation. pipeline(), activity(), variables(), item() and env() are
# handled by the evaluator because they read run state.
_PX_FUNCS = {
    "equals": lambda a, b: a == b, "not": lambda a: not _truthy(a), "and": lambda *a: all(_truthy(x) for x in a),
    "or": lambda *a: any(_truthy(x) for x in a), "greater": lambda a, b: _px_order(a) > _px_order(b), "greaterorequals": lambda a, b: _px_order(a) >= _px_order(b),
    "less": lambda a, b: _px_order(a) < _px_order(b), "lessorequals": lambda a, b: _px_order(a) <= _px_order(b),
    **{n: (lambda a, b, n=n: _px_math(n, a, b)) for n in ("add", "sub", "mul", "div", "mod")},
    "concat": lambda *a: "".join(_px_string(x) for x in a),   # always text; union() joins arrays
    "string": _px_string, "int": _px_int, "float": float, "bool": _px_bool,
    "json": _px_json, "xml": _px_xml, "xpath": _px_xpath,
    "length": len, "empty": lambda c: c is None or len(c) == 0, "first": lambda c: c[0] if len(c) else None,
    "last": lambda c: c[-1] if len(c) else None, "contains": lambda c, v: (str(v) in c) if isinstance(c, str) else (_ci_key(c, v) in c) if isinstance(c, dict) else (v in c),
    "startswith": lambda s, p: str(s).lower().startswith(str(p).lower()), "endswith": lambda s, p: str(s).lower().endswith(str(p).lower()),
    "tolower": lambda s: _px_case(s, False), "toupper": lambda s: _px_case(s, True), "trim": lambda s: str(s).strip(),
    "substring": _px_substring,
    "replace": lambda s, a, b: str(s).replace(a, b), "split": lambda s, sep: str(s).split(sep) if sep else [str(s)],
    "join": lambda a, sep: sep.join(_px_string(x) for x in a), "indexof": lambda s, v: str(s).lower().find(str(v).lower()),
    "lastindexof": lambda s, v: str(s).lower().rfind(str(v).lower()), "coalesce": lambda *a: next((x for x in a if x is not None), None),
    "createarray": lambda *a: list(a), "array": lambda v: [v], "union": _px_union,
    "intersection": lambda first, *rest: [x for x in first if all(x in o for o in rest)],
    "take": lambda c, n: c[:n], "skip": lambda c, n: c[n:], "range": lambda start, n: list(range(start, start + n)),
    "min": lambda *a: min(a[0]) if len(a) == 1 and isinstance(a[0], list) else min(a),
    "max": lambda *a: max(a[0]) if len(a) == 1 and isinstance(a[0], list) else max(a),
    "utcnow": lambda fmt=None: _net_format(datetime.now(timezone.utc), fmt),
    "formatdatetime": lambda v, fmt=None: _net_format(_parse_dt(v), fmt),
    "adddays": lambda v, n, fmt=None: _shift_dt(v, timedelta(days=n), fmt),
    "addhours": lambda v, n, fmt=None: _shift_dt(v, timedelta(hours=n), fmt),
    "addminutes": lambda v, n, fmt=None: _shift_dt(v, timedelta(minutes=n), fmt),
    "addseconds": lambda v, n, fmt=None: _shift_dt(v, timedelta(seconds=n), fmt),
    "startofday": lambda v, fmt=None: _net_format(_parse_dt(v).start(hour=0), fmt),
    "addtotime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, n, unit), fmt),
    "subtractfromtime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, -n, unit), fmt),
    "getfuturetime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), n, unit), fmt),
    "getpasttime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), -n, unit), fmt),
    "startofhour": lambda v, fmt=None: _net_format(_parse_dt(v).start(), fmt),
    "startofmonth": lambda v, fmt=None: _net_format(_parse_dt(v).start(day=1, hour=0), fmt),
    "dayofyear": lambda v: _parse_dt(v).d.timetuple().tm_yday, "ticks": _ticks,
    "rand": lambda lo, hi: __import__("random").randrange(int(lo), int(hi)),
    "datauri": lambda s: "data:text/plain;charset=utf-8;base64," + _b64.b64encode(str(s).encode()).decode(),
    "datauritostring": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "dayofmonth": lambda v: _parse_dt(v).d.day, "dayofweek": lambda v: (_parse_dt(v).d.weekday() + 1) % 7,
    "guid": lambda fmt="D": uuid.uuid4().hex if str(fmt).upper() == "N" else str(uuid.uuid4()),
    "base64": lambda s: _b64.b64encode(str(s).encode()).decode(), "base64tostring": lambda s: _b64.b64decode(s).decode(),
    **dict.fromkeys(("uricomponent", "encodeuricomponent"), lambda s: urllib.parse.quote(str(s), safe="")),
    **dict.fromkeys(("uricomponenttostring", "decodeuricomponent"), lambda s: urllib.parse.unquote(str(s))),
    "decodebase64": lambda s: _b64.b64decode(s).decode(), "decodedatauri": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "binary": _px_binary, "base64tobinary": lambda s: _px_binary(_b64.b64decode(s)),
    "datauritobinary": lambda s: _px_binary(_b64.b64decode(str(s).split(",", 1)[1]), str(s)[5:].split(";", 1)[0]),
    "uricomponenttobinary": lambda s: _px_binary(urllib.parse.unquote(str(s))),
    "convertfromutc": _from_utc, "converttoutc": _to_utc, "converttimezone": lambda v, a, b, fmt=None: _from_utc(v if _parse_dt(v).zone else _to_utc(v, a), b, fmt),
}
_PX_STATEFUL = {"pipeline", "trigger", "activity", "variables", "item", "env", "if"}


def _px_eval(node, run, scope):
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "get":
        return _px_get(_px_eval(node[1], run, scope), _px_eval(node[2], run, scope), node[3])
    name, args = node[1], node[2]
    if name == "if":                                      # lazy, so the untaken branch may reference what does not exist
        if len(args) != 3:
            raise PipelineExprError("if() takes 3 arguments")
        return _px_eval(args[1] if _truthy(_px_eval(args[0], run, scope)) else args[2], run, scope)
    vals = [_px_eval(a, run, scope) for a in args]
    if name == "pipeline":
        return run.pipeline_object()
    if name == "trigger":                                 # a Dagster run is the trigger: its start time, no trigger outputs
        return {"startTime": run.trigger_time, "scheduledTime": run.trigger_time, "name": "Manual", "outputs": {}}
    if name == "activity":
        return scope.activity(vals[0])
    if name == "variables":
        return run.var(vals[0])
    if name == "item":
        return scope.item()
    if name == "env":
        if len(vals) > 1:                                 # env('NAME', default): the default when unset or empty
            return os.environ.get(vals[0]) or vals[1]
        if vals[0] not in os.environ:
            raise PipelineExprError(f"environment variable {vals[0]!r} is not set")
        return os.environ[vals[0]]
    fn = _PX_FUNCS.get(name)
    if fn is None:
        raise PipelineExprError(f"unknown function {name}()")
    try:
        return fn(*vals)
    except PipelineExprError:
        raise
    except Exception as e:                                # noqa: BLE001 - re-raised with the function named
        raise PipelineExprError(f"{name}() failed: {e}") from e


def _resolve(value, run, scope):
    """Evaluate the pipeline expressions in a step field: '@expr' -> its value, 'a @{x} b' -> a string, '@@x' -> '@x'."""
    if isinstance(value, str):
        if value.startswith("@@"):
            return value[1:]
        if value.startswith("@") and not value.startswith("@{"):
            return _px_eval(_px_compile(value[1:]), run, scope)
        if "@{" in value:
            return "".join(t if k == "text" else _px_string(_px_eval(_px_compile(t), run, scope)) for k, t in _split_interp(value))
        return value
    if isinstance(value, list):
        return [_resolve(v, run, scope) for v in value]
    if isinstance(value, dict):
        return {k: _resolve(v, run, scope) for k, v in value.items()}
    return value


def _check_px(value, where: str):
    """Parse (not evaluate) every pipeline expression in a field, so a typo fails at load time (dg check defs)."""
    try:
        if isinstance(value, str):
            if value.startswith("@") and not value.startswith(("@@", "@{")):
                _px_compile(value[1:])
            elif "@{" in value:
                for k, t in _split_interp(value):
                    if k == "expr":
                        _px_compile(t)
        elif isinstance(value, list):
            for v in value:
                _check_px(v, where)
        elif isinstance(value, dict):
            for v in value.values():
                _check_px(v, where)
    except PipelineExprError as e:
        raise ValueError(f"{where}: {e}") from None


# ---- SQL text --------------------------------------------------------------------------------------------------

def _sql_literal(v, style: str = "safe") -> str:
    """A value as a SQL literal. Strings are quoted for the engine's SQL dialect (`style`):
    - "standard": '' for a quote (DuckDB, Postgres, SQL Server: a backslash is an ordinary character).
    - "backslash": \\ and \' (Spark / Databricks SQL, BigQuery: a backslash escapes the next character).
    - "safe" (the default, also for a database the engine cannot see): \\ and ''. It cannot be escaped out of in either
      kind of dialect (Snowflake and MySQL read it exactly); a backslash in the value is doubled on a standard one.
    Doubling quotes alone is not enough where a backslash escapes: \' would end the string early."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return ", ".join(_sql_literal(x, style) for x in v)   # for IN (@{...})
    s = str(v)
    if style == "standard":
        return "'" + s.replace("'", "''") + "'"
    s = s.replace("\\", "\\\\")
    return "'" + (s.replace("'", "\\'") if style == "backslash" else s.replace("'", "''")) + "'"


def _in_sql_string(text: str) -> bool:
    """True when SQL text ends inside a '...' string literal, so a value spliced in there needs escaping but no quotes of
    its own. Comments and "..." / [...] / `...` names are skipped. False when unsure (a backslash before a quote is an
    escape in some dialects only): the value is then quoted, which can fail to parse but cannot inject."""
    i, n, inside = 0, len(text), False
    while i < n:
        ch = text[i]
        if inside:
            if ch == "\\" and text[i + 1:i + 2] == "'":
                return False
            if ch == "'":
                inside = False
        elif ch == "'":
            inside = True
        elif text.startswith("--", i):
            j = text.find("\n", i)
            if j < 0:
                return False
            i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i)
            if j < 0:
                return False
            i = j + 1
        elif ch in '"[`':
            j = text.find("]" if ch == "[" else ch, i + 1)
            if j < 0:
                return False
            i = j
        i += 1
    return inside


def _splice_sql(value: str, run, scope, style: str) -> str:
    out, seen = [], ""                                    # seen: the text written so far, without the values
    for k, t in _split_interp(value):
        if k == "text":
            out.append(t)
            seen += t
            continue
        v = _px_eval(_px_compile(t), run, scope)
        if _in_sql_string(seen):                          # ADF's own spelling: '@{x}' or '%@{x}%'
            out.append(_sql_literal(_px_string(v), style)[1:-1] if v is not None else "")
        else:
            out.append(_sql_literal(v, style))
            seen += "0"
    return "".join(out)


def _resolve_sql(value, run, scope, style=None):
    """Like _resolve, for fields that hold SQL text (a predicate, an expression, a query): each '@{...}' becomes a SQL
    literal ('O''Brien', 42, NULL, a list for IN (...)), so a parameter cannot inject SQL; already inside quotes
    ('@{x}', '%@{x}%') it is escaped and keeps those quotes. A whole-field '@expr' is
    evaluated as usual: that is SQL text you chose to compute. Strings are quoted in the engine's style
    (engine.sql_string_style, default "safe"; see _sql_literal)."""
    style = style or getattr(run.engine, "sql_string_style", "safe")
    if isinstance(value, str) and "@{" in value and not value.startswith("@@"):
        return _splice_sql(value, run, scope, style)
    if isinstance(value, list):
        return [_resolve_sql(v, run, scope, style) for v in value]
    if isinstance(value, dict):
        return {k: _resolve_sql(v, run, scope, style) for k, v in value.items()}
    return _resolve(value, run, scope)


# ---- steps ------------------------------------------------------------------------------------------------------

CONDITIONS = {"succeeded": "Succeeded", "failed": "Failed", "completed": "Completed", "skipped": "Skipped"}
CONTROL_OPS = {"filter", "foreach", "if", "switch", "until", "set_variable", "append_variable", "fail", "wait", "execute_pipeline"}
DATA_OPS = {"data", "copy", "write", "lookup", "get_metadata", "invoke_component", "call_resource", "call_python"}
ASSET_KEY_OPS = {"copy", "write", "invoke_component", "call_resource", "call_python"}      # steps whose asset_key becomes an asset
MARKS = {"succeeded": "Succeeded", "failed": "Failed", "skipped": "Skipped"}
_REQUIRED = {
    "filter": ("items", "condition"), "foreach": ("items", "steps"), "if": ("condition",), "switch": ("expression",),
    "until": ("condition", "steps"), "set_variable": ("variable", "value"), "append_variable": ("variable", "value"),
    "fail": ("message",), "wait": ("seconds",), "data": (), "copy": ("source", "sink"), "write": ("input",), "lookup": (), "get_metadata": ("path",), "execute_pipeline": ("pipeline",),
    "invoke_component": ("component_type",), "call_resource": ("resource_key", "method"), "call_python": ("function",),
}
_NESTED = {"foreach": ("steps",), "until": ("steps",), "if": ("if_true", "if_false"), "switch": ("default",)}

# Keys of a data source spec that hold SQL text ('@{...}' in them becomes a SQL literal).
_SQL_SOURCE_KEYS = ("query", "sql")


def _resolve_source(src, run, scope):
    """Resolve a data source spec: SQL text in it ('query' / 'sql') gets SQL literals, everything else resolves as usual."""
    if not isinstance(src, dict):
        return _resolve(src, run, scope)
    style = "safe" if src.get("resource_key") or src.get("url_env_var") else None    # SQL for another database: its dialect is unknown here
    return {k: (_resolve_sql(v, run, scope, style) if k in _SQL_SOURCE_KEYS else _resolve(v, run, scope)) for k, v in src.items()}


def _norm_deps(raw, where: str):
    """depends_on: 'A' | ['A', {step: B, conditions: [Failed]}] | {A: Succeeded, B: [Failed, Skipped]} -> [(name, [conds])]."""
    if raw is None:
        return []
    items = list(raw.items()) if isinstance(raw, dict) else ([raw] if isinstance(raw, str) else list(raw))
    out = []
    for it in items:
        if isinstance(it, tuple):
            name, conds = it
        elif isinstance(it, str):
            name, conds = it, ["Succeeded"]
        elif isinstance(it, dict):
            name = it.get("step") or it.get("activity")
            conds = it.get("conditions", it.get("condition", ["Succeeded"]))
        else:
            raise ValueError(f"{where}: cannot read depends_on entry {it!r}")
        conds = [conds] if isinstance(conds, str) else list(conds)
        try:
            conds = [CONDITIONS[str(c).lower()] for c in conds]
        except KeyError:
            raise ValueError(f"{where}: depends_on conditions must be Succeeded, Failed, Completed or Skipped, got {conds!r}") from None
        out.append((str(name), conds))
    return out


def _switch_cases(step) -> list:
    cases = step.get("cases") or []
    if isinstance(cases, dict):
        return [(str(k), v or []) for k, v in cases.items()]
    return [(_px_string(c.get("value")), c.get("steps") or []) for c in cases]


def normalize_steps(steps, variables: dict, seen: Optional[set] = None, path: str = "steps") -> list:
    """Validate a step list (recursively) and return a copy with '_deps' parsed. Raises ValueError with the step's path."""
    seen = set() if seen is None else seen
    out, earlier = [], []
    for i, raw in enumerate(steps or []):
        where = f"{path}[{i}]"
        if not isinstance(raw, dict):
            raise ValueError(f"{where}: a step is a mapping: a data step (id, source, operations) or a step with name and op")
        st = dict(raw)
        if True in st and "expression" not in st:          # YAML 1.1 reads an unquoted `on:` key as True
            st["expression"] = st.pop(True)
        if "op" not in st and st.get("id"):                 # the component's own data step: {id, source, operations}
            st["op"] = "data"
            st.setdefault("name", st["id"])
        if "from" in st and "input" not in st:              # write: `from:` (the sinks: spelling) names the dataset too
            st["input"] = st.pop("from")
        name, op = st.get("name"), str(st.get("op", "")).lower()
        if not name:
            raise ValueError(f"{where}: every step needs a name")
        where = f"{path}[{i}] ({name})"
        if op not in _REQUIRED:
            raise ValueError(f"{where}: unknown op {st.get('op')!r}; ops are {sorted(CONTROL_OPS)} and {sorted(DATA_OPS)}")
        if str(name).lower() in seen:
            raise ValueError(f"{where}: step names must be unique across the whole pipeline")
        seen.add(str(name).lower())
        missing = [f for f in _REQUIRED[op] if st.get(f) in (None, "", [])]
        if missing:
            raise ValueError(f"{where}: op {op} needs {', '.join(missing)}")
        st["op"] = op
        st["_deps"] = _norm_deps(st.get("depends_on"), where)
        state = str(st.get("state") or ("inactive" if _truthy(st.get("inactive", False)) else "active")).lower()
        if state not in ("active", "inactive"):
            raise ValueError(f"{where}: state must be active or inactive, got {st.get('state')!r}")
        mark = str(st.get("on_inactive_mark_as") or "Succeeded").lower()
        if mark not in MARKS:
            raise ValueError(f"{where}: on_inactive_mark_as must be Succeeded, Failed or Skipped")
        st["_inactive"] = MARKS[mark] if state == "inactive" else None
        for dep, _ in st["_deps"]:
            if dep.lower() not in earlier:
                raise ValueError(f"{where}: depends_on {dep!r} is not an earlier step in the same step list")
        if op in ("set_variable", "append_variable") and _ci_key(variables, st["variable"]) not in variables:
            raise ValueError(f"{where}: variable {st['variable']!r} is not declared under variables:")
        if op == "lookup" and not (st.get("input") or st.get("source") or st.get("query")):
            raise ValueError(f"{where}: lookup needs input (a dataset), source (a file or URL) or query (with resource_key)")
        if op == "copy":
            sink = st["sink"]
            if not globals().get("_COPY_STEPS"):
                raise ValueError(f"{where}: copy steps are for pandas_pipeline and polars_pipeline; here use a data step and a write")
            if not isinstance(st["source"], dict) or not isinstance(sink, dict) or not (sink.get("path") or sink.get("table")):
                raise ValueError(f"{where}: copy needs source (as on a data step) and sink with path (a file) or table (a database)")
            if st.get("pre_copy_script") and not sink.get("resource_key"):
                raise ValueError(f"{where}: pre_copy_script runs on the sink's database, so the sink needs table and resource_key")
        if op == "write" and not (st.get("path") or st.get("table")):
            raise ValueError(f"{where}: write needs path (a file) or table (a database)")
        nested = {f: st.get(f) for f in _NESTED.get(op, ())}
        if op == "switch":
            cases = _switch_cases(st)
            st["cases"] = [{"value": v, "steps": normalize_steps(s, variables, seen, f"{where}.cases[{v}]")} for v, s in cases]
        for f, sub in nested.items():
            st[f] = normalize_steps(sub or [], variables, seen, f"{where}.{f}")
        for f, v in st.items():
            if f in nested or (isinstance(f, str) and f.startswith("_")) or f in ("cases", "name", "op", "depends_on", "id"):
                continue
            _check_px(v, f"{where}.{f}")
        earlier.append(str(name).lower())
        out.append(st)
    return out


def _met(statuses: dict, deps) -> bool:
    for name, conds in deps:
        s = statuses.get(_ci_key(statuses, name))
        if not any(c == s or (c == "Completed" and s in ("Succeeded", "Failed")) for c in conds):
            return False
    return True


def _scope_failure(steps, statuses) -> Optional[str]:
    """ADF's rule for whether a step list failed: judge every leaf (a step nothing depends on); a skipped leaf is judged
    by its parents instead. So a lone 'Failed' handler makes the list succeed (try/catch), while a failed step whose
    'Succeeded' follower was skipped fails it. Returns the name of the failed step that decides it, or None."""
    parents = {st["name"]: [d for d, _ in st["_deps"]] for st in steps}
    depended = {d.lower() for ps in parents.values() for d in ps}

    def verdict(n, seen):
        if n in seen:
            return None
        seen.add(n)
        s = statuses.get(_ci_key(statuses, n))
        if s == "Failed":
            return _ci_key(statuses, n)
        if s == "Skipped":
            for p in parents.get(_ci_key(parents, n), []):
                r = verdict(p, seen)
                if r:
                    return r
        return None

    for st in steps:
        if st["name"].lower() not in depended:
            r = verdict(st["name"], set())
            if r:
                return r
    return None


_NO_ITEM = object()


class Scope:
    """One step list's outputs/statuses. A foreach/until iteration and an if/switch branch get a child scope, so
    activity() resolves inside it first (ADF's per-iteration outputs). Datasets made in an iteration stay in it;
    datasets made in an if/switch branch or an until loop are published to the parent."""

    def __init__(self, parent: "Optional[Scope]" = None, item=_NO_ITEM, path: str = "", share_datasets: bool = False):
        self.parent, self._item, self.path = parent, item, path
        self.outputs: Dict[str, Any] = {}
        self.statuses: Dict[str, str] = {}
        self.errors: Dict[str, str] = {}
        self.datasets: Dict[str, Any] = parent.datasets if (share_datasets and parent is not None) else {}

    def activity(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.statuses, name)
            if k in s.statuses:
                err = s.errors.get(k, "")
                return {"output": s.outputs.get(k, {}), "status": s.statuses[k], "error": {"message": err, "errorCode": "StepFailed" if err else ""}}
            s = s.parent
        raise PipelineExprError(f"step {name!r} has not run in this scope (steps inside a foreach/if are only visible within it)")

    def item(self):
        s = self
        while s is not None:
            if s._item is not _NO_ITEM:
                return s._item
            s = s.parent
        raise PipelineExprError("item() is only defined inside filter and foreach")

    def dataset(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.datasets, name)
            if k in s.datasets:
                return s.datasets[k]
            s = s.parent
        raise PipelineExprError(f"no dataset named {name!r} (a data step's dataset is named after its id, or its 'as:')")

    def visible_datasets(self) -> Dict[str, Any]:
        """Every dataset this scope can see, inner names winning: what a data step's ref / join / sql can name."""
        chain, s = [], self
        while s is not None:
            chain.append(s.datasets)
            s = s.parent
        out: Dict[str, Any] = {}
        for d in reversed(chain):
            out.update(d)
        return out


class Run:
    """State of one pipeline run: parameters, variables, the step log and the writes."""

    def __init__(self, name: str, params: dict, variables: dict, engine, log, run_id: str, resources=None):
        self.name, self.params, self.vars, self.engine, self.log, self.run_id = name, params, dict(variables), engine, log, run_id
        self.resources = resources
        self.trigger_time = _net_format(datetime.now(timezone.utc), None)
        self.lock = threading.RLock()
        self.records: List[dict] = []
        self.writes: List[dict] = []
        self.pipelines: Dict[str, dict] = {}                # name -> normalized child pipeline, for execute_pipeline
        self.global_params: Dict[str, Any] = {}
        self.parent: Optional[tuple] = None                 # (pipeline name, run id) of the execute_pipeline caller
        self.depth = 0
        self.extra: Dict[str, Any] = {}                     # engine additions to pipeline(), e.g. partitionKey

    def pipeline_object(self):
        return {"parameters": self.params, "RunId": self.run_id, "Pipeline": self.name, "TriggerTime": self.trigger_time,
                "TriggerType": "PipelineActivity" if self.parent else "Manual", "TriggerName": "Manual", "DataFactory": "dagster",
                "GroupId": self.run_id, "globalParameters": self.global_params,
                "TriggeredByPipelineName": self.parent[0] if self.parent else None,
                "TriggeredByPipelineRunId": self.parent[1] if self.parent else None, **self.extra}

    def child(self, name: str, params: dict, variables: dict) -> "Run":
        c = Run(name, params, variables, self.engine, self.log, str(uuid.uuid4()), resources=self.resources)
        c.lock, c.records, c.writes = self.lock, self.records, self.writes        # one step log and write list per Dagster run
        c.pipelines, c.global_params, c.parent, c.depth = self.pipelines, self.global_params, (self.name, self.run_id), self.depth + 1
        c.extra = self.extra
        return c

    def var(self, name):
        k = _ci_key(self.vars, name)
        if k not in self.vars:
            raise PipelineExprError(f"no variable {name!r}")
        return self.vars[k]

    def set_var(self, name, value):
        with self.lock:
            self.vars[_ci_key(self.vars, name)] = value

    def append_var(self, name, value):
        with self.lock:
            k = _ci_key(self.vars, name)
            cur = self.vars.get(k)
            self.vars[k] = (cur if isinstance(cur, list) else ([] if cur in (None, "") else [cur])) + [value]

    def record(self, **row):
        with self.lock:
            self.records.append(row)


def _with_timeout(fn, seconds, *args):
    """ADF's activity policy timeout. The step fails at the deadline; Python cannot kill the thread, so the work
    itself may finish in the background."""
    pool = ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(fn, *args)
    try:
        return fut.result(timeout=seconds)
    except TimeoutError:
        raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
    except Exception as e:                                  # concurrent.futures.TimeoutError is TimeoutError on 3.11+
        if type(e).__name__ == "TimeoutError":
            raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
        raise
    finally:
        pool.shutdown(wait=False)


def run_steps(run: Run, scope: Scope, steps: list) -> None:
    """Run a step list in order, honouring depends_on conditions and per-step retry, then decide by ADF's leaf rule
    whether the list failed (raising the deciding step's error)."""
    failures: Dict[str, BaseException] = {}
    for st in steps:
        name, op = st["name"], st["op"]
        label = scope.path + name
        if st.get("_inactive"):                             # ADF "state": "Inactive": not run, marked as onInactiveMarkAs
            mark = st["_inactive"]
            scope.statuses[name] = mark
            scope.outputs[name] = {}
            if mark == "Failed":
                scope.errors[name] = f"inactive step {name} is marked Failed"
                failures[name] = PipelineFail(scope.errors[name], "InactiveMarkedFailed")
            run.record(step=label, op=op, status=f"{mark} (inactive)", ms=0, rows=None, error="")
            run.log(f"{label}: inactive, marked {mark}")
            continue
        if not _met(scope.statuses, st["_deps"]):
            scope.statuses[name] = "Skipped"
            run.record(step=label, op=op, status="Skipped", ms=0, rows=None, error="")
            run.log(f"{label}: Skipped")
            continue
        retries = int(st.get("retry") or 0)
        interval = float(st.get("retry_interval_seconds", 30) or 0)
        for attempt in range(retries + 1):
            t0 = time.monotonic()
            try:
                timeout = st.get("timeout_seconds") if op != "until" else None
                out = _with_timeout(OPS[op], float(_resolve(timeout, run, scope)), run, scope, st) if timeout else OPS[op](run, scope, st)
                out = out if out is not None else {}
                scope.outputs[name] = out
                scope.statuses[name] = "Succeeded"
                run.record(step=label, op=op, status="Succeeded", ms=int((time.monotonic() - t0) * 1000),
                           rows=out.get("rowCount", out.get("rowsWritten")) if isinstance(out, dict) else None, error="")
                run.log(f"{label}: Succeeded")
                break
            except Exception as e:                          # noqa: BLE001 - recorded; the leaf rule decides below
                if attempt < retries and not isinstance(e, PipelineFail):
                    run.log(f"{label}: failed ({e}); retry {attempt + 1}/{retries} in {interval:g}s")
                    time.sleep(interval)
                    continue
                scope.statuses[name] = "Failed"
                scope.errors[name] = str(e)
                failures[name] = e
                run.record(step=label, op=op, status="Failed", ms=int((time.monotonic() - t0) * 1000), rows=None, error=str(e)[:500])
                run.log(f"{label}: Failed: {e}")
                break
    decided = _scope_failure(steps, scope.statuses)
    if decided:
        raise failures[decided]


def _as_list(v) -> list:
    if v is None:
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, str) and v.strip().startswith("["):
        return _json.loads(v)
    raise PipelineExprError(f"items must be an array, got {type(v).__name__}")


def _op_filter(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    kept = [it for it in items if _truthy(_resolve(st["condition"], run, Scope(scope, item=it)))]
    return {"ItemsCount": len(items), "FilteredItemsCount": len(kept), "Value": kept}


def _op_foreach(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    sequential = _truthy(st.get("sequential", False))
    batch = max(1, min(int(st.get("batch_count") or 20), 50))
    errors: List[BaseException] = []

    def one(i, it):
        run_steps(run, Scope(scope, item=it, path=f"{scope.path}{st['name']}[{i}]/"), st["steps"])

    if sequential or batch == 1 or len(items) <= 1:
        for i, it in enumerate(items):
            try:
                one(i, it)
            except Exception as e:                          # noqa: BLE001 - every iteration runs, as in ADF
                errors.append(e)
    else:
        with ThreadPoolExecutor(max_workers=batch) as pool:
            for f in [pool.submit(one, i, it) for i, it in enumerate(items)]:
                try:
                    f.result()
                except Exception as e:                      # noqa: BLE001
                    errors.append(e)
    if errors:
        raise PipelineExprError(f"{len(errors)} of {len(items)} iterations failed; first: {errors[0]}") if len(errors) > 1 else errors[0]
    return {"ItemsCount": len(items)}


def _op_if(run, scope, st):
    branch = "if_true" if _truthy(_resolve(st["condition"], run, scope)) else "if_false"
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}.{branch}/", share_datasets=True), st.get(branch) or [])
    return {"branch": branch}


def _op_switch(run, scope, st):
    value = _resolve(st["expression"], run, scope)
    key = _px_string(value)
    same = (lambda text: text.lower() == key.lower()) if isinstance(value, bool) else key.__eq__   # a case for true may be written 'true'
    case = next((c for c in st["cases"] if same(c["value"])), None)
    steps, label = (case["steps"], case["value"]) if case else (st.get("default") or [], "default")
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}[{label}]/", share_datasets=True), steps)
    return {"case": label}


def _op_until(run, scope, st):
    timeout = float(st.get("timeout_seconds") or 3600)
    max_iter = int(st.get("max_iterations") or 1000)
    start, n = time.monotonic(), 0
    while True:
        n += 1
        child = Scope(scope, path=f"{scope.path}{st['name']}[{n - 1}]/", share_datasets=True)
        try:
            run_steps(run, child, st["steps"])
        except PipelineFail:
            raise
        except Exception as e:                              # noqa: BLE001 - ADF's Until evaluates its condition and goes on
            if _truthy(st.get("fail_on_error", False)):
                raise
            run.log(f"{scope.path}{st['name']}: iteration {n} failed ({e}); the loop continues")
        if _truthy(_resolve(st["condition"], run, child)):
            return {"Iterations": n}
        if n >= max_iter:
            raise PipelineFail(f"until {st['name']}: condition still false after {max_iter} iterations", "UntilMaxIterations")
        if time.monotonic() - start > timeout:
            raise PipelineFail(f"until {st['name']}: timed out after {timeout:g}s", "UntilTimeout")
        if st.get("interval_seconds"):
            time.sleep(float(_resolve(st["interval_seconds"], run, scope)))


def _op_set_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.set_var(st["variable"], value)
    return {"value": value}


def _op_append_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.append_var(st["variable"], value)
    return {"value": value}


def _op_fail(run, scope, st):
    raise PipelineFail(_px_string(_resolve(st["message"], run, scope)), _px_string(_resolve(st.get("error_code", ""), run, scope)))


def _op_wait(run, scope, st):
    seconds = float(_resolve(st["seconds"], run, scope))
    time.sleep(seconds)
    return {"seconds": seconds}


def _frame_out(run, scope, st, frame):
    frame = run.engine.as_frame(frame)                  # e.g. a pandas result on the polars engine
    scope.datasets[st.get("as") or st["name"]] = frame
    return {"rowCount": run.engine.count(frame), "columns": run.engine.columns(frame)}


def _op_data(run, scope, st):
    """The component's own data step ({id, source, operations}), run by the engine on the datasets this scope sees."""
    return _frame_out(run, scope, st, run.engine.data_step(run, scope, st))


def _op_write(run, scope, st):
    spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on", "input")}, run, scope)
    frame = scope.dataset(_resolve(st["input"], run, scope))
    info = dict(run.engine.write(frame, spec, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return info


def _op_get_metadata(run, scope, st):
    """ADF GetMetadata on a file or folder (a local path or an fsspec URL; cloud credentials come from the environment, as
    for file sources). Output: exists, itemName, itemType (File | Folder), size, lastModified and childItems ([{name, type}],
    sorted by name). A missing path gives {exists: false}, and fails when `field_list` is set without 'exists'."""
    path = _px_string(_resolve(st["path"], run, scope))
    fields = _resolve(st.get("field_list") or [], run, scope)
    fields = [str(f).lower() for f in ([fields] if isinstance(fields, str) else fields)]

    def item(name, folder):
        return {"name": name, "type": "Folder" if folder else "File"}

    def stamp(v):
        if v is None:
            return None
        if isinstance(v, (int, float)):
            v = datetime.fromtimestamp(v, timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(v, datetime) else str(v)

    if "://" in path:
        import fsspec
        fs, root = fsspec.core.url_to_fs(path)
        found = fs.exists(root)
        folder = found and fs.isdir(root)
        info = fs.info(root) if found and not folder else {}
        size, changed = info.get("size"), next((info[k] for k in ("last_modified", "LastModified", "updated", "mtime") if info.get(k)), None)
        base = root.rstrip("/")
        kids = [item(str(k["name"]).rstrip("/").rsplit("/", 1)[-1], k["type"] == "directory")
                for k in fs.ls(root, detail=True) if str(k["name"]).rstrip("/") != base] if folder else None
    else:
        found, folder = os.path.exists(path), os.path.isdir(path)
        size = os.path.getsize(path) if found and not folder else None
        changed = os.path.getmtime(path) if found else None
        base = path.rstrip("/\\")
        kids = [item(e.name, e.is_dir()) for e in os.scandir(path)] if folder else None
    if not found:
        if fields and "exists" not in fields:
            raise PipelineFail(f"get_metadata: {path} does not exist (add 'exists' to field_list to test for it)", "PathNotFound")
        return {"exists": False}
    if "childitems" in fields and not folder:
        raise PipelineFail(f"get_metadata: childItems needs a folder, and {path} is a file", "NotAFolder")
    out = {"exists": True, "itemName": base.replace("\\", "/").rsplit("/", 1)[-1], "itemType": "Folder" if folder else "File",
           "size": size, "lastModified": stamp(changed), "childItems": sorted(kids, key=lambda k: k["name"]) if kids is not None else None}
    return {k: v for k, v in out.items() if (k.lower() in fields if fields else v is not None)}


def _run_sql_on(resource, key: str, sql: str):
    """Run one SQL text on a database resource (.get_engine(), or .get_connection(): DuckDB or DB-API) and commit."""
    if hasattr(resource, "get_engine"):
        with resource.get_engine().begin() as conn:
            conn.exec_driver_sql(sql)
        return
    if not hasattr(resource, "get_connection"):
        raise PipelineExprError(f"resource {key!r} must expose .get_connection() or .get_engine()")
    with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
        with _CONNECTION_DOOR.opening():
            got = resource.get_connection()
            conn = got.__enter__() if hasattr(got, "__enter__") else got
        if hasattr(got, "__exit__"):
            stack.callback(got.__exit__, None, None, None)
        elif hasattr(got, "close"):
            stack.callback(got.close)
        stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
        if hasattr(conn, "exec_driver_sql"):
            conn.exec_driver_sql(sql)
        elif hasattr(conn, "cursor") and not hasattr(conn, "register"):
            conn.cursor().execute(sql)
        else:
            conn.execute(sql)
        if hasattr(conn, "commit") and not hasattr(conn, "register"):
            conn.commit()


def _op_copy(run, scope, st):
    """ADF Copy as one step with one status: read `source`, apply `operations`, run `pre_copy_script` on the sink's
    database, write `sink`. The source is read first, so a failed read leaves the target alone."""
    frame = run.engine.data_step(run, scope, {**st, "id": st["name"]})
    sink = _resolve(st["sink"], run, scope)
    if st.get("pre_copy_script"):
        key = sink["resource_key"]
        _run_sql_on(getattr(run.resources, key), key, _resolve_sql(st["pre_copy_script"], run, scope, "safe"))
    info = dict(run.engine.write(frame, {**sink, "name": st["name"]}, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return {**info, "rowsRead": run.engine.count(frame), "rowsCopied": info["rowsWritten"]}


def _op_lookup(run, scope, st):
    if st.get("input"):
        frame = scope.dataset(_resolve(st["input"], run, scope))
    else:
        style = "safe" if st.get("resource_key") else None   # a query for another database: its dialect is unknown here
        spec = {k: (_resolve_sql(v, run, scope, style) if k == "query" else _resolve_source(v, run, scope) if k == "source" else _resolve(v, run, scope))
                for k, v in st.items() if not k.startswith("_") and k not in ("depends_on",)}
        frame = run.engine.read(spec, run)
    first_only = _truthy(st.get("first_row_only", True))
    rows = run.engine.to_records(frame, 1 if first_only else int(st.get("max_rows") or 5000))
    if first_only:
        if not rows:
            return {"count": 0}                           # ADF: firstRow is absent when nothing came back
        return {"count": 1, "firstRow": rows[0]}
    return {"count": len(rows), "value": rows}


def _op_execute_pipeline(run, scope, st):
    """ADF ExecutePipeline: run a pipeline from `pipelines:` with its own parameters, variables and step scope. It
    always waits (wait_on_completion: false runs it inline too). Output: {pipelineName, pipelineRunId, pipelineReturnValue}."""
    name = _px_string(_resolve(st["pipeline"], run, scope))
    key = _ci_key(run.pipelines, name)
    if key not in run.pipelines:
        raise PipelineExprError(f"no pipeline named {name!r} under pipelines:")
    if run.depth >= 20:
        raise PipelineFail("execute_pipeline nested more than 20 deep", "PipelineDepthExceeded")
    spec = run.pipelines[key]
    given = _resolve(st.get("parameters") or {}, run, scope)
    unknown = [g for g in given if _ci_key(spec["parameters"], g) not in spec["parameters"]]
    if unknown:
        raise PipelineExprError(f"pipeline {key!r} has no parameter(s) {unknown}")
    params = {}
    for p, d in spec["parameters"].items():
        g = _ci_key(given, p)
        if g in given:
            params[p] = coerce_param(given[g], d["type"])
        elif d["default"] is not None or not d["required"]:
            params[p] = d["default"]
        else:
            raise PipelineExprError(f"pipeline {key!r}: parameter {p!r} is required")
    child = run.child(key, params, {v: d["default"] for v, d in spec["variables"].items()})
    top = Scope(path=f"{scope.path}{st['name']}>")
    try:
        run_steps(child, top, spec["steps"])
        ret = {k: _resolve(v, child, top) for k, v in (spec.get("outputs") or {}).items()}
    except Exception as e:                                  # noqa: BLE001
        raise PipelineFail(f"pipeline {key} failed: {e}", getattr(e, "error_code", "") or "ChildPipelineFailed") from e
    return {"pipelineName": key, "pipelineRunId": child.run_id, "pipelineReturnValue": ret}


def _jsonable(v):
    try:
        return _json.loads(_json.dumps(v, default=str))
    except (TypeError, ValueError):
        return str(v)


def _record_asset(run, scope, st):
    """A call with an asset_key (a stored procedure that fills a table) materializes that asset."""
    if st.get("asset_key"):
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"]})


def _op_call_resource(run, scope, st):
    """Call a method of a Dagster resource (a registry *_resource component, a warehouse client...). A DataFrame result
    becomes a dataset; anything else is the output's `value`."""
    res = getattr(run.resources, st["resource_key"], None)
    if res is None:
        raise PipelineExprError(f"resource {st['resource_key']!r} is not available to this asset")
    fn = getattr(res, st["method"], None)
    if not callable(fn):
        raise PipelineExprError(f"resource {st['resource_key']!r} has no method {st['method']!r}")
    v = fn(*(_resolve(st.get("args") or [], run, scope)), **(_resolve(st.get("kwargs") or {}, run, scope)))
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    return {"value": _jsonable(v)}


def _op_call_python(run, scope, st):
    """Call a Python function in the user's project (`function: pkg.module:name` or `pkg.module.name`) with resolved `args`
    / `kwargs`, plus `context` ({parameters, variables, run_id, pipeline, log, resources}) when `pass_context: true`.
    `input: <step>` passes that step's rows as the first argument, `inputs: {arg: <step>}` by name, as pandas DataFrames.
    For activities with no step of their own (a converter's generated helper): a DataFrame result becomes a dataset,
    anything else is output.value, and a dict result is also merged into the output (so activity('x').output.<k> works)."""
    import importlib
    ref = _px_string(_resolve(st["function"], run, scope))
    mod_name, _, fn_name = ref.partition(":") if ":" in ref else ref.rpartition(".")
    if not mod_name or not fn_name:
        raise PipelineExprError(f"function must be 'module:name' or 'module.name', got {ref!r}")
    fn = getattr(importlib.import_module(mod_name), fn_name, None)
    if not callable(fn):
        raise PipelineExprError(f"{ref!r} is not a callable")
    kwargs = dict(_resolve(st.get("kwargs") or {}, run, scope))
    frames = [run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))] if st.get("input") else []
    kwargs.update({k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st.get("inputs") or {}, run, scope).items()})
    if _truthy(st.get("pass_context", False)):
        kwargs["context"] = {"parameters": run.params, "variables": dict(run.vars), "run_id": run.run_id, "pipeline": run.name,
                             "log": run.log, "resources": run.resources}
    v = fn(*frames, *(_resolve(st.get("args") or [], run, scope)), **kwargs)
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    out = {"value": _jsonable(v)}
    if isinstance(v, dict):
        out.update({k: x for k, x in out["value"].items() if k != "value"})
    return out


def _resolve_component_class(component_type: str):
    """dagster_community_components.<Class> via the installed package's registry (as agentic_pipeline's
    invoke_component does), or any importable module.Class."""
    import importlib
    import importlib.util
    from pathlib import Path
    if component_type.startswith("dagster_community_components."):
        class_name = component_type.rsplit(".", 1)[1]
        import dagster_community_components as dcc
        rel = dcc._CLASS_PATHS.get(class_name)
        if not rel:
            raise PipelineExprError(f"{class_name!r} is not a registered dagster_community_components component")
        pkg = Path(dcc.__file__).resolve().parent
        for root in (pkg, pkg.parent):
            if (root / rel).exists():
                spec = importlib.util.spec_from_file_location(f"_pe_{class_name}", root / rel)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                return getattr(mod, class_name)
        raise PipelineExprError(f"cannot find {class_name}'s component.py under {pkg}")
    module_path, _, class_name = component_type.rpartition(".")
    if not module_path:
        raise PipelineExprError(f"component_type must be a dotted path, got {component_type!r}")
    cls = getattr(importlib.import_module(module_path), class_name, None)
    if cls is None:
        raise PipelineExprError(f"{class_name!r} not found in {module_path!r}")
    return cls


def _op_invoke_component(run, scope, st):
    """Run an existing registry component's asset function in-process on this pipeline's datasets (no asset is
    registered): component_type, attributes (its own YAML attributes, @expressions allowed), input (one dataset) or
    inputs ({asset input name: dataset}), resources ({its resource key: this asset's resource key}), asset_name
    (when it builds several assets). A DataFrame result becomes this step's dataset."""
    ctype = _px_string(_resolve(st["component_type"], run, scope))
    cls = _resolve_component_class(ctype)
    attrs = dict(_resolve(st.get("attributes") or {}, run, scope))
    fields = getattr(cls, "model_fields", None) or {}
    if "asset_name" in fields:
        attrs.setdefault("asset_name", f"pipeline_step_{st['name']}")
    if "upstream_asset_key" in fields and "upstream_asset_key" not in attrs and not attrs.get("source"):
        attrs["upstream_asset_key"] = "pipeline_engine/unused_upstream"
    assets = [a for a in (cls(**attrs).build_defs(None).assets or []) if hasattr(a, "op")]
    pick = st.get("asset_name")
    if pick:
        assets = [a for a in assets if pick in [k.to_user_string() for k in a.keys]]
    if len(assets) != 1:
        raise PipelineExprError(f"{ctype} built {len(assets)} matching assets; set asset_name to pick one")
    asset = assets[0]
    ins = list(asset.op.ins.keys())
    if st.get("inputs"):
        kwargs = {k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st["inputs"], run, scope).items()}
    elif st.get("input"):
        if len(ins) != 1:
            raise PipelineExprError(f"{ctype}'s asset takes inputs {ins}: use inputs: {{name: dataset}}")
        kwargs = {ins[0]: run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))}
    else:
        kwargs = {}
    resources = {k: getattr(run.resources, v) for k, v in (st.get("resources") or {}).items()}
    result = asset(dg.build_asset_context(resources=resources or None), **kwargs)
    metadata = {}
    if hasattr(result, "metadata") and (hasattr(result, "value") or type(result).__name__ == "MaterializeResult"):
        metadata = {k: getattr(v, "value", v) for k, v in (result.metadata or {}).items()}
        result = getattr(result, "value", None)
    if result is not None and run.engine.is_frame(result):
        out = {**_frame_out(run, scope, st, result), "metadata": _jsonable(metadata)}
    else:
        out = {"value": _jsonable(result), "metadata": _jsonable(metadata)}
    if st.get("asset_key"):                               # like write: the invoked component's result is its own asset
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"], "component_type": ctype,
                           "rowsWritten": out.get("rowCount", 0)})
    return out


OPS = {
    "execute_pipeline": _op_execute_pipeline, "call_resource": _op_call_resource, "invoke_component": _op_invoke_component,
    "call_python": _op_call_python,
    "filter": _op_filter, "foreach": _op_foreach, "if": _op_if, "switch": _op_switch, "until": _op_until,
    "set_variable": _op_set_variable, "append_variable": _op_append_variable, "fail": _op_fail, "wait": _op_wait,
    "data": _op_data, "copy": _op_copy, "write": _op_write, "lookup": _op_lookup, "get_metadata": _op_get_metadata,
}

_PARAM_TYPES = {"string": "string", "str": "string", "securestring": "string", "int": "int", "integer": "int",
                "float": "float", "number": "float", "double": "float", "bool": "bool", "boolean": "bool",
                "array": "array", "list": "array", "object": "object", "dict": "object", "any": "any"}


def normalize_decls(decls, kind: str) -> Dict[str, dict]:
    """parameters/variables: name -> {type, default, description} or name -> bare default (type inferred)."""
    out = {}
    for name, d in (decls or {}).items():
        if not (isinstance(d, dict) and ({"type", "default", "description"} & set(d))):
            d = {"default": d}
        t = d.get("type")
        if t is None:
            v = d.get("default")
            t = ("bool" if isinstance(v, bool) else "int" if isinstance(v, int) else "float" if isinstance(v, float)
                 else "array" if isinstance(v, list) else "object" if isinstance(v, dict) else "string")
        if str(t).lower() not in _PARAM_TYPES:
            raise ValueError(f"{kind} {name!r}: type must be one of {sorted(set(_PARAM_TYPES.values()))}, got {t!r}")
        out[str(name)] = {"type": _PARAM_TYPES[str(t).lower()], "default": d.get("default"), "description": d.get("description"),
                          "required": d.get("required", "default" not in d)}
    return out


def coerce_param(value, ptype: str):
    if isinstance(value, str) and ptype in ("array", "object"):
        return _json.loads(value) if value.strip() else ([] if ptype == "array" else {})
    return value

def compile_pipeline(component: str, asset_name: str, steps, parameters, variables, pipelines, outputs):
    """Validate a component's pipeline-mode config at load: (parameters, variables, steps, child pipelines). Checks every
    step list, the outputs' expressions, that write asset keys differ from the asset, and that execute_pipeline targets
    exist without a call cycle."""
    variables = normalize_decls(variables, "variable")
    steps = normalize_steps(steps, {k: v["default"] for k, v in variables.items()})
    children = {}
    for name, spec in (pipelines or {}).items():
        if not isinstance(spec, dict) or not spec.get("steps"):
            raise ValueError(f"pipelines.{name}: a child pipeline needs steps")
        cvars = normalize_decls(spec.get("variables"), f"pipelines.{name} variable")
        for k, v in (spec.get("outputs") or {}).items():
            _check_px(v, f"pipelines.{name}.outputs.{k}")
        children[str(name)] = {"parameters": normalize_decls(spec.get("parameters"), f"pipelines.{name} parameter"), "variables": cvars,
                               "steps": normalize_steps(spec["steps"], {k: v["default"] for k, v in cvars.items()}, path=f"pipelines.{name}.steps"),
                               "outputs": spec.get("outputs") or {}}
    for k, v in (outputs or {}).items():
        _check_px(v, f"outputs.{k}")
    every = steps + [s for c in children.values() for s in c["steps"]]
    if asset_name in [st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS]:
        raise ValueError(f"{component}: a write step's asset_key must differ from asset_name")
    calls = {"<main>": steps, **{k: c["steps"] for k, c in children.items()}}
    graph: Dict[str, set] = {}
    for caller, sts in calls.items():
        graph[caller] = set()
        for st in _collect(sts, "pipeline"):
            if st["op"] != "execute_pipeline" or not isinstance(st["pipeline"], str) or st["pipeline"].startswith("@"):
                continue
            target = _ci_key(children, st["pipeline"])
            if target not in children:
                raise ValueError(f"{component}: step {st['name']!r} executes pipeline {st['pipeline']!r}, which is not under pipelines:")
            graph[caller].add(target)

    def visit(n, stack):
        for m in graph.get(n, ()):
            if m in stack:
                raise ValueError(f"{component}: execute_pipeline cycle {' -> '.join([*stack, m])}")
            visit(m, [*stack, m])
    visit("<main>", ["<main>"])
    return normalize_decls(parameters, "parameter"), variables, steps, children


def _config_field(decl: dict):
    t = {"string": dg.String, "int": dg.Int, "float": dg.Float, "bool": dg.Bool, "array": dg.Array(dg.Any),
         "object": dg.Permissive(), "any": dg.Any}[decl["type"]]
    if decl["default"] is not None:
        return dg.Field(t, default_value=decl["default"], description=decl.get("description"))
    return dg.Field(t, is_required=bool(decl["required"]), description=decl.get("description"))


def _steps_markdown(records: List[dict], cap: int = 200) -> str:
    lines = ["| step | op | status | ms | rows | error |", "|---|---|---|---|---|---|"]
    for r in records[:cap]:
        err = (r.get("error") or "").replace("|", "\\|").replace("\n", " ")[:160]
        lines.append(f"| {r['step']} | {r['op']} | {r['status']} | {r['ms']} | {'' if r.get('rows') is None else r['rows']} | {err} |")
    if len(records) > cap:
        lines.append(f"| ... {len(records) - cap} more | | | | | |")
    return "\n".join(lines)


def _collect(steps, key: str) -> List[Any]:
    """Every step (nested ones too) that has `key` set."""
    found = []
    for st in steps:
        if st.get(key):
            found.append(st)
        for f in ("steps", "if_true", "if_false", "default"):
            found += _collect(st.get(f) or [], key)
        for c in st.get("cases") or []:
            found += _collect(c.get("steps") or [], key)
    return found


def _yaml_on_keys(steps):
    """YAML 1.1 reads an unquoted `on:` key (a switch's expression, ADF's name for it) as True; rename it before validation."""
    out = []
    for st in steps:
        if isinstance(st, dict):
            st = {("expression" if k is True else k): v for k, v in st.items()}
            for f in ("steps", "if_true", "if_false", "default"):
                if isinstance(st.get(f), list):
                    st[f] = _yaml_on_keys(st[f])
            cases = st.get("cases")
            if isinstance(cases, list):
                st["cases"] = [{**c, "steps": _yaml_on_keys(c["steps"])} if isinstance(c, dict) and isinstance(c.get("steps"), list) else c for c in cases]
            elif isinstance(cases, dict):
                st["cases"] = {k: _yaml_on_keys(v) if isinstance(v, list) else v for k, v in cases.items()}
        out.append(st)
    return out

# END pipeline-engine interpreter


# BEGIN duckdb open and close (inlined per component; keep copies identical, see tests/test_sql_connections.py)
import contextlib  # noqa: E402,F811
import threading  # noqa: E402,F811


class _ConnectionDoor:
    """Closing the last connection to a DuckDB file shuts that database down, and DuckDB 1.5 can't open the file again in
    another thread until that is done ("Unique file handle conflict"). So a DuckDB connection closes only while none is
    being opened, and none opens meanwhile. Queries, and opening connections, still run side by side."""

    def __init__(self):
        self._changed, self._opening = threading.Condition(), 0

    @contextlib.contextmanager
    def opening(self):
        with self._changed:
            self._opening += 1
        try:
            yield
        finally:
            with self._changed:
                self._opening -= 1
                self._changed.notify_all()

    @contextlib.contextmanager
    def closing(self, connection):
        if "duckdb" not in type(connection).__module__:
            yield
            return
        with self._changed:
            self._changed.wait_for(lambda: not self._opening)
            yield


_CONNECTION_DOOR = _ConnectionDoor()
# END duckdb open and close


@contextlib.contextmanager
def _acquire_connection(resource, resource_key: str):
    if hasattr(resource, "get_connection"):
        with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
            with _CONNECTION_DOOR.opening():
                gc = resource.get_connection()
                conn = stack.enter_context(gc) if hasattr(gc, "__enter__") else gc
            stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
            with _CONNECTION_DOOR.closing(conn):
                pass  # wait for the other opens: the thread that opened the file may still be adding DuckDB's DataFrame functions
            yield conn
        return
    if hasattr(resource, "get_engine"):
        eng = resource.get_engine()
        with eng if hasattr(eng, "__enter__") else contextlib.nullcontext(eng) as conn:
            yield conn
        return
    raise ValueError(f"resource {resource_key!r} must expose .get_connection() or .get_engine()")


# ---------------------------------------------------------------------------------------------------------------------
# Pipeline mode: the ML steps run through the shared interpreter (registered into its op tables after the block)
# ---------------------------------------------------------------------------------------------------------------------

_ML_ALL_OPS = {**_FRAME_OPS, **_MODEL_TRAIN_OPS, **_MODEL_APPLY_OPS, **_MODEL_ONLY_OPS, **_MODEL_LOAD_OPS}
_ML_ENGINE_FIELDS = ("parameters", "variables", "pipelines", "global_parameters", "pipeline_outputs")
_ML_ENVELOPE_KEYS = ("depends_on", "retry", "retry_interval_seconds", "timeout_seconds", "state", "inactive", "on_inactive_mark_as")
_ML_ENGINE_OPS = (CONTROL_OPS | DATA_OPS | {"data"}) - {"filter"}
_LAST = "__last_frame__"                                    # each scope's most recent DataFrame (what an ML step reads by default)
# Fields that hold pandas expressions (DataFrame.query / .eval): '@{...}' in them becomes a Python literal.
_PY_EXPR_FIELDS = {"filter": ("predicate",), "with_columns": ("columns",)}


def _py_literal(v) -> str:
    """A value as a Python literal for pandas .query() / .eval(): repr() of a str / number / bool / None (or a list of
    them), so a run-config value is always data, never part of the expression."""
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(_py_literal(x) for x in v) + "]"
    if v is None or isinstance(v, (bool, int, float, str)):
        return repr(v)
    return repr(str(v))


def _resolve_py(value, run, scope):
    if isinstance(value, str) and "@{" in value and not value.startswith("@@"):
        return "".join(t if k == "text" else _py_literal(_px_eval(_px_compile(t), run, scope)) for k, t in _split_interp(value))
    if isinstance(value, dict):
        return {k: _resolve_py(v, run, scope) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_py(v, run, scope) for v in value]
    return _resolve(value, run, scope)


def _ml_name_steps(steps):
    """ML steps are named by `id`; give each one the `name` the interpreter keys on (recursively)."""
    out = []
    for st in steps or []:
        if isinstance(st, dict):
            st = dict(st)
            if st.get("op") and st.get("id") and not st.get("name"):
                st["name"] = st["id"]
            for k in ("steps", "if_true", "if_false", "default"):
                if isinstance(st.get(k), list):
                    st[k] = _ml_name_steps(st[k])
            if isinstance(st.get("cases"), dict):
                st["cases"] = {k: _ml_name_steps(v) for k, v in st["cases"].items()}
            elif isinstance(st.get("cases"), list):
                st["cases"] = [{**c, "steps": _ml_name_steps(c.get("steps"))} if isinstance(c, dict) else c for c in st["cases"]]
        out.append(st)
    return out


def _templated(obj, partition_key):
    if isinstance(obj, str):
        return _apply_partition_template(obj, partition_key)
    if isinstance(obj, list):
        return [_templated(x, partition_key) for x in obj]
    if isinstance(obj, dict):
        return {k: _templated(v, partition_key) for k, v in obj.items()}
    return obj


# BEGIN step previews (engine-neutral; keep identical in every *_pipeline component that carries it)

_PREVIEW_STEPS, _PREVIEW_COLUMNS, _PREVIEW_CELL = 60, 12, 60          # limits, so the metadata stays readable


class StepPreviews:
    """What each step did to the data: rows and columns after its source and after every operation, and sample rows."""

    def __init__(self, engine, rows: int, log=None):
        self.engine, self.rows, self.log = engine, rows, log
        self.stages: Dict[str, List[tuple]] = {}
        self.taken: Dict[str, tuple] = {}

    def _shape(self, frame) -> tuple:
        try:
            return self.engine.count(frame), self.engine.columns(frame)
        except Exception:                                   # noqa: BLE001 - a preview never fails the run
            return None, []

    def stage(self, step: str, label: str, frame, first: bool = False) -> None:
        if first:                                           # a step in a loop runs again: show its last time
            self.stages[step] = []
        self.stages.setdefault(step, []).append((label, *self._shape(frame)))

    def record(self, run, scope, st, stages: List[tuple], frame) -> None:
        """For an engine whose dataset is a query: preview it when the step runs, because a later step can change the
        tables it reads. Only for a dataset the pipeline's top level keeps."""
        while scope.parent is not None and scope.datasets is scope.parent.datasets:
            scope = scope.parent
        if run.depth or scope.parent is not None:
            return
        step = st.get("as") or st["name"]
        for i, (label, f) in enumerate(stages):
            self.stage(step, label, f, first=i == 0)
        self.taken[step] = (frame, self.entry(step, frame))

    def entry(self, step: str, frame) -> dict:
        if step in self.taken and self.taken[step][0] is frame:
            return self.taken[step][1]
        try:
            sample = self.engine.to_records(frame, self.rows) if self.rows else []
        except Exception as e:                              # noqa: BLE001 - a preview never fails the run
            sample = [{"preview": f"not available: {e}"}]
        stages = self.stages.get(step, [])
        rows, columns = stages[-1][1:] if stages and stages[-1][1] is not None else self._shape(frame)
        e = {"step": step, "rows": rows, "columns": columns, "stages": stages, "sample": sample}
        if self.log:
            before = f", from {stages[0][1]}" if len(stages) > 1 else ""
            self.log(f"{step}: {rows} rows{before}, {len(columns)} columns")
        return e


def _md_cell(v) -> str:
    text = "" if v is None else str(v)
    text = text.replace("|", "\\|").replace("\r", " ").replace("\n", " ")
    return text if len(text) <= _PREVIEW_CELL else text[:_PREVIEW_CELL - 3] + "..."


def _md_table(header: list, rows: list) -> List[str]:
    return ["| " + " | ".join(_md_cell(h) for h in header) + " |", "|" + "---|" * len(header),
            *["| " + " | ".join(_md_cell(v) for v in r) + " |" for r in rows]]


def step_previews_markdown(entries: List[dict]) -> str:
    out: List[str] = []
    for e in entries[:_PREVIEW_STEPS]:
        if "note" in e:                                     # a result that isn't a table, such as a trained model
            out += [f"**{e['step']}**: {e['note']}", ""]
            continue
        out += [f"**{e['step']}**: {'unknown' if e['rows'] is None else e['rows']} rows, {len(e['columns'])} columns", ""]
        if len(e["stages"]) > 1:
            rows, before = [], None
            for label, count, columns in e["stages"]:
                if before is None:
                    change = ""
                else:
                    added, gone = [c for c in columns if c not in before], [c for c in before if c not in columns]
                    change = "; ".join(x for x in ("added " + ", ".join(added) if added else "", "removed " + ", ".join(gone) if gone else "") if x)
                rows.append([label, "unknown" if count is None else count, change])
                before = columns
            out += [*_md_table(["operation", "rows", "columns changed"], rows), ""]
        if e["sample"]:
            shown = list(e["sample"][0])[:_PREVIEW_COLUMNS]
            out += _md_table(shown, [[r.get(c) for c in shown] for r in e["sample"]])
            if len(e["sample"][0]) > len(shown):
                out.append(f"\n{len(e['sample'][0]) - len(shown)} more columns")
            out.append("")
    if len(entries) > _PREVIEW_STEPS:
        out.append(f"{len(entries) - _PREVIEW_STEPS} more steps")
    return "\n".join(out)


# END step previews


def _ml_preview(previews, step: str, result, metrics: Optional[dict] = None) -> dict:
    """A step's preview: its rows for a DataFrame, else what it made (a model) and its numbers."""
    if type(result).__name__ == "DataFrame":
        return previews.entry(step, result)
    numbers = ", ".join(f"{k} {v:.4g}" for k, v in (metrics or {}).items() if isinstance(v, (int, float)) and not isinstance(v, bool))
    entry = {"step": step, "note": type(result).__name__ + (f" ({numbers})" if numbers else "")}
    previews.log(f"{step}: {entry['note']}")
    return entry


class _MLEngine:
    """What the interpreter calls for data. Datasets are pandas DataFrames; trained models live beside them in the same
    step scope, so a foreach iteration's model stays in that iteration (one model per segment)."""
    sql_string_style = "safe"                               # lookup / warehouse_query SQL goes to another database

    def __init__(self, context, partition_key, target, features, tracker, upstream=None):
        self.context, self.partition_key, self.upstream = context, partition_key, upstream
        self.target, self.features, self.tracker = target, list(features or []), tracker
        self.sink_metadata: Dict[str, Any] = {}
        self.step_meta: Dict[str, Dict[str, Any]] = {}
        self.model_frames: Dict[int, Any] = {}              # id(model) -> the frame it was trained on (register_model)
        self.tracker_lock = threading.Lock()
        self.previews: Optional["StepPreviews"] = None

    def is_frame(self, v):
        return type(v).__name__ == "DataFrame"

    def as_frame(self, v):
        import pandas as pd
        if isinstance(v, pd.DataFrame):
            return v
        if hasattr(v, "to_pandas"):                         # polars
            return v.to_pandas()
        raise PipelineExprError(f"expected a DataFrame, got {type(v).__name__}")

    def to_pandas(self, f):
        return f

    def from_pandas(self, df):
        return df

    def count(self, f):
        return int(len(f))

    def columns(self, f):
        return [str(c) for c in f.columns]

    def to_records(self, f, n):
        return json.loads(f.head(int(n)).to_json(orient="records", date_format="iso", default_handler=str))

    def data_step(self, run, scope, st):
        if st.get("operations"):
            raise PipelineExprError(f"step {st['name']!r}: ml_pipeline data steps take a source only; transform with ML steps")
        src = st.get("source") or {}
        kind = str(src.get("kind") or "url").lower()
        if kind == "ref":
            return scope.dataset(_resolve(src.get("ref"), run, scope))
        if kind == "upstream_asset":
            if self.upstream is None:
                raise PipelineExprError("source kind upstream_asset is the component's own source: (set source.kind: upstream_asset)")
            return self.upstream
        return _ingest(_resolve_source(src, run, scope), self.context, partition_key=self.partition_key)

    def read(self, spec, run):
        if spec.get("source"):
            return _ingest(spec["source"], self.context, partition_key=self.partition_key)
        if not spec.get("resource_key"):
            raise PipelineExprError("a lookup query needs resource_key (a database resource); or use input: <dataset>")
        return _ingest({"kind": "warehouse_query", "resource_key": spec["resource_key"], "sql": spec["query"]},
                       self.context, partition_key=self.partition_key)

    def write(self, f, spec, run):
        if spec.get("table"):
            if not spec.get("resource_key"):
                raise PipelineExprError("a table write needs resource_key (a database resource with get_engine / get_connection)")
            res = getattr(run.resources, spec["resource_key"])
            ctx = contextlib.nullcontext(res.get_engine()) if hasattr(res, "get_engine") else _acquire_connection(res, spec["resource_key"])
            with ctx as con:
                f.to_sql(spec["table"], con, schema=spec.get("schema"), if_exists=spec.get("if_exists", "replace"), index=False)
            return {"table": spec["table"], "rowsWritten": int(len(f))}
        path = spec.get("path")
        if not path:
            raise PipelineExprError("a write step needs path (csv / parquet / json) or table + resource_key")
        fmt = str(spec.get("format") or str(path).rsplit(".", 1)[-1]).lower()
        if fmt == "csv":
            f.to_csv(path, index=False)
        elif fmt == "parquet":
            f.to_parquet(path, index=False)
        elif fmt == "json":
            f.to_json(path, orient="records", date_format="iso")
        else:
            raise PipelineExprError(f"write format {fmt!r}; use csv, parquet or json")
        self.sink_metadata[f"ml/write/{path}/row_count"] = dg.MetadataValue.int(int(len(f)))
        return {"path": path, "format": fmt, "rowsWritten": int(len(f))}


def _ml_frame(run, scope, st, key):
    name = _resolve(st.get(key), run, scope) if st.get(key) else None
    return scope.dataset(name) if name else scope.dataset(_LAST)


def _ml_out(meta: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in meta.items() if k != "op" and isinstance(v, (str, int, float, bool, type(None), list, dict))}


_shared_filter = OPS["filter"]
_shared_data = OPS["data"]


def _op_ml(run, scope, st):
    """One ML step on the shared interpreter: inputs come from this scope's datasets (a DataFrame by `source:` /
    `input:`, else the scope's most recent one; a model by `model:`), the step runs exactly as in the classic
    step list (same ops, experiment tracking, step metadata), and its result becomes a dataset named after the step.
    Its metrics are the step's output: @activity('eval').output.accuracy, .cv_mean_test_score, .best_cv_score, ..."""
    import pandas as pd
    op, engine = st["op"], run.engine
    if op == "filter" and "items" in st:                    # ADF's array filter; the ML filter takes predicate:
        return _shared_filter(run, scope, st)
    py_fields = _PY_EXPR_FIELDS.get(op, ())
    step = {k: (_resolve_py(v, run, scope) if k in py_fields else _resolve(v, run, scope))
            for k, v in st.items() if not k.startswith("_") and k not in _ML_ENVELOPE_KEYS and k not in ("name", "id", "as")}
    sid = "__step__"
    step["id"] = sid
    target = step.pop("target_column", None) or engine.target
    features = list(step.pop("feature_columns", None) or engine.features)
    if op == "join" and isinstance(step.get("right"), str):
        step["right"] = {"kind": "dataframe", "dataframe": scope.dataset(step["right"])}
    state: Dict[str, Any] = {"__tracker__": engine.tracker, "__step_metadata__": {}}
    frame = None
    if op in _FRAME_OPS or op in _MODEL_TRAIN_OPS:
        frame = _ml_frame(run, scope, st, "source" if st.get("source") else "input")
        state["__frame__"], step["source"] = frame, "__frame__"
    elif op in _MODEL_APPLY_OPS or op in _MODEL_ONLY_OPS:
        model = scope.dataset(_resolve(st["model"], run, scope))
        state["__model__"], step["model"] = model, "__model__"
        if op in _MODEL_APPLY_OPS:
            state["__frame__"], step["input"] = _ml_frame(run, scope, st, "input"), "__frame__"
        elif id(model) in engine.model_frames:
            state["__frame__"] = engine.model_frames[id(model)]
            state["__model_source_frame__"] = {"__model__": "__frame__"}
    lock = engine.tracker_lock if engine.tracker is not None and getattr(engine.tracker, "_active", True) else contextlib.nullcontext()
    with lock:
        _run_step(step, state, target, features, engine.context)
    result = state[sid]
    meta = dict(state["__step_metadata__"].get(sid) or {})
    engine.step_meta[scope.path + st["name"]] = meta
    name = st.get("as") or st["name"]
    if isinstance(result, pd.DataFrame):
        out = _frame_out(run, scope, st, result)
        scope.datasets[_LAST] = result
        if op == "evaluate" and {"metric", "value"} <= set(result.columns):
            out["metrics"] = {str(k): _jsonable(v) for k, v in zip(result["metric"], result["value"])}
    else:
        scope.datasets[name] = result
        if frame is not None:
            engine.model_frames[id(result)] = frame
        out = {"modelClass": type(result).__name__}
    out.update(_jsonable(_ml_out(meta)))
    return out


def _op_ml_data(run, scope, st):
    out = _shared_data(run, scope, st)
    scope.datasets[_LAST] = scope.dataset(st.get("as") or st["name"])
    return out


for _name in _ML_ALL_OPS:                                   # extend the shared interpreter without editing its block
    OPS[_name], _REQUIRED[_name] = _op_ml, ()
    DATA_OPS.add(_name)
OPS["filter"], _REQUIRED["filter"] = _op_ml, ()             # predicate: -> the ML DataFrame filter; items: -> ADF's
OPS["data"] = _op_ml_data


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
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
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
    source: Optional[Dict[str, Any]] = Field(
        default=None,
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
    target_column: Optional[str] = Field(default=None, description="Column to predict. In pipeline mode a step can set its own target_column.")
    feature_columns: Optional[List[str]] = Field(default=None, description="Feature columns for training + prediction. In pipeline mode a step can set its own feature_columns.")
    steps: List[Dict[str, Any]] = Field(
        description=(
            "Ordered pipeline steps. Each step: {id, op, ...op-specific args}. "
            "Steps chain by id — a step with `source: <id>` uses that step's output; "
            "omit `source:` and it defaults to the most recent DataFrame in state."
        ),
    )
    outputs: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Output declaration. Shape: "
            "{assets: [<step_ids>], csv_sinks: [{from: <step_id>, path: <path>}]}. "
            "`assets:` step outputs become first-class Dagster assets; `csv_sinks:` "
            "writes side-outputs to disk without creating assets."
        ),
    )
    parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pipeline mode: pipeline parameters, {name: {type, default, description}} or {name: default}. They become the "
            "asset's run config; read them as @pipeline().parameters.<name> in any step field. Setting parameters, "
            "variables, pipelines, global_parameters or pipeline_outputs, or using a control step (foreach, if, switch, "
            "until, set_variable, lookup, write, ...) or depends_on / retry / timeout_seconds, switches the component "
            "into pipeline mode."
        ),
    )
    variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline mode: variables, {name: {type, default}} or {name: default}; set_variable / append_variable change them, @variables('<name>') reads them.",
    )
    pipelines: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Pipeline mode: child pipelines for execute_pipeline steps, {name: {parameters, variables, steps, outputs}}.",
    )
    step_previews: bool = Field(
        default=False,
        description=(
            "Show what every step did to the data: rows and columns after its source and after each operation, and a few "
            "sample rows, as the `ml/step_previews` metadata and in the run's log. The sample rows are stored in Dagster's "
            "event log, so leave it off for sensitive data or set step_preview_rows: 0."
        ),
    )
    step_preview_rows: int = Field(default=5, ge=0, le=50, description="Sample rows per step with step_previews. 0 shows only counts and columns.")
    pipeline_name: Optional[str] = Field(
        default=None,
        description="The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column.",
    )
    global_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline mode: factory-wide values, read as @pipeline().globalParameters.<name>.",
    )
    pipeline_outputs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline mode: values recorded when the pipeline finishes, {name: '@expression'}; shown in metadata.",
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

    @model_validator(mode="before")
    @classmethod
    def _yaml_on_keys_in_steps(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            if isinstance(data.get("steps"), list):
                data["steps"] = _yaml_on_keys(data["steps"])
            if isinstance(data.get("pipelines"), dict):
                data["pipelines"] = {k: ({**v, "steps": _yaml_on_keys(v["steps"])} if isinstance(v, dict) and isinstance(v.get("steps"), list) else v)
                                     for k, v in data["pipelines"].items()}
        return data

    def _engine_mode(self) -> bool:
        """Pipeline mode: any engine field is set, or a step uses a control step / step-envelope key / a bare data step."""
        if any(getattr(self, f) is not None for f in _ML_ENGINE_FIELDS):
            return True
        for st in self.steps or []:
            if not isinstance(st, dict):
                continue
            op = str(st.get("op") or "").lower()
            if (not op and st.get("id")) or op in _ML_ENGINE_OPS or (op == "filter" and "items" in st):
                return True
            if any(k in st for k in _ML_ENVELOPE_KEYS):
                return True
        return False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self._engine_mode():
            return self._build_pipeline_defs()
        missing = [f for f in ("source", "target_column", "feature_columns", "outputs") if getattr(self, f) is None]
        if missing:
            raise ValueError(f"ml_pipeline: {', '.join(missing)} required (pipeline mode, with parameters / control steps, does without them)")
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
            entries: Dict[str, dict] = {}
            if _self.step_previews:
                previews = StepPreviews(_MLEngine(context, partition_key, target, features, None), _self.step_preview_rows, context.log.info)
                entries = {sid: _ml_preview(previews, sid, state[sid], step_meta.get(sid)) for sid in ["source", *steps_to_run_ids] if sid in state}
            for aid in outputs_to_emit:
                meta = step_meta.get(aid) or {}
                if not meta and not entries:
                    continue
                mv: Dict[str, Any] = {}
                if entries:                                 # this asset's own steps, from the source on
                    mv["ml/step_previews"] = dg.MetadataValue.md(step_previews_markdown([entries[s] for s in ["source", *_closure([aid])] if s in entries]))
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

    def _build_pipeline_defs(self) -> dg.Definitions:
        """Pipeline mode: one asset runs the steps through the shared interpreter (control flow and run-config
        parameters around the ML ops). outputs.assets (step ids at the top level) become their own assets, and
        outputs.csv_sinks / parquet_sinks still write; table and encrypted sinks are write steps here."""
        component = self
        prefix = self.asset_name_prefix
        outputs = dict(self.outputs or {})
        for k in ("table_sinks", "encrypted_file_sinks"):
            if outputs.get(k):
                raise ValueError(f"ml_pipeline pipeline mode: outputs.{k} is not supported; use a write step (path or table + resource_key)")
        params, variables, steps, children = compile_pipeline(
            "ml_pipeline", prefix, _ml_name_steps(list(self.steps)), self.parameters, self.variables,
            {k: {**v, "steps": _ml_name_steps(v.get("steps"))} for k, v in (self.pipelines or {}).items()}, self.pipeline_outputs)
        every = steps + [s for c in children.values() for s in c["steps"]]
        asset_ids = list(outputs.get("assets") or [])
        top_names = {s["name"] for s in steps} | {s.get("as") for s in steps if s.get("as")}
        unknown = [a for a in asset_ids if a not in top_names]
        if unknown:
            raise ValueError(f"outputs.assets {unknown} are not top-level steps (a step inside a foreach / if is not an asset)")
        write_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS))
        resource_keys = {st["resource_key"] for st in _collect(every, "resource_key")}
        resource_keys |= {v for st in _collect(every, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}
        for st in _collect(every, "source"):
            if isinstance(st.get("source"), dict) and st["source"].get("resource_key"):
                resource_keys.add(st["source"]["resource_key"])
        source = dict(self.source or {})
        if source.get("kind") == "warehouse_query":
            resource_keys.add(source["resource_key"])
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        group_name = self.group_name or "ml"
        kinds = list(self.kinds or ["python", "ml"])
        tags = dict(self.tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""
        main = f"{prefix}_pipeline"
        outs = {main: dg.AssetOut(key=dg.AssetKey.from_user_string(main), group_name=group_name, owners=self.owners or None, tags=tags,
                                  description=self.description or f"ML pipeline {prefix}: step log, metrics, variables and outputs", is_required=True)}
        for aid in asset_ids:
            outs[f"{prefix}_{aid}"] = dg.AssetOut(group_name=group_name, description=self.description, owners=self.owners or None, tags=tags, is_required=False)
        out_names: Dict[str, str] = {}
        for i, k in enumerate(write_keys):
            out_names[k] = f"write_{i}"
            outs[out_names[k]] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), group_name=group_name, owners=self.owners or None,
                                             description=f"Written by ML pipeline {prefix}", is_required=False)
        ins: Dict[str, dg.AssetIn] = {}
        if source.get("kind") == "upstream_asset":
            ins["source"] = dg.AssetIn(key=dg.AssetKey.from_user_string(source["upstream_asset_key"]))
        config_schema = {name: _config_field(d) for name, d in params.items()}

        @dg.multi_asset(
            outs=outs, name=main, ins=ins or None, can_subset=False, config_schema=config_schema or None,
            required_resource_keys=resource_keys or None, partitions_def=partitions_def,
        )
        def _pipeline(context: dg.AssetExecutionContext, **kwargs):
            import pandas as pd
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            run_top, run_children = (_templated(x, partition_key) for x in (steps, children))
            cfg = dict(context.op_execution_context.op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            tracker = _ExperimentTracker(cfg=component.experiment_tracking, log=context.log,
                                         run_context={"prefix": prefix, "partition_key": str(partition_key or ""), "run_id": context.run_id})
            upstream = kwargs.get("source")
            engine = _MLEngine(context, partition_key, component.target_column, component.feature_columns, tracker, upstream)
            run = Run(component.pipeline_name or prefix, run_params, {k: v["default"] for k, v in variables.items()}, engine, context.log.info,
                      context.run_id, resources=context.resources)
            run.pipelines, run.global_params = run_children, dict(component.global_parameters or {})
            if partition_key is not None:
                partition_map = dict(context.partition_key.keys_by_dimension) if context.has_partition_key and hasattr(context.partition_key, "keys_by_dimension") else {}
                run.extra = {"partitionKey": str(partition_key), "partition": partition_map}
            top = Scope()
            error, pipeline_outputs = None, {}
            t0 = time.monotonic()
            try:
                if source:
                    frame = upstream if source.get("kind") == "upstream_asset" else _ingest(source, context, partition_key=partition_key)
                    top.datasets["source"] = top.datasets[_LAST] = frame
                    context.log.info(f"ingested {len(frame)} rows via {source.get('kind', 'url')}")
                run_steps(run, top, run_top)
                pipeline_outputs = {k: _resolve(v, run, top) for k, v in (component.pipeline_outputs or {}).items()}
            except Exception as e:                          # noqa: BLE001 - reported with the step log below
                error = e
            finally:
                tracker.end()
            counts = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            datasets = {k: v for k, v in top.datasets.items() if not k.startswith("__")}
            previews = StepPreviews(engine, component.step_preview_rows, context.log.info) if component.step_previews else None
            metadata: Dict[str, Any] = {
                "ml/duration_ms": MetadataValue.int(int((time.monotonic() - t0) * 1000)),
                "ml/steps_succeeded": MetadataValue.int(counts["Succeeded"]),
                "ml/steps_failed": MetadataValue.int(counts["Failed"]),
                "ml/steps_skipped": MetadataValue.int(counts["Skipped"]),
                "ml/step_log": MetadataValue.md(_steps_markdown(run.records)),
                "ml/parameters": MetadataValue.json(_jsonable(run_params)),
                "ml/variables": MetadataValue.json(_jsonable(run.vars)),
                "ml/outputs": MetadataValue.json(_jsonable(pipeline_outputs)),
                "ml/step_metrics": MetadataValue.json(_jsonable(engine.step_meta)),
                "ml/writes": MetadataValue.json(_jsonable(run.writes[:200])),
                "ml/datasets": MetadataValue.json(sorted(datasets)),
            }
            if previews:
                metadata["ml/step_previews"] = MetadataValue.md(step_previews_markdown(
                    [_ml_preview(previews, k, v, engine.step_meta.get(k)) for k, v in datasets.items()]))
            metadata.update(engine.sink_metadata)
            if error is None:
                for kind in ("csv_sinks", "parquet_sinks"):
                    for sink in outputs.get(kind) or []:
                        if sink["from"] in datasets:
                            path = _apply_partition_template(sink["path"], partition_key)
                            (datasets[sink["from"]].to_csv if kind == "csv_sinks" else datasets[sink["from"]].to_parquet)(path, index=False)
                            context.log.info(f"{kind[:-1]} {sink['from']!r} -> {path}")
            for key in write_keys:
                done = [w for w in run.writes if w.get("asset_key") == key]
                if done:
                    yield dg.Output(None, output_name=out_names[key], metadata={
                        **({"rows_written": MetadataValue.int(sum(int(w.get("rowsWritten") or 0) for w in done))} if any("rowsWritten" in w for w in done) else {}),
                        "writes": MetadataValue.int(len(done)),
                        "targets": MetadataValue.json([w.get("path") or w.get("table") for w in done][:100]),
                    })
            if error is not None:
                raise dg.Failure(description=f"ML pipeline {prefix} failed: {error}", metadata=metadata)
            for aid in asset_ids:
                if aid in datasets:
                    meta = engine.step_meta.get(aid) or {}
                    yield dg.Output(datasets[aid], output_name=f"{prefix}_{aid}",
                                    metadata={k: MetadataValue.json(_jsonable(v)) if isinstance(v, (dict, list)) else v
                                              for k, v in meta.items() if isinstance(v, (str, int, float, bool, dict, list))})
            yield dg.Output(None, output_name=main, metadata=metadata)

        return dg.Definitions(assets=[_pipeline])
