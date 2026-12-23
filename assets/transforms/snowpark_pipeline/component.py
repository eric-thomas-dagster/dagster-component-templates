"""SnowparkPipelineComponent — single-asset multi-step Snowpark pipeline.

Snowpark's DataFrame API is fully lazy: every op against a DataFrame builds
a logical query plan, and the plan is compiled to Snowflake SQL at a
terminal action. This component builds the WHOLE pipeline as ONE plan —
across every step, every op, every sink — so the Snowflake optimizer can
fuse predicates, prune projections, reorder joins, and execute everything
server-side. No data ever flows through Python.

Two YAML shapes — both run inside a single Dagster asset / single
Snowpark Session:

  (a) Flat shape (one source, one ops chain, one sink) — top-level `source` + `operations` + `sink`:

      source: {kind: table, table: RAW.ORDERS}
      operations: [...]
      sink:   {kind: table, table: ANALYTICS.OUT, mode: overwrite}

  (b) Multi-step `steps:` form with `sinks:` (plural):

      steps:
        - id: paid_orders
          source: {kind: table, table: RAW.ORDERS}
          operations:
            - {op: filter, predicate: "STATUS = 'paid'"}
        - id: gold_customers
          source: {kind: table, table: RAW.CUSTOMERS}
          operations:
            - {op: filter, predicate: "TIER = 'gold'"}
        - id: enriched
          source: {kind: ref, ref: paid_orders}
          operations:
            - {op: join, right: {ref: gold_customers}, on_columns: [CUSTOMER_ID], how: inner}
            - {op: sql, sql: "SELECT *, AMOUNT * 0.15 AS COMMISSION FROM self"}
            - {op: group_by, group_by: [REGION],
               aggregations: {REVENUE: {col: AMOUNT, agg: sum}}}
      sinks:
        - {from: enriched, kind: table, table: ANALYTICS.ENRICHED, mode: overwrite}

Source kinds: table, sql, ref.
Sink kinds:   table, none (collect to pandas).
"""
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import (
    AssetExecutionContext,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    DailyPartitionsDefinition,
    Definitions,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MetadataValue,
    Model,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    Resolvable,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
    asset,
)
from pydantic import Field


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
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
        if not _values: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name: raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values + partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _substitute_partition_key(obj, partition_key):
    """Walk a nested dict/list/str and replace `<<partition_key>>` with the
    runtime partition key. Lets users reference the partition in op:filter
    predicates / op:sql / sink table names."""
    if partition_key is None: return obj
    if isinstance(obj, str): return obj.replace("<<partition_key>>", str(partition_key))
    if isinstance(obj, list): return [_substitute_partition_key(x, partition_key) for x in obj]
    if isinstance(obj, dict): return {k: _substitute_partition_key(v, partition_key) for k, v in obj.items()}
    return obj


_VALID_OPS = {"filter", "select", "drop", "rename", "with_columns",
              "group_by", "sort", "limit", "sample", "text_case", "distinct", "drop_nulls",
              "join", "union", "sql", "ml"}
_SUPPORTED_AGGS = {"sum", "mean", "avg", "min", "max", "count",
                    "count_distinct", "stddev", "variance"}

# In-warehouse ML via snowflake-ml-python. Map user-friendly algorithm
# names to (module_path, class_name) tuples so users configure with
# `algorithm: kmeans` rather than a dotted class path.
_ML_ALGORITHMS = {
    # Clustering
    "kmeans":              ("snowflake.ml.modeling.cluster", "KMeans"),
    "dbscan":              ("snowflake.ml.modeling.cluster", "DBSCAN"),
    "agglomerative":       ("snowflake.ml.modeling.cluster", "AgglomerativeClustering"),
    # Classification
    "logistic_regression": ("snowflake.ml.modeling.linear_model", "LogisticRegression"),
    "random_forest_classifier": ("snowflake.ml.modeling.ensemble", "RandomForestClassifier"),
    "xgb_classifier":      ("snowflake.ml.modeling.xgboost", "XGBClassifier"),
    "lgbm_classifier":     ("snowflake.ml.modeling.lightgbm", "LGBMClassifier"),
    # Regression
    "linear_regression":   ("snowflake.ml.modeling.linear_model", "LinearRegression"),
    "ridge":               ("snowflake.ml.modeling.linear_model", "Ridge"),
    "lasso":               ("snowflake.ml.modeling.linear_model", "Lasso"),
    "random_forest_regressor": ("snowflake.ml.modeling.ensemble", "RandomForestRegressor"),
    "xgb_regressor":       ("snowflake.ml.modeling.xgboost", "XGBRegressor"),
    "lgbm_regressor":      ("snowflake.ml.modeling.lightgbm", "LGBMRegressor"),
    # Preprocessing (also fit/transform-shaped)
    "standard_scaler":     ("snowflake.ml.modeling.preprocessing", "StandardScaler"),
    "min_max_scaler":      ("snowflake.ml.modeling.preprocessing", "MinMaxScaler"),
    "one_hot_encoder":     ("snowflake.ml.modeling.preprocessing", "OneHotEncoder"),
}


def _apply_ml_op(session, df, op: Dict[str, Any]):
    """Apply an in-warehouse ML step using snowflake-ml-python.

    Supports fit / predict / fit_predict / transform / fit_transform modes.
    All compute happens inside the Snowflake warehouse.

    MLOps flow (train once, predict often — via Snowflake Model Registry):

        # Training pipeline (weekly cron)
        - op: ml
          mode: fit
          algorithm: xgb_classifier
          input_columns: [...]
          label_columns: [CHURNED]
          model_name: customer_churn    # required for fit-with-persistence
          # model_version: auto         # default; timestamp-based
          # registry_database: ML       # defaults to session.database
          # registry_schema: MODELS     # defaults to session.schema

        # Inference pipeline (hourly cron)
        - op: ml
          mode: predict
          input_columns: [...]
          model_name: customer_churn
          # model_version: latest       # default; or pin "v_20260909_123456"

    `mode: fit` without `model_name` fits but doesn't persist (in-run
    only — legacy behavior).
    """
    algorithm = (op.get("algorithm") or "").lower()

    input_cols = op.get("input_columns")
    if not input_cols or not isinstance(input_cols, list):
        raise ValueError("ml op: 'input_columns' (list of column names) is required")

    output_cols = op.get("output_column") or op.get("output_columns") or ["PREDICTION"]
    if isinstance(output_cols, str):
        output_cols = [output_cols]

    hyperparameters = op.get("hyperparameters") or {}
    label_cols = op.get("label_columns")   # required for supervised algorithms

    mode = (op.get("mode") or "fit_predict").lower()
    valid_modes = {"fit", "predict", "fit_predict", "transform", "fit_transform"}
    if mode not in valid_modes:
        raise ValueError(f"ml op: mode={mode!r} invalid. Valid: {sorted(valid_modes)}")

    # Model Registry config (all optional at op level; required per-mode).
    model_name = op.get("model_name")
    model_version = op.get("model_version") or ("auto" if mode == "fit" else "latest")
    model_comment = op.get("model_comment") or f"Fitted by snowpark_pipeline ml op ({algorithm or 'unknown'})"
    registry_database = op.get("registry_database")
    registry_schema = op.get("registry_schema")
    predict_function = op.get("predict_function")   # e.g. "predict_proba" for classifiers

    # predict / transform REQUIRE a model_name (Registry lookup key).
    if mode in ("predict", "transform"):
        if not model_name:
            raise ValueError(
                f"ml op: mode={mode!r} requires `model_name` (the Snowflake Model "
                "Registry name of a previously-fit model). To fit + predict in one "
                "pipeline, use mode='fit_predict'."
            )
        return _registry_load_and_run(
            session, df, mode,
            model_name=model_name,
            model_version=model_version,
            input_cols=input_cols,
            output_cols=output_cols,
            registry_database=registry_database,
            registry_schema=registry_schema,
            predict_function=predict_function,
        )

    # fit / fit_predict / fit_transform — need to instantiate the estimator.
    if algorithm not in _ML_ALGORITHMS:
        raise ValueError(
            f"snowpark_pipeline ml op: algorithm={algorithm!r} not supported. "
            f"Valid: {sorted(_ML_ALGORITHMS)}"
        )
    module_path, class_name = _ML_ALGORITHMS[algorithm]

    import importlib
    est_mod = importlib.import_module(module_path)
    Estimator = getattr(est_mod, class_name)

    est_kwargs = dict(hyperparameters)
    est_kwargs.setdefault("input_cols", input_cols)
    est_kwargs.setdefault("output_cols", output_cols)
    if label_cols:
        est_kwargs.setdefault("label_cols", label_cols)
    estimator = Estimator(**est_kwargs)

    if mode == "fit":
        estimator.fit(df)
        if model_name:
            _registry_save(
                session, estimator, df,
                model_name=model_name,
                model_version=model_version,
                model_comment=model_comment,
                registry_database=registry_database,
                registry_schema=registry_schema,
            )
        return df   # fit-only returns df unchanged

    if mode == "fit_predict":
        estimator.fit(df)
        if model_name:
            _registry_save(
                session, estimator, df,
                model_name=model_name,
                model_version=model_version,
                model_comment=model_comment,
                registry_database=registry_database,
                registry_schema=registry_schema,
            )
        return estimator.predict(df)

    if mode == "fit_transform":
        estimator.fit(df)
        if model_name:
            _registry_save(
                session, estimator, df,
                model_name=model_name,
                model_version=model_version,
                model_comment=model_comment,
                registry_database=registry_database,
                registry_schema=registry_schema,
            )
        return estimator.transform(df)

    raise ValueError(f"unhandled mode {mode!r}")   # unreachable


def _get_registry(session, database: Optional[str], schema: Optional[str]):
    """Instantiate the Snowflake Model Registry. Defaults to session's
    current database/schema when either is unset."""
    from snowflake.ml.registry import Registry
    return Registry(
        session=session,
        database_name=database,      # None → uses session's current
        schema_name=schema,
    )


def _resolve_version_name(version_hint: str) -> str:
    """User-supplied version_name resolver.

    - `auto` / empty → timestamp-based (`v_20260909_123456`)
    - anything else → user-supplied literal
    """
    import time as _t
    if version_hint in (None, "", "auto"):
        return _t.strftime("v_%Y%m%d_%H%M%S", _t.gmtime())
    return version_hint


def _registry_save(session, estimator, df, *,
                   model_name: str, model_version: str, model_comment: str,
                   registry_database: Optional[str], registry_schema: Optional[str]) -> None:
    """Log a fitted estimator to the Snowflake Model Registry as a new
    version. Sample input drawn from the fit-time DataFrame for the
    registry's signature inference."""
    registry = _get_registry(session, registry_database, registry_schema)
    version_name = _resolve_version_name(model_version)
    sample_input = df.limit(100)   # signature inference
    registry.log_model(
        model=estimator,
        model_name=model_name,
        version_name=version_name,
        comment=model_comment,
        sample_input_data=sample_input,
    )


def _registry_load_and_run(session, df, mode: str, *,
                           model_name: str, model_version: str,
                           input_cols: list, output_cols: list,
                           registry_database: Optional[str], registry_schema: Optional[str],
                           predict_function: Optional[str]):
    """Load a versioned model from Snowflake Model Registry + run its
    predict (or transform / predict_proba) function against `df`."""
    registry = _get_registry(session, registry_database, registry_schema)
    model = registry.get_model(model_name)

    if model_version in (None, "", "latest", "default"):
        version = model.default
    else:
        version = model.version(model_version)

    fn_name = predict_function or ("transform" if mode == "transform" else "predict")
    return version.run(df, function_name=fn_name)


def _text_case_settings(op: Dict[str, Any]) -> Tuple[List[str], str, str]:
    """(columns, case, suffix) for a `text_case` op. case: upper | lower | title | sentence. Empty suffix = in place."""
    cols = op.get("columns")
    if isinstance(cols, str):
        cols = [cols]
    if not cols:
        raise ValueError("text_case op: 'columns' must list at least one column")
    case = str(op.get("case", "")).lower()
    if case not in ("upper", "lower", "title", "sentence"):
        raise ValueError(f"text_case op: case must be upper, lower, title or sentence, got {op.get('case')!r}")
    return list(cols), case, str(op.get("suffix") or "")


def _sample_settings(op: Dict[str, Any]) -> Tuple[Optional[int], Optional[float], bool]:
    """(n, fraction, random) for a `sample` op: exactly one of n / fraction, fraction in 0..1."""
    n, fraction = op.get("n"), op.get("fraction")
    if (n is None) == (fraction is None):
        raise ValueError("sample op: set exactly one of 'n' (a row count) or 'fraction' (0 to 1)")
    if n is not None and int(n) < 0:
        raise ValueError(f"sample op: n must be 0 or more, got {n!r}")
    if fraction is not None and not 0 <= float(fraction) <= 1:
        raise ValueError(f"sample op: fraction must be between 0 and 1, got {fraction!r}")
    return (None if n is None else int(n)), (None if fraction is None else float(fraction)), bool(op.get("random", True))


def _apply_op(session, df, op: Dict[str, Any], step_outputs: Dict[str, Any]):
    from snowflake.snowpark import functions as F
    kind = op["op"].lower()
    if kind == "filter":
        return df.filter(F.sql_expr(op["predicate"]))
    if kind == "select":
        return df.select(*op["columns"])
    if kind == "drop":
        return df.drop(*op["columns"])
    if kind == "rename":
        out = df
        for old, new in op["mapping"].items():
            out = out.rename({old: new})
        return out
    if kind == "with_columns":
        out = df
        for name, expr_str in op["expressions"].items():
            out = out.with_column(name, F.sql_expr(expr_str))
        return out
    if kind == "group_by":
        group_by = op["group_by"]
        aggregations = op["aggregations"]
        agg_exprs = []
        for out_col, spec in aggregations.items():
            if isinstance(spec, dict) and "col" in spec and "agg" in spec:
                src_col, func = spec["col"], spec["agg"]
            else:
                src_col, func = out_col, spec
            f = func.lower()
            if f not in _SUPPORTED_AGGS:
                raise ValueError(
                    f"snowpark_pipeline: agg func {func!r} not supported. "
                    f"Use one of {sorted(_SUPPORTED_AGGS)}"
                )
            _fn_map = {"mean": "avg"}
            agg_fn = getattr(F, _fn_map.get(f, f))
            agg_exprs.append(agg_fn(F.col(src_col)).alias(out_col))
        return df.group_by(*group_by).agg(*agg_exprs)
    if kind == "sort":
        by = op["by"] if isinstance(op["by"], list) else [op["by"]]
        descending = op.get("descending", False)
        descending = descending if isinstance(descending, list) else [descending] * len(by)
        cols = [(F.col(c).desc() if d else F.col(c).asc()) for c, d in zip(by, descending)]
        return df.sort(*cols)
    if kind == "limit":
        return df.limit(op["n"])
    if kind == "text_case":
        cols, case, suffix = _text_case_settings(op)
        for c in cols:
            col = F.col(c)
            if case == "upper":
                e = F.upper(col)
            elif case == "lower":
                e = F.lower(col)
            elif case == "title":
                e = F.initcap(col)
            else:
                e = F.concat(F.upper(F.substring(col, F.lit(1), F.lit(1))), F.lower(F.substring(col, F.lit(2), F.length(col))))
            df = df.with_column(c + suffix, e)
        return df
    if kind == "sample":
        # Snowflake's own SAMPLE. It has no seed for row sampling, so `seed` is ignored here.
        n, fraction, rand = _sample_settings(op)
        if rand:
            return df.sample(n=n) if n is not None else df.sample(frac=fraction)
        return df.limit(n if n is not None else int(df.count() * fraction))
    if kind == "distinct":
        return df.distinct()
    if kind == "drop_nulls":
        subset = op.get("subset")
        return df.na.drop(subset=subset) if subset else df.na.drop()
    if kind == "join":
        right_spec = op["right"]
        if isinstance(right_spec, dict) and "ref" in right_spec:
            right_id = right_spec["ref"]
            if right_id not in step_outputs:
                raise ValueError(f"join.right.ref={right_id!r} doesn't match any earlier step id")
            right_df = step_outputs[right_id]
        elif isinstance(right_spec, dict) and "table" in right_spec:
            right_df = session.table(right_spec["table"])
        elif isinstance(right_spec, str):
            # older `right_table: T` form is read in build_defs; keep this for safety
            right_df = session.table(right_spec)
        else:
            raise ValueError("join.right must be {ref: <step_id>} or {table: <name>}")
        how = op.get("how", "inner").lower()
        on_cols = op.get("on_columns") or op.get("on")
        if on_cols:
            return df.join(right_df, on=on_cols, how=how)
        left_on, right_on = op.get("left_on"), op.get("right_on")
        if left_on and right_on:
            return df.join(
                right_df,
                on=[F.col(lo) == right_df[ro] for lo, ro in zip(left_on, right_on)],
                how=how,
            )
        raise ValueError("join op: provide 'on_columns' OR 'left_on' + 'right_on'")
    if kind == "union":
        other = op["other"]
        if not isinstance(other, dict) or "ref" not in other:
            raise ValueError("snowpark_pipeline union.other must be {ref: <step_id>}")
        other_id = other["ref"]
        if other_id not in step_outputs:
            raise ValueError(f"union.other.ref={other_id!r} doesn't match any earlier step id")
        other_df = step_outputs[other_id]
        if op.get("distinct", False):
            return df.union(other_df)  # Snowpark's .union dedups; .union_all keeps dupes
        return df.union_all(other_df)
    if kind == "sql":
        sql = op.get("sql")
        if not sql or not isinstance(sql, str):
            raise ValueError("op='sql' requires a non-empty 'sql' string")
        # Snowpark: register the current chain as 'self' + every prior step
        # as its step id, then run session.sql(...).
        df.create_or_replace_temp_view("self")
        for sid, other_df in step_outputs.items():
            other_df.create_or_replace_temp_view(sid)
        return session.sql(sql)
    if kind == "ml":
        # In-warehouse ML via snowflake-ml-python. See _apply_ml_op +
        # _ML_ALGORITHMS for the full algorithm table.
        return _apply_ml_op(session, df, op)
    raise ValueError(f"snowpark_pipeline: unsupported op {kind!r}. Valid: {sorted(_VALID_OPS)}")


def _read_source(session, source: Dict[str, Any]):
    kind = (source.get("kind") or "table").lower()
    if kind == "table":
        return session.table(source["table"])
    if kind == "sql":
        return session.sql(source["query"])
    raise ValueError(f"snowpark_pipeline source.kind={kind!r} not supported. Use 'table', 'sql', or 'ref'.")


def _write_sink(df, sink: Dict[str, Any]):
    kind = (sink.get("kind") or "table").lower()
    if kind == "table":
        mode = sink.get("mode", "overwrite")
        df.write.save_as_table(sink["table"], mode=mode)
        return None
    if kind == "none":
        return df.to_pandas()
    raise ValueError(f"snowpark_pipeline sink.kind={kind!r} not supported. Use 'table' or 'none'.")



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


class SnowparkPipelineComponent(Component, Model, Resolvable):
    """Multi-step Snowpark pipeline — all compute pushed to Snowflake.

    Two shapes:
      * Flat shape: top-level `source` + `operations` + `sink`.
      * Multi-step: `steps:` (each with `source`/`operations`) + `sinks:`.

    Supported ops: filter, select, drop, rename, with_columns, group_by,
    sort, limit, sample, text_case, distinct, drop_nulls, join, union, sql.

    `op: sql` registers the current chain as `self` and every prior step
    output by its id (as temp views), then runs `session.sql(...)`.
    """

    asset_name: str = Field(description="Output Dagster asset name")
    connection: Dict[str, Any] = Field(
        description=(
            "Snowflake connection params. Any field may end with `_env_var` to source it "
            "from an environment variable (account_env_var, password_env_var, etc.)."
        ),
    )

    # Flat-shape shape ---------------------------------------------------------
    source: Optional[Dict[str, Any]] = Field(default=None, description="Flat shape: {kind: table|sql, ...}")
    operations: Optional[List[Dict[str, Any]]] = Field(default=None)
    sink: Optional[Dict[str, Any]] = Field(default=None, description="Flat shape: {kind: table|none, ...}")

    # Multi-step shape -----------------------------------------------------
    steps: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Named steps. Each: {id, source: {kind: table|sql|ref, ...}, operations: [...]}.",
    )
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Sinks. Each: {from: <step_id>, kind: table|none, table: 'DB.SCH.T', mode}.",
    )

    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    # ── Partitions ──
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'dynamic', 'multi', or None for unpartitioned.",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run -- the partition_key "
            "token threaded through this pipeline's step templating becomes a "
            "comma-joined string spanning the whole range (not a single key) when "
            "the run covers a range. 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). Leave "
            "unset for Dagster's default (one run per partition, uncapped). Ignored "
            "when partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with partition_expr "
            "set) -- a generic filesystem/default IO manager cannot persist a "
            "single_run output spanning multiple partitions and will raise a clear "
            "error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'us,eu,apac'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').",
    )

    # ── Retry policy ──
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on materialization failure. Defines a RetryPolicy. Useful for transient Snowpark session failures or warehouse rate-limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_description(cls) -> str:
        return "Multi-step Snowpark pipeline — all compute pushed to Snowflake (one query plan per asset)."

    def _resolve_connection(self) -> Dict[str, Any]:
        import os
        params = dict(self.connection)
        for kv in list(params.keys()):
            if not kv.endswith("_env_var"):
                continue
            base = kv[: -len("_env_var")]
            if base in params:
                params.pop(kv)
                continue
            env_var = params.pop(kv)
            val = os.environ.get(env_var)
            if not val:
                raise EnvironmentError(f"Env var {env_var!r} (for {base}) is not set")
            params[base] = val
        return params

    def _normalize(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        flat_present = bool(self.source or self.operations or self.sink)
        multi_present = bool(self.steps or self.sinks)
        if multi_present and flat_present:
            raise ValueError(
                "snowpark_pipeline: choose ONE shape — either top-level "
                "source/operations/sink OR steps/sinks, not both."
            )
        if multi_present:
            if not self.steps:
                raise ValueError("snowpark_pipeline: 'sinks' provided without 'steps'.")
            if not self.sinks:
                raise ValueError("snowpark_pipeline: 'steps' provided without 'sinks'.")
            return list(self.steps), list(self.sinks)
        if not (self.source and self.operations is not None and self.sink):
            raise ValueError(
                "snowpark_pipeline: provide either 'steps' + 'sinks' OR "
                "top-level 'source' + 'operations' + 'sink'."
            )
        flat_step = {
            "id": "_default",
            "source": dict(self.source),
            "operations": list(self.operations),
        }
        flat_sink = dict(self.sink, **{"from": "_default"})
        return [flat_step], [flat_sink]

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowpark Pipeline', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        steps, sinks = self._normalize()
        asset_name = self.asset_name
        resolve_connection = self._resolve_connection

        # Validate ops up front
        for s in steps:
            for i, op in enumerate(s.get("operations") or []):
                if not isinstance(op, dict) or "op" not in op:
                    raise ValueError(f"step {s.get('id')!r} op #{i + 1}: each op must be a dict with 'op' key")
                if op["op"].lower() not in _VALID_OPS:
                    raise ValueError(
                        f"step {s.get('id')!r} op #{i + 1}: op={op['op']!r} not supported. Valid: {sorted(_VALID_OPS)}"
                    )

        kinds = list(self.kinds or []) or ["snowflake", "snowpark"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start,
            self.partition_values, self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        # Retry policy (opt-in via retry_policy_max_retries).
        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @asset(
            retry_policy=_retry_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or self.get_description(),
            owners=self.owners or [],
            tags=all_tags,
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            kinds=set(kinds),
        )
        def _snowpark_pipeline_asset(context: AssetExecutionContext) -> Any:
            from snowflake.snowpark import Session

            # Substitute <<partition_key>> in step + sink strings so users can
            # reference the current partition in op:filter predicates / op:sql /
            # sink table names.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                # single_run backfill: represent the whole range as one joined token.
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            local_steps: List[Dict[str, Any]] = (
                _substitute_partition_key(steps, partition_key) if partition_key else steps  # type: ignore[assignment]
            )
            local_sinks: List[Dict[str, Any]] = (
                _substitute_partition_key(sinks, partition_key) if partition_key else sinks  # type: ignore[assignment]
            )
            if partition_key:
                context.log.info(f"snowpark_pipeline: partition_key={partition_key!r}")

            session = Session.builder.configs(resolve_connection()).create()
            try:
                step_outputs: Dict[str, Any] = {}

                for s_idx, step in enumerate(local_steps):
                    sid = step["id"]
                    src = step.get("source") or {}
                    src_kind = (src.get("kind") or "table").lower()
                    if src_kind == "ref":
                        ref = src.get("ref")
                        if ref not in step_outputs:
                            raise ValueError(f"step {sid!r}: source ref={ref!r} not yet defined")
                        df = step_outputs[ref]
                        context.log.info(f"step {sid}: ref → {ref}")
                    else:
                        df = _read_source(session, src)
                        context.log.info(f"step {sid}: read source {src_kind}")

                    for op in step.get("operations") or []:
                        df = _apply_op(session, df, op, step_outputs)
                    step_outputs[sid] = df
                    context.log.info(f"step {sid}: {len(step.get('operations') or [])} op(s) staged ({s_idx + 1}/{len(steps)})")

                # Write sinks — Snowpark compiles each to ONE Snowflake SQL stmt.
                sink_metadata: Dict[str, Any] = {}
                collected_pandas = None
                for sink in local_sinks:
                    from_id = sink.get("from") or ""
                    if from_id not in step_outputs:
                        raise ValueError(f"sink.from={from_id!r} doesn't match any step id")
                    df = step_outputs[from_id]
                    kind = (sink.get("kind") or "table").lower()
                    result = _write_sink(df, sink)
                    if kind == "none" and result is not None:
                        collected_pandas = result
                        sink_metadata[f"snowpark/sink/{from_id}/row_count"] = MetadataValue.int(len(result))
                    else:
                        sink_metadata[f"snowpark/sink/{from_id}/kind"] = MetadataValue.text(kind)
                        if sink.get("table"):
                            sink_metadata[f"snowpark/sink/{from_id}/table"] = MetadataValue.text(str(sink["table"]))
                            try:
                                rc = session.table(sink["table"]).count()
                                sink_metadata[f"snowpark/sink/{from_id}/row_count"] = MetadataValue.int(int(rc))
                            except Exception:
                                pass

                metadata: Dict[str, Any] = {
                    "snowpark/step_count": MetadataValue.int(len(steps)),
                    "snowpark/sink_count": MetadataValue.int(len(sinks)),
                }
                metadata.update(sink_metadata)
                if collected_pandas is not None:
                    metadata["dagster/row_count"] = MetadataValue.int(len(collected_pandas))
                    context.add_output_metadata(metadata)
                    return collected_pandas
                return dg.MaterializeResult(metadata=metadata)
            finally:
                session.close()

        return Definitions(assets=[_snowpark_pipeline_asset])
