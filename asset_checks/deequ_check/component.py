"""Deequ Asset Check Component.

Runs a PyDeequ (Spark-native) verification suite against a DataFrame loaded
from a Spark catalog table or a path, and surfaces EACH constraint as its
own Dagster asset check -- the same one-external-check-to-one-Dagster-check
pattern `soda_check`/`great_expectations_check`/`monte_carlo_check` already
use, so individual constraints are alertable and visible in the catalog UI.

Deequ owns the constraint logic (completeness/uniqueness/min/max/satisfies/
size); Dagster loads the data, runs the suite, and surfaces results.

SDK: https://github.com/awslabs/deequ (PyDeequ: https://pypi.org/project/pydeequ/)

Spark session setup mirrors this repo's own `pyspark_pipeline` convention
(`spark_config`/`spark_app_name` -> a local `SparkSession.builder...getOrCreate()`,
not a shared Dagster resource) -- PyDeequ additionally requires the Deequ JAR
coordinate on the classpath (`pydeequ.deequ_maven_coord`), added here
automatically.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, model_validator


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


SUPPORTED_CHECK_KINDS = ("completeness", "uniqueness", "min", "max", "satisfies", "size")


def check_name_for(check: Dict[str, Any], index: int) -> str:
    """A stable, human-readable name for one `checks[]` entry -- explicit `name` wins,
    else `<kind>_<column>` (or `<kind>_<index>` for column-less kinds like `size`)."""
    if check.get("name"):
        return str(check["name"])
    kind = check.get("kind", "check")
    column = check.get("column")
    return f"{kind}__{column}" if column else f"{kind}__{index}"


def validate_checks(checks: List[Dict[str, Any]]) -> None:
    """Raises ValueError with a clear message for any check this component can't build --
    called at build_defs time so a bad config fails at code-location-load time, not deep
    inside a Spark job."""
    for i, c in enumerate(checks):
        kind = c.get("kind")
        if kind not in SUPPORTED_CHECK_KINDS:
            raise ValueError(
                f"DeequCheckComponent: checks[{i}].kind={kind!r} is not supported -- "
                f"must be one of {SUPPORTED_CHECK_KINDS}"
            )
        if kind in ("completeness", "uniqueness", "min", "max") and not c.get("column"):
            raise ValueError(f"DeequCheckComponent: checks[{i}] (kind={kind!r}) requires 'column'")
        if kind in ("min", "max") and "value" not in c:
            raise ValueError(f"DeequCheckComponent: checks[{i}] (kind={kind!r}) requires 'value'")
        if kind == "satisfies" and not c.get("constraint"):
            raise ValueError(f"DeequCheckComponent: checks[{i}] (kind='satisfies') requires 'constraint' (a Spark SQL boolean expression)")


def apply_check_kind(deequ_check: Any, check: Dict[str, Any], name: str) -> Any:
    """Applies ONE `checks[]` entry to a real PyDeequ `Check` object via its fluent API,
    returning the (mutated, chainable) check. Pure dispatch logic, kept separate from
    Spark/PyDeequ session setup so it's unit-testable against a fake stand-in object that
    just records which method was called with which args (see tests/test_deequ_check.py)."""
    kind = check["kind"]
    if kind == "completeness":
        min_value = check.get("min_value", 1.0)
        return deequ_check.hasCompleteness(check["column"], lambda v, _mv=min_value: v >= _mv)
    if kind == "uniqueness":
        return deequ_check.isUnique(check["column"])
    if kind == "min":
        value = check["value"]
        return deequ_check.hasMin(check["column"], lambda v, _mv=value: v >= _mv)
    if kind == "max":
        value = check["value"]
        return deequ_check.hasMax(check["column"], lambda v, _mv=value: v <= _mv)
    if kind == "satisfies":
        min_rate = check.get("min_rate", 1.0)
        return deequ_check.satisfies(check["constraint"], name, lambda v, _mv=min_rate: v >= _mv)
    if kind == "size":
        min_value = check.get("min_value", 1)
        return deequ_check.hasSize(lambda v, _mv=min_value: v >= _mv)
    raise ValueError(f"unreachable: unknown Deequ check kind {kind!r} (validate_checks should have caught this)")


def result_rows_to_check_results(rows: List[Dict[str, Any]], names: List[str]) -> List[Dict[str, Any]]:
    """Maps PyDeequ's `VerificationResult.checkResultsAsDataFrame(...)` rows (one row per
    constraint, columns include `constraint`/`constraint_status`/`constraint_message`) back
    onto `names` (built in the SAME order constraints were added to the one shared `Check`
    object -- Deequ runs and reports a Check's constraints in insertion order, confirmed
    against PyDeequ's own VerificationSuite/Check implementation).

    Returns plain dicts (`{name, passed, constraint, constraint_status, constraint_message}`),
    not AssetCheckResult -- kept Dagster-free so this mapping is unit-testable without a real
    `dagster` import chain, mirroring `apply_check_kind`'s separation above.

    A row-count mismatch (Deequ reported more/fewer constraints than were added -- shouldn't
    happen in practice, but a version skew is possible) raises rather than silently
    mis-mapping results to the wrong constraint names."""
    if len(rows) != len(names):
        raise ValueError(
            f"Deequ returned {len(rows)} constraint results but {len(names)} checks were configured -- "
            "cannot reliably map results to check names. This usually means a PyDeequ version mismatch."
        )
    out = []
    for name, row in zip(names, rows):
        status = row.get("constraint_status")
        out.append({
            "name": name,
            "passed": status == "Success",
            "constraint": row.get("constraint"),
            "constraint_status": status,
            "constraint_message": row.get("constraint_message") or "",
        })
    return out


class DeequCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a PyDeequ verification suite as N Dagster asset checks (one per constraint).

    Example:
        ```yaml
        type: dagster_community_components.DeequCheckComponent
        attributes:
          asset_key: warehouse/orders
          source_table: orders  # or source_path + source_format
          checks:
            - kind: completeness
              column: order_id
              min_value: 1.0
            - kind: uniqueness
              column: order_id
            - kind: min
              column: amount
              value: 0
            - kind: satisfies
              name: positive_amount
              constraint: "amount > 0"
              min_rate: 0.99
        ```

    Supported `checks[].kind`: `completeness` (column, min_value=1.0), `uniqueness`
    (column), `min`/`max` (column, value), `satisfies` (constraint: a Spark SQL boolean
    expression, min_rate=1.0), `size` (min_value=1, no column). Each entry maps to one real
    PyDeequ `Check` method (`hasCompleteness`/`isUnique`/`hasMin`/`hasMax`/`satisfies`/
    `hasSize`) -- Deequ's own much larger constraint vocabulary (patterns, data types,
    correlation, anomaly detection, entropy, histogram-based checks, etc.) is NOT covered by
    this first pass; a `kind` outside the supported list raises a clear error at
    code-location-load time rather than silently doing nothing.
    """

    asset_key: str = Field(description="Asset key to attach the checks to")
    source_table: Optional[str] = Field(
        default=None,
        description="Spark catalog table name to load via spark.table(...). Exactly one of source_table/source_path is required.",
    )
    source_path: Optional[str] = Field(
        default=None,
        description="Path to load via spark.read.format(source_format).load(...). Exactly one of source_table/source_path is required.",
    )
    source_format: str = Field(default="parquet", description="Spark read format for source_path (e.g. 'parquet', 'csv', 'json', 'delta'). Ignored when source_table is set.")
    checks: List[Dict[str, Any]] = Field(description="List of Deequ constraints -- see class docstring for the supported shapes.")
    severity_override: Optional[str] = Field(
        default=None,
        description="Optional -- 'WARN' or 'ERROR'. Defaults to ERROR for every constraint (Deequ's own CheckLevel is always set to Error here; this only controls the Dagster-side AssetCheckSeverity).",
    )
    blocking: bool = Field(default=False, description="Whether a failed constraint blocks downstream materialization of dependent assets.")
    spark_app_name: str = Field(default="dagster_community_components_deequ_check", description="Spark application name.")
    spark_config: Optional[Dict[str, str]] = Field(
        default=None,
        description="Spark configuration key-value pairs (e.g. {'spark.executor.memory': '4g'}), merged in alongside the required Deequ JAR coordinate. Mirrors pyspark_pipeline's own spark_config field.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=())

    @model_validator(mode="after")
    def _validate_source_and_checks(self):
        if bool(self.source_table) == bool(self.source_path):
            raise ValueError("DeequCheckComponent: exactly one of source_table or source_path must be set")
        validate_checks(self.checks)
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Deequ Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster import AssetCheckResult, AssetCheckSeverity, AssetCheckSpec, AssetKey, multi_asset_check

        asset_key = AssetKey(self.asset_key.split("/"))
        _self = self
        severity = (
            AssetCheckSeverity.WARN
            if self.severity_override and self.severity_override.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )
        names = [check_name_for(c, i) for i, c in enumerate(self.checks)]
        specs = [
            AssetCheckSpec(name=name, asset=asset_key, description=f"Deequ {c.get('kind')} check", blocking=self.blocking)
            for name, c in zip(names, self.checks)
        ]

        @multi_asset_check(specs=specs, description=f"Deequ verification suite ({len(specs)} constraints)")
        def deequ_checks(context):
            try:
                import pydeequ
                from pydeequ.checks import Check, CheckLevel
                from pydeequ.verification import VerificationResult, VerificationSuite
                from pyspark.sql import SparkSession
            except ImportError as e:
                for name in names:
                    yield AssetCheckResult(
                        check_name=name, passed=False, severity=severity,
                        metadata={"error": f"pydeequ/pyspark not installed: {e}"},
                    )
                return

            builder = (
                SparkSession.builder.appName(_self.spark_app_name)
                .config("spark.jars.packages", pydeequ.deequ_maven_coord)
                .config("spark.jars.excludes", pydeequ.f2j_maven_coord)
            )
            for k, v in (_self.spark_config or {}).items():
                builder = builder.config(k, str(v))
            spark = builder.getOrCreate()

            try:
                df = spark.table(_self.source_table) if _self.source_table else spark.read.format(_self.source_format).load(_self.source_path)
            except Exception as e:
                for name in names:
                    yield AssetCheckResult(check_name=name, passed=False, severity=severity, metadata={"error": f"failed to load source data: {e}"})
                return

            deequ_check = Check(spark, CheckLevel.Error, "dagster_community_components deequ_check")
            for name, c in zip(names, _self.checks):
                deequ_check = apply_check_kind(deequ_check, c, name)

            try:
                result = VerificationSuite(spark).onData(df).addCheck(deequ_check).run()
                result_df = VerificationResult.checkResultsAsDataFrame(spark, result)
                rows = [row.asDict() for row in result_df.collect()]
                mapped = result_rows_to_check_results(rows, names)
            except Exception as e:
                for name in names:
                    yield AssetCheckResult(check_name=name, passed=False, severity=severity, metadata={"error": f"Deequ verification run failed: {e}"})
                return

            for m in mapped:
                yield AssetCheckResult(
                    check_name=m["name"],
                    passed=m["passed"],
                    severity=severity,
                    metadata={
                        "constraint": m["constraint"] or "",
                        "constraint_status": m["constraint_status"] or "",
                        "constraint_message": m["constraint_message"],
                    },
                )

        return dg.Definitions(asset_checks=[deequ_checks])
