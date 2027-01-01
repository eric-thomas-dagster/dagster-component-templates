"""Great Expectations Check Component.

Runs a Great Expectations expectation suite against an asset and surfaces
EACH expectation as its own Dagster asset check. Mirrors the pattern that
the official `dagster-soda` integration uses for SodaCL: one external check
→ one Dagster asset check, so they're alertable, retriable, and visible
individually in the catalog UI.

Two independent modes, selected by `gx_version` (default `legacy`, so every
existing user is completely unaffected):

- `gx_version: legacy` (default, unchanged): the original 0.x-era API --
  `DataContext.get_validator(datasource_name=..., data_connector_name=...,
  data_asset_name=..., expectation_suite_name=...)`. Targets data GX itself
  already has a configured datasource/data_connector for (a file, a SQL
  table, ...).
- `gx_version: v1`: the real GX 1.x object model (`Checkpoint` /
  `ValidationDefinition` / `BatchDefinition` / `ExpectationSuite`, replacing
  0.x's `data_connector`-based config), confirmed directly against a real,
  installed `great_expectations==1.25.0` -- not guessed from 0.x's shape,
  which changed in a breaking way between major versions. Built specifically
  around GX 1.x's native pandas `DataFrameAsset` + `add_batch_definition_
  whole_dataframe(...)` path, so it validates an upstream DAGSTER ASSET'S
  OWN materialized DataFrame in-process -- via a real, declared check input
  (`additional_ins=`/`ins={...: AssetIn(key=...)}`, confirmed directly
  against a real `dg.materialize()` run that `AssetCheckExecutionContext.
  load_asset_value` does NOT exist in this Dagster version, unlike
  `AssetExecutionContext`'s) -- with ZERO pre-existing GX project/datasource/data_connector setup needed
  -- the real "direct dataframe validation" gap the legacy path can't do.
  Supports GX Cloud as one of three `v1_context_mode` choices (`ephemeral`
  for pure in-memory runs -- the common case -- `file` or `cloud` to reuse
  a persisted project/suite). Deliberately scoped to the pandas dataframe
  path only (not every GX 1.x datasource kind -- SQL/Spark/etc. -- which
  would be a much larger, separate lift); see the v1_* Field() descriptions
  below for the exact contract.
"""
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional
import json

import dagster as dg
from pydantic import Field


class GreatExpectationsCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a GE expectation suite as N Dagster asset checks (one per expectation).

    Example:
        ```yaml
        type: dagster_community_components.GreatExpectationsCheckComponent
        attributes:
          asset_key: warehouse/orders
          ge_context_root_dir: ./great_expectations
          datasource_name: my_postgres
          data_asset_name: orders
          expectation_suite_name: orders.critical
          # Optional: force every check to WARN (overrides per-expectation severity)
          # severity_override: WARN
        ```

    Per-expectation severity is read from `expectation.meta.severity` in the
    suite JSON — set `meta: {severity: "WARN"}` on a specific expectation to
    let it warn instead of fail. Pass `severity_override` on the component
    to force the same severity across all expectations regardless.
    """

    asset_key: str = Field(description="Asset key to attach the checks to")
    ge_context_root_dir: str = Field(description="Path to the Great Expectations project root")
    datasource_name: str = Field(description="GE datasource name")
    data_asset_name: str = Field(description="GE data asset name")
    expectation_suite_name: str = Field(description="GE expectation suite name")
    blocking: bool = Field(
        default=False,
        description="Stop the run when this check doesn't pass: the steps after the asset don't run and the run fails, like a failed Airflow check task. Off: the result is recorded and the run goes on.",
    )
    severity_override: Optional[str] = Field(
        default=None,
        description=(
            "Optional severity override: 'WARN' or 'ERROR'. When unset (default), "
            "each Dagster check inherits severity from the expectation's "
            "`meta.severity` field, defaulting to ERROR if not set."
        ),
    )
    data_connector_name: str = Field(
        default="default_inferred_data_connector_name",
        description="GE data connector name (rarely needs changing)",
    )

    gx_version: Literal["legacy", "v1"] = Field(
        default="legacy",
        description=(
            "'legacy' (default): the original 0.x-era data_connector-based path above, "
            "unchanged. 'v1': GX 1.x's real object model (Checkpoint/ValidationDefinition/"
            "BatchDefinition/ExpectationSuite) -- validates an upstream Dagster asset's OWN "
            "materialized DataFrame directly in-process, no GX project/datasource config "
            "needed. See the v1_* fields below, which only apply when this is 'v1'."
        ),
    )
    v1_upstream_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "gx_version='v1' only, required. The upstream Dagster asset key whose "
            "materialized value (a pandas DataFrame) this check validates, consumed as a real "
            "declared check input (an AssetIn dependency) -- the actual output, not just its "
            "metadata, and not the same thing as asset_key (the check's own attach point), "
            "which this may legitimately differ from."
        ),
    )
    v1_context_mode: Literal["ephemeral", "file", "cloud"] = Field(
        default="ephemeral",
        description=(
            "gx_version='v1' only. 'ephemeral' (default): a fresh in-memory GX DataContext "
            "per check run -- nothing persisted, the common case for direct dataframe "
            "validation with no pre-existing GX project. Requires v1_expectations (there is "
            "nothing to load a suite from). 'file': a real GX 1.x project on disk at "
            "v1_context_root_dir -- can load a pre-existing persisted suite by name. 'cloud': "
            "a GX Cloud-hosted context -- requires v1_cloud_organization_id and "
            "v1_cloud_access_token_env_var."
        ),
    )
    v1_context_root_dir: Optional[str] = Field(
        default=None, description="gx_version='v1' only. GX 1.x project root. Required when v1_context_mode='file'."
    )
    v1_cloud_organization_id: Optional[str] = Field(
        default=None, description="gx_version='v1' only. GX Cloud organization id. Required when v1_context_mode='cloud'."
    )
    v1_cloud_access_token_env_var: Optional[str] = Field(
        default=None,
        description="gx_version='v1' only. Env var holding the GX Cloud access token. Required when v1_context_mode='cloud'.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    v1_cloud_base_url: Optional[str] = Field(
        default=None,
        description="gx_version='v1' only. GX Cloud base URL override. Rarely needed -- omit to use GX's own default public Cloud API.",
    )
    v1_datasource_name: str = Field(
        default="dagster_pandas_datasource",
        description="gx_version='v1' only. Name of the GX 1.x pandas DataSource to add-or-reuse.",
    )
    v1_data_asset_name: str = Field(
        default="dagster_dataframe_asset",
        description="gx_version='v1' only. Name of the GX 1.x DataFrameAsset (within the pandas DataSource) to add-or-reuse.",
    )
    v1_batch_definition_name: str = Field(
        default="whole_dataframe",
        description="gx_version='v1' only. Name of the whole-dataframe BatchDefinition (add_batch_definition_whole_dataframe) to add-or-reuse.",
    )
    v1_expectation_suite_name: str = Field(
        default="dagster_suite",
        description=(
            "gx_version='v1' only. Name of the GX 1.x ExpectationSuite. When v1_expectations "
            "is set, a fresh in-memory suite of this name is built from it every run (works "
            "in every v1_context_mode, including 'ephemeral'). When v1_expectations is unset, "
            "a PRE-EXISTING persisted suite of this name is loaded instead -- only possible "
            "in 'file'/'cloud' mode, and reported as one aggregate check (not pre-parsed into "
            "one check per expectation the way v1_expectations/the legacy path are, since "
            "enumerating a persisted suite's real expectations needs a live GX connection at "
            "build_defs time across 3 different context modes -- a deliberate scope boundary, "
            "not a bug)."
        ),
    )
    v1_expectations: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "gx_version='v1' only. Inline expectation definitions, e.g. "
            "[{type: 'expect_column_values_to_not_be_null', kwargs: {column: 'id'}}]. Builds "
            "a fresh ExpectationSuite at runtime -- the mechanism that makes gx_version='v1' "
            "usable with ZERO pre-existing GX project/datasource/data_connector setup, unlike "
            "the legacy path. Required when v1_context_mode='ephemeral' (nothing to load); "
            "optional otherwise (omit to load a pre-existing persisted suite named "
            "v1_expectation_suite_name instead). 'type' is GX 1.x's own real snake_case "
            "expectation name (its PascalCase class name in great_expectations.expectations, "
            "e.g. ExpectColumnValuesToNotBeNull, lowercased with underscores) -- confirmed "
            "directly against a real installed great_expectations 1.x, not guessed."
        ),
    )

    @classmethod
    def get_description(cls) -> str:
        return "Run a GE expectation suite — one Dagster asset check per expectation."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Great Expectations Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.gx_version == "v1":
            return _build_defs_v1(self)

        from dagster import (
            AssetCheckResult,
            AssetCheckSeverity,
            AssetCheckSpec,
            AssetKey,
            asset_check,
            multi_asset_check,
        )

        asset_key = AssetKey(self.asset_key.split("/"))
        _self = self

        # Try to pre-load the suite at build_defs time so we can declare one
        # Dagster check per expectation. If we can't read the suite (path not
        # ready yet, JSON malformed, GE v2 vs v3 differences), fall back to
        # one aggregate asset_check that yields the suite's pass/fail.
        suite_specs = _build_specs_from_suite(
            ge_context_root_dir=self.ge_context_root_dir,
            suite_name=self.expectation_suite_name,
            asset_key=asset_key,
        )
        suite_specs = [spec._replace(blocking=self.blocking) for spec in suite_specs or []]

        if suite_specs:
            @multi_asset_check(
                specs=suite_specs,
                description=f"GE suite '{self.expectation_suite_name}' — {len(suite_specs)} expectations",
            )
            def ge_checks(context):
                try:
                    import great_expectations as gx
                except ImportError:
                    for spec in suite_specs:
                        yield AssetCheckResult(
                            check_name=spec.name,
                            passed=False,
                            severity=AssetCheckSeverity.ERROR,
                            metadata={"error": "great-expectations not installed"},
                        )
                    return

                try:
                    ge_context = gx.get_context(context_root_dir=_self.ge_context_root_dir)
                    validator = ge_context.get_validator(
                        datasource_name=_self.datasource_name,
                        data_connector_name=_self.data_connector_name,
                        data_asset_name=_self.data_asset_name,
                        expectation_suite_name=_self.expectation_suite_name,
                    )
                    validation_result = validator.validate()
                except Exception as e:
                    # Whole-suite failure — yield FAIL for every spec so the
                    # catalog reflects the outage.
                    for spec in suite_specs:
                        yield AssetCheckResult(
                            check_name=spec.name,
                            passed=False,
                            severity=AssetCheckSeverity.ERROR,
                            metadata={"error": f"GE validation failed: {e}"},
                        )
                    return

                # Map results back to specs by check name (deterministic order
                # preserved from suite parse → results).
                results_by_name = {}
                for er in validation_result.results:
                    name = _name_for_expectation(er.expectation_config.to_json_dict())
                    results_by_name[name] = er

                for spec in suite_specs:
                    er = results_by_name.get(spec.name)
                    if er is None:
                        # Suite was edited between build_defs and runtime.
                        yield AssetCheckResult(
                            check_name=spec.name,
                            passed=False,
                            severity=AssetCheckSeverity.WARN,
                            metadata={"error": "expectation no longer in suite"},
                        )
                        continue
                    yield AssetCheckResult(
                        check_name=spec.name,
                        passed=bool(er.success),
                        severity=_resolve_severity(
                            override=_self.severity_override,
                            expectation_meta=er.expectation_config.meta or {},
                        ),
                        metadata={
                            "expectation_type": er.expectation_config.expectation_type,
                            "kwargs": str(er.expectation_config.kwargs),
                            "result": str(er.result),
                        },
                    )

            return dg.Definitions(asset_checks=[ge_checks])

        # Fallback path: suite not parseable at build_defs time.
        @asset_check(
            asset=asset_key,
            blocking=self.blocking,
            description=f"Run GE suite: {self.expectation_suite_name} (aggregate)",
        )
        def ge_check_aggregate(context):
            severity = _resolve_severity(
                override=_self.severity_override, expectation_meta={}
            )
            try:
                import great_expectations as gx
            except ImportError:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={"error": "great-expectations not installed"},
                )
            try:
                ge_context = gx.get_context(context_root_dir=_self.ge_context_root_dir)
                validator = ge_context.get_validator(
                    datasource_name=_self.datasource_name,
                    data_connector_name=_self.data_connector_name,
                    data_asset_name=_self.data_asset_name,
                    expectation_suite_name=_self.expectation_suite_name,
                )
                result = validator.validate()
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity, metadata={"error": str(e)}
                )
            stats = result.statistics
            return AssetCheckResult(
                passed=bool(result.success),
                severity=severity,
                metadata={
                    "evaluated_expectations": stats.get("evaluated_expectations", 0),
                    "successful_expectations": stats.get("successful_expectations", 0),
                    "unsuccessful_expectations": stats.get("unsuccessful_expectations", 0),
                    "suite_name": _self.expectation_suite_name,
                    "note": "Suite couldn't be pre-parsed at build_defs time — running as one aggregate check. Make sure the suite JSON exists at <ge_context_root_dir>/expectations/<name>.json for per-expectation checks.",
                },
            )

        return dg.Definitions(asset_checks=[ge_check_aggregate])


# ── helpers ────────────────────────────────────────────────────────────────


def _name_for_expectation(exp_dict: Dict) -> str:
    """Build a stable, human-readable name for one expectation."""
    etype = exp_dict.get("expectation_type", "expectation")
    kwargs = exp_dict.get("kwargs", {}) or {}
    column = kwargs.get("column")
    if column:
        return f"{etype}__{column}"
    column_a = kwargs.get("column_A")
    column_b = kwargs.get("column_B")
    if column_a and column_b:
        return f"{etype}__{column_a}__{column_b}"
    return etype


def _build_specs_from_suite(
    ge_context_root_dir: str,
    suite_name: str,
    asset_key,
) -> List:
    """Pre-parse the GE suite JSON to enumerate its expectations.

    Returns a list of AssetCheckSpec, or empty list if the suite can't be
    read at build_defs time (caller falls back to a single aggregate check).
    """
    from dagster import AssetCheckSpec

    # GE v3 default suite path
    suite_path = (
        Path(ge_context_root_dir).expanduser()
        / "expectations"
        / f"{suite_name.replace('.', '/')}.json"
    )
    if not suite_path.exists():
        # Try the dotted-name-as-filename variant
        alt = Path(ge_context_root_dir).expanduser() / "expectations" / f"{suite_name}.json"
        if alt.exists():
            suite_path = alt
        else:
            return []

    try:
        suite_data = json.loads(suite_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []

    expectations = suite_data.get("expectations", [])
    if not expectations:
        return []

    specs = []
    seen = set()
    for exp in expectations:
        base = _name_for_expectation(exp)
        name = base
        i = 1
        while name in seen:
            i += 1
            name = f"{base}__{i}"
        seen.add(name)
        specs.append(
            AssetCheckSpec(
                name=name,
                asset=asset_key,
                description=f"GE: {exp.get('expectation_type', 'expectation')}",
            )
        )
    return specs


# ── gx_version='v1' (real GX 1.x object model) ──────────────────────────────


def _v1_name_for_expectation(entry: Dict[str, Any]) -> str:
    """Stable, human-readable name for one inline expectation entry (same shape as
    `_name_for_expectation` above, kept separate since v1 entries are plain config
    dicts {type, kwargs} rather than GE's own suite-JSON shape)."""
    etype = entry.get("type", "expectation")
    kwargs = entry.get("kwargs", {}) or {}
    column = kwargs.get("column")
    if column:
        return f"{etype}__{column}"
    column_a, column_b = kwargs.get("column_A"), kwargs.get("column_B")
    if column_a and column_b:
        return f"{etype}__{column_a}__{column_b}"
    return etype


def _v1_get_context(cfg: "GreatExpectationsCheckComponent"):
    """Builds the real GX 1.x DataContext for the configured v1_context_mode.
    Confirmed directly against great_expectations==1.25.0: `get_context(mode=...)`
    is a real Literal['file','cloud','ephemeral'] parameter."""
    import great_expectations as gx

    if cfg.v1_context_mode == "ephemeral":
        return gx.get_context(mode="ephemeral")
    if cfg.v1_context_mode == "file":
        if not cfg.v1_context_root_dir:
            raise ValueError("gx_version='v1' with v1_context_mode='file' requires v1_context_root_dir.")
        return gx.get_context(mode="file", context_root_dir=cfg.v1_context_root_dir)
    # cloud
    if not (cfg.v1_cloud_organization_id and cfg.v1_cloud_access_token_env_var):
        raise ValueError(
            "gx_version='v1' with v1_context_mode='cloud' requires v1_cloud_organization_id "
            "and v1_cloud_access_token_env_var."
        )
    token = dg.EnvVar(cfg.v1_cloud_access_token_env_var).get_value()
    kwargs: Dict[str, Any] = {
        "mode": "cloud",
        "cloud_organization_id": cfg.v1_cloud_organization_id,
        "cloud_access_token": token,
    }
    if cfg.v1_cloud_base_url:
        kwargs["cloud_base_url"] = cfg.v1_cloud_base_url
    return gx.get_context(**kwargs)


def _v1_get_or_create_batch_definition(cfg: "GreatExpectationsCheckComponent", ctx):
    """add_or_update_pandas is safe to call every run (file/cloud-persistent or not);
    the dataframe asset and its whole-dataframe batch definition are only ADDED the
    first time (a fresh `ephemeral` context has nothing to conflict with, but a
    persistent file/cloud context's store might already have them from a prior run)."""
    ds = ctx.data_sources.add_or_update_pandas(name=cfg.v1_datasource_name)
    try:
        asset = ds.get_asset(cfg.v1_data_asset_name)
    except Exception:  # noqa: BLE001 -- GX raises a plain LookupError-family exception, not one stable public class
        asset = ds.add_dataframe_asset(name=cfg.v1_data_asset_name)
    try:
        return asset.get_batch_definition(cfg.v1_batch_definition_name)
    except Exception:  # noqa: BLE001 -- same as above
        return asset.add_batch_definition_whole_dataframe(cfg.v1_batch_definition_name)


def _v1_build_suite_from_entries(ctx, suite_name: str, entries: List[Dict[str, Any]]):
    """Builds a fresh in-memory ExpectationSuite from inline {type, kwargs} config
    entries -- the mechanism that makes gx_version='v1' usable with zero pre-existing
    GX project. `type` is GX 1.x's own real snake_case expectation name; the matching
    class is its PascalCase form in great_expectations.expectations (confirmed
    directly: ExpectColumnValuesToNotBeNull <-> expect_column_values_to_not_be_null)."""
    import great_expectations as gx
    import great_expectations.expectations as gxe

    suite = gx.ExpectationSuite(name=suite_name)
    for entry in entries:
        etype = entry.get("type")
        if not etype:
            raise ValueError(f"v1_expectations entry missing required 'type': {entry!r}")
        cls_name = "".join(part.capitalize() for part in etype.split("_"))
        expectation_cls = getattr(gxe, cls_name, None)
        if expectation_cls is None:
            raise ValueError(
                f"v1_expectations entry has type={etype!r}, which doesn't resolve to a real "
                f"great_expectations.expectations.{cls_name} class."
            )
        suite.add_expectation(expectation_cls(**(entry.get("kwargs") or {})))
    # add_or_update (confirmed real on ctx.suites) is idempotent across repeat runs in a
    # persistent file/cloud context -- an ephemeral context has nothing to conflict with
    # anyway, since it's fresh every single check execution.
    return ctx.suites.add_or_update(suite)


def _build_defs_v1(cfg: "GreatExpectationsCheckComponent") -> dg.Definitions:
    from dagster import AssetCheckResult, AssetCheckSeverity, AssetCheckSpec, AssetIn, AssetKey, multi_asset_check

    if not cfg.v1_upstream_asset_key:
        raise ValueError("gx_version='v1' requires v1_upstream_asset_key.")
    if cfg.v1_context_mode == "ephemeral" and not cfg.v1_expectations:
        raise ValueError(
            "gx_version='v1' with v1_context_mode='ephemeral' requires v1_expectations -- an "
            "ephemeral context persists nothing, so there is no pre-existing suite to load."
        )

    target_asset_key = AssetKey(cfg.asset_key.split("/"))
    upstream_asset_key = AssetKey(cfg.v1_upstream_asset_key.split("/"))

    if cfg.v1_expectations:
        # additional_deps is required whenever the check's `ins=` input asset differs from its
        # own `asset=` target (confirmed directly: multi_asset_check's `ins=` validates against
        # each spec's OWN deps, not a free-standing input -- it has no equivalent of
        # asset_check's `additional_ins` shortcut, which implicitly adds the dep for you).
        specs = [
            AssetCheckSpec(
                name=_v1_name_for_expectation(entry),
                asset=target_asset_key,
                additional_deps=[upstream_asset_key] if upstream_asset_key != target_asset_key else None,
                description=f"GX 1.x: {entry.get('type', 'expectation')}",
                blocking=cfg.blocking,
            )
            for entry in cfg.v1_expectations
        ]

        @multi_asset_check(
            specs=specs,
            # The real, idiomatic way a check reads an upstream asset's actual materialized
            # value: a declared input, not AssetCheckExecutionContext.load_asset_value --
            # confirmed that attribute genuinely doesn't exist on this context type (it's an
            # AssetExecutionContext-only method), verified directly against a real local
            # dg.materialize() run before writing this. `ins={...: AssetIn(key=...)}` on
            # multi_asset_check (and `additional_ins=` on the single-check path below) is the
            # real, supported mechanism for a check to consume a DIFFERENT asset's value than
            # whatever it's attached to via `asset=`.
            ins={"df": AssetIn(key=upstream_asset_key)},
            description=f"GX 1.x suite '{cfg.v1_expectation_suite_name}' — {len(specs)} expectations (inline)",
        )
        def gx_v1_checks_per_expectation(context, df):
            try:
                import great_expectations as gx  # noqa: F401
            except ImportError:
                for spec in specs:
                    yield AssetCheckResult(check_name=spec.name, passed=False, severity=AssetCheckSeverity.ERROR,
                                            metadata={"error": "great-expectations not installed"})
                return
            try:
                gx_ctx = _v1_get_context(cfg)
                batch_def = _v1_get_or_create_batch_definition(cfg, gx_ctx)
                suite = _v1_build_suite_from_entries(gx_ctx, cfg.v1_expectation_suite_name, cfg.v1_expectations)
                validation_def = gx_ctx.validation_definitions.add_or_update(
                    gx.ValidationDefinition(name=f"{cfg.v1_expectation_suite_name}_validation", data=batch_def, suite=suite)
                )
                checkpoint = gx_ctx.checkpoints.add_or_update(gx.Checkpoint(name=f"{cfg.v1_expectation_suite_name}_checkpoint", validation_definitions=[validation_def]))
                result = checkpoint.run(batch_parameters={"dataframe": df})
            except Exception as e:  # noqa: BLE001 -- whole-run failure: FAIL every declared check so the catalog reflects the outage
                for spec in specs:
                    yield AssetCheckResult(check_name=spec.name, passed=False, severity=AssetCheckSeverity.ERROR,
                                            metadata={"error": f"GX 1.x validation failed: {e}"})
                return

            results_by_name: Dict[str, Any] = {}
            for validation_result in result.run_results.values():
                for er in validation_result.results:
                    entry = {"type": er.expectation_config.type, "kwargs": er.expectation_config.kwargs}
                    results_by_name[_v1_name_for_expectation(entry)] = er

            for spec in specs:
                er = results_by_name.get(spec.name)
                if er is None:
                    yield AssetCheckResult(check_name=spec.name, passed=False, severity=AssetCheckSeverity.WARN,
                                            metadata={"error": "expectation didn't appear in the GX 1.x result"})
                    continue
                yield AssetCheckResult(
                    check_name=spec.name,
                    passed=bool(er.success),
                    severity=AssetCheckSeverity.ERROR,
                    metadata={
                        "expectation_type": er.expectation_config.type,
                        "kwargs": str(er.expectation_config.kwargs),
                        "result": str(er.result),
                    },
                )

        return dg.Definitions(asset_checks=[gx_v1_checks_per_expectation])

    # No inline expectations -- load a pre-existing persisted suite (file/cloud only,
    # enforced above), reported as one aggregate check (see v1_expectation_suite_name's
    # own Field() description for why this isn't pre-parsed per-expectation).
    from dagster import asset_check

    @asset_check(
        asset=target_asset_key,
        blocking=cfg.blocking,
        additional_ins={"df": AssetIn(key=upstream_asset_key)},
        description=f"Run GX 1.x suite: {cfg.v1_expectation_suite_name} (aggregate)",
    )
    def gx_v1_check_aggregate(context, df):
        try:
            import great_expectations as gx
        except ImportError:
            return AssetCheckResult(passed=False, severity=AssetCheckSeverity.ERROR,
                                     metadata={"error": "great-expectations not installed"})
        try:
            gx_ctx = _v1_get_context(cfg)
            batch_def = _v1_get_or_create_batch_definition(cfg, gx_ctx)
            suite = gx_ctx.suites.get(cfg.v1_expectation_suite_name)
            validation_def = gx_ctx.validation_definitions.add_or_update(
                gx.ValidationDefinition(name=f"{cfg.v1_expectation_suite_name}_validation", data=batch_def, suite=suite)
            )
            checkpoint = gx_ctx.checkpoints.add_or_update(gx.Checkpoint(name=f"{cfg.v1_expectation_suite_name}_checkpoint", validation_definitions=[validation_def]))
            result = checkpoint.run(batch_parameters={"dataframe": df})
        except Exception as e:  # noqa: BLE001
            return AssetCheckResult(passed=False, severity=AssetCheckSeverity.ERROR, metadata={"error": str(e)})

        total = sum(len(vr.results) for vr in result.run_results.values())
        failed = sum(1 for vr in result.run_results.values() for er in vr.results if not er.success)
        return AssetCheckResult(
            passed=bool(result.success),
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "evaluated_expectations": total,
                "successful_expectations": total - failed,
                "unsuccessful_expectations": failed,
                "suite_name": cfg.v1_expectation_suite_name,
            },
        )

    return dg.Definitions(asset_checks=[gx_v1_check_aggregate])


def _resolve_severity(*, override: Optional[str], expectation_meta: Dict):
    """Resolve severity for a single expectation.

    Priority:
      1. `severity_override` on the component (forces all checks to one severity).
      2. `meta.severity` on the expectation itself (`WARN` / `ERROR`).
      3. Default: ERROR.
    """
    from dagster import AssetCheckSeverity

    raw = override or (expectation_meta.get("severity") if expectation_meta else None)
    if raw and str(raw).upper() == "WARN":
        return AssetCheckSeverity.WARN
    return AssetCheckSeverity.ERROR
