"""FhirResourceNormalizerComponent — flatten FHIR R4/R5 resources to a DataFrame.

Takes an upstream DataFrame whose values are FHIR JSON resources (either as
parsed dicts or JSON strings) and emits one flat row per resource. Supports
the common resource types out of the box with full extractors:

  - `Patient`           — demographics, name, address
  - `Observation`       — code, value, unit, status, effective_dt
  - `Encounter`         — class, period, reason
  - `Condition`         — code, clinical_status, onset
  - `MedicationRequest` — med code/display, dosage, authored_on
  - `Claim`             — patient, provider, insurer, total amount
  - `Coverage`          — subscriber, payor, plan period
  - `Practitioner`      — name, NPI, address
  - `Organization`      — name, type, address, parent org
  - `Bundle`            — wraps a container with entry_count + entries_by_type

Falls back to a generic field-walker for everything else.

Inspired by the `hris_normalizer` pattern: messy vendor data → canonical
flat schema. Same `value_maps` + case-insensitive matching shape.

Common use:
  - EHR ingest: hospital sends FHIR Bundles → flatten to BQ
  - Research data prep: pull FHIR resources from an API → flatten to parquet
  - Compliance reporting: extract specific fields across thousands of
    Patient resources without writing per-vendor SQL
"""

import json
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd

from dagster import (
    BackfillPolicy,
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


# Per-resource extractors. Each returns a flat dict of canonical fields.
def _extract_patient(r: Dict[str, Any]) -> Dict[str, Any]:
    name0 = (r.get("name") or [{}])[0]
    given = " ".join(name0.get("given") or [])
    family = name0.get("family", "")
    addr0 = (r.get("address") or [{}])[0]
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "first_name":      given.strip() or None,
        "last_name":       family or None,
        "gender":          r.get("gender"),
        "birth_date":      r.get("birthDate"),
        "deceased":        bool(r.get("deceasedBoolean") or r.get("deceasedDateTime")),
        "city":            addr0.get("city"),
        "state":           addr0.get("state"),
        "country":         addr0.get("country"),
        "postal_code":     addr0.get("postalCode"),
    }


def _extract_observation(r: Dict[str, Any]) -> Dict[str, Any]:
    code = r.get("code", {})
    coding0 = (code.get("coding") or [{}])[0]
    vq = r.get("valueQuantity") or {}
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "patient_id":      (r.get("subject") or {}).get("reference", "").replace("Patient/", ""),
        "status":          r.get("status"),
        "code_system":     coding0.get("system"),
        "code":            coding0.get("code"),
        "display":         coding0.get("display") or code.get("text"),
        "effective_dt":    r.get("effectiveDateTime"),
        "value":           vq.get("value"),
        "unit":            vq.get("unit"),
    }


def _extract_encounter(r: Dict[str, Any]) -> Dict[str, Any]:
    period = r.get("period") or {}
    cls = r.get("class") or {}
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "patient_id":      (r.get("subject") or {}).get("reference", "").replace("Patient/", ""),
        "status":          r.get("status"),
        "class_code":      cls.get("code"),
        "class_display":   cls.get("display"),
        "start":           period.get("start"),
        "end":             period.get("end"),
        "reason_text":     ((r.get("reasonCode") or [{}])[0].get("text") if r.get("reasonCode") else None),
    }


def _extract_condition(r: Dict[str, Any]) -> Dict[str, Any]:
    code = r.get("code", {})
    coding0 = (code.get("coding") or [{}])[0]
    clinical = (r.get("clinicalStatus") or {}).get("coding") or [{}]
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "patient_id":      (r.get("subject") or {}).get("reference", "").replace("Patient/", ""),
        "code_system":     coding0.get("system"),
        "code":            coding0.get("code"),
        "display":         coding0.get("display") or code.get("text"),
        "clinical_status": (clinical[0].get("code") if clinical else None),
        "onset_dt":        r.get("onsetDateTime"),
        "recorded_dt":     r.get("recordedDate"),
    }


def _extract_medication_request(r: Dict[str, Any]) -> Dict[str, Any]:
    med_cc = r.get("medicationCodeableConcept") or {}
    coding0 = (med_cc.get("coding") or [{}])[0]
    dosage0 = (r.get("dosageInstruction") or [{}])[0]
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "patient_id":      (r.get("subject") or {}).get("reference", "").replace("Patient/", ""),
        "status":          r.get("status"),
        "intent":          r.get("intent"),
        "med_system":      coding0.get("system"),
        "med_code":        coding0.get("code"),
        "med_display":     coding0.get("display") or med_cc.get("text"),
        "authored_on":     r.get("authoredOn"),
        "dosage_text":     dosage0.get("text"),
    }


def _extract_claim(r: Dict[str, Any]) -> Dict[str, Any]:
    """Claim resource — insurance claim header. Surfaces patient, provider,
    insurer, total amount, claim period."""
    total = r.get("total") or {}
    period = r.get("billablePeriod") or {}
    insurance0 = (r.get("insurance") or [{}])[0]
    insurer_ref = ((insurance0.get("coverage") or {}).get("reference")) or ""
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "status":          r.get("status"),
        "use":             r.get("use"),  # claim / preauthorization / predetermination
        "patient_id":      (r.get("patient") or {}).get("reference", "").replace("Patient/", ""),
        "provider_id":     (r.get("provider") or {}).get("reference", "").replace("Practitioner/", "").replace("Organization/", ""),
        "insurer_id":      insurer_ref.replace("Coverage/", ""),
        "total_amount":    total.get("value"),
        "total_currency":  total.get("currency"),
        "billable_start":  period.get("start"),
        "billable_end":    period.get("end"),
        "created":         r.get("created"),
        "priority_code":   ((r.get("priority") or {}).get("coding") or [{}])[0].get("code"),
    }


def _extract_coverage(r: Dict[str, Any]) -> Dict[str, Any]:
    """Coverage resource — insurance coverage record. Subscriber, payer, plan."""
    period = r.get("period") or {}
    type_coding = ((r.get("type") or {}).get("coding") or [{}])[0]
    payor_ref = ((r.get("payor") or [{}])[0]).get("reference", "")
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "status":          r.get("status"),
        "type_code":       type_coding.get("code"),
        "type_display":    type_coding.get("display"),
        "policy_holder_id": (r.get("policyHolder") or {}).get("reference", "").replace("Patient/", ""),
        "subscriber_id":   (r.get("subscriber") or {}).get("reference", "").replace("Patient/", ""),
        "beneficiary_id":  (r.get("beneficiary") or {}).get("reference", "").replace("Patient/", ""),
        "payor_id":        payor_ref.replace("Organization/", ""),
        "subscriber_member_id": r.get("subscriberId"),
        "period_start":    period.get("start"),
        "period_end":      period.get("end"),
        "network":         r.get("network"),
    }


def _extract_practitioner(r: Dict[str, Any]) -> Dict[str, Any]:
    """Practitioner resource — clinician/provider directory entry."""
    name0 = (r.get("name") or [{}])[0]
    given = " ".join(name0.get("given") or [])
    addr0 = (r.get("address") or [{}])[0]
    # NPI is conventionally an identifier with system http://hl7.org/fhir/sid/us-npi
    npi = None
    for ident in (r.get("identifier") or []):
        if (ident.get("system") or "").endswith("us-npi"):
            npi = ident.get("value")
            break
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "active":          r.get("active"),
        "first_name":      given.strip() or None,
        "last_name":       name0.get("family") or None,
        "prefix":          " ".join(name0.get("prefix") or []) or None,
        "suffix":          " ".join(name0.get("suffix") or []) or None,
        "gender":          r.get("gender"),
        "birth_date":      r.get("birthDate"),
        "npi":             npi,
        "city":            addr0.get("city"),
        "state":           addr0.get("state"),
        "postal_code":     addr0.get("postalCode"),
        "country":         addr0.get("country"),
    }


def _extract_organization(r: Dict[str, Any]) -> Dict[str, Any]:
    """Organization resource — hospital/clinic/payor entity."""
    addr0 = (r.get("address") or [{}])[0]
    type0 = ((r.get("type") or [{}])[0].get("coding") or [{}])[0]
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "active":          r.get("active"),
        "name":            r.get("name"),
        "alias":           ", ".join(r.get("alias") or []) or None,
        "type_code":       type0.get("code"),
        "type_display":    type0.get("display"),
        "city":            addr0.get("city"),
        "state":           addr0.get("state"),
        "postal_code":     addr0.get("postalCode"),
        "country":         addr0.get("country"),
        "part_of_id":      (r.get("partOf") or {}).get("reference", "").replace("Organization/", "") or None,
    }


def _extract_bundle(r: Dict[str, Any]) -> Dict[str, Any]:
    """Bundle resource — a container for other resources. Surface the bundle
    metadata and a count of entries by type (as `entries_by_type` JSON column)."""
    entries = r.get("entry") or []
    by_type: Dict[str, int] = {}
    for e in entries:
        res = e.get("resource") or {}
        rt = res.get("resourceType") or "unknown"
        by_type[rt] = by_type.get(rt, 0) + 1
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "bundle_type":     r.get("type"),  # document / message / transaction / batch / searchset / etc.
        "timestamp":       r.get("timestamp"),
        "total":           r.get("total"),
        "entry_count":     len(entries),
        "entries_by_type": by_type,
    }


def _extract_generic(r: Dict[str, Any]) -> Dict[str, Any]:
    """Fallback — pull common top-level fields any FHIR resource may have."""
    return {
        "resource_type":   r.get("resourceType"),
        "id":              r.get("id"),
        "status":          r.get("status"),
        "patient_id":      (r.get("subject") or {}).get("reference", "").replace("Patient/", "")
                            if isinstance(r.get("subject"), dict) else None,
    }


_EXTRACTORS = {
    "Patient":           _extract_patient,
    "Observation":       _extract_observation,
    "Encounter":         _extract_encounter,
    "Condition":         _extract_condition,
    "MedicationRequest": _extract_medication_request,
    "Claim":             _extract_claim,
    "Coverage":          _extract_coverage,
    "Practitioner":      _extract_practitioner,
    "Organization":      _extract_organization,
    "Bundle":            _extract_bundle,
}



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class FhirResourceNormalizerComponent(Component, Model, Resolvable):
    """Flatten FHIR R4/R5 JSON resources into a flat DataFrame."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    resource_column: Union[str, int] = Field(
        default="resource",
        description="Column holding the FHIR resource. Values may be dicts OR JSON strings.",
    )

    resource_types: Optional[List[str]] = Field(
        default=None,
        description=(
            "Optional filter — only emit rows for these resource types. "
            "E.g. ['Patient', 'Observation']. Default: all."
        ),
    )

    value_maps: Optional[Dict[str, Dict[str, str]]] = Field(
        default=None,
        description=(
            "Per-column value normalization, like `hris_normalizer`. "
            "E.g. `{gender: {M: male, F: female}}`. Case-insensitive by default."
        ),
    )
    case_insensitive_map: bool = Field(default=True)

    drop_invalid: bool = Field(
        default=True,
        description="If True, silently drop rows whose resource is missing/un-parseable. "
                    "If False, emit a row with `resource_type=null` and an `_error` column.",
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the row-filter "
            "logic below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Fhir Resource Normalizer', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        resource_column = self.resource_column
        filter_types = set(self.resource_types) if self.resource_types else None
        value_maps = self.value_maps or {}
        case_insensitive = self.case_insensitive_map
        drop_invalid = self.drop_invalid

        # Pre-lowercase the value_maps for case-insensitive lookup
        prepared_maps: Dict[str, Dict[str, str]] = {}
        if case_insensitive:
            for col, m in value_maps.items():
                prepared_maps[col] = {str(k).lower(): v for k, v in m.items()}
        else:
            prepared_maps = {col: dict(m) for col, m in value_maps.items()}

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Flatten FHIR resources to a canonical DataFrame.",
            group_name=self.group_name,
            kinds={"fhir", "healthcare", "pandas"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base
            if resource_column not in upstream.columns:
                raise ValueError(
                    f"resource_column={resource_column!r} not in upstream: {list(upstream.columns)}"
                )

            rows: List[Dict[str, Any]] = []
            type_counts: Dict[str, int] = {}
            errors = 0
            for _, src in upstream.iterrows():
                v = src[resource_column]
                resource: Optional[Dict[str, Any]] = None
                err: Optional[str] = None
                if isinstance(v, dict):
                    resource = v
                elif isinstance(v, str):
                    try:
                        resource = json.loads(v)
                    except Exception as e:
                        err = f"json parse: {e}"
                else:
                    err = f"unsupported type: {type(v).__name__}"

                if resource is None:
                    errors += 1
                    if not drop_invalid:
                        rows.append({"resource_type": None, "_error": err})
                    continue

                rtype = resource.get("resourceType")
                if filter_types and rtype not in filter_types:
                    continue

                extractor = _EXTRACTORS.get(rtype or "", _extract_generic)
                flat = extractor(resource)

                # Apply value_maps
                for col, m in prepared_maps.items():
                    val = flat.get(col)
                    if col in flat and val is not None:
                        key = str(val).lower() if case_insensitive else str(val)
                        if key in m:
                            flat[col] = m[key]

                # Carry over any non-resource columns from the upstream row
                for c in upstream.columns:
                    if c != resource_column and c not in flat:
                        flat[c] = src[c]

                rows.append(flat)
                type_counts[rtype or "unknown"] = type_counts.get(rtype or "unknown", 0) + 1

            df = pd.DataFrame(rows)
            preview = df.head(10).to_markdown(index=False) if not df.empty else "(no rows)"
            return Output(
                value=df,
                metadata={
                    "input_rows":     MetadataValue.int(len(upstream)),
                    "output_rows":    MetadataValue.int(len(df)),
                    "invalid_rows":   MetadataValue.int(errors),
                    "by_resource":    MetadataValue.json(type_counts),
                    "preview":        MetadataValue.md(preview or ""),
                },
            )

        return Definitions(assets=[_asset])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
