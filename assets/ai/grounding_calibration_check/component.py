"""GroundingCalibrationCheckComponent -- report precision/recall/F1 for
`rag_grounding_check`'s `per_row_grounded_threshold` cutoff, against a
human-labeled sample of its uncertain-band rows.

This is the read-back half of a two-sided workflow:

1. `rag_grounding_check`, with `review_margin` + `review_output_path` set,
   writes one JSON line per row whose `grounding_score` fell within
   `[per_row_grounded_threshold - review_margin, per_row_grounded_threshold +
   review_margin]` -- regardless of whether that row was actually marked
   `grounded=True`, so both near-miss false positives and near-miss false
   negatives get sampled, not just whichever side of the cutoff happened to
   win.
2. A human copies that raw log and adds a `label` field to each row: one of
   `"grounded"` (the answer really is supported by its sources), `"not_
   grounded"` (it isn't), or `"cant_tell"` (ambiguous even for a person) --
   the same three-way scheme `embedding_merge_calibration_check` uses for
   knowledge_graph_builder's entity-dedup calibration.
3. THIS component reads that labeled copy and reports how well-calibrated
   the threshold that was actually in effect turned out to be (precision/
   recall/F1 against the real grounded decisions already recorded in the
   log), plus a threshold sweep over the same rows' own stored
   `grounding_score` to suggest a better cutoff.

Why an asset, not an asset_check: same reasoning as
`embedding_merge_calibration_check` -- the labeled review file is produced
asynchronously and manually, on no fixed schedule tied to any one
`rag_grounding_check` materialization, so there's no single upstream asset
this naturally gates. A plain `@asset` a person materializes on demand after
labeling a batch fits that cadence; it reports calibration *metrics* for a
human to act on (e.g. retune `per_row_grounded_threshold`), not a boolean
gate that should block anything downstream.
"""
import json
import os
from typing import Any, Dict, List, Optional, Union

from dagster import (
    AssetExecutionContext,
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


def _default_candidate_thresholds() -> List[float]:
    """0.00 to 0.98 inclusive, in steps of 0.02 (50 candidates). grounding_score's natural
    range is [0.0, 1.0] for BOTH modes -- mode='overlap' is a direct n-gram overlap fraction,
    and mode='llm_judge' blends grounded/not into one score (`confidence` when grounded,
    `1.0 - confidence` when not), also landing in [0.0, 1.0] -- unlike a cosine-similarity
    cutoff (which only ever makes sense in a high sub-range), the full unit interval is worth
    sweeping here. Matches the sibling embedding_merge_calibration_check's 50-candidate
    granularity, just spanning the whole range this score actually occupies."""
    return [round(0.02 * i, 2) for i in range(50)]


def _load_labeled_review_records(path: str, context) -> List[Dict[str, Any]]:
    """Parse the labeled JSONL review log. A line that isn't valid JSON is skipped with a
    warning (never raises -- a human hand-editing this file is expected to occasionally leave
    a malformed line, and one bad row shouldn't block the whole report)."""
    if not os.path.exists(path):
        raise ValueError(f"labeled_review_path {path!r} does not exist.")
    records: List[Dict[str, Any]] = []
    with open(path, encoding="utf-8") as f:
        for i, line in enumerate(f):
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as e:
                context.log.warning(f"grounding_calibration_check: skipping malformed line {i + 1} in {path}: {e}")
    return records


def _plain(value: Any) -> Any:
    """The plain value of a MetadataValue (or the value itself)."""
    return getattr(value, "value", getattr(value, "data", value))


def _load_event_records(review_asset: str, labels_asset: str, context) -> List[Dict[str, Any]]:
    """Joins the review rows in the grounding check's latest materialization (`review_rows`
    metadata) with the labels reported on `labels_asset` (`row_id` + `label` metadata per event,
    newest label wins)."""
    from dagster import DagsterEventType, EventRecordsFilter

    instance = context.instance
    latest = instance.get_latest_materialization_event(AssetKey.from_user_string(review_asset))
    if latest is None or latest.asset_materialization is None:
        raise ValueError(f"review_asset {review_asset!r} has no materialization yet.")
    rows = _plain(latest.asset_materialization.metadata.get("review_rows")) or []
    if isinstance(rows, str):
        rows = json.loads(rows)

    labels: Dict[str, str] = {}
    records = instance.get_event_records(
        EventRecordsFilter(
            event_type=DagsterEventType.ASSET_MATERIALIZATION,
            asset_key=AssetKey.from_user_string(labels_asset),
        ),
        ascending=True,
    )
    for record in records:
        mat = record.asset_materialization
        meta = mat.metadata if mat else {}
        row_id, label = _plain(meta.get("row_id")), _plain(meta.get("label"))
        if not row_id and mat is not None and mat.description:
            # Events reported without metadata (the UI's runless events) carry JSON in the description.
            try:
                parsed = json.loads(mat.description)
                row_id, label = parsed.get("row_id"), parsed.get("label")
            except (ValueError, AttributeError):
                pass
        if row_id:
            labels[str(row_id)] = str(label or "")
    return [{**row, "label": labels.get(str(row.get("row_id")))} for row in rows]


def _split_by_label(records: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Buckets records by label: 'grounded', 'not_grounded', 'cant_tell', or 'unlabeled'
    (missing/empty/unrecognized label -- treated as not-yet-labeled, same bucket either way)."""
    buckets: Dict[str, List[Dict[str, Any]]] = {"grounded": [], "not_grounded": [], "cant_tell": [], "unlabeled": []}
    for r in records:
        label = r.get("label")
        if label in ("grounded", "not_grounded", "cant_tell"):
            buckets[label].append(r)
        else:
            buckets["unlabeled"].append(r)
    return buckets


def _confusion_counts(records: List[Dict[str, Any]], predicted_grounded) -> Dict[str, int]:
    """records must already be restricted to grounded/not_grounded-labeled rows.
    predicted_grounded(record) -> bool decides the predicted side for each row.
    'grounded' == actually-supported-by-sources == the positive class."""
    tp = fp = fn = tn = 0
    for r in records:
        actual_positive = r.get("label") == "grounded"
        predicted_positive = bool(predicted_grounded(r))
        if actual_positive and predicted_positive:
            tp += 1
        elif not actual_positive and predicted_positive:
            fp += 1
        elif actual_positive and not predicted_positive:
            fn += 1
        else:
            tn += 1
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn}


def _precision_recall_f1(counts: Dict[str, int]) -> Dict[str, float]:
    tp, fp, fn = counts["tp"], counts["fp"], counts["fn"]
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    return {"precision": precision, "recall": recall, "f1": f1}


def _compute_calibration_report(records: List[Dict[str, Any]], candidate_thresholds: List[float], context) -> Dict[str, Any]:
    buckets = _split_by_label(records)
    grounded, not_grounded, cant_tell, unlabeled = buckets["grounded"], buckets["not_grounded"], buckets["cant_tell"], buckets["unlabeled"]
    metrics_records = grounded + not_grounded

    if unlabeled:
        context.log.warning(f"grounding_calibration_check: {len(unlabeled)} record(s) have no (or an unrecognized) label -- excluded from all metrics.")
    if cant_tell:
        context.log.warning(f"grounding_calibration_check: {len(cant_tell)} record(s) labeled 'cant_tell' -- excluded from precision/recall/F1.")

    # at the threshold that was actually in effect when each row was logged: the log's own
    # `grounded` field already IS that decision, so no re-computation needed here.
    actual_counts = _confusion_counts(metrics_records, predicted_grounded=lambda r: bool(r.get("grounded")))
    actual_scores = _precision_recall_f1(actual_counts)

    best_threshold: Optional[float] = None
    best_f1 = 0.0
    sweep: List[Dict[str, Any]] = []
    missing_score = [r for r in metrics_records if r.get("grounding_score") is None]
    if missing_score:
        context.log.warning(f"grounding_calibration_check: {len(missing_score)} labeled record(s) have no grounding_score -- excluded from the threshold sweep (always predicted not-grounded).")

    # with no grounded/not_grounded-labeled rows there is nothing to sweep against -- every
    # candidate would score a degenerate f1=0.0, which is not a meaningful "best" to recommend.
    if metrics_records:
        for t in candidate_thresholds:
            counts = _confusion_counts(metrics_records, predicted_grounded=lambda r, _t=t: (r.get("grounding_score") is not None and float(r["grounding_score"]) >= _t))
            scores = _precision_recall_f1(counts)
            sweep.append({"threshold": t, **scores, **counts})
            if scores["f1"] > best_f1 or best_threshold is None:
                best_f1 = scores["f1"]
                best_threshold = t

    return {
        "n_total": len(records),
        "n_grounded": len(grounded),
        "n_not_grounded": len(not_grounded),
        "n_cant_tell": len(cant_tell),
        "n_unlabeled": len(unlabeled),
        "actual_counts": actual_counts,
        "precision": actual_scores["precision"],
        "recall": actual_scores["recall"],
        "f1": actual_scores["f1"],
        "best_threshold_by_f1": best_threshold,
        "best_threshold_f1": best_f1 if best_threshold is not None else 0.0,
        "sweep": sweep,
    }


class GroundingCalibrationCheckComponent(Component, Model, Resolvable):
    """Reads a human-labeled copy of rag_grounding_check's review log
    (review_margin/review_output_path output) and reports precision/recall/F1 for the
    per_row_grounded_threshold decision, plus a threshold-sweep recommendation."""

    asset_name: str = Field(description="Output Dagster asset name.")
    labeled_review_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to the human-labeled JSONL review log: a copy of rag_grounding_check's "
            "review_output_path, with a `label` field added to each row -- one of "
            "'grounded', 'not_grounded', or 'cant_tell'. Set this, or review_asset + labels_asset."
        ),
    )
    review_asset: Optional[str] = Field(
        default=None,
        description=(
            "Asset key of the rag_grounding_check asset whose latest `review_rows` metadata "
            "(published when it sets review_margin) are the rows to calibrate against."
        ),
    )
    labels_asset: Optional[str] = Field(
        default=None,
        description=(
            "Asset key that labels are reported on, as events with `row_id` and `label` in their metadata or JSON description "
            "(the labeling page in the UI writes these). Required with review_asset."
        ),
    )
    candidate_thresholds: Optional[List[float]] = Field(
        default=None,
        description=(
            "Candidate grounding_score thresholds to sweep for the best-F1 recommendation. "
            "Defaults to [0.00, 0.02, ..., 0.98] (50 steps of 0.02) when unset."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime) -- e.g. the rag_grounding_check asset this calibrates.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- list of team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['ai', 'eval'] if unset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Grounding Calibration Check", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if bool(self.labeled_review_path) == bool(self.review_asset):
            raise ValueError("GroundingCalibrationCheckComponent: set exactly one of `labeled_review_path` or `review_asset`.")
        if self.review_asset and not self.labels_asset:
            raise ValueError("GroundingCalibrationCheckComponent: `review_asset` needs `labels_asset`.")
        asset_name = self.asset_name
        labeled_review_path = self.labeled_review_path
        review_asset = self.review_asset
        labels_asset = self.labels_asset
        candidate_thresholds = self.candidate_thresholds or _default_candidate_thresholds()

        _inferred_kinds = self.kinds or ["ai", "eval"]
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Grounding-threshold calibration report over {labeled_review_path or review_asset!r}",
            group_name=self.group_name,
            tags=_all_tags,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in [*(self.deps or []), *([labels_asset] if labels_asset else [])]] or None,
        )
        def _calibration_asset(context: AssetExecutionContext) -> Output:
            if review_asset:
                records = _load_event_records(review_asset, labels_asset, context)
            else:
                records = _load_labeled_review_records(labeled_review_path, context)
            report = _compute_calibration_report(records, candidate_thresholds, context)

            context.log.info(
                f"grounding_calibration_check: n_total={report['n_total']} "
                f"n_grounded={report['n_grounded']} n_not_grounded={report['n_not_grounded']} "
                f"n_cant_tell={report['n_cant_tell']} n_unlabeled={report['n_unlabeled']} "
                f"precision={report['precision']:.3f} recall={report['recall']:.3f} f1={report['f1']:.3f} "
                f"best_threshold_by_f1={report['best_threshold_by_f1']} best_threshold_f1={report['best_threshold_f1']:.3f}"
            )

            metadata: Dict[str, Any] = {
                "precision": MetadataValue.float(report["precision"]),
                "recall": MetadataValue.float(report["recall"]),
                "f1": MetadataValue.float(report["f1"]),
                "best_threshold_by_f1": (
                    MetadataValue.float(report["best_threshold_by_f1"])
                    if report["best_threshold_by_f1"] is not None
                    else MetadataValue.text("n/a (no grounded/not_grounded-labeled rows)")
                ),
                "best_threshold_f1": MetadataValue.float(report["best_threshold_f1"]),
                "n_grounded": MetadataValue.int(report["n_grounded"]),
                "n_not_grounded": MetadataValue.int(report["n_not_grounded"]),
                "n_cant_tell": MetadataValue.int(report["n_cant_tell"]),
                "n_unlabeled": MetadataValue.int(report["n_unlabeled"]),
                "n_total": MetadataValue.int(report["n_total"]),
                "labeled_review_path": MetadataValue.path(labeled_review_path) if labeled_review_path else MetadataValue.text(f"{review_asset} + {labels_asset}"),
            }
            return Output(value=report, metadata=metadata)

        specs: List[Any] = []
        if labels_asset:
            from dagster import AssetSpec

            specs.append(AssetSpec(
                key=AssetKey.from_user_string(labels_asset),
                description="Reviewer labels for uncertain grounding rows, reported as events (row_id, label).",
                group_name=self.group_name,
                kinds={"ai"},
            ))
        return Definitions(assets=[_calibration_asset, *specs])
