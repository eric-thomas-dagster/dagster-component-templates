"""RetrievalRelevanceCalibrationCheckComponent -- report precision/recall/F1 for
`vector_store_query`'s `score_threshold` retrieval cutoff, against a
human-labeled sample of its uncertain-band candidates.

This is the read-back half of a two-sided workflow:

1. `vector_store_query`, with `review_margin` + `review_output_path` set,
   appends one JSON line per retrieval candidate whose metric value (the
   provider-dependent `relevance_score`/`score`/`distance` field
   score_threshold is actually applied to) fell within
   `[score_threshold - review_margin, score_threshold + review_margin]` --
   regardless of whether it was actually kept, so both near-miss false
   negatives (relevant hits that got dropped) and near-miss false positives
   (irrelevant hits that got kept) are sampled, not just whichever side of
   the cutoff happened to win.
2. A human copies that raw log and adds a `label` field to each row: one of
   `"relevant"`, `"not_relevant"`, or `"cant_tell"` -- the retrieval-result
   analog of the belongs/doesn't/can't-tell scheme used elsewhere in this
   repo's calibration components (see `embedding_merge_calibration_check`).
3. THIS component reads that labeled copy and reports how well-calibrated
   score_threshold turned out to be (precision/recall/F1 against the real
   keep/drop decisions already recorded in the log), plus a threshold sweep
   over each row's own stored `metric_value` to suggest a better cutoff.

Direction handling: `relevance_score` and `score` are higher-is-better (a
candidate is kept when its value is >= the threshold); `distance` is
lower-is-better (kept when <= the threshold). vector_store_query's own
filtering logic already branches on this, and the review log records each
candidate's `metric_name` precisely so this component doesn't have to
guess -- it reads `metric_name` per record and sweeps each direction
correctly. A labeled file is expected to be homogeneous in practice (one
vector_store_query configuration logging over time), but a file spanning
more than one `metric_name` (e.g. rerank_model toggled on and off between
runs) is NOT an error: each metric_name is swept independently, in its own
direction, and reported as its own entry in `by_metric`, since score_
threshold itself can mean something different -- and recommend a different
value -- on each.

Why an asset, not an asset_check: same reasoning as
embedding_merge_calibration_check -- the labeled file is produced
asynchronously and manually, on no fixed schedule tied to any one upstream
materialization, so a plain `@asset` a person materializes on demand (after
finishing a labeling batch) fits better than a pass/fail gate.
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


_HIGHER_IS_BETTER = {"score": True, "relevance_score": True, "distance": False}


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
                context.log.warning(f"retrieval_relevance_calibration_check: skipping malformed line {i + 1} in {path}: {e}")
    return records


def _split_by_label(records: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Buckets records by label: 'relevant', 'not_relevant', 'cant_tell', or 'unlabeled'
    (missing/empty/unrecognized label -- treated as not-yet-labeled)."""
    buckets: Dict[str, List[Dict[str, Any]]] = {"relevant": [], "not_relevant": [], "cant_tell": [], "unlabeled": []}
    for r in records:
        label = r.get("label")
        if label in ("relevant", "not_relevant", "cant_tell"):
            buckets[label].append(r)
        else:
            buckets["unlabeled"].append(r)
    return buckets


def _confusion_counts(records: List[Dict[str, Any]], predicted_kept) -> Dict[str, int]:
    """records must already be restricted to relevant/not_relevant-labeled rows.
    predicted_kept(record) -> bool decides the predicted side for each row.
    'relevant' == actually-should-be-kept == the positive class."""
    tp = fp = fn = tn = 0
    for r in records:
        actual_positive = r.get("label") == "relevant"
        predicted_positive = bool(predicted_kept(r))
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


def _linspace(lo: float, hi: float, n: int) -> List[float]:
    if n <= 1 or hi <= lo:
        return [lo]
    step = (hi - lo) / (n - 1)
    return [round(lo + step * i, 6) for i in range(n)]


def _sweep_one_metric(
    metrics_records: List[Dict[str, Any]], *, higher_is_better: bool, candidate_thresholds: Optional[List[float]],
    sweep_steps: int, context, metric_name: str,
) -> Dict[str, Any]:
    missing_value = [r for r in metrics_records if r.get("metric_value") is None]
    if missing_value:
        context.log.warning(
            f"retrieval_relevance_calibration_check: {len(missing_value)} labeled record(s) for "
            f"metric_name={metric_name!r} have no metric_value -- excluded from the threshold sweep "
            f"(always predicted not-kept)."
        )

    thresholds = candidate_thresholds
    if thresholds is None:
        values = [float(r["metric_value"]) for r in metrics_records if r.get("metric_value") is not None]
        if values:
            thresholds = _linspace(min(values), max(values), sweep_steps)
        else:
            thresholds = []

    best_threshold: Optional[float] = None
    best_f1 = 0.0
    sweep: List[Dict[str, Any]] = []
    if metrics_records:
        for t in thresholds:
            if higher_is_better:
                predicted_kept = lambda r, _t=t: (r.get("metric_value") is not None and float(r["metric_value"]) >= _t)
            else:
                predicted_kept = lambda r, _t=t: (r.get("metric_value") is not None and float(r["metric_value"]) <= _t)
            counts = _confusion_counts(metrics_records, predicted_kept=predicted_kept)
            scores = _precision_recall_f1(counts)
            sweep.append({"threshold": t, **scores, **counts})
            if scores["f1"] > best_f1 or best_threshold is None:
                best_f1 = scores["f1"]
                best_threshold = t

    # at the threshold score_threshold was actually set to when each row was logged: the log's
    # own `kept` field already IS that decision, so no re-computation needed here.
    actual_counts = _confusion_counts(metrics_records, predicted_kept=lambda r: bool(r.get("kept")))
    actual_scores = _precision_recall_f1(actual_counts)

    return {
        "metric_name": metric_name,
        "higher_is_better": higher_is_better,
        "n_metrics_records": len(metrics_records),
        "actual_counts": actual_counts,
        "precision": actual_scores["precision"],
        "recall": actual_scores["recall"],
        "f1": actual_scores["f1"],
        "best_threshold_by_f1": best_threshold,
        "best_threshold_f1": best_f1 if best_threshold is not None else 0.0,
        "sweep": sweep,
    }


def _compute_calibration_report(
    records: List[Dict[str, Any]], candidate_thresholds: Optional[List[float]], sweep_steps: int, context,
) -> Dict[str, Any]:
    buckets = _split_by_label(records)
    relevant, not_relevant, cant_tell, unlabeled = buckets["relevant"], buckets["not_relevant"], buckets["cant_tell"], buckets["unlabeled"]
    metrics_records = relevant + not_relevant

    if unlabeled:
        context.log.warning(f"retrieval_relevance_calibration_check: {len(unlabeled)} record(s) have no (or an unrecognized) label -- excluded from all metrics.")
    if cant_tell:
        context.log.warning(f"retrieval_relevance_calibration_check: {len(cant_tell)} record(s) labeled 'cant_tell' -- excluded from precision/recall/F1.")

    # The "actual" precision/recall/F1 evaluates decisions vector_store_query already made
    # (its own `kept` field) against the human label -- this needs no direction/threshold
    # knowledge at all, so it's computed globally across every labeled record regardless of
    # which metric_name produced it. Only the threshold SWEEP below needs per-metric grouping,
    # since a recommended replacement threshold only means something within one metric's own
    # scale (a distance value and a relevance_score value aren't comparable numbers).
    actual_counts = _confusion_counts(metrics_records, predicted_kept=lambda r: bool(r.get("kept")))
    actual_scores = _precision_recall_f1(actual_counts)

    by_metric_name: Dict[str, List[Dict[str, Any]]] = {}
    for r in metrics_records:
        by_metric_name.setdefault(r.get("metric_name"), []).append(r)

    by_metric: Dict[str, Any] = {}
    for metric_name, group in by_metric_name.items():
        if metric_name not in _HIGHER_IS_BETTER:
            context.log.warning(f"retrieval_relevance_calibration_check: unrecognized metric_name {metric_name!r} -- skipping {len(group)} record(s).")
            continue
        by_metric[metric_name] = _sweep_one_metric(
            group, higher_is_better=_HIGHER_IS_BETTER[metric_name], candidate_thresholds=candidate_thresholds,
            sweep_steps=sweep_steps, context=context, metric_name=metric_name,
        )

    report: Dict[str, Any] = {
        "n_total": len(records),
        "n_relevant": len(relevant),
        "n_not_relevant": len(not_relevant),
        "n_cant_tell": len(cant_tell),
        "n_unlabeled": len(unlabeled),
        "actual_counts": actual_counts,
        "precision": actual_scores["precision"],
        "recall": actual_scores["recall"],
        "f1": actual_scores["f1"],
        "by_metric": by_metric,
    }
    # The threshold-sweep recommendation is metric-specific; surface it flat at the top level
    # only in the common single-metric_name case (no ambiguity about which metric it's for).
    # A file spanning more than one metric_name keeps the recommendation in by_metric only --
    # there's no single "best_threshold" that means the same thing across distance and
    # relevance_score, so nothing is guessed here.
    if len(by_metric) == 1:
        only = next(iter(by_metric.values()))
        report["best_threshold_by_f1"] = only["best_threshold_by_f1"]
        report["best_threshold_f1"] = only["best_threshold_f1"]
        report["higher_is_better"] = only["higher_is_better"]
        report["sweep"] = only["sweep"]
    else:
        report["best_threshold_by_f1"] = None
        report["best_threshold_f1"] = 0.0
    return report


class RetrievalRelevanceCalibrationCheckComponent(Component, Model, Resolvable):
    """Reads a human-labeled copy of vector_store_query's review log (review_margin/
    review_output_path output) and reports precision/recall/F1 for the score_threshold
    keep/drop decision, plus a threshold-sweep recommendation, direction-aware for
    relevance_score/score (higher is better) vs distance (lower is better)."""

    asset_name: str = Field(description="Output Dagster asset name.")
    labeled_review_path: str = Field(
        description=(
            "Path to the human-labeled JSONL review log: a copy of vector_store_query's "
            "review_output_path, with a `label` field added to each row -- one of "
            "'relevant', 'not_relevant', or 'cant_tell'."
        )
    )
    candidate_thresholds: Optional[List[float]] = Field(
        default=None,
        description=(
            "Candidate score_threshold values to sweep for the best-F1 recommendation, per "
            "metric_name group. Defaults to an evenly-spaced sweep (sweep_steps points) over "
            "that group's own observed metric_value range when unset -- distance, score, and "
            "relevance_score live on different unnormalized scales, so a single hardcoded range "
            "can't fit all three the way a fixed [0, 1] sweep could for a known-bounded metric."
        ),
    )
    sweep_steps: int = Field(
        default=50,
        ge=2,
        description="Number of evenly-spaced threshold candidates to sweep per metric_name group when candidate_thresholds is unset.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime) -- e.g. the vector_store_query asset this calibrates.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- list of team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['ai', 'eval'] if unset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds", "candidate_thresholds"), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Retrieval Relevance Calibration Check", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        labeled_review_path = self.labeled_review_path
        candidate_thresholds = self.candidate_thresholds
        sweep_steps = self.sweep_steps

        _inferred_kinds = self.kinds or ["ai", "eval"]
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Retrieval-relevance calibration report over {labeled_review_path!r}",
            group_name=self.group_name,
            tags=_all_tags,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
        )
        def _calibration_asset(context: AssetExecutionContext) -> Output:
            records = _load_labeled_review_records(labeled_review_path, context)
            report = _compute_calibration_report(records, candidate_thresholds, sweep_steps, context)

            context.log.info(
                f"retrieval_relevance_calibration_check: n_total={report['n_total']} "
                f"n_relevant={report['n_relevant']} n_not_relevant={report['n_not_relevant']} "
                f"n_cant_tell={report['n_cant_tell']} n_unlabeled={report['n_unlabeled']} "
                f"metric_names={list(report['by_metric'].keys())}"
            )

            metadata: Dict[str, Any] = {
                # Global -- vector_store_query's own kept/dropped decisions vs the human label,
                # across every metric_name present. Always meaningful, regardless of how many
                # distinct metric shapes the file contains.
                "precision": MetadataValue.float(report["precision"]),
                "recall": MetadataValue.float(report["recall"]),
                "f1": MetadataValue.float(report["f1"]),
                "n_relevant": MetadataValue.int(report["n_relevant"]),
                "n_not_relevant": MetadataValue.int(report["n_not_relevant"]),
                "n_cant_tell": MetadataValue.int(report["n_cant_tell"]),
                "n_unlabeled": MetadataValue.int(report["n_unlabeled"]),
                "n_total": MetadataValue.int(report["n_total"]),
                "metric_names": MetadataValue.text(", ".join(report["by_metric"].keys()) or "none"),
                "labeled_review_path": MetadataValue.path(labeled_review_path),
            }
            if len(report["by_metric"]) == 1:
                # Single metric_name: the recommendation is unambiguous, surface it flat too.
                metadata["best_threshold_by_f1"] = (
                    MetadataValue.float(report["best_threshold_by_f1"])
                    if report["best_threshold_by_f1"] is not None
                    else MetadataValue.text("n/a (no relevant/not_relevant-labeled rows)")
                )
                metadata["best_threshold_f1"] = MetadataValue.float(report["best_threshold_f1"])
            else:
                # Multiple metric_names: a flat "best_threshold" would be ambiguous (a distance
                # value and a relevance_score value aren't comparable), so each metric's own
                # recommendation -- and its own metric-scoped precision/recall/F1 -- is reported
                # under its own key instead.
                for metric_name, entry in report["by_metric"].items():
                    metadata[f"{metric_name}/precision"] = MetadataValue.float(entry["precision"])
                    metadata[f"{metric_name}/recall"] = MetadataValue.float(entry["recall"])
                    metadata[f"{metric_name}/f1"] = MetadataValue.float(entry["f1"])
                    metadata[f"{metric_name}/best_threshold_by_f1"] = (
                        MetadataValue.float(entry["best_threshold_by_f1"])
                        if entry["best_threshold_by_f1"] is not None
                        else MetadataValue.text("n/a")
                    )

            return Output(value=report, metadata=metadata)

        return Definitions(assets=[_calibration_asset])
