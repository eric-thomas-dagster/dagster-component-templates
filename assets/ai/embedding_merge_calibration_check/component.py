"""EmbeddingMergeCalibrationCheckComponent -- report precision/recall/F1 for
`knowledge_graph_builder`'s `embedding_similarity_threshold` entity-dedup
cutoff, against a human-labeled sample of its uncertain-band candidate pairs.

This is the read-back half of a two-sided workflow:

1. `knowledge_graph_builder`'s `resolve` step, with `review_margin` +
   `review_output_path` set on a `resolve` step, writes one JSON line per
   candidate merge pair whose cosine similarity fell within
   `[embedding_similarity_threshold - review_margin, embedding_similarity_
   threshold + review_margin]` -- regardless of whether it was actually
   merged, so both near-miss false negatives and near-miss false positives
   get sampled, not just whichever side of the cutoff happened to win.
2. A human copies that raw log and adds a `label` field to each row: one of
   `"belongs"` (these two names really are the same entity), `"doesnt"`
   (they aren't), or `"cant_tell"` (ambiguous even for a person) -- the same
   three-way scheme as a standard embedding-similarity-cutoff calibration
   harness (belongs / doesn't / can't tell).
3. THIS component reads that labeled copy and reports how well-calibrated
   the threshold that was actually in effect turned out to be (precision/
   recall/F1 against the real merge decisions already recorded in the log),
   plus a threshold sweep over the same rows' own stored `cosine_score` to
   suggest a better cutoff.

Why an asset, not an asset_check: an asset_check is evaluated against a
specific upstream asset's materializations and is meant to pass/fail that
asset's pipeline on a regular cadence. The labeled review file here is
produced asynchronously and manually -- a human has to go label a copy of
the log sometime after `knowledge_graph_builder` runs, on no fixed schedule,
and there's no single upstream asset whose materialization this naturally
attaches to (the log can span many `knowledge_graph_builder` runs, and most
runs won't have a freshly-labeled file waiting). A plain `@asset` that a
person materializes on demand -- whenever they've finished labeling a batch
-- fits that cadence; it reports calibration *metrics* for a human to act on
(e.g. retune `embedding_similarity_threshold`), not a boolean gate that
should block anything downstream.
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
    """0.50 to 0.99 inclusive, in steps of 0.01 (50 candidates) -- fine enough to find a
    meaningfully better cutoff without being so granular the sweep is noise-driven; cosine
    similarity scores from the providers this repo supports (sentence_transformers/openai/
    cohere/litellm embeddings) don't carry more than ~2 decimal digits of real signal anyway."""
    return [round(0.50 + 0.01 * i, 2) for i in range(50)]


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
                context.log.warning(f"embedding_merge_calibration_check: skipping malformed line {i + 1} in {path}: {e}")
    return records


def _split_by_label(records: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Buckets records by label: 'belongs', 'doesnt', 'cant_tell', or 'unlabeled' (missing/
    empty/unrecognized label -- treated as not-yet-labeled, same bucket either way)."""
    buckets: Dict[str, List[Dict[str, Any]]] = {"belongs": [], "doesnt": [], "cant_tell": [], "unlabeled": []}
    for r in records:
        label = r.get("label")
        if label in ("belongs", "doesnt", "cant_tell"):
            buckets[label].append(r)
        else:
            buckets["unlabeled"].append(r)
    return buckets


def _confusion_counts(records: List[Dict[str, Any]], predicted_merge) -> Dict[str, int]:
    """records must already be restricted to belongs/doesnt-labeled rows.
    predicted_merge(record) -> bool decides the predicted side for each row.
    'belongs' == actually-same-entity == the positive class (should merge)."""
    tp = fp = fn = tn = 0
    for r in records:
        actual_positive = r.get("label") == "belongs"
        predicted_positive = bool(predicted_merge(r))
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
    belongs, doesnt, cant_tell, unlabeled = buckets["belongs"], buckets["doesnt"], buckets["cant_tell"], buckets["unlabeled"]
    metrics_records = belongs + doesnt

    if unlabeled:
        context.log.warning(f"embedding_merge_calibration_check: {len(unlabeled)} record(s) have no (or an unrecognized) label -- excluded from all metrics.")
    if cant_tell:
        context.log.warning(f"embedding_merge_calibration_check: {len(cant_tell)} record(s) labeled 'cant_tell' -- excluded from precision/recall/F1.")

    # at the threshold that was actually in effect when each row was logged: the log's own
    # `merged` field already IS that decision, so no re-computation needed here.
    actual_counts = _confusion_counts(metrics_records, predicted_merge=lambda r: bool(r.get("merged")))
    actual_scores = _precision_recall_f1(actual_counts)

    best_threshold: Optional[float] = None
    best_f1 = 0.0
    sweep: List[Dict[str, Any]] = []
    missing_cosine = [r for r in metrics_records if r.get("cosine_score") is None]
    if missing_cosine:
        context.log.warning(f"embedding_merge_calibration_check: {len(missing_cosine)} labeled record(s) have no cosine_score -- excluded from the threshold sweep (always predicted not-merged).")

    # with no belongs/doesnt-labeled rows there is nothing to sweep against -- every candidate
    # would score a degenerate f1=0.0, which is not a meaningful "best" threshold to recommend.
    if metrics_records:
        for t in candidate_thresholds:
            counts = _confusion_counts(metrics_records, predicted_merge=lambda r, _t=t: (r.get("cosine_score") is not None and float(r["cosine_score"]) >= _t))
            scores = _precision_recall_f1(counts)
            sweep.append({"threshold": t, **scores, **counts})
            if scores["f1"] > best_f1 or best_threshold is None:
                best_f1 = scores["f1"]
                best_threshold = t

    return {
        "n_total": len(records),
        "n_belongs": len(belongs),
        "n_doesnt": len(doesnt),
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


class EmbeddingMergeCalibrationCheckComponent(Component, Model, Resolvable):
    """Reads a human-labeled copy of knowledge_graph_builder's resolve-step review log
    (review_margin/review_output_path output) and reports precision/recall/F1 for the
    embedding_similarity_threshold merge decision, plus a threshold-sweep recommendation."""

    asset_name: str = Field(description="Output Dagster asset name.")
    labeled_review_path: str = Field(
        description=(
            "Path to the human-labeled JSONL review log: a copy of knowledge_graph_builder's "
            "resolve-step review_output_path, with a `label` field added to each row -- one of "
            "'belongs', 'doesnt', or 'cant_tell'."
        )
    )
    candidate_thresholds: Optional[List[float]] = Field(
        default=None,
        description=(
            "Candidate cosine-similarity thresholds to sweep for the best-F1 recommendation. "
            "Defaults to [0.50, 0.51, ..., 0.99] (50 steps of 0.01) when unset."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime) -- e.g. the knowledge_graph_builder asset this calibrates.")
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
        return ComponentFormConfig(label="Embedding Merge Calibration Check", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        labeled_review_path = self.labeled_review_path
        candidate_thresholds = self.candidate_thresholds or _default_candidate_thresholds()

        _inferred_kinds = self.kinds or ["ai", "eval"]
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Embedding-merge calibration report over {labeled_review_path!r}",
            group_name=self.group_name,
            tags=_all_tags,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
        )
        def _calibration_asset(context: AssetExecutionContext) -> Output:
            records = _load_labeled_review_records(labeled_review_path, context)
            report = _compute_calibration_report(records, candidate_thresholds, context)

            context.log.info(
                f"embedding_merge_calibration_check: n_total={report['n_total']} "
                f"n_belongs={report['n_belongs']} n_doesnt={report['n_doesnt']} "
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
                    else MetadataValue.text("n/a (no belongs/doesnt-labeled rows)")
                ),
                "best_threshold_f1": MetadataValue.float(report["best_threshold_f1"]),
                "n_belongs": MetadataValue.int(report["n_belongs"]),
                "n_doesnt": MetadataValue.int(report["n_doesnt"]),
                "n_cant_tell": MetadataValue.int(report["n_cant_tell"]),
                "n_unlabeled": MetadataValue.int(report["n_unlabeled"]),
                "n_total": MetadataValue.int(report["n_total"]),
                "labeled_review_path": MetadataValue.path(labeled_review_path),
            }
            return Output(value=report, metadata=metadata)

        return Definitions(assets=[_calibration_asset])
