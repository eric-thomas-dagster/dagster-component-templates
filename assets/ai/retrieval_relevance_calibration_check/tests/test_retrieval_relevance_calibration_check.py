"""Committed tests for RetrievalRelevanceCalibrationCheckComponent. Pure file-read + arithmetic
-- no network or paid calls, so nothing is mocked; JSONL fixtures are hand-written in each test.
Covers both metric directions: distance (lower is better) and relevance_score/score (higher is
better)."""
import json

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _Logger:
    class log:
        @staticmethod
        def warning(msg):
            pass

        @staticmethod
        def info(msg):
            pass


def _write_jsonl(path, records):
    with open(path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def _record(metric_name, metric_value, kept, label=None, query_text="q"):
    r = {
        "query_text": query_text, "document_text_preview": "some doc text",
        "metric_name": metric_name, "metric_value": metric_value, "kept": kept,
        "run_id": "run1", "timestamp": "2026-01-01T00:00:00+00:00",
    }
    if label is not None:
        r["label"] = label
    return r


# ─── label bucketing / file parsing ─────────────────────────────────────────

def test_missing_label_excluded_and_counted(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("distance", 0.1, True, label="relevant"),
        _record("distance", 0.5, False),  # no label at all -> unlabeled
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, None, 10, _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_total"] == 2
    assert report["n_relevant"] == 1


def test_unrecognized_label_value_treated_as_unlabeled(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record("distance", 0.1, True, label="maybe")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, None, 10, _Logger())
    assert report["n_unlabeled"] == 1
    assert report["n_relevant"] == 0


def test_cant_tell_excluded_from_precision_recall_f1(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("distance", 0.1, True, label="relevant"),
        _record("distance", 0.6, False, label="not_relevant"),
        _record("distance", 0.2, True, label="cant_tell"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, None, 10, _Logger())
    assert report["n_cant_tell"] == 1
    assert report["precision"] == pytest.approx(1.0)
    assert report["recall"] == pytest.approx(1.0)
    assert report["f1"] == pytest.approx(1.0)


def test_malformed_json_line_skipped_without_raising(mod, tmp_path):
    path = tmp_path / "review.jsonl"
    path.write_text('{"metric_name": "distance", "metric_value": 0.1, "kept": true, "label": "relevant"}\nnot valid json\n', encoding="utf-8")
    records = mod._load_labeled_review_records(str(path), _Logger())
    assert len(records) == 1


def test_missing_review_file_raises(mod, tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        mod._load_labeled_review_records(str(tmp_path / "nope.jsonl"), _Logger())


# ─── distance (lower is better) direction ───────────────────────────────────

def _distance_fixture():
    return [
        _record("distance", 0.1, True, label="relevant"),       # TP
        _record("distance", 0.5, False, label="relevant"),      # FN
        _record("distance", 0.2, True, label="not_relevant"),   # FP
        _record("distance", 0.6, False, label="not_relevant"),  # TN
        _record("distance", 0.15, True, label="cant_tell"),     # excluded
        _record("distance", 0.9, False),                        # unlabeled, excluded
    ]


def test_distance_precision_recall_f1_at_actual_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _distance_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.3], 10, _Logger())

    assert report["n_relevant"] == 2
    assert report["n_not_relevant"] == 2
    assert report["n_cant_tell"] == 1
    assert report["n_unlabeled"] == 1
    assert report["n_total"] == 6
    assert report["actual_counts"] == {"tp": 1, "fp": 1, "fn": 1, "tn": 1}
    assert report["precision"] == pytest.approx(0.5)
    assert report["recall"] == pytest.approx(0.5)
    assert report["f1"] == pytest.approx(0.5)
    assert report["higher_is_better"] is False


def test_distance_threshold_sweep_finds_best_f1_lower_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _distance_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.15, 0.25, 0.55], 10, _Logger())

    sweep_by_t = {s["threshold"]: s for s in report["sweep"]}
    # t=0.15: only the 0.1 row clears (<=0.15) -> tp=1,fp=0,fn=1,tn=2 -> precision=1.0,recall=0.5
    assert sweep_by_t[0.15]["f1"] == pytest.approx(2 / 3, abs=1e-6)
    # t=0.25: 0.1 and 0.2 clear -> matches the actual-threshold confusion matrix (tp=1,fp=1,fn=1,tn=1)
    assert sweep_by_t[0.25]["f1"] == pytest.approx(0.5)
    # t=0.55: 0.1, 0.5, 0.2 all clear (<=0.55), 0.6 doesn't -> tp=2,fp=1,fn=0,tn=1
    assert sweep_by_t[0.55]["f1"] == pytest.approx(0.8)
    assert report["best_threshold_by_f1"] == pytest.approx(0.55)
    assert report["best_threshold_f1"] == pytest.approx(0.8)


# ─── relevance_score / score (higher is better) direction -- mirrors the distance fixture ──

def _relevance_score_fixture():
    return [
        _record("relevance_score", 0.9, True, label="relevant"),       # TP
        _record("relevance_score", 0.5, False, label="relevant"),      # FN
        _record("relevance_score", 0.8, True, label="not_relevant"),   # FP
        _record("relevance_score", 0.4, False, label="not_relevant"),  # TN
    ]


def test_relevance_score_precision_recall_f1_at_actual_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _relevance_score_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.75], 10, _Logger())

    assert report["actual_counts"] == {"tp": 1, "fp": 1, "fn": 1, "tn": 1}
    assert report["precision"] == pytest.approx(0.5)
    assert report["f1"] == pytest.approx(0.5)
    assert report["higher_is_better"] is True


def test_relevance_score_threshold_sweep_finds_best_f1_higher_threshold(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _relevance_score_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.85, 0.75, 0.45], 10, _Logger())

    sweep_by_t = {s["threshold"]: s for s in report["sweep"]}
    assert sweep_by_t[0.85]["f1"] == pytest.approx(2 / 3, abs=1e-6)
    assert sweep_by_t[0.75]["f1"] == pytest.approx(0.5)
    assert sweep_by_t[0.45]["f1"] == pytest.approx(0.8)
    assert report["best_threshold_by_f1"] == pytest.approx(0.45)
    assert report["best_threshold_f1"] == pytest.approx(0.8)


def test_score_metric_name_also_treated_as_higher_is_better(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("score", 0.9, True, label="relevant"),
        _record("score", 0.1, False, label="not_relevant"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], 10, _Logger())
    assert report["higher_is_better"] is True
    assert report["precision"] == pytest.approx(1.0)
    assert report["recall"] == pytest.approx(1.0)


# ─── multi-metric_name files: per-metric breakdown, no misleading flat view ────────────────

def test_mixed_metric_name_file_reports_per_metric_breakdown(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _distance_fixture() + _relevance_score_fixture())
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.3], 10, _Logger())

    assert set(report["by_metric"].keys()) == {"distance", "relevance_score"}
    assert report["by_metric"]["distance"]["higher_is_better"] is False
    assert report["by_metric"]["relevance_score"]["higher_is_better"] is True
    # global precision/recall/F1 (the "actual" kept-vs-label comparison) needs no direction
    # info, so it's always present even across mixed metric_names -- both fixtures individually
    # score tp=1,fp=1,fn=1,tn=1 (f1=0.5), and combining them preserves that same ratio.
    assert report["precision"] == pytest.approx(0.5)
    assert report["f1"] == pytest.approx(0.5)
    # a flat "best_threshold" would be ambiguous across two different metric scales
    assert report["best_threshold_by_f1"] is None


def test_unrecognized_metric_name_skipped_with_warning(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("distance", 0.1, True, label="relevant"),
        _record("distance", 0.6, False, label="not_relevant"),
        _record("bogus_metric", 42, True, label="relevant"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.3], 10, _Logger())
    assert set(report["by_metric"].keys()) == {"distance"}


# ─── default (auto-ranged) candidate_thresholds ────────────────────────────

def test_default_thresholds_span_observed_metric_value_range(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [
        _record("distance", 0.1, True, label="relevant"),
        _record("distance", 0.9, False, label="not_relevant"),
    ])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, None, 5, _Logger())
    thresholds = [s["threshold"] for s in report["sweep"]]
    assert thresholds[0] == pytest.approx(0.1)
    assert thresholds[-1] == pytest.approx(0.9)
    assert len(thresholds) == 5


def test_no_relevant_or_not_relevant_records_degrades_gracefully(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, [_record("distance", 0.1, True, label="cant_tell")])
    records = mod._load_labeled_review_records(path, _Logger())
    report = mod._compute_calibration_report(records, [0.5], 10, _Logger())
    assert report["precision"] == 0.0
    assert report["f1"] == 0.0
    assert report["best_threshold_by_f1"] is None


# ─── end-to-end: real component + real Dagster asset materialization ──────

def test_end_to_end_asset_materialize_reports_expected_metadata(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _distance_fixture())

    component = mod.RetrievalRelevanceCalibrationCheckComponent(
        asset_name="support_search_calibration",
        labeled_review_path=path,
        candidate_thresholds=[0.15, 0.25, 0.55],
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets))
    assert result.success

    mats = result.asset_materializations_for_node("support_search_calibration")
    metadata = mats[0].metadata
    assert metadata["precision"].value == pytest.approx(0.5)
    assert metadata["recall"].value == pytest.approx(0.5)
    assert metadata["f1"].value == pytest.approx(0.5)
    assert metadata["best_threshold_by_f1"].value == pytest.approx(0.55)
    assert metadata["n_relevant"].value == 2
    assert metadata["n_not_relevant"].value == 2
    assert metadata["n_cant_tell"].value == 1
    assert metadata["n_unlabeled"].value == 1
    assert metadata["n_total"].value == 6

    output_value = result.output_for_node("support_search_calibration")
    assert output_value["n_total"] == 6


def test_end_to_end_mixed_metric_metadata_uses_per_metric_keys(mod, tmp_path):
    path = str(tmp_path / "review.jsonl")
    _write_jsonl(path, _distance_fixture() + _relevance_score_fixture())

    component = mod.RetrievalRelevanceCalibrationCheckComponent(
        asset_name="mixed_calibration", labeled_review_path=path,
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets))
    assert result.success

    metadata = result.asset_materializations_for_node("mixed_calibration")[0].metadata
    assert "distance/precision" in metadata
    assert "relevance_score/precision" in metadata
    assert "distance/best_threshold_by_f1" in metadata
    # global precision/recall/F1 is always present (doesn't need direction info); only the
    # flat best_threshold_by_f1 is ambiguous and therefore omitted for a mixed-metric file
    assert "precision" in metadata
    assert "best_threshold_by_f1" not in metadata
